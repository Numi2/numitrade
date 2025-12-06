use anyhow::Result;
use async_trait::async_trait;
use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Path, Query, State,
    },
    http::{HeaderMap, HeaderValue, StatusCode},
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use backtest::{
    BacktestRunner, BacktestSpec, DataMode as BtDataMode, FeeSlippageModel as BtFeeModel,
    InstrumentConfig as BtInstrument, StrategySpec as BtStrategy,
};
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine;
use chrono::TimeZone;
use dashmap::DashMap;
use futures::{SinkExt, StreamExt};
use marketdata::{spawn_marketdata, MarketdataConfig, MarketdataMode, MassiveConfig};
use matcher::{
    spawn_with_config_and_oracle, ExecEvent, OrderAck, OrderType, PriceOracle, RejectReason,
    SubmitResult, Tif,
};
use once_cell::sync::Lazy;
use order::{
    build_intent as build_order_intent, map_ack as map_shared_ack, map_exec, OrderIntent,
    OrderService, RiskConfig,
};
use persistence::AppendLog;
use prometheus::{
    register_histogram_vec, register_int_counter, register_int_counter_vec, register_int_gauge,
    Encoder, HistogramVec, IntCounter, IntCounterVec, IntGauge, TextEncoder,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use shared::{now_ns, MarketEvent, OrderEvent};
use shared_book::{
    compute_crc, decode_order_command, encode_control_error, encode_control_resync, encode_exec,
    encode_frame, encode_order_ack, AckCode, BookDelta, BookSnapshot, ControlError, ExecWire,
    FrameHeader, MsgType, OrderAckWire, OrderCmdKind, Side, WireOrderType, WireTif, HEADER_LEN,
    ORDER_CMD_LEN, PROTOCOL_VERSION,
};
use std::sync::atomic::AtomicI64;
use std::{
    collections::HashMap,
    env,
    path::{Path as FsPath, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::UNIX_EPOCH,
};
use synthetic::{
    model::instrument::{InstrumentId, OptionSide},
    oracle::MarkPrice,
    perp::{
        PerpetualAmericanIndexEngine, RateProvider as SynthRateProvider,
        VolProvider as SynthVolProvider,
    },
    pricing::perpetual_american::{PerpetualAmericanOption, PerpetualAmericanPricer},
    vol::{RealizedVolConfig, RealizedVolProvider},
};
use tokio::{
    net::TcpListener,
    select,
    sync::{broadcast, mpsc, Mutex},
    time::{self, Duration, Instant},
};
use tracing::{error, info, warn};
use tracing_subscriber::{fmt, EnvFilter};
use uuid::Uuid;

#[derive(Clone)]
struct AppState {
    full_tx: broadcast::Sender<Vec<u8>>,
    top_tx: broadcast::Sender<Vec<u8>>,
    trade_tx: broadcast::Sender<ExecEvent>,
    matcher: matcher::MatcherHandle,
    top_n: usize,
    api_key: Option<String>,
    order_service: OrderService,
    event_log: AppendLog,
    md_tx: broadcast::Sender<MarketEvent>,
    mark_oracle: Arc<MarkOracle>,
    accounts: AccountStore,
    instrument: InstrumentInfo,
    instrument_id: InstrumentId,
    vol_provider: SharedVolProvider,
    perp_index: Arc<PerpetualAmericanIndexEngine<SharedVolProvider, EnvRateProvider>>,
    order_limiter: RateLimiter,
    backtest_jobs: BacktestStore,
    backtest_cache: PathBuf,
    massive_cfg: Option<MassiveConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
enum BacktestStatus {
    Queued,
    Running,
    Completed,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BacktestJob {
    id: String,
    status: BacktestStatus,
    spec: BacktestSpec,
    summary: Option<backtest::analytics::BacktestMetrics>,
    result_path: Option<PathBuf>,
    error: Option<String>,
}

/// Persistence boundary for backtest jobs (sled today; swap in SQL by implementing this trait).
#[async_trait]
trait BacktestJobStore: Send + Sync {
    async fn enqueue_job(&self, spec: BacktestSpec) -> anyhow::Result<BacktestJob>;
    async fn update_status(
        &self,
        id: &str,
        status: BacktestStatus,
        err: Option<String>,
    ) -> anyhow::Result<()>;
    async fn store_result(
        &self,
        id: &str,
        summary: backtest::analytics::BacktestMetrics,
        path: PathBuf,
    ) -> anyhow::Result<()>;
    async fn load_job(&self, id: &str) -> Option<BacktestJob>;
}

type BacktestStore = Arc<dyn BacktestJobStore>;

#[derive(Clone)]
struct SledBacktestJobStore {
    inner: Arc<tokio::sync::Mutex<HashMap<String, BacktestJob>>>,
    db: sled::Db,
}

impl SledBacktestJobStore {
    /// Durable sled-backed store; the type implements `BacktestJobStore` so a SQL
    /// backend can replace it by providing another implementation.
    fn open(path: &FsPath) -> anyhow::Result<Self> {
        let db = sled::open(path)?;
        let mut map = HashMap::new();
        if let Ok(tree) = db.open_tree("backtests") {
            for item in tree.iter().flatten() {
                if let Ok(job) = serde_json::from_slice::<BacktestJob>(&item.1) {
                    map.insert(job.id.clone(), job);
                }
            }
        }
        Ok(Self {
            inner: Arc::new(tokio::sync::Mutex::new(map)),
            db,
        })
    }

    fn persist_job(&self, job: &BacktestJob) -> anyhow::Result<()> {
        let tree = self.db.open_tree("backtests")?;
        tree.insert(job.id.as_bytes(), serde_json::to_vec(job)?)?;
        tree.flush()?;
        Ok(())
    }
}

#[async_trait]
impl BacktestJobStore for SledBacktestJobStore {
    async fn enqueue_job(&self, spec: BacktestSpec) -> anyhow::Result<BacktestJob> {
        let job = BacktestJob {
            id: Uuid::new_v4().to_string(),
            status: BacktestStatus::Queued,
            spec,
            summary: None,
            result_path: None,
            error: None,
        };
        {
            let mut guard = self.inner.lock().await;
            guard.insert(job.id.clone(), job.clone());
        }
        self.persist_job(&job)?;
        Ok(job)
    }

    async fn update_status(
        &self,
        id: &str,
        status: BacktestStatus,
        err: Option<String>,
    ) -> anyhow::Result<()> {
        let mut guard = self.inner.lock().await;
        let job = guard
            .get_mut(id)
            .ok_or_else(|| anyhow::anyhow!("backtest {id} not found for status update"))?;
        job.status = status;
        job.error = err;
        self.persist_job(job)
    }

    async fn store_result(
        &self,
        id: &str,
        summary: backtest::analytics::BacktestMetrics,
        path: PathBuf,
    ) -> anyhow::Result<()> {
        let mut guard = self.inner.lock().await;
        let job = guard
            .get_mut(id)
            .ok_or_else(|| anyhow::anyhow!("backtest {id} not found for result update"))?;
        job.summary = Some(summary);
        job.result_path = Some(path);
        self.persist_job(job)
    }

    async fn load_job(&self, id: &str) -> Option<BacktestJob> {
        self.inner.lock().await.get(id).cloned()
    }
}

static ORDER_OUTCOMES: Lazy<IntCounterVec> = Lazy::new(|| {
    register_int_counter_vec!(
        "numitrade_orders_total",
        "Order outcomes by result and reason",
        &["result", "reason"]
    )
    .expect("metric registration")
});

static ORDERS_SUBMITTED: Lazy<IntCounter> = Lazy::new(|| {
    register_int_counter!(
        "orders_submitted_total",
        "Orders accepted for processing at the gateway"
    )
    .expect("metric registration")
});

static ORDERS_REJECTED: Lazy<IntCounterVec> = Lazy::new(|| {
    register_int_counter_vec!(
        "orders_rejected_total",
        "Orders rejected by gateway risk or matcher",
        &["reason"]
    )
    .expect("metric registration")
});

static ORDER_LATENCY: Lazy<HistogramVec> = Lazy::new(|| {
    register_histogram_vec!(
        "order_latency_seconds",
        "Latency from ingest to ack",
        &["path"],
        prometheus::exponential_buckets(0.001, 1.6, 8).expect("buckets")
    )
    .expect("metric registration")
});

static EXEC_EVENTS: Lazy<IntCounter> = Lazy::new(|| {
    register_int_counter!(
        "numitrade_exec_events_total",
        "Execution events observed at gateway"
    )
    .expect("metric registration")
});

static SNAPSHOT_SEQ: Lazy<IntGauge> = Lazy::new(|| {
    register_int_gauge!(
        "numitrade_book_latest_seq",
        "Latest sequence number sent to subscribers"
    )
    .expect("metric registration")
});

static MARKETDATA_STALENESS: Lazy<HistogramVec> = Lazy::new(|| {
    register_histogram_vec!(
        "marketdata_staleness_seconds",
        "Staleness of inbound market data",
        &["source"],
        prometheus::exponential_buckets(0.001, 1.8, 8).expect("buckets")
    )
    .expect("metric registration")
});

static FUNDING_RUNS: Lazy<IntCounterVec> = Lazy::new(|| {
    register_int_counter_vec!(
        "funding_settlements_total",
        "Funding settlement executions by instrument and result",
        &["instrument", "result"]
    )
    .expect("metric registration")
});

static FUNDING_PAYMENTS: Lazy<IntCounterVec> = Lazy::new(|| {
    register_int_counter_vec!(
        "funding_payments_total",
        "Funding payment applications by instrument and direction",
        &["instrument", "direction"]
    )
    .expect("metric registration")
});

static LIQUIDATIONS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    register_int_counter_vec!(
        "liquidations_triggered_total",
        "Liquidation attempts by instrument and outcome",
        &["instrument", "outcome"]
    )
    .expect("metric registration")
});

static MD_SOURCE_LABEL: Lazy<String> =
    Lazy::new(|| std::env::var("MD_SOURCE").unwrap_or_else(|_| "sim".into()));

static NEXT_SESSION: AtomicU64 = AtomicU64::new(1);

/// Per-instrument position state tracked for each account.
#[derive(Clone, Default)]
struct Position {
    qty: i64,
    avg_px: f64,
    realized: f64,
    last_mark: Option<f64>,
}

/// Full account state with cash and per-instrument positions.
#[derive(Clone, Default)]
struct Account {
    cash: f64,
    positions: HashMap<String, Position>,
}

/// Thread-safe account store with configurable margin per instrument.
#[derive(Clone)]
struct AccountStore {
    accounts: Arc<Mutex<HashMap<u64, Account>>>,
    margin: Arc<Mutex<HashMap<String, (u32, u32)>>>, // symbol -> (im_bps, mm_bps)
    default_im_bps: u32,
    default_mm_bps: u32,
}

#[derive(Clone)]
struct InstrumentInfo {
    symbol: String,
    risk: RiskConfig,
}

#[derive(Clone)]
struct RateLimiter {
    buckets: Arc<Mutex<HashMap<String, RateWindow>>>,
    max_per_window: u32,
    window: Duration,
}

#[derive(Clone, Copy)]
struct RateWindow {
    start: Instant,
    count: u32,
}

impl RateLimiter {
    fn new(max_per_window: u32, window: Duration) -> Self {
        Self {
            buckets: Arc::new(Mutex::new(HashMap::new())),
            max_per_window,
            window,
        }
    }

    async fn allow(&self, key: &str) -> bool {
        let mut guard = self.buckets.lock().await;
        let now = Instant::now();
        let entry = guard.entry(key.to_string()).or_insert(RateWindow {
            start: now,
            count: 0,
        });
        if now.duration_since(entry.start) > self.window {
            *entry = RateWindow {
                start: now,
                count: 0,
            };
        }
        if entry.count >= self.max_per_window {
            return false;
        }
        entry.count += 1;
        true
    }
}

impl AccountStore {
    fn new(default_im_bps: u32, default_mm_bps: u32, symbols: &[String]) -> Self {
        let mut margin = HashMap::new();
        for sym in symbols {
            margin.insert(sym.clone(), (default_im_bps, default_mm_bps));
        }
        Self {
            accounts: Arc::new(Mutex::new(HashMap::new())),
            margin: Arc::new(Mutex::new(margin)),
            default_im_bps,
            default_mm_bps,
        }
    }

    async fn margin_params(&self, symbol: &str) -> (u32, u32) {
        self.margin
            .lock()
            .await
            .get(symbol)
            .copied()
            .unwrap_or((self.default_im_bps, self.default_mm_bps))
    }

    async fn aggregate_snapshot(&self, marks: &HashMap<String, f64>) -> AggregateSnapshot {
        let accounts: Vec<Account> = {
            let guard = self.accounts.lock().await;
            guard.values().cloned().collect()
        };
        let mut notional = 0.0;
        let mut locked = 0.0;
        let mut maintenance = 0.0;
        let mut equity = 0.0;
        for account in accounts.iter() {
            let (acct_equity, _, _) = Self::equity_components(account, marks);
            equity += acct_equity;
            for (sym, pos) in &account.positions {
                if pos.qty == 0 {
                    continue;
                }
                let mark = marks.get(sym).copied().unwrap_or(pos.avg_px);
                let notion = (pos.qty.abs() as f64) * mark;
                notional += notion;
                let (im_bps, mm_bps) = self.margin_params(sym).await;
                locked += notion * (im_bps as f64) / 10_000.0;
                maintenance += notion * (mm_bps as f64) / 10_000.0;
            }
        }
        let free = (equity - locked).max(0.0);
        AggregateSnapshot {
            equity,
            total_notional: notional,
            locked_margin: locked,
            free_margin: free,
            maintenance_margin: maintenance,
        }
    }

    async fn apply_funding(&self, symbol: &str, mark_px: f64, rate_bps: f64) -> (usize, f64) {
        let mut guard = self.accounts.lock().await;
        let mut applied = 0usize;
        let mut net_payment = 0.0;
        for (_trader, acct) in guard.iter_mut() {
            if let Some(pos) = acct.positions.get_mut(symbol) {
                if pos.qty == 0 {
                    continue;
                }
                let payment = (pos.qty as f64) * mark_px * (rate_bps / 10_000.0);
                // Longs pay when rate positive.
                acct.cash -= payment;
                net_payment += payment;
                applied += 1;
            }
        }
        (applied, net_payment)
    }

    fn equity_components(account: &Account, marks: &HashMap<String, f64>) -> (f64, f64, f64) {
        let mut realized_total = 0.0;
        let mut unrealized_total = 0.0;
        for (sym, pos) in &account.positions {
            realized_total += pos.realized;
            if pos.qty != 0 {
                if let Some(mark) = marks.get(sym) {
                    unrealized_total += (mark - pos.avg_px) * (pos.qty as f64);
                } else if let Some(mark) = pos.last_mark {
                    unrealized_total += (mark - pos.avg_px) * (pos.qty as f64);
                }
            }
        }
        let equity = account.cash + realized_total + unrealized_total;
        (equity, realized_total, unrealized_total)
    }

    async fn apply_exec(&self, symbol: &str, exec: &ExecEvent) {
        let mut guard = self.accounts.lock().await;
        let entry = guard.entry(exec.trader).or_insert_with(Account::default);
        let pos = entry
            .positions
            .entry(symbol.to_string())
            .or_insert_with(Position::default);

        let trade_px = exec.price as f64;
        let signed_qty = match exec.side {
            Side::Bid => exec.qty,
            Side::Ask => -exec.qty,
        };

        // Update cash for notional paid/received.
        entry.cash -= trade_px * (signed_qty as f64);

        let prior_qty = pos.qty;
        // Realized/avg price update.
        if pos.qty == 0 || pos.qty.signum() == signed_qty.signum() {
            // Increase exposure on same side -> update VWAP.
            let total_qty = (pos.qty.abs() + signed_qty.abs()) as f64;
            pos.avg_px = if total_qty > 0.0 {
                ((pos.avg_px * (pos.qty.abs() as f64)) + (trade_px * (signed_qty.abs() as f64)))
                    / total_qty
            } else {
                trade_px
            };
        } else {
            // Closing existing position partially/fully -> realized PnL (do not double-count in cash).
            let closing_qty = signed_qty.abs().min(pos.qty.abs()) as f64;
            let pnl = (trade_px - pos.avg_px) * closing_qty * (pos.qty.signum() as f64);
            pos.realized += pnl;
        }
        pos.qty = pos.qty.saturating_add(signed_qty);
        if pos.qty == 0 {
            pos.avg_px = 0.0;
        } else if prior_qty.signum() != 0 && prior_qty.signum() != pos.qty.signum() {
            // Flipped sides; reset avg to current trade price.
            pos.avg_px = trade_px;
        }
        pos.last_mark = Some(trade_px);
    }

    async fn position_qty(&self, trader: u64, symbol: &str) -> i64 {
        let guard = self.accounts.lock().await;
        guard
            .get(&trader)
            .and_then(|a| a.positions.get(symbol))
            .map(|p| p.qty)
            .unwrap_or(0)
    }

    async fn enforce_reduce_only(
        &self,
        symbol: &str,
        side: shared::Side,
        qty: i64,
        trader: u64,
    ) -> Result<(), RejectReason> {
        let pos = self.position_qty(trader, symbol).await;
        if pos == 0 {
            return Err(RejectReason::ReduceOnly);
        }
        match side {
            shared::Side::Bid => {
                if pos <= 0 {
                    return Err(RejectReason::ReduceOnly);
                }
                if qty > pos {
                    return Err(RejectReason::ReduceOnly);
                }
            }
            shared::Side::Ask => {
                if pos >= 0 {
                    return Err(RejectReason::ReduceOnly);
                }
                if qty > pos.abs() {
                    return Err(RejectReason::ReduceOnly);
                }
            }
        }
        Ok(())
    }

    async fn check_initial_margin(
        &self,
        symbol: &str,
        side: shared::Side,
        qty: i64,
        px: f64,
        mark_px: f64,
        trader: u64,
    ) -> Result<(), RejectReason> {
        let guard = self.accounts.lock().await;
        let account = guard.get(&trader).cloned().unwrap_or_default();
        drop(guard);

        let mut marks = HashMap::new();
        marks.insert(symbol.to_string(), mark_px);
        let (im_bps, _mm_bps) = self.margin_params(symbol).await;

        // Projected position after this order.
        let current_pos = account.positions.get(symbol).cloned().unwrap_or_default();
        let projected_qty = match side {
            shared::Side::Bid => current_pos.qty.saturating_add(qty),
            shared::Side::Ask => current_pos.qty.saturating_sub(qty),
        };
        let notional_after = (projected_qty.abs() as f64) * mark_px.abs();
        let im_required = notional_after * (im_bps as f64) / 10_000.0;
        let (equity, _, _) = Self::equity_components(&account, &marks);
        if equity < im_required {
            return Err(RejectReason::Risk);
        }
        if px <= 0.0 && mark_px <= 0.0 {
            return Err(RejectReason::Risk);
        }
        Ok(())
    }

    async fn snapshot(&self, trader: u64, symbol: &str, mark_px: f64) -> AccountSnapshot {
        let guard = self.accounts.lock().await;
        let account = guard.get(&trader).cloned().unwrap_or_default();
        drop(guard);

        let mut marks = HashMap::new();
        marks.insert(symbol.to_string(), mark_px);
        let (im_bps, mm_bps) = self.margin_params(symbol).await;
        let pos = account.positions.get(symbol).cloned().unwrap_or_default();
        let unrealized = (mark_px - pos.avg_px) * (pos.qty as f64);
        let (equity, _realized_total, _) = Self::equity_components(&account, &marks);
        let notional = (pos.qty.abs() as f64) * mark_px;
        let im = notional * (im_bps as f64) / 10_000.0;
        let mm = notional * (mm_bps as f64) / 10_000.0;
        let locked_margin = im;
        let free_margin = (equity - locked_margin).max(0.0);
        AccountSnapshot {
            qty: pos.qty,
            avg_px: pos.avg_px,
            realized: pos.realized,
            cash: account.cash,
            unrealized,
            equity,
            im,
            mm,
            notional,
            locked_margin,
            free_margin,
            maintenance_margin: mm,
        }
    }
}

#[derive(Default, Clone)]
struct MarkOracle {
    marks: Arc<DashMap<String, AtomicI64>>,
}

impl MarkOracle {
    fn observe(&self, evt: &MarketEvent) {
        let (symbol, px) = match evt {
            MarketEvent::Quote(q) => {
                let mid = (q.bid_px + q.ask_px) / 2;
                (q.symbol.clone(), mid)
            }
            MarketEvent::Trade(t) => (t.symbol.clone(), t.price),
            MarketEvent::Index(ix) | MarketEvent::Mark(ix) => (ix.symbol.clone(), ix.mark_px),
        };
        let entry = self
            .marks
            .entry(symbol)
            .or_insert_with(|| AtomicI64::new(0));
        entry.store(px, Ordering::Relaxed);
    }

    fn mark_price_for(&self, symbol: &str) -> Option<i64> {
        self.marks.get(symbol).and_then(|px| {
            let v = px.load(Ordering::Relaxed);
            if v > 0 {
                Some(v)
            } else {
                None
            }
        })
    }
}

impl PriceOracle for MarkOracle {
    fn mark_price(&self) -> Option<i64> {
        // best-effort: return the first available mark
        self.marks.iter().find_map(|entry| {
            let v = entry.load(Ordering::Relaxed);
            if v > 0 {
                Some(v)
            } else {
                None
            }
        })
    }
}

fn mark_map_for(symbol: &str, oracle: &MarkOracle) -> HashMap<String, f64> {
    let mut marks = HashMap::new();
    if let Some(px) = oracle.mark_price_for(symbol) {
        marks.insert(symbol.to_string(), px as f64);
    }
    marks
}

#[derive(Clone)]
struct SharedVolProvider {
    inner: Arc<RealizedVolProvider>,
}

impl SharedVolProvider {
    fn new(cfg: RealizedVolConfig) -> Self {
        Self {
            inner: Arc::new(RealizedVolProvider::new(cfg)),
        }
    }

    fn observe_mark(&self, underlying: InstrumentId, mark: &MarkPrice) {
        self.inner.on_underlying_mark(underlying, mark);
    }
}

impl SynthVolProvider for SharedVolProvider {
    fn implied_vol(&self, underlying: InstrumentId, strike: f64, tenor_years: f64) -> f64 {
        self.inner.implied_vol(underlying, strike, tenor_years)
    }
}

#[derive(Clone)]
struct EnvRateProvider {
    risk_free: f64,
    carry: f64,
}

impl EnvRateProvider {
    fn from_env() -> Self {
        let risk_free_bps = env::var("RISK_FREE_BPS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0f64);
        let carry_bps = env::var("CARRY_BPS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0f64);
        Self {
            risk_free: risk_free_bps / 10_000.0,
            carry: carry_bps / 10_000.0,
        }
    }
}

impl SynthRateProvider for EnvRateProvider {
    fn risk_free_rate(&self, _ccy: &str) -> f64 {
        self.risk_free
    }

    fn carry_rate(&self, _underlying: InstrumentId) -> f64 {
        self.carry
    }
}

fn market_event_to_mark(
    evt: &MarketEvent,
    symbol: &str,
    instrument: InstrumentId,
) -> Option<MarkPrice> {
    let (ts_ns, mid, bid, ask) = match evt {
        MarketEvent::Quote(q) if q.symbol == symbol => {
            let mid = 0.5 * (q.bid_px as f64 + q.ask_px as f64);
            (q.ts_ns, mid, q.bid_px as f64, q.ask_px as f64)
        }
        MarketEvent::Trade(t) if t.symbol == symbol => {
            let px = t.price as f64;
            (t.ts_ns, px, px, px)
        }
        MarketEvent::Index(ix) | MarketEvent::Mark(ix) if ix.symbol == symbol => {
            let px = ix.mark_px as f64;
            (ix.ts_ns, px, px, px)
        }
        _ => return None,
    };

    let ts = UNIX_EPOCH.checked_add(Duration::from_nanos(ts_ns))?;
    Some(MarkPrice {
        ts,
        fast_mid: mid,
        risk_mid: mid,
        bid,
        ask,
        instrument,
    })
}

#[derive(Clone)]
struct FundingEngine {
    accounts: AccountStore,
    oracle: MarkOracle,
    symbol: String,
    interval: Duration,
    rate_bps: i64,
    clamp_bps: i64,
}

impl FundingEngine {
    fn spawn(self) {
        tokio::spawn(async move {
            let mut ticker = time::interval(self.interval);
            loop {
                ticker.tick().await;
                if let Err(err) = self.settle_once().await {
                    warn!("funding settle failed: {err}");
                }
            }
        });
    }

    async fn settle_once(&self) -> Result<()> {
        let Some(mark_px) = self.oracle.mark_price_for(&self.symbol) else {
            FUNDING_RUNS
                .with_label_values(&[&self.symbol, "no_mark"])
                .inc();
            return Ok(());
        };
        let rate = self.rate_bps.clamp(-self.clamp_bps, self.clamp_bps);
        let (applied, net_payment) = self
            .accounts
            .apply_funding(&self.symbol, mark_px as f64, rate as f64)
            .await;
        FUNDING_RUNS.with_label_values(&[&self.symbol, "ok"]).inc();
        let direction = if net_payment >= 0.0 {
            "longs_pay"
        } else {
            "shorts_pay"
        };
        FUNDING_PAYMENTS
            .with_label_values(&[&self.symbol, direction])
            .inc_by(applied as u64);
        info!(
            symbol = %self.symbol,
            rate_bps = rate,
            applied,
            net_payment,
            "funding settlement"
        );
        Ok(())
    }
}

#[derive(Clone)]
struct LiquidationEngine {
    accounts: AccountStore,
    oracle: MarkOracle,
    order_service: OrderService,
    symbol: String,
    mm_bps: u32,
    interval: Duration,
}

impl LiquidationEngine {
    fn spawn(self) {
        tokio::spawn(async move {
            let mut ticker = time::interval(self.interval);
            loop {
                ticker.tick().await;
                if let Err(err) = self.check_once().await {
                    warn!("liquidation loop error: {err}");
                }
            }
        });
    }

    async fn check_once(&self) -> Result<()> {
        let Some(mark_px) = self.oracle.mark_price_for(&self.symbol) else {
            return Ok(());
        };
        let mut marks = HashMap::new();
        marks.insert(self.symbol.clone(), mark_px as f64);

        let mut work: Vec<(u64, i64, f64)> = Vec::new();
        {
            let guard = self.accounts.accounts.lock().await;
            for (trader, acct) in guard.iter() {
                let (equity, _, _) = AccountStore::equity_components(acct, &marks);
                for (sym, pos) in &acct.positions {
                    if sym != &self.symbol || pos.qty == 0 {
                        continue;
                    }
                    let notion = (pos.qty.abs() as f64) * (mark_px as f64);
                    let maintenance = notion * (self.mm_bps as f64) / 10_000.0;
                    if equity < maintenance {
                        work.push((*trader, pos.qty, mark_px as f64));
                    }
                }
            }
        }

        for (trader, qty, px) in work {
            let side = if qty > 0 {
                shared::Side::Ask
            } else {
                shared::Side::Bid
            };
            let intent = OrderIntent {
                side,
                qty: qty.abs(),
                price: Some(px as i64),
                tif: Some(Tif::Ioc),
                order_type: Some(OrderType::Market),
                client_id: trader,
                reference_price: Some(px as i64),
                tp: None,
                sl: None,
                trader: Some(trader),
                reduce_only: true,
            };
            match self.order_service.submit(intent).await {
                Ok(res) if res.ack.accepted => {
                    LIQUIDATIONS_TOTAL
                        .with_label_values(&[&self.symbol, "submitted"])
                        .inc();
                }
                Ok(res) => {
                    LIQUIDATIONS_TOTAL
                        .with_label_values(&[&self.symbol, "rejected"])
                        .inc();
                    warn!(trader, reason=?res.ack.reason, "liquidation submit rejected");
                }
                Err(err) => {
                    LIQUIDATIONS_TOTAL
                        .with_label_values(&[&self.symbol, "error"])
                        .inc();
                    warn!(trader, "liquidation submit error: {err}");
                }
            }
        }
        Ok(())
    }
}

fn load_instrument(symbol: &str) -> InstrumentInfo {
    let default = RiskConfig::default();
    let max_qty = env::var("MAX_QTY")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v: &i64| *v > 0)
        .unwrap_or(default.max_qty);
    let max_notional = env::var("MAX_NOTIONAL")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v: &i128| *v > 0)
        .unwrap_or(default.max_notional);
    let price_band_bps = env::var("PRICE_BAND_BPS").ok().and_then(|v| v.parse().ok());
    let tick_size = env::var("TICK_SIZE")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v: &i64| *v > 0)
        .unwrap_or(default.tick_size);
    let qty_step = env::var("QTY_STEP")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v: &i64| *v > 0)
        .unwrap_or(default.qty_step);
    InstrumentInfo {
        symbol: symbol.to_string(),
        risk: RiskConfig {
            max_qty,
            max_notional,
            price_band_bps,
            tick_size,
            qty_step,
        },
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    fmt()
        .with_env_filter(EnvFilter::from_default_env().add_directive("info".parse()?))
        .init();

    let symbol = env::var("SYMBOL").unwrap_or_else(|_| "ZEC-USDC-PERP".to_string());
    let top_n = env::var("TOP_N")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v: &usize| *v > 0)
        .unwrap_or(10);
    let max_batch = env::var("FANOUT_BATCH")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v: &usize| *v > 0)
        .unwrap_or(64);
    let flush_us = env::var("FANOUT_FLUSH_US")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v: &u64| *v > 0)
        .unwrap_or(200);
    let api_key = env::var("API_KEY").ok();
    let event_log = AppendLog::new(
        env::var("EVENT_LOG_PATH").unwrap_or_else(|_| format!("data/{symbol}-events.log")),
    );
    let instrument = load_instrument(&symbol);
    let instrument_id = env::var("INSTRUMENT_ID")
        .ok()
        .and_then(|v| v.parse().ok())
        .map(InstrumentId)
        .unwrap_or(InstrumentId(1));
    let vol_provider = SharedVolProvider::new(RealizedVolConfig::default());
    let rate_provider = EnvRateProvider::from_env();
    let perp_index = Arc::new(PerpetualAmericanIndexEngine {
        pricer: PerpetualAmericanPricer,
        vol_provider: vol_provider.clone(),
        rate_provider: rate_provider.clone(),
        ccy: env::var("CCY").unwrap_or_else(|_| "USD".to_string()),
    });
    let order_limiter = RateLimiter::new(
        env::var("ORDER_RATE_LIMIT_PER_SEC")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(200),
        Duration::from_secs(1),
    );

    let mark_oracle = Arc::new(MarkOracle::default());
    let (matcher, delta_rx, exec_rx) = spawn_with_config_and_oracle(
        symbol.clone(),
        matcher::Config::from_env(&symbol),
        Some(mark_oracle.clone()),
    );
    let (full_tx, _) = broadcast::channel::<Vec<u8>>(1024);
    let (top_tx, _) = broadcast::channel::<Vec<u8>>(1024);
    let (trade_tx, _) = broadcast::channel::<ExecEvent>(1024);
    let im_bps = env::var("IM_BPS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1_000);
    let mm_bps = env::var("MM_BPS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(500);
    let accounts = AccountStore::new(im_bps, mm_bps, std::slice::from_ref(&symbol));
    let md_mode = env::var("MD_SOURCE")
        .unwrap_or_else(|_| "sim".into())
        .to_ascii_lowercase();
    let (md_handle, _md_task) = if md_mode == "binance" {
        spawn_marketdata(MarketdataConfig::single(
            env::var("MD_SYMBOL").unwrap_or_else(|_| symbol.clone()),
            MarketdataMode::Binance,
        ))
        .await?
    } else if md_mode == "sim" {
        let sim_start_px = env::var("SIM_START_PX")
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|v: &i64| *v > 0)
            .unwrap_or(100);
        let sim_symbol = env::var("MD_SYMBOL").unwrap_or_else(|_| symbol.clone());
        spawn_marketdata(MarketdataConfig::single(
            sim_symbol,
            MarketdataMode::Simulated {
                start_price: sim_start_px,
            },
        ))
        .await?
    } else {
        let cfg = MassiveConfig::from_env()?;
        spawn_marketdata(MarketdataConfig::single(
            env::var("MD_SYMBOL").unwrap_or_else(|_| symbol.clone()),
            MarketdataMode::Massive(cfg),
        ))
        .await?
    };
    let (md_tx, _) = broadcast::channel::<MarketEvent>(1024);
    {
        let mut rx = md_handle.subscribe_events();
        let tx = md_tx.clone();
        let log = event_log.clone();
        let mark = mark_oracle.clone();
        let vol = vol_provider.clone();
        let symbol_for_vol = symbol.clone();
        let inst_id_for_vol = instrument_id;
        tokio::spawn(async move {
            while let Ok(evt) = rx.recv().await {
                let _ = tx.send(evt.clone());
                let _ = log.append_market(&evt).await;
                mark.observe(&evt);
                if let Some(mark_px) = market_event_to_mark(&evt, &symbol_for_vol, inst_id_for_vol)
                {
                    vol.observe_mark(inst_id_for_vol, &mark_px);
                }
                record_md_staleness(&evt);
            }
        });
    }
    let order_service = OrderService::new(matcher.clone(), instrument.risk.clone());
    tokio::spawn(run_fanout(
        delta_rx,
        full_tx.clone(),
        top_tx.clone(),
        matcher.clone(),
        top_n,
        max_batch,
        Duration::from_micros(flush_us),
    ));
    tokio::spawn(run_trade_fanout(exec_rx, trade_tx.clone()));
    {
        let mut rx = trade_tx.subscribe();
        let acct = accounts.clone();
        let symbol_for_exec = instrument.symbol.clone();
        tokio::spawn(async move {
            while let Ok(exec) = rx.recv().await {
                acct.apply_exec(&symbol_for_exec, &exec).await;
            }
        });
    }

    // Periodic funding and liquidation loops.
    let funding_interval = env::var("FUNDING_INTERVAL_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v: &u64| *v > 0)
        .unwrap_or(3600);
    let funding_rate_bps = env::var("FUNDING_RATE_BPS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(5);
    let funding_clamp_bps = env::var("FUNDING_CLAMP_BPS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(100);
    FundingEngine {
        accounts: accounts.clone(),
        oracle: (*mark_oracle).clone(),
        symbol: symbol.clone(),
        interval: Duration::from_secs(funding_interval),
        rate_bps: funding_rate_bps,
        clamp_bps: funding_clamp_bps,
    }
    .spawn();

    let liq_interval = env::var("LIQ_INTERVAL_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(5);
    LiquidationEngine {
        accounts: accounts.clone(),
        oracle: (*mark_oracle).clone(),
        order_service: order_service.clone(),
        symbol: symbol.clone(),
        mm_bps,
        interval: Duration::from_secs(liq_interval),
    }
    .spawn();

    let backtest_db_path =
        env::var("BACKTEST_DB_PATH").unwrap_or_else(|_| "data/backtests.db".into());
    let backtest_jobs =
        Arc::new(SledBacktestJobStore::open(FsPath::new(&backtest_db_path))?) as BacktestStore;
    let backtest_cache =
        PathBuf::from(env::var("BACKTEST_CACHE_DIR").unwrap_or_else(|_| "data/backtests".into()));
    let _ = std::fs::create_dir_all(&backtest_cache);
    let massive_cfg = MassiveConfig::from_env().ok();

    let app = build_router(AppState {
        full_tx,
        top_tx,
        trade_tx,
        matcher,
        top_n,
        api_key,
        order_service,
        event_log,
        md_tx,
        mark_oracle,
        accounts,
        instrument,
        instrument_id,
        vol_provider,
        perp_index,
        order_limiter,
        backtest_jobs,
        backtest_cache,
        massive_cfg,
    });

    let listener = TcpListener::bind("0.0.0.0:9000").await?;
    info!(%symbol, "gateway listening on 0.0.0.0:9000/ws-feed");
    axum::serve(listener, app).await?;
    Ok(())
}

/// Build the HTTP and WebSocket surface for clients and internal monitors.
/// - Public feeds: `/ws-feed`, `/ws-feed-top`, `/ws-trade`
/// - Order entry: `/ws-oe`, `/api/orders`, `/api/orders/:id/cancel`, `/api/orders/:id/replace`
/// - Book snapshot: `/snapshot`, `/api/book`
/// - Ops: `/healthz`, `/metrics`
///   All `/api/*` routes require `x-api-key` or `Authorization: Bearer <key>` when configured.
fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/ws-feed", get(ws_full_handler))
        .route("/ws-feed-top", get(ws_top_handler))
        .route("/ws-oe", get(ws_oe_handler))
        .route("/ws-trade", get(ws_trade_handler))
        .route("/ws-md", get(ws_md_handler))
        .route("/snapshot", get(snapshot_handler))
        .route("/healthz", get(health_handler))
        .route("/metrics", get(metrics_handler))
        .route("/api/book", get(book_handler))
        .route("/api/perp-index", get(perp_index_handler))
        .route("/api/instruments", get(instruments_handler))
        .route("/api/account/:trader", get(account_handler))
        .route("/api/balances/:trader", get(balances_handler))
        .route("/api/positions/:trader", get(positions_handler))
        .route("/api/margin/:trader", get(margin_handler))
        .route("/api/orders", post(rest_submit_handler))
        .route("/api/orders/:id/cancel", post(rest_cancel_handler))
        .route("/api/orders/:id/replace", post(rest_replace_handler))
        .route("/api/orders/cancel-all", post(rest_cancel_all_handler))
        .route("/v1/backtests", post(create_backtest))
        .route("/v1/backtests/:id", get(get_backtest))
        .route("/v1/backtests/:id/results", get(get_backtest_result))
        .with_state(state)
}

async fn ws_full_handler(ws: WebSocketUpgrade, State(state): State<AppState>) -> impl IntoResponse {
    ws.on_upgrade(|socket| handle_feed_socket(socket, state, FeedKind::Full))
}

async fn ws_top_handler(ws: WebSocketUpgrade, State(state): State<AppState>) -> impl IntoResponse {
    ws.on_upgrade(|socket| handle_feed_socket(socket, state, FeedKind::Top))
}

async fn ws_oe_handler(ws: WebSocketUpgrade, State(state): State<AppState>) -> impl IntoResponse {
    ws.on_upgrade(|socket| handle_oe_socket(socket, state))
}

async fn ws_trade_handler(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
) -> impl IntoResponse {
    ws.on_upgrade(|socket| handle_trade_socket(socket, state))
}

async fn ws_md_handler(ws: WebSocketUpgrade, State(state): State<AppState>) -> impl IntoResponse {
    ws.on_upgrade(|socket| handle_md_socket(socket, state))
}

async fn snapshot_handler(State(state): State<AppState>) -> impl IntoResponse {
    match state.matcher.snapshot().await {
        Ok(snapshot) => (StatusCode::OK, encode_snapshot(&snapshot)),
        Err(err) => {
            error!("snapshot handler error: {err}");
            (StatusCode::SERVICE_UNAVAILABLE, Vec::new())
        }
    }
}

#[derive(Deserialize, Default)]
struct BookQuery {
    depth: Option<usize>,
}

#[derive(Deserialize, Default)]
struct PerpIndexQuery {
    strike: Option<f64>,
    side: Option<String>,
}

#[derive(Serialize)]
struct PerpIndexResponse {
    price: f64,
    delta: f64,
    theta: f64,
    implied_vol: f64,
    mark: f64,
    strike: f64,
    side: String,
}

#[derive(Deserialize)]
struct OrderRequest {
    side: String,
    qty: i64,
    price: Option<i64>,
    tif: Option<String>,
    order_type: Option<String>,
    client_id: Option<u64>,
    tp: Option<i64>,
    sl: Option<i64>,
    reduce_only: Option<bool>,
}

#[derive(Serialize, Deserialize)]
struct SubmitApiResponse {
    ack: OrderAck,
    execs: Vec<ExecEvent>,
}

#[derive(Serialize, Deserialize)]
struct CancelAllApiResponse {
    cancelled: u64,
    reason: Option<RejectReason>,
}

#[derive(Serialize)]
struct InstrumentResponse {
    symbol: String,
    tick_size: i64,
    qty_step: i64,
    price_band_bps: Option<u32>,
    max_qty: i64,
    max_notional: i128,
}

#[derive(Serialize)]
struct AccountSnapshot {
    qty: i64,
    avg_px: f64,
    realized: f64,
    cash: f64,
    unrealized: f64,
    equity: f64,
    im: f64,
    mm: f64,
    notional: f64,
    locked_margin: f64,
    free_margin: f64,
    maintenance_margin: f64,
}

#[derive(Serialize)]
struct AggregateSnapshot {
    equity: f64,
    total_notional: f64,
    locked_margin: f64,
    free_margin: f64,
    maintenance_margin: f64,
}

#[derive(Serialize)]
struct AccountOverview {
    account: AccountSnapshot,
    aggregate: AggregateSnapshot,
}

#[derive(Serialize)]
struct BalanceResponse {
    cash: f64,
    realized: f64,
    unrealized: f64,
    equity: f64,
    notional: f64,
    locked_margin: f64,
    free_margin: f64,
    maintenance_margin: f64,
}

#[derive(Serialize)]
struct PositionResponse {
    qty: i64,
    avg_px: f64,
}

#[derive(Serialize)]
struct MarginResponse {
    im: f64,
    mm: f64,
    equity: f64,
    locked_margin: f64,
    free_margin: f64,
}

async fn health_handler() -> impl IntoResponse {
    (StatusCode::OK, "ok")
}

async fn metrics_handler() -> impl IntoResponse {
    let metric_families = prometheus::gather();
    let mut buffer = Vec::new();
    let encoder = TextEncoder::new();
    if let Err(err) = encoder.encode(&metric_families, &mut buffer) {
        error!("metrics encode failed: {err}");
    }
    let mut headers = HeaderMap::new();
    headers.insert(
        axum::http::header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; version=0.0.4"),
    );
    (StatusCode::OK, headers, buffer)
}

async fn book_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<BookQuery>,
) -> impl IntoResponse {
    if !authorize(&headers, &state.api_key) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "unauthorized"})),
        )
            .into_response();
    }
    match state.matcher.snapshot().await {
        Ok(snapshot) => {
            let depth = query.depth.unwrap_or(state.top_n).max(1);
            let snap = truncate_snapshot(snapshot, depth);
            record_snapshot_seq(snap.seq);
            (StatusCode::OK, Json(snap)).into_response()
        }
        Err(err) => {
            error!("book handler error: {err}");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"error": "unavailable"})),
            )
                .into_response()
        }
    }
}

async fn perp_index_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<PerpIndexQuery>,
) -> impl IntoResponse {
    if !authorize(&headers, &state.api_key) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "unauthorized"})),
        )
            .into_response();
    }

    let Some(mark_px) = state
        .mark_oracle
        .mark_price_for(&state.instrument.symbol)
        .map(|px| px as f64)
    else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error": "no_mark"})),
        )
            .into_response();
    };

    let strike = query.strike.unwrap_or(mark_px);
    let side = match query.side.as_deref().map(|s| s.to_ascii_lowercase()) {
        Some(s) if s == "put" => OptionSide::Put,
        _ => OptionSide::Call,
    };
    let inst = PerpetualAmericanOption {
        series_id: state.instrument_id.0,
        underlying: state.instrument_id,
        side,
        strike,
    };
    let vol = state
        .vol_provider
        .implied_vol(state.instrument_id, strike, 0.0);
    let idx = state.perp_index.compute_index(&inst, mark_px);
    let resp = PerpIndexResponse {
        price: idx.index_price,
        delta: idx.delta,
        theta: idx.theta,
        implied_vol: vol,
        mark: mark_px,
        strike,
        side: match side {
            OptionSide::Call => "call".to_string(),
            OptionSide::Put => "put".to_string(),
        },
    };
    (StatusCode::OK, Json(resp)).into_response()
}

async fn instruments_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !authorize(&headers, &state.api_key) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "unauthorized"})),
        )
            .into_response();
    }
    let inst = &state.instrument;
    let resp = InstrumentResponse {
        symbol: inst.symbol.clone(),
        tick_size: inst.risk.tick_size,
        qty_step: inst.risk.qty_step,
        price_band_bps: inst.risk.price_band_bps,
        max_qty: inst.risk.max_qty,
        max_notional: inst.risk.max_notional,
    };
    (StatusCode::OK, Json(vec![resp])).into_response()
}

async fn account_handler(
    Path(trader): Path<u64>,
    State(state): State<AppState>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !authorize(&headers, &state.api_key) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "unauthorized"})),
        )
            .into_response();
    }
    let Some(principal) = principal_from_headers(&headers) else {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error": "principal_missing"})),
        )
            .into_response();
    };
    if principal != trader {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error": "principal_mismatch"})),
        )
            .into_response();
    }
    let marks = mark_map_for(&state.instrument.symbol, &state.mark_oracle);
    let mark_px = marks.get(&state.instrument.symbol).copied().unwrap_or(0.0);
    let snap = state
        .accounts
        .snapshot(trader, &state.instrument.symbol, mark_px)
        .await;
    let aggregate = state.accounts.aggregate_snapshot(&marks).await;
    let resp = AccountOverview {
        account: snap,
        aggregate,
    };
    (StatusCode::OK, Json(resp)).into_response()
}

async fn balances_handler(
    Path(trader): Path<u64>,
    State(state): State<AppState>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !authorize(&headers, &state.api_key) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "unauthorized"})),
        )
            .into_response();
    }
    let Some(principal) = principal_from_headers(&headers) else {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error": "principal_missing"})),
        )
            .into_response();
    };
    if principal != trader {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error": "principal_mismatch"})),
        )
            .into_response();
    }
    let marks = mark_map_for(&state.instrument.symbol, &state.mark_oracle);
    let mark_px = marks.get(&state.instrument.symbol).copied().unwrap_or(0.0);
    let snap = state
        .accounts
        .snapshot(trader, &state.instrument.symbol, mark_px)
        .await;
    let resp = BalanceResponse {
        cash: snap.cash,
        realized: snap.realized,
        unrealized: snap.unrealized,
        equity: snap.equity,
        notional: snap.notional,
        locked_margin: snap.locked_margin,
        free_margin: snap.free_margin,
        maintenance_margin: snap.maintenance_margin,
    };
    (StatusCode::OK, Json(resp)).into_response()
}

async fn positions_handler(
    Path(trader): Path<u64>,
    State(state): State<AppState>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !authorize(&headers, &state.api_key) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "unauthorized"})),
        )
            .into_response();
    }
    let Some(principal) = principal_from_headers(&headers) else {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error": "principal_missing"})),
        )
            .into_response();
    };
    if principal != trader {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error": "principal_mismatch"})),
        )
            .into_response();
    }
    let mark_px = state
        .mark_oracle
        .mark_price_for(&state.instrument.symbol)
        .unwrap_or(0) as f64;
    let snap = state
        .accounts
        .snapshot(trader, &state.instrument.symbol, mark_px)
        .await;
    let resp = PositionResponse {
        qty: snap.qty,
        avg_px: snap.avg_px,
    };
    (StatusCode::OK, Json(resp)).into_response()
}

async fn margin_handler(
    Path(trader): Path<u64>,
    State(state): State<AppState>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !authorize(&headers, &state.api_key) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "unauthorized"})),
        )
            .into_response();
    }
    let Some(principal) = principal_from_headers(&headers) else {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error": "principal_missing"})),
        )
            .into_response();
    };
    if principal != trader {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error": "principal_mismatch"})),
        )
            .into_response();
    }
    let marks = mark_map_for(&state.instrument.symbol, &state.mark_oracle);
    let mark_px = marks.get(&state.instrument.symbol).copied().unwrap_or(0.0);
    let snap = state
        .accounts
        .snapshot(trader, &state.instrument.symbol, mark_px)
        .await;
    let resp = MarginResponse {
        im: snap.im,
        mm: snap.mm,
        equity: snap.equity,
        locked_margin: snap.locked_margin,
        free_margin: snap.free_margin,
    };
    (StatusCode::OK, Json(resp)).into_response()
}

async fn rest_submit_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<OrderRequest>,
) -> impl IntoResponse {
    let key = rate_key(&headers);
    if !state.order_limiter.allow(&key).await {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            Json(json!({"error": "rate_limited"})),
        )
            .into_response();
    }
    if !authorize(&headers, &state.api_key) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "unauthorized"})),
        )
            .into_response();
    }
    if body.tp.is_some() || body.sl.is_some() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "tp_sl_not_supported"})),
        )
            .into_response();
    }
    let client_id = body
        .client_id
        .unwrap_or_else(|| NEXT_SESSION.fetch_add(1, Ordering::Relaxed));
    let Some(principal) = principal_from_headers(&headers) else {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error": "principal_missing"})),
        )
            .into_response();
    };
    let mut intent = match build_order_intent(
        &body.side,
        body.qty,
        body.price,
        body.tif.as_deref(),
        body.order_type.as_deref(),
        client_id,
        state.mark_oracle.mark_price_for(&state.instrument.symbol),
    ) {
        Ok(o) => o,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": err.to_string() })),
            )
                .into_response()
        }
    };
    intent.reduce_only = body.reduce_only.unwrap_or(false);
    intent.trader = Some(principal);
    ORDERS_SUBMITTED.inc();

    let reject = |reason: RejectReason| {
        ORDERS_REJECTED
            .with_label_values(&[&format!("{reason:?}")])
            .inc();
        let ack = OrderAck {
            accepted: false,
            seq: 0,
            order_id: 0,
            reason: Some(reason),
        };
        record_outcome(ack.accepted, ack.reason);
        let resp = SubmitApiResponse {
            ack: ack.clone(),
            execs: Vec::new(),
        };
        (StatusCode::OK, Json(resp)).into_response()
    };

    if intent.reduce_only {
        if let Err(reason) = state
            .accounts
            .enforce_reduce_only(
                &state.instrument.symbol,
                intent.side.clone(),
                intent.qty,
                principal,
            )
            .await
        {
            return reject(reason);
        }
    }
    let mark_px = state
        .mark_oracle
        .mark_price_for(&state.instrument.symbol)
        .or(intent.price)
        .unwrap_or(0) as f64;
    let entry_px = intent.price.unwrap_or(mark_px as i64) as f64;
    if let Err(reason) = state
        .accounts
        .check_initial_margin(
            &state.instrument.symbol,
            intent.side.clone(),
            intent.qty,
            entry_px,
            mark_px,
            principal,
        )
        .await
    {
        return reject(reason);
    }

    let started = Instant::now();
    match state.order_service.submit(intent).await {
        Ok(res) => {
            let elapsed = started.elapsed();
            ORDER_LATENCY
                .with_label_values(&["rest"])
                .observe(elapsed.as_secs_f64());
            record_outcome(res.ack.accepted, res.ack.reason);
            if !res.ack.accepted {
                if let Some(reason) = res.ack.reason {
                    ORDERS_REJECTED
                        .with_label_values(&[&format!("{reason:?}")])
                        .inc();
                }
            }
            tokio::spawn(persist_submit(
                state.event_log.clone(),
                principal,
                res.clone(),
            ));
            let resp = SubmitApiResponse {
                ack: res.ack.clone(),
                execs: res.execs,
            };
            (StatusCode::OK, Json(resp)).into_response()
        }
        Err(err) => {
            error!("rest submit matcher error: {err}");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"error": "matcher_unavailable"})),
            )
                .into_response()
        }
    }
}

async fn rest_cancel_handler(
    Path(order_id): Path<u64>,
    State(state): State<AppState>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let key = rate_key(&headers);
    if !state.order_limiter.allow(&key).await {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            Json(json!({"error": "rate_limited"})),
        )
            .into_response();
    }
    if !authorize(&headers, &state.api_key) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "unauthorized"})),
        )
            .into_response();
    }
    let Some(principal) = principal_from_headers(&headers) else {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error": "principal_missing"})),
        )
            .into_response();
    };
    match state.order_service.cancel(order_id).await {
        Ok(ack) => {
            record_outcome(ack.accepted, ack.reason);
            if let Some(reason) = ack.reason {
                ORDERS_REJECTED
                    .with_label_values(&[&format!("{reason:?}")])
                    .inc();
            }
            tokio::spawn(persist_ack(state.event_log.clone(), principal, ack.clone()));
            (StatusCode::OK, Json(ack)).into_response()
        }
        Err(err) => {
            error!("rest cancel matcher error: {err}");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"error": "matcher_unavailable"})),
            )
                .into_response()
        }
    }
}

async fn rest_replace_handler(
    Path(order_id): Path<u64>,
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<OrderRequest>,
) -> impl IntoResponse {
    let key = rate_key(&headers);
    if !state.order_limiter.allow(&key).await {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            Json(json!({"error": "rate_limited"})),
        )
            .into_response();
    }
    if !authorize(&headers, &state.api_key) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "unauthorized"})),
        )
            .into_response();
    }
    let Some(principal) = principal_from_headers(&headers) else {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error": "principal_missing"})),
        )
            .into_response();
    };
    let client_id = body
        .client_id
        .unwrap_or_else(|| NEXT_SESSION.fetch_add(1, Ordering::Relaxed));
    let mut intent = match build_order_intent(
        &body.side,
        body.qty,
        body.price,
        body.tif.as_deref(),
        body.order_type.as_deref(),
        client_id,
        state.mark_oracle.mark_price_for(&state.instrument.symbol),
    ) {
        Ok(o) => o,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": err.to_string() })),
            )
                .into_response()
        }
    };
    intent.reduce_only = body.reduce_only.unwrap_or(false);
    intent.trader = Some(principal);
    ORDERS_SUBMITTED.inc();
    let started = Instant::now();
    match state.order_service.replace(order_id, intent).await {
        Ok(res) => {
            record_outcome(res.ack.accepted, res.ack.reason);
            ORDER_LATENCY
                .with_label_values(&["rest_replace"])
                .observe(started.elapsed().as_secs_f64());
            if !res.ack.accepted {
                if let Some(reason) = res.ack.reason {
                    ORDERS_REJECTED
                        .with_label_values(&[&format!("{reason:?}")])
                        .inc();
                }
            }
            tokio::spawn(persist_submit(
                state.event_log.clone(),
                principal,
                res.clone(),
            ));
            let resp = SubmitApiResponse {
                ack: res.ack.clone(),
                execs: res.execs,
            };
            (StatusCode::OK, Json(resp)).into_response()
        }
        Err(err) => {
            error!("rest replace matcher error: {err}");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"error": "matcher_unavailable"})),
            )
                .into_response()
        }
    }
}

async fn rest_cancel_all_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let key = rate_key(&headers);
    if !state.order_limiter.allow(&key).await {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            Json(json!({"error": "rate_limited"})),
        )
            .into_response();
    }
    if !authorize(&headers, &state.api_key) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "unauthorized"})),
        )
            .into_response();
    }
    let Some(principal) = principal_from_headers(&headers) else {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error": "principal_missing"})),
        )
            .into_response();
    };
    let _ = principal;
    match state.order_service.cancel_all().await {
        Ok(res) => {
            let resp = CancelAllApiResponse {
                cancelled: res.cancelled,
                reason: res.reason,
            };
            (StatusCode::OK, Json(resp)).into_response()
        }
        Err(err) => {
            error!("rest cancel-all matcher error: {err}");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"error": "matcher_unavailable"})),
            )
                .into_response()
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FeedKind {
    Full,
    Top,
}

async fn handle_feed_socket(mut socket: WebSocket, state: AppState, kind: FeedKind) {
    let mut last_seq: u64 = 0;
    // send initial snapshot
    if let Ok(snapshot) = state.matcher.snapshot().await {
        let snap = match kind {
            FeedKind::Full => snapshot.clone(),
            FeedKind::Top => truncate_snapshot(snapshot.clone(), state.top_n),
        };
        if let Err(err) = socket.send(Message::Binary(encode_snapshot(&snap))).await {
            error!("failed to send snapshot: {err}");
            return;
        }
        last_seq = snap.seq;
    }

    let mut rx = match kind {
        FeedKind::Full => state.full_tx.subscribe(),
        FeedKind::Top => state.top_tx.subscribe(),
    };
    let (mut outgoing, mut incoming) = socket.split();

    loop {
        select! {
            msg = incoming.next() => {
                match msg {
                    Some(Ok(Message::Binary(data))) => {
                        if let Err(err) = handle_client_frame(&data, &state, &mut outgoing, 0).await {
                            error!("client frame error: {err}");
                        }
                    }
                    Some(Ok(_)) => {}
                    Some(Err(err)) => {
                        error!("ws err: {err}");
                        break;
                    }
                    None => break,
                }
            }
            frame = rx.recv() => {
                match frame {
                    Ok(bytes) => {
                        if let Ok(header) = FrameHeader::decode(&bytes[..HEADER_LEN]) {
                            if matches!(header.msg_type, MsgType::Snapshot) {
                                last_seq = header.seq;
                            } else if matches!(header.msg_type, MsgType::Delta) {
                                if last_seq != 0 && header.seq != last_seq + 1 {
                                    let resync = encode_control_resync(
                                        header.seq,
                                        ControlError::GapDetected,
                                        last_seq + 1,
                                    );
                                    let _ = outgoing.send(Message::Binary(resync)).await;
                                    break;
                                }
                                last_seq = header.seq;
                            }
                        }
                        if outgoing.send(Message::Binary(bytes)).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        error!("feed subscriber lagged by {skipped}; dropping connection");
                        break;
                    }
                    Err(_) => break,
                }
            }
        }
    }
}

async fn handle_oe_socket(socket: WebSocket, state: AppState) {
    let session_id = NEXT_SESSION.fetch_add(1, Ordering::Relaxed);
    let (outgoing, mut incoming) = socket.split();
    let outgoing = Arc::new(Mutex::new(outgoing));
    let mut exec_rx = state.trade_tx.subscribe();
    let exec_out = outgoing.clone();
    let mut position = Position::default();

    tokio::spawn(async move {
        while let Ok(exec) = exec_rx.recv().await {
            if exec.client_id != session_id {
                continue;
            }
            apply_position(&mut position, &exec);
            let msg = exec_message(&exec, &position);
            let _ = exec_out.lock().await.send(Message::Text(msg)).await;
        }
    });

    while let Some(msg) = incoming.next().await {
        match msg {
            Ok(Message::Binary(data)) => {
                if let Err(err) =
                    handle_client_frame(&data, &state, &mut *outgoing.lock().await, session_id)
                        .await
                {
                    error!("client frame error: {err}");
                }
            }
            Ok(Message::Text(txt)) => {
                if let Err(err) =
                    handle_text_command(&txt, &state, &mut *outgoing.lock().await, session_id).await
                {
                    error!("client text err: {err}");
                }
            }
            Ok(_) => {}
            Err(err) => {
                error!("ws err: {err}");
                break;
            }
        }
    }
}

async fn handle_trade_socket(mut socket: WebSocket, state: AppState) {
    let mut rx = state.trade_tx.subscribe();
    while let Ok(exec) = rx.recv().await {
        let msg = trade_message(&exec);
        if socket.send(Message::Text(msg)).await.is_err() {
            break;
        }
    }
}

async fn handle_md_socket(mut socket: WebSocket, state: AppState) {
    let mut rx = state.md_tx.subscribe();
    while let Ok(evt) = rx.recv().await {
        match serde_json::to_string(&evt) {
            Ok(txt) => {
                if socket.send(Message::Text(txt)).await.is_err() {
                    break;
                }
            }
            Err(err) => {
                error!("md serialization error: {err}");
                break;
            }
        }
    }
}

async fn handle_client_frame(
    buf: &[u8],
    state: &AppState,
    outgoing: &mut futures::stream::SplitSink<WebSocket, Message>,
    session_id: u64,
) -> Result<()> {
    if buf.len() < HEADER_LEN {
        return Ok(());
    }
    let header = match FrameHeader::decode(&buf[..HEADER_LEN]) {
        Ok(h) => h,
        Err(_) => return Ok(()), // drop on invalid type/short header
    };
    let body_len = header.len as usize;
    if buf.len() < HEADER_LEN + body_len {
        return Ok(());
    }
    if !matches!(header.msg_type, MsgType::OrderCmd) || body_len != ORDER_CMD_LEN {
        let err = encode_control_error(
            header.seq,
            if body_len != ORDER_CMD_LEN {
                ControlError::InvalidLength
            } else {
                ControlError::InvalidType
            },
            header.len,
        );
        let _ = outgoing.send(Message::Binary(err)).await;
        return Ok(());
    }
    let body = &buf[HEADER_LEN..HEADER_LEN + ORDER_CMD_LEN];
    if compute_crc(body) != header.crc {
        let err_frame = encode_control_error(header.seq, ControlError::CrcFailure, 0);
        let _ = outgoing.send(Message::Binary(err_frame)).await;
        return Ok(());
    }
    let cmd = match decode_order_command(body) {
        Ok(c) => c,
        Err(_) => {
            let err = encode_control_error(header.seq, ControlError::InvalidType, 0);
            let _ = outgoing.send(Message::Binary(err)).await;
            return Ok(());
        }
    };
    if cmd.version != PROTOCOL_VERSION {
        let err = encode_control_error(header.seq, ControlError::UnsupportedVersion, cmd.version);
        let _ = outgoing.send(Message::Binary(err)).await;
        return Ok(());
    }

    match cmd.kind {
        OrderCmdKind::Submit => {
            let intent = OrderIntent {
                side: map_side(cmd.side),
                qty: cmd.qty,
                price: Some(cmd.price),
                tif: Some(map_tif(cmd.tif)),
                order_type: Some(map_order_type(cmd.order_type)),
                client_id: session_id,
                reference_price: state.mark_oracle.mark_price_for(&state.instrument.symbol),
                tp: None,
                sl: None,
                trader: Some(session_id),
                reduce_only: (cmd.flags & 0x1) != 0,
            };
            if intent.reduce_only {
                if let Err(reason) = state
                    .accounts
                    .enforce_reduce_only(
                        &state.instrument.symbol,
                        intent.side.clone(),
                        intent.qty,
                        session_id,
                    )
                    .await
                {
                    let ack_frame = encode_order_ack(
                        0,
                        &OrderAckWire {
                            accepted: false,
                            code: map_ack(Some(reason)),
                            order_id: 0,
                            detail: 0,
                        },
                    );
                    record_outcome(false, Some(reason));
                    let _ = outgoing.send(Message::Binary(ack_frame)).await;
                    return Ok(());
                }
            }
            let mark_px = state
                .mark_oracle
                .mark_price_for(&state.instrument.symbol)
                .or(intent.price)
                .unwrap_or(0) as f64;
            let entry_px = intent.price.unwrap_or(mark_px as i64) as f64;
            if let Err(reason) = state
                .accounts
                .check_initial_margin(
                    &state.instrument.symbol,
                    intent.side.clone(),
                    intent.qty,
                    entry_px,
                    mark_px,
                    session_id,
                )
                .await
            {
                let ack_frame = encode_order_ack(
                    0,
                    &OrderAckWire {
                        accepted: false,
                        code: map_ack(Some(reason)),
                        order_id: 0,
                        detail: 0,
                    },
                );
                record_outcome(false, Some(reason));
                let _ = outgoing.send(Message::Binary(ack_frame)).await;
                return Ok(());
            }
            let res = state
                .order_service
                .submit(intent.clone())
                .await
                .map_err(|e| anyhow::anyhow!(e.to_string()))?;
            let ack_frame = encode_order_ack(
                res.ack.seq,
                &OrderAckWire {
                    accepted: res.ack.accepted,
                    code: map_ack(res.ack.reason),
                    order_id: res.ack.order_id,
                    detail: 0,
                },
            );
            record_outcome(res.ack.accepted, res.ack.reason);
            let _ = outgoing.send(Message::Binary(ack_frame)).await;
            for exec in &res.execs {
                let exec_frame = encode_exec(&ExecWire {
                    side: exec.side,
                    order_type: map_order_type_wire(exec.order_type),
                    tif: map_tif_wire(exec.tif),
                    order_id: exec.order_id,
                    client_id: exec.client_id,
                    price: exec.price,
                    qty: exec.qty,
                    ts_ns: exec.ts_ns,
                    seq: exec.seq,
                });
                let _ = outgoing.send(Message::Binary(exec_frame)).await;
            }
            tokio::spawn(persist_submit(
                state.event_log.clone(),
                session_id,
                res.clone(),
            ));
        }
        OrderCmdKind::Cancel => {
            let ack = state
                .order_service
                .cancel(cmd.order_id)
                .await
                .map_err(|e| anyhow::anyhow!(e.to_string()))?;
            let ack_frame = encode_order_ack(
                ack.seq,
                &OrderAckWire {
                    accepted: ack.accepted,
                    code: map_ack(ack.reason),
                    order_id: ack.order_id,
                    detail: 0,
                },
            );
            record_outcome(ack.accepted, ack.reason);
            let _ = outgoing.send(Message::Binary(ack_frame)).await;
            tokio::spawn(persist_ack(
                state.event_log.clone(),
                session_id,
                ack.clone(),
            ));
        }
        OrderCmdKind::Replace => {
            let intent = OrderIntent {
                side: map_side(cmd.side),
                qty: cmd.qty,
                price: Some(cmd.price),
                tif: Some(map_tif(cmd.tif)),
                order_type: Some(map_order_type(cmd.order_type)),
                client_id: session_id,
                reference_price: state.mark_oracle.mark_price_for(&state.instrument.symbol),
                tp: None,
                sl: None,
                trader: Some(session_id),
                reduce_only: (cmd.flags & 0x1) != 0,
            };
            if intent.reduce_only {
                if let Err(reason) = state
                    .accounts
                    .enforce_reduce_only(
                        &state.instrument.symbol,
                        intent.side.clone(),
                        intent.qty,
                        session_id,
                    )
                    .await
                {
                    let ack_frame = encode_order_ack(
                        0,
                        &OrderAckWire {
                            accepted: false,
                            code: map_ack(Some(reason)),
                            order_id: cmd.order_id,
                            detail: 0,
                        },
                    );
                    record_outcome(false, Some(reason));
                    let _ = outgoing.send(Message::Binary(ack_frame)).await;
                    return Ok(());
                }
            }
            let mark_px = state
                .mark_oracle
                .mark_price_for(&state.instrument.symbol)
                .or(intent.price)
                .unwrap_or(0) as f64;
            let entry_px = intent.price.unwrap_or(mark_px as i64) as f64;
            if let Err(reason) = state
                .accounts
                .check_initial_margin(
                    &state.instrument.symbol,
                    intent.side.clone(),
                    intent.qty,
                    entry_px,
                    mark_px,
                    session_id,
                )
                .await
            {
                let ack_frame = encode_order_ack(
                    0,
                    &OrderAckWire {
                        accepted: false,
                        code: map_ack(Some(reason)),
                        order_id: cmd.order_id,
                        detail: 0,
                    },
                );
                record_outcome(false, Some(reason));
                let _ = outgoing.send(Message::Binary(ack_frame)).await;
                return Ok(());
            }
            let res = state
                .order_service
                .replace(cmd.order_id, intent.clone())
                .await
                .map_err(|e| anyhow::anyhow!(e.to_string()))?;
            let ack_frame = encode_order_ack(
                res.ack.seq,
                &OrderAckWire {
                    accepted: res.ack.accepted,
                    code: map_ack(res.ack.reason),
                    order_id: res.ack.order_id,
                    detail: 0,
                },
            );
            record_outcome(res.ack.accepted, res.ack.reason);
            let _ = outgoing.send(Message::Binary(ack_frame)).await;
            for exec in &res.execs {
                let exec_frame = encode_exec(&ExecWire {
                    side: exec.side,
                    order_type: map_order_type_wire(exec.order_type),
                    tif: map_tif_wire(exec.tif),
                    order_id: exec.order_id,
                    client_id: exec.client_id,
                    price: exec.price,
                    qty: exec.qty,
                    ts_ns: exec.ts_ns,
                    seq: exec.seq,
                });
                let _ = outgoing.send(Message::Binary(exec_frame)).await;
            }
            tokio::spawn(persist_submit(
                state.event_log.clone(),
                session_id,
                res.clone(),
            ));
        }
    }
    Ok(())
}

fn map_order_type(w: WireOrderType) -> OrderType {
    match w {
        WireOrderType::Limit => OrderType::Limit,
        WireOrderType::Market => OrderType::Market,
    }
}

fn map_side(side: Side) -> shared::Side {
    match side {
        Side::Bid => shared::Side::Bid,
        Side::Ask => shared::Side::Ask,
    }
}

fn map_order_type_wire(o: OrderType) -> WireOrderType {
    match o {
        OrderType::Limit => WireOrderType::Limit,
        OrderType::Market => WireOrderType::Market,
    }
}

fn map_tif(w: WireTif) -> Tif {
    match w {
        WireTif::Gtc => Tif::Gtc,
        WireTif::Ioc => Tif::Ioc,
        WireTif::Fok => Tif::Fok,
    }
}

fn map_tif_wire(t: Tif) -> WireTif {
    match t {
        Tif::Gtc => WireTif::Gtc,
        Tif::Ioc => WireTif::Ioc,
        Tif::Fok => WireTif::Fok,
    }
}

fn map_ack(reason: Option<RejectReason>) -> AckCode {
    match reason {
        None => AckCode::Ok,
        Some(RejectReason::CommandQueueFull) => AckCode::CommandQueueFull,
        Some(RejectReason::DeltaQueueFull) => AckCode::DeltaQueueFull,
        Some(RejectReason::InvalidQty) => AckCode::InvalidQty,
        Some(RejectReason::InvalidPrice) => AckCode::InvalidPrice,
        Some(RejectReason::Risk) => AckCode::Risk,
        Some(RejectReason::PersistenceFailed) => AckCode::PersistenceFailed,
        Some(RejectReason::InsufficientLiquidity) => AckCode::InsufficientLiquidity,
        Some(RejectReason::PriceGuard) => AckCode::PriceGuard,
        Some(RejectReason::ReduceOnly) => AckCode::ReduceOnly,
    }
}

async fn handle_text_command(
    txt: &str,
    state: &AppState,
    outgoing: &mut futures::stream::SplitSink<WebSocket, Message>,
    session_id: u64,
) -> Result<()> {
    let cmd: serde_json::Value = serde_json::from_str(txt)?;
    let cmd_type = cmd.get("type").and_then(|v| v.as_str()).unwrap_or("");
    match cmd_type {
        "submit" => {
            let side_raw = cmd.get("side").and_then(|v| v.as_str()).unwrap_or("bid");
            let qty = cmd.get("qty").and_then(|v| v.as_i64()).unwrap_or(0);
            let price = cmd.get("price").and_then(|v| v.as_i64());
            let tif = cmd.get("tif").and_then(|v| v.as_str());
            let order_type = cmd.get("order_type").and_then(|v| v.as_str());
            let reduce_only = cmd
                .get("reduce_only")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let intent = match build_order_intent(
                side_raw,
                qty,
                price,
                tif,
                order_type,
                session_id,
                state.mark_oracle.mark_price_for(&state.instrument.symbol),
            ) {
                Ok(o) => o,
                Err(err) => {
                    let err_msg = json!({"type":"error","error":err.to_string()});
                    let _ = outgoing.send(Message::Text(err_msg.to_string())).await;
                    return Ok(());
                }
            };
            let mut intent = intent;
            intent.reduce_only = reduce_only;
            if intent.reduce_only {
                if let Err(reason) = state
                    .accounts
                    .enforce_reduce_only(
                        &state.instrument.symbol,
                        intent.side.clone(),
                        intent.qty,
                        session_id,
                    )
                    .await
                {
                    let ack_msg = json!({
                        "type": "ack",
                        "order_id": 0,
                        "seq": 0,
                        "accepted": false,
                        "reason": Some(reason),
                        "side": match intent.side { shared::Side::Bid => "bid", shared::Side::Ask => "ask" },
                        "price": intent.price.unwrap_or(0),
                        "qty": intent.qty,
                        "order_type": match intent.order_type.unwrap_or(OrderType::Limit) { OrderType::Limit => "limit", OrderType::Market => "market" },
                        "tif": match intent.tif.unwrap_or(Tif::Gtc) { Tif::Gtc => "gtc", Tif::Ioc => "ioc", Tif::Fok => "fok" },
                    });
                    record_outcome(false, Some(reason));
                    let _ = outgoing.send(Message::Text(ack_msg.to_string())).await;
                    return Ok(());
                }
            }
            let mark_px = state
                .mark_oracle
                .mark_price_for(&state.instrument.symbol)
                .or(intent.price)
                .unwrap_or(0) as f64;
            let entry_px = intent.price.unwrap_or(mark_px as i64) as f64;
            if let Err(reason) = state
                .accounts
                .check_initial_margin(
                    &state.instrument.symbol,
                    intent.side.clone(),
                    intent.qty,
                    entry_px,
                    mark_px,
                    session_id,
                )
                .await
            {
                let ack_msg = json!({
                    "type": "ack",
                    "order_id": 0,
                    "seq": 0,
                    "accepted": false,
                    "reason": Some(reason),
                    "side": match intent.side { shared::Side::Bid => "bid", shared::Side::Ask => "ask" },
                    "price": intent.price.unwrap_or(0),
                    "qty": intent.qty,
                    "order_type": match intent.order_type.unwrap_or(OrderType::Limit) { OrderType::Limit => "limit", OrderType::Market => "market" },
                    "tif": match intent.tif.unwrap_or(Tif::Gtc) { Tif::Gtc => "gtc", Tif::Ioc => "ioc", Tif::Fok => "fok" },
                });
                record_outcome(false, Some(reason));
                let _ = outgoing.send(Message::Text(ack_msg.to_string())).await;
                return Ok(());
            }
            let res = state
                .order_service
                .submit(intent.clone())
                .await
                .map_err(|e| anyhow::anyhow!(e.to_string()))?;
            record_outcome(res.ack.accepted, res.ack.reason);
            let ack_msg = json!({
                "type": "ack",
                "order_id": res.ack.order_id,
                "seq": res.ack.seq,
                "accepted": res.ack.accepted,
                "reason": res.ack.reason,
                "side": match intent.side { shared::Side::Bid => "bid", shared::Side::Ask => "ask" },
                "price": intent.price.unwrap_or(0),
                "qty": intent.qty,
                "order_type": match intent.order_type.unwrap_or(OrderType::Limit) { OrderType::Limit => "limit", OrderType::Market => "market" },
                "tif": match intent.tif.unwrap_or(Tif::Gtc) { Tif::Gtc => "gtc", Tif::Ioc => "ioc", Tif::Fok => "fok" },
            });
            let _ = outgoing.send(Message::Text(ack_msg.to_string())).await;
            tokio::spawn(persist_submit(
                state.event_log.clone(),
                session_id,
                res.clone(),
            ));
        }
        "cancel" => {
            if let Some(order_id) = cmd.get("order_id").and_then(|v| v.as_u64()) {
                let ack = state
                    .order_service
                    .cancel(order_id)
                    .await
                    .map_err(|e| anyhow::anyhow!(e.to_string()))?;
                record_outcome(ack.accepted, ack.reason);
                let msg = json!({"type":"cancel_ack","order_id":order_id,"accepted":ack.accepted,"reason":ack.reason});
                let _ = outgoing.send(Message::Text(msg.to_string())).await;
                tokio::spawn(persist_ack(
                    state.event_log.clone(),
                    session_id,
                    ack.clone(),
                ));
            }
        }
        "replace" => {
            if let Some(order_id) = cmd.get("order_id").and_then(|v| v.as_u64()) {
                let side_raw = cmd.get("side").and_then(|v| v.as_str()).unwrap_or("bid");
                let qty = cmd.get("qty").and_then(|v| v.as_i64()).unwrap_or(0);
                let price = cmd.get("price").and_then(|v| v.as_i64());
                let tif = cmd.get("tif").and_then(|v| v.as_str());
                let order_type = cmd.get("order_type").and_then(|v| v.as_str());
                let reduce_only = cmd
                    .get("reduce_only")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                let intent = match build_order_intent(
                    side_raw,
                    qty,
                    price,
                    tif,
                    order_type,
                    session_id,
                    state.mark_oracle.mark_price_for(&state.instrument.symbol),
                ) {
                    Ok(o) => o,
                    Err(err) => {
                        let err_msg = json!({"type":"error","error":err.to_string()});
                        let _ = outgoing.send(Message::Text(err_msg.to_string())).await;
                        return Ok(());
                    }
                };
                let mut intent = intent;
                intent.reduce_only = reduce_only;
                if intent.reduce_only {
                    if let Err(reason) = state
                        .accounts
                        .enforce_reduce_only(
                            &state.instrument.symbol,
                            intent.side.clone(),
                            intent.qty,
                            session_id,
                        )
                        .await
                    {
                        let ack_msg = json!({
                            "type": "ack",
                            "order_id": order_id,
                            "seq": 0,
                            "accepted": false,
                            "reason": Some(reason),
                            "side": match intent.side { shared::Side::Bid => "bid", shared::Side::Ask => "ask" },
                            "price": intent.price.unwrap_or(0),
                            "qty": intent.qty,
                            "order_type": match intent.order_type.unwrap_or(OrderType::Limit) { OrderType::Limit => "limit", OrderType::Market => "market" },
                            "tif": match intent.tif.unwrap_or(Tif::Gtc) { Tif::Gtc => "gtc", Tif::Ioc => "ioc", Tif::Fok => "fok" },
                        });
                        record_outcome(false, Some(reason));
                        let _ = outgoing.send(Message::Text(ack_msg.to_string())).await;
                        return Ok(());
                    }
                }
                let mark_px = state
                    .mark_oracle
                    .mark_price_for(&state.instrument.symbol)
                    .or(intent.price)
                    .unwrap_or(0) as f64;
                let entry_px = intent.price.unwrap_or(mark_px as i64) as f64;
                if let Err(reason) = state
                    .accounts
                    .check_initial_margin(
                        &state.instrument.symbol,
                        intent.side.clone(),
                        intent.qty,
                        entry_px,
                        mark_px,
                        session_id,
                    )
                    .await
                {
                    let ack_msg = json!({
                        "type": "ack",
                        "order_id": order_id,
                        "seq": 0,
                        "accepted": false,
                        "reason": Some(reason),
                        "side": match intent.side { shared::Side::Bid => "bid", shared::Side::Ask => "ask" },
                        "price": intent.price.unwrap_or(0),
                        "qty": intent.qty,
                        "order_type": match intent.order_type.unwrap_or(OrderType::Limit) { OrderType::Limit => "limit", OrderType::Market => "market" },
                        "tif": match intent.tif.unwrap_or(Tif::Gtc) { Tif::Gtc => "gtc", Tif::Ioc => "ioc", Tif::Fok => "fok" },
                    });
                    record_outcome(false, Some(reason));
                    let _ = outgoing.send(Message::Text(ack_msg.to_string())).await;
                    return Ok(());
                }
                let res = state
                    .order_service
                    .replace(order_id, intent.clone())
                    .await
                    .map_err(|e| anyhow::anyhow!(e.to_string()))?;
                record_outcome(res.ack.accepted, res.ack.reason);
                let ack_msg = json!({
                    "type": "ack",
                    "order_id": res.ack.order_id,
                    "seq": res.ack.seq,
                    "accepted": res.ack.accepted,
                    "reason": res.ack.reason,
                    "side": match intent.side { shared::Side::Bid => "bid", shared::Side::Ask => "ask" },
                    "price": intent.price.unwrap_or(0),
                    "qty": intent.qty,
                    "order_type": match intent.order_type.unwrap_or(OrderType::Limit) { OrderType::Limit => "limit", OrderType::Market => "market" },
                    "tif": match intent.tif.unwrap_or(Tif::Gtc) { Tif::Gtc => "gtc", Tif::Ioc => "ioc", Tif::Fok => "fok" },
                });
                let _ = outgoing.send(Message::Text(ack_msg.to_string())).await;
                tokio::spawn(persist_submit(
                    state.event_log.clone(),
                    session_id,
                    res.clone(),
                ));
            }
        }
        _ => {}
    }
    Ok(())
}

async fn run_fanout(
    mut delta_rx: mpsc::Receiver<BookDelta>,
    full_tx: broadcast::Sender<Vec<u8>>,
    top_tx: broadcast::Sender<Vec<u8>>,
    matcher: matcher::MatcherHandle,
    top_n: usize,
    max_batch: usize,
    flush_interval: Duration,
) {
    let mut batch: Vec<BookDelta> = Vec::with_capacity(max_batch);
    let mut next_flush = Instant::now() + flush_interval;
    let mut top_book = TopAggregator::seed(&matcher, top_n).await;

    loop {
        select! {
            Some(delta) = delta_rx.recv() => {
                batch.push(delta);
                if batch.len() >= max_batch {
                    flush(&mut batch, &full_tx, &top_tx, &mut top_book);
                    next_flush = Instant::now() + flush_interval;
                }
            }
            _ = time::sleep_until(next_flush) => {
                if !batch.is_empty() {
                    flush(&mut batch, &full_tx, &top_tx, &mut top_book);
                }
                next_flush = Instant::now() + flush_interval;
            }
        }
    }
}

fn flush(
    batch: &mut Vec<BookDelta>,
    full_tx: &broadcast::Sender<Vec<u8>>,
    top_tx: &broadcast::Sender<Vec<u8>>,
    top: &mut TopAggregator,
) {
    if batch.is_empty() {
        return;
    }
    // fanout full deltas
    for delta in batch.iter() {
        let frame = encode_delta(delta);
        let _ = full_tx.send(frame);
    }
    // apply to top aggregator and emit a coalesced snapshot
    let snap = top.apply_and_snapshot(batch);
    record_snapshot_seq(snap.seq);
    let _ = top_tx.send(encode_snapshot(&snap));
    batch.clear();
}

async fn run_trade_fanout(
    mut exec_rx: mpsc::Receiver<ExecEvent>,
    trade_tx: broadcast::Sender<ExecEvent>,
) {
    while let Some(exec) = exec_rx.recv().await {
        EXEC_EVENTS.inc();
        let _ = trade_tx.send(exec);
    }
}

fn record_outcome(accepted: bool, reason: Option<RejectReason>) {
    let result = if accepted { "accepted" } else { "rejected" };
    let reason_label = reason
        .map(|r| format!("{:?}", r))
        .unwrap_or_else(|| "ok".to_string());
    ORDER_OUTCOMES
        .with_label_values(&[result, reason_label.as_str()])
        .inc();
}

fn record_snapshot_seq(seq: u64) {
    SNAPSHOT_SEQ.set(seq as i64);
}

fn record_md_staleness(evt: &MarketEvent) {
    let ts_ns = match evt {
        MarketEvent::Quote(q) => q.ts_ns,
        MarketEvent::Trade(t) => t.ts_ns,
        MarketEvent::Index(ix) | MarketEvent::Mark(ix) => ix.ts_ns,
    };
    let now = now_ns();
    let latency = now.saturating_sub(ts_ns) as f64 / 1_000_000_000f64;
    MARKETDATA_STALENESS
        .with_label_values(&[MD_SOURCE_LABEL.as_str()])
        .observe(latency);
}

async fn persist_submit(log: AppendLog, client_id: u64, res: SubmitResult) {
    let _ = log
        .append_order(&OrderEvent::Ack(map_shared_ack(&res.ack, client_id)))
        .await;
    for exec in &res.execs {
        let _ = log.append_order(&OrderEvent::Exec(map_exec(exec))).await;
    }
}

async fn persist_ack(log: AppendLog, client_id: u64, ack: OrderAck) {
    let _ = log
        .append_order(&OrderEvent::Ack(map_shared_ack(&ack, client_id)))
        .await;
}

fn authorize(headers: &HeaderMap, api_key: &Option<String>) -> bool {
    match api_key {
        None => true,
        Some(expected) => {
            let header_match = headers
                .get("x-api-key")
                .and_then(|v| v.to_str().ok())
                .map(|present| present == expected);
            let bearer_match = headers
                .get(axum::http::header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.strip_prefix("Bearer "))
                .map(|token| token == expected);
            header_match.or(bearer_match).unwrap_or(false)
        }
    }
}

fn principal_from_headers(headers: &HeaderMap) -> Option<u64> {
    headers
        .get("x-trader-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok())
}

fn rate_key(headers: &HeaderMap) -> String {
    let ip = headers
        .get("x-forwarded-for")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("unknown");
    let api_key = headers
        .get("x-api-key")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("anon");
    format!("{api_key}:{ip}")
}

fn exec_message(exec: &ExecEvent, position: &Position) -> String {
    json!({
        "type": "exec",
        "order_id": exec.order_id,
        "seq": exec.seq,
        "side": match exec.side { Side::Bid => "bid", Side::Ask => "ask" },
        "order_type": match exec.order_type { OrderType::Limit => "limit", OrderType::Market => "market" },
        "tif": match exec.tif { Tif::Gtc => "gtc", Tif::Ioc => "ioc", Tif::Fok => "fok" },
        "price": exec.price,
        "qty": exec.qty,
        "ts_ns": exec.ts_ns,
        "position": { "qty": position.qty, "avg_px": position.avg_px, "realized": position.realized },
    })
    .to_string()
}

fn trade_message(exec: &ExecEvent) -> String {
    json!({
        "type": "trade",
        "order_id": exec.order_id,
        "client_id": exec.client_id,
        "seq": exec.seq,
        "side": match exec.side { Side::Bid => "bid", Side::Ask => "ask" },
        "order_type": match exec.order_type { OrderType::Limit => "limit", OrderType::Market => "market" },
        "tif": match exec.tif { Tif::Gtc => "gtc", Tif::Ioc => "ioc", Tif::Fok => "fok" },
        "price": exec.price,
        "qty": exec.qty,
        "ts_ns": exec.ts_ns,
    })
    .to_string()
}

#[derive(Debug, Deserialize)]
struct BacktestStrategyRequest {
    id: String,
    version: String,
    wasm_base64: Option<String>,
    #[serde(default)]
    params: serde_json::Value,
}

#[derive(Debug, Deserialize)]
struct BacktestInstrumentRequest {
    symbol: String,
    tick_size: i64,
    qty_step: i64,
    im_bps: u32,
    mm_bps: u32,
    #[serde(default = "default_funding_secs")]
    funding_interval_secs: u64,
    #[serde(default)]
    funding_bps: i64,
}

fn default_funding_secs() -> u64 {
    3600
}

#[derive(Debug, Deserialize)]
struct BacktestRequest {
    strategies: Vec<BacktestStrategyRequest>,
    universe: Vec<BacktestInstrumentRequest>,
    start: i64,
    end: i64,
    #[serde(default = "default_data_mode")]
    data_mode: String,
    #[serde(default)]
    initial_capital: f64,
    #[serde(default)]
    fee_bps: Option<f64>,
    #[serde(default)]
    fixed_fee: Option<f64>,
    #[serde(default)]
    slippage_ticks: Option<i64>,
    #[serde(default)]
    rng_seed: Option<u64>,
    #[serde(default)]
    synthetic: bool,
}

fn default_data_mode() -> String {
    "bars".into()
}

fn dt_from_secs(ts: i64) -> chrono::DateTime<chrono::Utc> {
    chrono::Utc
        .timestamp_opt(ts, 0)
        .single()
        .unwrap_or_else(|| {
            chrono::Utc
                .timestamp_opt(0, 0)
                .single()
                .expect("unix epoch present")
        })
}

#[derive(Debug, Serialize, Deserialize)]
struct BacktestSubmitResponse {
    backtest_id: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct BacktestStatusResponse {
    id: String,
    status: BacktestStatus,
    summary: Option<backtest::analytics::BacktestMetrics>,
    error: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
struct BacktestResultResponse {
    id: String,
    status: BacktestStatus,
    rng_seed: Option<u64>,
    engine_version: String,
    results: Option<serde_json::Value>,
    error: Option<String>,
}

async fn create_backtest(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<BacktestRequest>,
) -> impl IntoResponse {
    if !authorize(&headers, &state.api_key) && state.api_key.is_some() {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error":"unauthorized"})),
        )
            .into_response();
    }
    #[derive(Clone)]
    enum DataBackend {
        Massive(MassiveConfig),
        Synthetic,
    }

    let data_backend = if req.synthetic {
        DataBackend::Synthetic
    } else {
        match state.massive_cfg.clone() {
            Some(cfg) => DataBackend::Massive(cfg),
            None => {
                return (
                    StatusCode::FAILED_DEPENDENCY,
                    Json(json!({"error":"massive_config_missing"})),
                )
                    .into_response()
            }
        }
    };
    let data_mode = match req.data_mode.to_ascii_lowercase().as_str() {
        "trades" => BtDataMode::Trades,
        _ => BtDataMode::Bars,
    };
    let fee_model = BtFeeModel {
        fixed_fee: req.fixed_fee,
        bps_fee: req.fee_bps,
        slippage_ticks: req.slippage_ticks,
        linear_slippage_per_qty: None,
    };
    let engine_version = std::env::var("ENGINE_VERSION").unwrap_or_else(|_| "dev".into());
    let strategies: Vec<BtStrategy> = match req
        .strategies
        .iter()
        .map(|s| {
            let wasm_bytes = match &s.wasm_base64 {
                Some(b64) => Some(
                    BASE64_STANDARD
                        .decode(b64)
                        .map_err(|e| anyhow::anyhow!(e))?,
                ),
                None => None,
            };
            Ok(BtStrategy {
                id: s.id.clone(),
                version: s.version.clone(),
                wasm_bytes,
                params: s.params.clone(),
            })
        })
        .collect::<Result<_>>()
    {
        Ok(s) => s,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error":err.to_string()})),
            )
                .into_response();
        }
    };
    let universe: Vec<BtInstrument> = req
        .universe
        .iter()
        .map(|u| BtInstrument {
            symbol: u.symbol.clone(),
            tick_size: u.tick_size,
            qty_step: u.qty_step,
            im_bps: u.im_bps,
            mm_bps: u.mm_bps,
            funding_interval_secs: u.funding_interval_secs,
            funding_bps: u.funding_bps,
        })
        .collect();
    let spec = BacktestSpec {
        strategies,
        universe,
        start: dt_from_secs(req.start),
        end: dt_from_secs(req.end),
        data_mode,
        initial_capital: if req.initial_capital <= 0.0 {
            100_000.0
        } else {
            req.initial_capital
        },
        fee_slippage: fee_model,
        rng_seed: req.rng_seed,
        risk_free_rate: 0.0,
        engine_version,
    };
    let job = match state.backtest_jobs.enqueue_job(spec.clone()).await {
        Ok(job) => job,
        Err(err) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error":err.to_string()})),
            )
                .into_response();
        }
    };
    let job_id = job.id.clone();
    let job_id_resp = job_id.clone();
    let jobs = state.backtest_jobs.clone();
    let cache = state.backtest_cache.clone();
    let data_backend_cloned = data_backend.clone();
    tokio::spawn(async move {
        let _ = jobs
            .update_status(&job_id, BacktestStatus::Running, None)
            .await;
        let store_res = match &data_backend_cloned {
            DataBackend::Massive(cfg) => backtest::BacktestDataStore::new(cfg, &cache).await,
            DataBackend::Synthetic => Ok(backtest::BacktestDataStore::synthetic_from_spec(&spec)),
        };
        match store_res {
            Ok(store) => {
                let runner = BacktestRunner::new(store);
                match runner.run(spec.clone()).await {
                    Ok(results) => {
                        let summary = results
                            .first()
                            .map(|r| r.metrics.clone())
                            .unwrap_or_default();
                        let path = cache.join(format!("{job_id}.json"));
                        if let Ok(bytes) = serde_json::to_vec(&results) {
                            let _ = tokio::fs::write(&path, bytes).await;
                            let _ = jobs.store_result(&job_id, summary, path.clone()).await;
                            let _ = jobs
                                .update_status(&job_id, BacktestStatus::Completed, None)
                                .await;
                        } else {
                            let _ = jobs
                                .update_status(
                                    &job_id,
                                    BacktestStatus::Failed,
                                    Some("serialize_failed".into()),
                                )
                                .await;
                        }
                    }
                    Err(err) => {
                        let _ = jobs
                            .update_status(&job_id, BacktestStatus::Failed, Some(err.to_string()))
                            .await;
                    }
                }
            }
            Err(err) => {
                let _ = jobs
                    .update_status(&job_id, BacktestStatus::Failed, Some(err.to_string()))
                    .await;
            }
        }
    });

    (
        StatusCode::ACCEPTED,
        Json(BacktestSubmitResponse {
            backtest_id: job_id_resp,
        }),
    )
        .into_response()
}

async fn get_backtest(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    if let Some(job) = state.backtest_jobs.load_job(&id).await {
        (
            StatusCode::OK,
            Json(BacktestStatusResponse {
                id: job.id,
                status: job.status,
                summary: job.summary,
                error: job.error,
            }),
        )
            .into_response()
    } else {
        (StatusCode::NOT_FOUND, Json(json!({"error":"not_found"}))).into_response()
    }
}

async fn get_backtest_result(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    let Some(job) = state.backtest_jobs.load_job(&id).await else {
        return (StatusCode::NOT_FOUND, Json(json!({"error":"not_found"}))).into_response();
    };
    if job.status != BacktestStatus::Completed {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"not_ready","status":job.status})),
        )
            .into_response();
    }
    let Some(path) = job.result_path.clone() else {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error":"missing_result"})),
        )
            .into_response();
    };
    match tokio::fs::read(&path).await {
        Ok(bytes) => {
            let json_val: serde_json::Value = serde_json::from_slice(&bytes).unwrap_or(json!({}));
            (
                StatusCode::OK,
                Json(BacktestResultResponse {
                    id: job.id,
                    status: job.status,
                    rng_seed: job.spec.rng_seed,
                    engine_version: job.spec.engine_version.clone(),
                    results: Some(json_val),
                    error: None,
                }),
            )
                .into_response()
        }
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error":err.to_string()})),
        )
            .into_response(),
    }
}

#[cfg(test)]
mod account_tests {
    use super::*;
    use axum::{
        body::{to_bytes, Body},
        http::{Request, StatusCode},
    };
    use chrono::Utc;
    use serde_json::json;
    use shared_book::{BookDelta, BookSnapshot};
    use std::time::Duration;
    use tokio::time::sleep;
    use tower::util::ServiceExt;

    const BODY_LIMIT: usize = 1 << 20;

    fn spawn_matcher(
        symbol: &str,
    ) -> (
        matcher::MatcherHandle,
        mpsc::Receiver<BookDelta>,
        mpsc::Receiver<ExecEvent>,
    ) {
        matcher::spawn(symbol.to_string())
    }

    async fn setup_test_app(api_key: &str, order_limit: u32) -> Router {
        let (matcher, mut delta_rx, exec_rx) = spawn_matcher("TEST");
        let (full_tx, _) = broadcast::channel::<Vec<u8>>(1024);
        let (top_tx, _) = broadcast::channel::<Vec<u8>>(1024);
        let (trade_tx, _) = broadcast::channel::<ExecEvent>(1024);
        let (md_tx, _) = broadcast::channel::<MarketEvent>(16);
        let event_log = AppendLog::new("data/test-events.log");
        let instrument = InstrumentInfo {
            symbol: "TEST".into(),
            risk: RiskConfig::default(),
        };
        let order_service = OrderService::new(matcher.clone(), instrument.risk.clone());
        let mark_oracle = Arc::new(MarkOracle::default());
        let accounts = AccountStore::new(1_000, 500, std::slice::from_ref(&instrument.symbol));
        let instrument_id = InstrumentId(1);
        let vol_provider = SharedVolProvider::new(RealizedVolConfig::default());
        let rate_provider = EnvRateProvider {
            risk_free: 0.0,
            carry: 0.0,
        };
        let perp_index = Arc::new(PerpetualAmericanIndexEngine {
            pricer: PerpetualAmericanPricer,
            vol_provider: vol_provider.clone(),
            rate_provider,
            ccy: "USD".to_string(),
        });
        {
            let mut guard = accounts.accounts.lock().await;
            guard.insert(1, Account::default());
            if let Some(acct) = guard.get_mut(&1) {
                acct.cash = 1_000_000.0;
            }
        }

        // keep matcher fanout channels drained for test stability
        tokio::spawn(async move { while delta_rx.recv().await.is_some() {} });
        let trade_clone = trade_tx.clone();
        tokio::spawn(async move {
            let mut rx = exec_rx;
            while let Some(exec) = rx.recv().await {
                let _ = trade_clone.send(exec);
            }
        });
        {
            let mut rx = trade_tx.subscribe();
            let acct = accounts.clone();
            let symbol_for_exec = instrument.symbol.clone();
            tokio::spawn(async move {
                while let Ok(exec) = rx.recv().await {
                    acct.apply_exec(&symbol_for_exec, &exec).await;
                }
            });
        }

        let bt_root = std::env::temp_dir().join(format!("backtests-test-{}", Uuid::new_v4()));
        let bt_db_path = bt_root.join("backtests.db");
        let bt_cache = bt_root.join("cache");
        let _ = std::fs::create_dir_all(&bt_cache);
        let bt_jobs: BacktestStore = Arc::new(SledBacktestJobStore::open(&bt_db_path).unwrap());

        let state = AppState {
            full_tx,
            top_tx,
            trade_tx,
            matcher,
            top_n: 10,
            api_key: Some(api_key.to_string()),
            order_service,
            event_log,
            md_tx,
            mark_oracle,
            accounts,
            instrument,
            instrument_id,
            vol_provider,
            perp_index,
            order_limiter: RateLimiter::new(order_limit, Duration::from_secs(1)),
            backtest_jobs: bt_jobs,
            backtest_cache: bt_cache,
            massive_cfg: None,
        };
        build_router(state)
    }

    async fn post_json(
        app: &Router,
        uri: &str,
        key: &str,
        body: serde_json::Value,
    ) -> axum::response::Response {
        let req = Request::builder()
            .method("POST")
            .uri(uri)
            .header("content-type", "application/json")
            .header("x-api-key", key)
            .header("x-trader-id", "1")
            .body(Body::from(body.to_string()))
            .unwrap();
        app.clone().oneshot(req).await.unwrap()
    }

    async fn get_with_key(app: &Router, uri: &str, key: &str) -> axum::response::Response {
        let req = Request::builder()
            .uri(uri)
            .header("x-api-key", key)
            .header("x-trader-id", "1")
            .body(Body::empty())
            .unwrap();
        app.clone().oneshot(req).await.unwrap()
    }

    #[tokio::test]
    async fn sled_backtest_store_persists_jobs() {
        let path = std::env::temp_dir().join(format!("bt-store-{}", Uuid::new_v4()));
        let store = SledBacktestJobStore::open(&path).unwrap();
        let spec = BacktestSpec {
            strategies: vec![],
            universe: vec![],
            start: Utc::now(),
            end: Utc::now(),
            data_mode: BtDataMode::Bars,
            initial_capital: 1_000.0,
            fee_slippage: BtFeeModel::default(),
            rng_seed: Some(9),
            risk_free_rate: 0.0,
            engine_version: "test".into(),
        };
        let job = store.enqueue_job(spec.clone()).await.unwrap();
        store
            .update_status(&job.id, BacktestStatus::Running, None)
            .await
            .unwrap();
        store
            .store_result(
                &job.id,
                backtest::analytics::BacktestMetrics {
                    total_return: 0.1,
                    ..Default::default()
                },
                PathBuf::from("result.json"),
            )
            .await
            .unwrap();
        drop(store);

        let reopened = SledBacktestJobStore::open(&path).unwrap();
        let loaded = reopened.load_job(&job.id).await.unwrap();
        assert_eq!(loaded.status, BacktestStatus::Running);
        assert_eq!(loaded.spec.rng_seed, Some(9));
        assert!(loaded.summary.is_some());
        assert!(loaded.result_path.is_some());
        let _ = std::fs::remove_dir_all(&path);
    }

    #[tokio::test]
    async fn backtest_api_round_trip_includes_seed_and_metrics() {
        let api_key = "k";
        let app = setup_test_app(api_key, 1000).await;
        let start = Utc::now().timestamp();
        let payload = json!({
            "strategies":[{"id":"s1","version":"v1","params":{}}],
            "universe":[{"symbol":"A","tick_size":1,"qty_step":1,"im_bps":100,"mm_bps":100}],
            "start": start,
            "end": start + 60,
            "data_mode": "bars",
            "initial_capital": 10000.0,
            "rng_seed": 42,
            "synthetic": true
        });
        let submit_res = post_json(&app, "/v1/backtests", api_key, payload).await;
        assert_eq!(submit_res.status(), StatusCode::ACCEPTED);
        let submit_body = to_bytes(submit_res.into_body(), BODY_LIMIT).await.unwrap();
        let submit: BacktestSubmitResponse = serde_json::from_slice(&submit_body).unwrap();

        let status_body = wait_for_backtest_complete(&app, &submit.backtest_id, api_key).await;
        assert_eq!(status_body.id, submit.backtest_id);
        assert_eq!(status_body.status, BacktestStatus::Completed);
        assert!(status_body.summary.is_some());

        let results_res = get_with_key(
            &app,
            &format!("/v1/backtests/{}/results", submit.backtest_id),
            api_key,
        )
        .await;
        assert_eq!(results_res.status(), StatusCode::OK);
        let results_body: BacktestResultResponse =
            serde_json::from_slice(&to_bytes(results_res.into_body(), BODY_LIMIT).await.unwrap())
                .unwrap();
        assert_eq!(results_body.rng_seed, Some(42));
        let payload = results_body.results.expect("results payload");
        assert!(payload[0]["equity_curve"]
            .as_array()
            .map(|a| !a.is_empty())
            .unwrap_or(false));
        assert!(payload[0]["return_series"].is_array());
        assert!(payload[0]["metrics"]["max_drawdown"].is_number());
    }

    async fn wait_for_backtest_complete(
        app: &Router,
        id: &str,
        api_key: &str,
    ) -> BacktestStatusResponse {
        let mut attempts = 0;
        loop {
            let status_res = get_with_key(app, &format!("/v1/backtests/{id}"), api_key).await;
            assert_eq!(status_res.status(), StatusCode::OK);
            let status_body: BacktestStatusResponse = serde_json::from_slice(
                &to_bytes(status_res.into_body(), BODY_LIMIT).await.unwrap(),
            )
            .unwrap();
            if status_body.status == BacktestStatus::Completed {
                return status_body;
            }
            attempts += 1;
            assert!(attempts <= 20, "backtest did not complete in time");
            sleep(Duration::from_millis(25)).await;
        }
    }

    #[tokio::test]
    async fn backtest_rejects_invalid_wasm() {
        let api_key = "k";
        let app = setup_test_app(api_key, 1000).await;
        let now = Utc::now().timestamp();
        let payload = json!({
            "strategies":[{"id":"s1","version":"v1","wasm_base64":"!!!"}],
            "universe":[{"symbol":"A","tick_size":1,"qty_step":1,"im_bps":100,"mm_bps":100}],
            "start": now,
            "end": now + 60,
            "synthetic": true
        });
        let submit_res = post_json(&app, "/v1/backtests", api_key, payload).await;
        assert_eq!(submit_res.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn book_requires_auth_and_truncates_depth() {
        let api_key = "k";
        let app = setup_test_app(api_key, 1000).await;

        let unauth_req = Request::builder()
            .uri("/api/book")
            .body(Body::empty())
            .unwrap();
        let unauth_res = app.clone().oneshot(unauth_req).await.unwrap();
        assert_eq!(unauth_res.status(), StatusCode::UNAUTHORIZED);

        // seed both sides of book
        let _ = post_json(
            &app,
            "/api/orders",
            api_key,
            json!({"side":"bid","qty":10,"price":100}),
        )
        .await;
        let _ = post_json(
            &app,
            "/api/orders",
            api_key,
            json!({"side":"bid","qty":7,"price":95}),
        )
        .await;
        let _ = post_json(
            &app,
            "/api/orders",
            api_key,
            json!({"side":"ask","qty":5,"price":110}),
        )
        .await;
        let _ = post_json(
            &app,
            "/api/orders",
            api_key,
            json!({"side":"ask","qty":3,"price":120}),
        )
        .await;

        let res = get_with_key(&app, "/api/book?depth=1", api_key).await;
        assert_eq!(res.status(), StatusCode::OK);
        let bytes = to_bytes(res.into_body(), BODY_LIMIT).await.unwrap();
        let snap: BookSnapshot = serde_json::from_slice(&bytes).unwrap();
        assert!(snap.bids.len() <= 1);
        assert!(snap.asks.len() <= 1);
    }

    #[tokio::test]
    async fn rest_submit_cancel_replace_flow_succeeds() {
        let api_key = "k";
        let app = setup_test_app(api_key, 1000).await;

        let submit = post_json(
            &app,
            "/api/orders",
            api_key,
            json!({"side":"bid","qty":10,"price":100}),
        )
        .await;
        assert_eq!(submit.status(), StatusCode::OK);
        let submit_body = to_bytes(submit.into_body(), BODY_LIMIT).await.unwrap();
        let submit_resp: SubmitApiResponse = serde_json::from_slice(&submit_body).unwrap();
        assert!(submit_resp.ack.accepted);
        let order_id = submit_resp.ack.order_id;

        let cancel = post_json(
            &app,
            &format!("/api/orders/{order_id}/cancel"),
            api_key,
            json!({}),
        )
        .await;
        assert_eq!(cancel.status(), StatusCode::OK);

        let replace = post_json(
            &app,
            &format!("/api/orders/{order_id}/replace"),
            api_key,
            json!({"side":"bid","qty":10,"price":105}),
        )
        .await;
        assert_eq!(replace.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn crossing_orders_return_exec_with_seq() {
        let api_key = "k";
        let app = setup_test_app(api_key, 1000).await;

        // Resting bid
        let _ = post_json(
            &app,
            "/api/orders",
            api_key,
            json!({"side":"bid","qty":5,"price":100}),
        )
        .await;

        // Aggressive ask to cross
        let ask = post_json(
            &app,
            "/api/orders",
            api_key,
            json!({"side":"ask","qty":5,"price":99}),
        )
        .await;
        assert_eq!(ask.status(), StatusCode::OK);
        let bytes = to_bytes(ask.into_body(), BODY_LIMIT).await.unwrap();
        let resp: SubmitApiResponse = serde_json::from_slice(&bytes).unwrap();
        assert!(!resp.execs.is_empty());
        assert!(resp.execs[0].seq > 0);
    }

    #[test]
    fn websocket_payload_builders_include_seq() {
        let exec = ExecEvent {
            order_id: 42,
            client_id: 7,
            trader: 1,
            side: Side::Bid,
            order_type: OrderType::Limit,
            tif: Tif::Gtc,
            price: 101,
            qty: 3,
            seq: 9,
            ts_ns: 123,
        };
        let mut pos = Position::default();
        apply_position(&mut pos, &exec);
        let exec_payload: serde_json::Value =
            serde_json::from_str(&exec_message(&exec, &pos)).unwrap();
        assert_eq!(exec_payload["seq"], 9);
        let trade_payload: serde_json::Value = serde_json::from_str(&trade_message(&exec)).unwrap();
        assert_eq!(trade_payload["seq"], 9);
    }

    #[tokio::test]
    async fn rate_limit_blocks_bursty_orders() {
        let api_key = "k";
        let app = setup_test_app(api_key, 1).await;
        let body = json!({
            "side": "bid",
            "qty": 1,
            "price": 10,
            "client_id": 1,
        });
        let first = post_json(&app, "/api/orders", api_key, body.clone()).await;
        assert_eq!(first.status(), StatusCode::OK);
        let second = post_json(&app, "/api/orders", api_key, body).await;
        assert_eq!(second.status(), StatusCode::TOO_MANY_REQUESTS);
    }

    #[tokio::test]
    async fn missing_principal_is_forbidden() {
        let api_key = "k";
        let app = setup_test_app(api_key, 1000).await;
        let req = Request::builder()
            .uri("/api/account/1")
            .header("x-api-key", api_key)
            .body(Body::empty())
            .unwrap();
        let res = app.clone().oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN);
    }
}

fn encode_snapshot(snap: &BookSnapshot) -> Vec<u8> {
    let mut body = Vec::with_capacity(16 + (snap.bids.len() + snap.asks.len()) * 16);
    body.extend_from_slice(&snap.seq.to_le_bytes());
    body.extend_from_slice(&snap.ts_ns.to_le_bytes());
    body.extend_from_slice(&(snap.bids.len() as u16).to_le_bytes());
    body.extend_from_slice(&(snap.asks.len() as u16).to_le_bytes());
    for lvl in &snap.bids {
        body.extend_from_slice(&lvl.price.to_le_bytes());
        body.extend_from_slice(&lvl.qty.to_le_bytes());
    }
    for lvl in &snap.asks {
        body.extend_from_slice(&lvl.price.to_le_bytes());
        body.extend_from_slice(&lvl.qty.to_le_bytes());
    }
    encode_frame(MsgType::Snapshot, snap.seq, &body)
}

fn encode_delta(delta: &BookDelta) -> Vec<u8> {
    let mut body = Vec::with_capacity(1 + 8 + 8 + 8 + 8);
    body.push(match delta.side {
        Side::Bid => 0,
        Side::Ask => 1,
    });
    body.extend_from_slice(&delta.price.to_le_bytes());
    body.extend_from_slice(&delta.qty.to_le_bytes());
    body.extend_from_slice(&delta.seq.to_le_bytes());
    body.extend_from_slice(&delta.ts_ns.to_le_bytes());
    encode_frame(MsgType::Delta, delta.seq, &body)
}

fn truncate_snapshot(mut snap: BookSnapshot, top_n: usize) -> BookSnapshot {
    snap.bids.sort_by(|a, b| b.price.cmp(&a.price));
    snap.asks.sort_by(|a, b| a.price.cmp(&b.price));
    snap.bids.truncate(top_n);
    snap.asks.truncate(top_n);
    snap
}

struct TopAggregator {
    engine: shared_book::MergeEngine,
    top_n: usize,
}

impl TopAggregator {
    async fn seed(matcher: &matcher::MatcherHandle, top_n: usize) -> Self {
        let mut engine = shared_book::MergeEngine::new("TOP");
        if let Ok(snap) = matcher.snapshot().await {
            engine.book.apply_snapshot(snap);
        }
        Self { engine, top_n }
    }

    fn apply_and_snapshot(&mut self, deltas: &[BookDelta]) -> BookSnapshot {
        let _ = self.engine.apply_deltas(deltas);
        let bids = collect_top(&self.engine.book.bids, true, self.top_n);
        let asks = collect_top(&self.engine.book.asks, false, self.top_n);
        BookSnapshot {
            bids,
            asks,
            seq: self.engine.book.seq,
            ts_ns: self.engine.book.ts_ns,
        }
    }
}

fn collect_top(
    side: &shared_book::BookSide,
    desc: bool,
    limit: usize,
) -> Vec<shared_book::PriceLevel> {
    let mut out = Vec::with_capacity(limit);
    if desc {
        for idx in (0..side.len()).rev().take(limit) {
            if let Some(lvl) = side.level(idx) {
                out.push(lvl);
            }
        }
    } else {
        for idx in 0..side.len().min(limit) {
            if let Some(lvl) = side.level(idx) {
                out.push(lvl);
            }
        }
    }
    out
}

fn apply_position(pos: &mut Position, exec: &ExecEvent) {
    let qty_signed = if matches!(exec.side, Side::Bid) {
        exec.qty
    } else {
        -exec.qty
    };
    let prior_qty = pos.qty;
    if pos.qty == 0 || pos.qty.signum() == qty_signed.signum() {
        let total_qty = (pos.qty.abs() + qty_signed.abs()) as f64;
        pos.avg_px = if total_qty > 0.0 {
            ((pos.avg_px * (pos.qty.abs() as f64))
                + (exec.price as f64 * (qty_signed.abs() as f64)))
                / total_qty
        } else {
            exec.price as f64
        };
    } else {
        let closing = qty_signed.abs().min(pos.qty.abs()) as f64;
        let pnl = (exec.price as f64 - pos.avg_px) * closing * (pos.qty.signum() as f64);
        pos.realized += pnl;
    }
    pos.qty = pos.qty.saturating_add(qty_signed);
    if pos.qty == 0 {
        pos.avg_px = 0.0;
    } else if prior_qty.signum() != 0 && prior_qty.signum() != pos.qty.signum() {
        pos.avg_px = exec.price as f64;
    }
    pos.last_mark = Some(exec.price as f64);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn funding_cashflows_conserve() {
        let accounts = AccountStore::new(1000, 500, &[String::from("SYM")]);
        {
            let mut guard = accounts.accounts.lock().await;
            let long_pos = Position {
                qty: 10,
                avg_px: 100.0,
                ..Position::default()
            };
            guard.insert(
                1,
                Account {
                    cash: 0.0,
                    positions: [("SYM".to_string(), long_pos)].into_iter().collect(),
                },
            );
            let short_pos = Position {
                qty: -10,
                avg_px: 100.0,
                ..Position::default()
            };
            guard.insert(
                2,
                Account {
                    cash: 0.0,
                    positions: [("SYM".to_string(), short_pos)].into_iter().collect(),
                },
            );
        }
        let (applied, net) = accounts.apply_funding("SYM", 100.0, 100.0).await;
        assert_eq!(applied, 2);
        assert!(net.abs() < 1e-6);
        let guard = accounts.accounts.lock().await;
        let long_cash = guard.get(&1).unwrap().cash;
        let short_cash = guard.get(&2).unwrap().cash;
        assert!((long_cash + short_cash).abs() < 1e-6);
        assert!(long_cash < 0.0 && short_cash > 0.0);
    }

    #[tokio::test]
    async fn aggregate_snapshot_includes_locked_and_free() {
        let accounts = AccountStore::new(1000, 500, &[String::from("SYM")]);
        {
            let mut guard = accounts.accounts.lock().await;
            let pos = Position {
                qty: 10,
                avg_px: 100.0,
                ..Position::default()
            };
            guard.insert(
                1,
                Account {
                    cash: 200.0,
                    positions: [("SYM".to_string(), pos)].into_iter().collect(),
                },
            );
        }
        let mut marks = HashMap::new();
        marks.insert("SYM".to_string(), 100.0);
        let agg = accounts.aggregate_snapshot(&marks).await;
        assert!((agg.total_notional - 1000.0).abs() < 1e-6);
        assert!((agg.locked_margin - 100.0).abs() < 1e-6);
        assert!((agg.maintenance_margin - 50.0).abs() < 1e-6);
        assert!(agg.free_margin > 0.0);
    }
}
