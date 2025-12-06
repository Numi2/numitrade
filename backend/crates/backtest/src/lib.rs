use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};

use anyhow::{anyhow, Result};
use chrono::{DateTime, NaiveDate, Utc};
use marketdata::{BarRecord, FlatFileClient, TradeRecord, PRICE_SCALE};
use matcher::{LimitOrder, OrderType, SimClock as MatcherClock, SimConfig, SimMatchEngine, Tif};
use rand::{rngs::StdRng, Rng, SeedableRng};
use serde::{Deserialize, Serialize};
use tokio::fs;
use tokio::io::AsyncWriteExt;
use tracing::info;

pub mod analytics;
pub mod runner;
pub mod strategy;
pub use runner::BacktestRunner;

/// Deterministic clock shared across the simulation so all components observe the same time.
#[derive(Clone, Default)]
pub struct SimClock {
    now_ns: Arc<AtomicU64>,
}

impl SimClock {
    pub fn new(ts_ns: u64) -> Self {
        Self {
            now_ns: Arc::new(AtomicU64::new(ts_ns)),
        }
    }

    pub fn set(&self, ts_ns: u64) {
        self.now_ns.store(ts_ns, Ordering::SeqCst);
    }

    pub fn now(&self) -> u64 {
        self.now_ns.load(Ordering::SeqCst)
    }
}

impl MatcherClock for SimClock {
    fn now_ns(&self) -> u64 {
        self.now()
    }
}

/// Execution model for fees and slippage.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FeeSlippageModel {
    pub fixed_fee: Option<f64>,
    pub bps_fee: Option<f64>,
    pub slippage_ticks: Option<i64>,
    pub linear_slippage_per_qty: Option<f64>,
}

impl Default for FeeSlippageModel {
    fn default() -> Self {
        Self {
            fixed_fee: None,
            bps_fee: None,
            slippage_ticks: Some(0),
            linear_slippage_per_qty: None,
        }
    }
}

/// Account state tracked during the simulation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountState {
    pub cash: f64,
    pub positions: HashMap<String, PositionState>,
    pub realized_pnl: f64,
}

impl AccountState {
    pub fn new(initial: f64) -> Self {
        Self {
            cash: initial,
            positions: HashMap::new(),
            realized_pnl: 0.0,
        }
    }

    fn equity(&self, marks: &HashMap<String, i64>) -> f64 {
        let mut eq = self.cash + self.realized_pnl;
        for (sym, pos) in &self.positions {
            if let Some(px) = marks.get(sym) {
                eq += pos.unrealized(*px);
            }
        }
        eq
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PositionState {
    pub qty: i64,
    pub avg_px: f64,
    pub last_mark: Option<i64>,
}

impl PositionState {
    pub fn unrealized(&self, mark_px: i64) -> f64 {
        if self.qty == 0 {
            return 0.0;
        }
        let mark = mark_px as f64;
        let sign = if self.qty > 0 { 1.0 } else { -1.0 };
        (mark - self.avg_px) * (self.qty.abs() as f64) * sign
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstrumentConfig {
    pub symbol: String,
    pub tick_size: i64,
    pub qty_step: i64,
    pub im_bps: u32,
    pub mm_bps: u32,
    pub funding_interval_secs: u64,
    pub funding_bps: i64,
}

impl InstrumentConfig {
    pub fn matcher_config(&self) -> SimConfig {
        SimConfig {
            max_qty: 1_000_000,
            max_notional: 100_000_000_000,
            price_guard_bps: Some(5_000),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum DataMode {
    Trades,
    Bars,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BacktestSpec {
    pub strategies: Vec<StrategySpec>,
    pub universe: Vec<InstrumentConfig>,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub data_mode: DataMode,
    pub initial_capital: f64,
    pub fee_slippage: FeeSlippageModel,
    pub rng_seed: Option<u64>,
    /// Explicit risk-free rate used for Sharpe-like metrics (annualized, fraction).
    #[serde(default)]
    pub risk_free_rate: f64,
    pub engine_version: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrategySpec {
    pub id: String,
    pub version: String,
    pub wasm_bytes: Option<Vec<u8>>,
    pub params: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrategyResult {
    pub id: String,
    pub version: String,
    pub trades: Vec<FillRecord>,
    pub equity_curve: Vec<EquityPoint>,
    pub return_series: Vec<analytics::ReturnPoint>,
    pub drawdowns: Vec<analytics::DrawdownPoint>,
    pub leverage: Vec<analytics::LeveragePoint>,
    pub metrics: analytics::BacktestMetrics,
    pub data_snapshot: Vec<DataSnapshot>,
    pub pnl_per_instrument: HashMap<String, f64>,
    pub rng_seed: Option<u64>,
    pub engine_version: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DataSnapshot {
    pub symbol: String,
    pub mode: DataMode,
    pub keys: Vec<String>,
    pub retrieved_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EquityPoint {
    pub ts_ns: u64,
    pub equity: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FillRecord {
    pub symbol: String,
    pub side: shared::Side,
    pub qty: i64,
    pub price: i64,
    pub ts_ns: u64,
}

/// BacktestDataStore wraps Massive flatfiles with local caching.
#[derive(Clone)]
pub enum BacktestDataStore {
    Massive {
        client: FlatFileClient,
        cache_dir: PathBuf,
    },
    Synthetic {
        bars: Arc<HashMap<String, Vec<BarRecord>>>,
        trades: Arc<HashMap<String, Vec<TradeRecord>>>,
    },
}

impl BacktestDataStore {
    pub async fn new(cfg: &marketdata::MassiveConfig, cache_dir: impl AsRef<Path>) -> Result<Self> {
        let client = FlatFileClient::new(cfg).await?;
        let cache_dir = cache_dir.as_ref().to_path_buf();
        fs::create_dir_all(&cache_dir).await?;
        Ok(Self::Massive { client, cache_dir })
    }

    /// Build a deterministic synthetic data store for the given spec.
    /// Prices are simple, monotonically increasing bars; safe for tests and offline runs.
    pub fn synthetic_from_spec(spec: &BacktestSpec) -> Self {
        let mut bars = HashMap::new();
        let trades = HashMap::new();
        let start_ns_i128 = spec.start.timestamp_nanos_opt().unwrap_or(0);
        let start_ns = start_ns_i128.max(0) as u64;
        let end_guess = spec
            .end
            .timestamp_nanos_opt()
            .unwrap_or(start_ns_i128 + 60_000_000_000);
        let end_ns = end_guess.max(start_ns_i128).max(0) as u64;
        for inst in &spec.universe {
            let base = 100.0 * PRICE_SCALE;
            let bar = BarRecord {
                symbol: inst.symbol.clone(),
                open: base as i64,
                high: (base * 1.01) as i64,
                low: (base * 0.99) as i64,
                close: (base * 1.001) as i64,
                volume: 1_000,
                start_ts: start_ns,
                end_ts: end_ns,
                exchange: None,
            };
            bars.insert(inst.symbol.clone(), vec![bar]);
        }
        Self::Synthetic {
            bars: Arc::new(bars),
            trades: Arc::new(trades),
        }
    }

    fn cache_path(cache_dir: &Path, key: &str) -> PathBuf {
        let escaped = key.replace('/', "_");
        cache_dir.join(escaped)
    }

    async fn cache_or_download(
        client: &FlatFileClient,
        cache_dir: &Path,
        key: &str,
    ) -> Result<PathBuf> {
        let path = Self::cache_path(cache_dir, key);
        if path.exists() {
            return Ok(path);
        }
        let mut stream = client.download_stream(key).await?;
        let mut file = fs::File::create(&path).await?;
        tokio::io::copy(&mut stream, &mut file).await?;
        file.flush().await?;
        Ok(path)
    }

    pub async fn load_trades(
        &self,
        symbol: &str,
        dates: &[NaiveDate],
    ) -> Result<(Vec<TradeRecord>, Vec<DataSnapshot>)> {
        match self {
            BacktestDataStore::Massive { client, cache_dir } => {
                let mut records = Vec::new();
                let mut snapshots = Vec::new();
                for date in dates {
                    let prefix = format!("stocks/trades/{date}/");
                    let files = client.list_flatfiles(&prefix).await?;
                    for file in files {
                        if !file.key.contains(symbol) {
                            continue;
                        }
                        let local_path =
                            Self::cache_or_download(client, cache_dir, &file.key).await?;
                        let mut rdr = csv::Reader::from_path(&local_path)?;
                        for row in rdr.deserialize::<RawTradeCsv>() {
                            let row = row?;
                            if row.symbol != symbol {
                                continue;
                            }
                            records.push(row.into_record());
                        }
                        snapshots.push(DataSnapshot {
                            symbol: symbol.to_string(),
                            mode: DataMode::Trades,
                            keys: vec![file.key.clone()],
                            retrieved_at: Utc::now(),
                        });
                    }
                }
                records.sort_by_key(|r| r.ts_ns);
                Ok((records, snapshots))
            }
            BacktestDataStore::Synthetic { trades, .. } => {
                let records = trades.get(symbol).cloned().unwrap_or_default();
                let snapshots = vec![DataSnapshot {
                    symbol: symbol.to_string(),
                    mode: DataMode::Trades,
                    keys: vec!["synthetic".into()],
                    retrieved_at: Utc::now(),
                }];
                Ok((records, snapshots))
            }
        }
    }

    pub async fn load_bars(
        &self,
        symbol: &str,
        dates: &[NaiveDate],
    ) -> Result<(Vec<BarRecord>, Vec<DataSnapshot>)> {
        match self {
            BacktestDataStore::Massive { client, cache_dir } => {
                let mut records = Vec::new();
                let mut snapshots = Vec::new();
                for date in dates {
                    let prefix = format!("stocks/bars/1m/{date}/");
                    let files = client.list_flatfiles(&prefix).await?;
                    for file in files {
                        if !file.key.contains(symbol) {
                            continue;
                        }
                        let local_path =
                            Self::cache_or_download(client, cache_dir, &file.key).await?;
                        let mut rdr = csv::Reader::from_path(&local_path)?;
                        for row in rdr.deserialize::<RawBarCsv>() {
                            let row = row?;
                            if row.symbol != symbol {
                                continue;
                            }
                            records.push(row.into_record());
                        }
                        snapshots.push(DataSnapshot {
                            symbol: symbol.to_string(),
                            mode: DataMode::Bars,
                            keys: vec![file.key.clone()],
                            retrieved_at: Utc::now(),
                        });
                    }
                }
                records.sort_by_key(|r| r.start_ts);
                Ok((records, snapshots))
            }
            BacktestDataStore::Synthetic { bars, .. } => {
                let records = bars.get(symbol).cloned().unwrap_or_else(|| {
                    vec![BarRecord {
                        symbol: symbol.to_string(),
                        open: 0,
                        high: 0,
                        low: 0,
                        close: 0,
                        volume: 0,
                        start_ts: 0,
                        end_ts: 0,
                        exchange: None,
                    }]
                });
                let snapshots = vec![DataSnapshot {
                    symbol: symbol.to_string(),
                    mode: DataMode::Bars,
                    keys: vec!["synthetic".into()],
                    retrieved_at: Utc::now(),
                }];
                Ok((records, snapshots))
            }
        }
    }
}

#[derive(Deserialize)]
struct RawTradeCsv {
    symbol: String,
    price: f64,
    size: i64,
    #[serde(rename = "ts", alias = "timestamp", alias = "ts_ns")]
    ts_ns: u64,
    #[serde(default)]
    exchange: Option<String>,
}

impl RawTradeCsv {
    fn into_record(self) -> TradeRecord {
        TradeRecord {
            symbol: self.symbol,
            price: (self.price * PRICE_SCALE).round() as i64,
            size: self.size,
            ts_ns: self.ts_ns,
            exchange: self.exchange,
        }
    }
}

#[derive(Deserialize)]
struct RawBarCsv {
    symbol: String,
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    volume: f64,
    #[serde(rename = "start", alias = "start_ts")]
    start_ts: u64,
    #[serde(rename = "end", alias = "end_ts")]
    end_ts: Option<u64>,
    #[serde(default)]
    exchange: Option<String>,
}

impl RawBarCsv {
    fn into_record(self) -> BarRecord {
        BarRecord {
            symbol: self.symbol,
            open: (self.open * PRICE_SCALE).round() as i64,
            high: (self.high * PRICE_SCALE).round() as i64,
            low: (self.low * PRICE_SCALE).round() as i64,
            close: (self.close * PRICE_SCALE).round() as i64,
            volume: self.volume as u64,
            start_ts: self.start_ts,
            end_ts: self.end_ts.unwrap_or(self.start_ts),
            exchange: self.exchange,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum HistoricalEvent {
    Trade(TradeRecord),
    Bar(BarRecord),
}

/// Deterministic simulator with per-instrument matcher and account ledger.
pub struct SimEngine {
    clock: SimClock,
    accounts: HashMap<String, AccountState>,
    instruments: HashMap<String, InstrumentConfig>,
    matchers: HashMap<String, SimMatchEngine<SimClock>>,
    marks: HashMap<String, i64>,
    fills: Vec<FillRecord>,
    fee_model: FeeSlippageModel,
    /// Seeded RNG controlling slippage jitter; deterministic per `rng_seed`.
    rng: StdRng,
    pnl_by_symbol: HashMap<String, f64>,
}

pub struct SimOrderRequest {
    pub account: String,
    pub symbol: String,
    pub side: shared::Side,
    pub qty: i64,
    pub price: Option<i64>,
    pub tif: Tif,
    pub order_type: OrderType,
}

impl SimEngine {
    pub fn new(
        accounts: &[String],
        initial_capital: f64,
        instruments: Vec<InstrumentConfig>,
        clock: SimClock,
        fee_model: FeeSlippageModel,
        rng_seed: u64,
    ) -> Self {
        let mut account_map = HashMap::new();
        for id in accounts {
            account_map.insert(id.clone(), AccountState::new(initial_capital));
        }
        let mut matchers = HashMap::new();
        let mut inst_map = HashMap::new();
        for inst in instruments {
            let cfg = inst.matcher_config();
            matchers.insert(
                inst.symbol.clone(),
                SimMatchEngine::new(cfg, clock.clone(), inst.symbol.clone()),
            );
            inst_map.insert(inst.symbol.clone(), inst);
        }
        Self {
            clock,
            accounts: account_map,
            instruments: inst_map,
            matchers,
            marks: HashMap::new(),
            fills: Vec::new(),
            fee_model,
            rng: StdRng::seed_from_u64(rng_seed),
            pnl_by_symbol: HashMap::new(),
        }
    }

    pub fn apply_event(&mut self, event: HistoricalEvent) {
        match event {
            HistoricalEvent::Trade(tr) => {
                self.clock.set(tr.ts_ns);
                self.marks.insert(tr.symbol.clone(), tr.price);
                self.check_liquidations();
            }
            HistoricalEvent::Bar(bar) => {
                self.clock.set(bar.end_ts);
                self.marks.insert(bar.symbol.clone(), bar.close);
                self.check_liquidations();
            }
        }
    }

    pub fn submit_order(&mut self, req: SimOrderRequest) -> Result<()> {
        let inst = self
            .instruments
            .get(&req.symbol)
            .ok_or_else(|| anyhow!("unknown symbol {}", req.symbol))?
            .clone();
        let marks = self.marks.clone();
        let acc = self
            .accounts
            .get(&req.account)
            .ok_or_else(|| anyhow!("unknown account {}", req.account))?
            .clone();
        let mark_px = marks
            .get(&req.symbol)
            .copied()
            .unwrap_or(req.price.unwrap_or(inst.tick_size));
        let notional = (req.qty.abs() as f64) * (mark_px as f64);
        let im_req = notional * (inst.im_bps as f64) / 10_000.0;
        if acc.equity(&marks) < im_req {
            return Err(anyhow!("insufficient margin for order"));
        }

        let matcher = self
            .matchers
            .get_mut(&req.symbol)
            .ok_or_else(|| anyhow!("unknown matcher for {}", req.symbol))?;
        let mut order = LimitOrder {
            side: if req.side == shared::Side::Bid {
                shared_book::Side::Bid
            } else {
                shared_book::Side::Ask
            },
            price: req.price.unwrap_or(mark_px),
            qty: req.qty,
            order_type: req.order_type,
            tif: req.tif,
            client_id: 0,
            trader: 0,
            tp: None,
            sl: None,
            reduce_only: false,
        };
        if req.tif == Tif::Ioc {
            order.order_type = req.order_type;
        }
        let res = matcher.submit(order, None);
        for exec in res.execs {
            self.record_fill(&req.account, &req.symbol, &exec);
        }
        Ok(())
    }

    fn record_fill(&mut self, account: &str, symbol: &str, exec: &matcher::ExecEvent) {
        let acc = self
            .accounts
            .get_mut(account)
            .expect("account exists for fill");
        let pos = acc.positions.entry(symbol.to_string()).or_default();
        let signed_qty = if exec.side == shared_book::Side::Bid {
            exec.qty
        } else {
            -exec.qty
        };
        let new_qty = pos.qty + signed_qty;
        let trade_px = exec.price as f64;
        if pos.qty == 0 {
            pos.avg_px = trade_px;
        } else if pos.qty.signum() == signed_qty.signum() {
            let total_qty = (pos.qty.abs() + exec.qty) as f64;
            pos.avg_px =
                (pos.avg_px * (pos.qty.abs() as f64) + trade_px * (exec.qty as f64)) / total_qty;
        } else {
            let realized =
                (trade_px - pos.avg_px) * (signed_qty.abs() as f64) * pos.qty.signum() as f64;
            acc.realized_pnl += realized;
            acc.cash += realized;
            *self.pnl_by_symbol.entry(symbol.to_string()).or_insert(0.0) += realized;
        }
        pos.qty = new_qty;
        pos.last_mark = Some(exec.price);

        let mut fill_price = exec.price;
        if let Some(ticks) = self.fee_model.slippage_ticks {
            if ticks != 0 {
                if signed_qty > 0 {
                    fill_price = fill_price.saturating_add(ticks);
                } else {
                    fill_price = fill_price.saturating_sub(ticks);
                }
            }
        }
        if let Some(linear) = self.fee_model.linear_slippage_per_qty {
            let jitter: i64 = if self.fee_model.slippage_ticks.is_some() {
                self.rng.gen_range(-1..=1)
            } else {
                0
            };
            let extra = ((exec.qty as f64) * linear).round() as i64 + jitter;
            fill_price = fill_price.saturating_add(extra);
        }
        let notional = (fill_price as f64) * (exec.qty.abs() as f64);
        let mut fee = 0.0;
        if let Some(fixed) = self.fee_model.fixed_fee {
            fee += fixed;
        }
        if let Some(bps) = self.fee_model.bps_fee {
            fee += notional * (bps / 10_000.0);
        }
        acc.cash -= fee;
        *self.pnl_by_symbol.entry(symbol.to_string()).or_insert(0.0) -= fee;

        self.fills.push(FillRecord {
            symbol: symbol.to_string(),
            side: if exec.side == shared_book::Side::Bid {
                shared::Side::Bid
            } else {
                shared::Side::Ask
            },
            qty: exec.qty,
            price: fill_price,
            ts_ns: exec.ts_ns,
        });
    }

    fn check_liquidations(&mut self) {
        let marks = self.marks.clone();
        let mut actions = Vec::new();
        for (account_id, account) in self.accounts.iter() {
            let equity = account.equity(&marks);
            for (sym, pos) in account.positions.clone() {
                let inst = match self.instruments.get(&sym) {
                    Some(i) => i,
                    None => continue,
                };
                let mark_px = match marks.get(&sym) {
                    Some(px) => *px,
                    None => continue,
                };
                let notional = (pos.qty.abs() as f64) * (mark_px as f64);
                let mm_req = notional * (inst.mm_bps as f64) / 10_000.0;
                if equity < mm_req && pos.qty != 0 {
                    let signed_qty = -pos.qty;
                    actions.push((account_id.clone(), sym.clone(), signed_qty, mark_px));
                }
            }
        }
        for (account_id, sym, signed_qty, mark_px) in actions {
            let tif = Tif::Ioc;
            let order_type = OrderType::Market;
            let _ = self.submit_order(SimOrderRequest {
                account: account_id,
                symbol: sym,
                side: if signed_qty > 0 {
                    shared::Side::Bid
                } else {
                    shared::Side::Ask
                },
                qty: signed_qty.abs(),
                price: Some(mark_px),
                tif,
                order_type,
            });
        }
    }

    pub fn equity_curve(&self) -> Vec<EquityPoint> {
        let mut out = Vec::new();
        let ts = self.clock.now();
        let marks = &self.marks;
        for (account_id, acc) in &self.accounts {
            let eq = acc.equity(marks);
            out.push(EquityPoint {
                ts_ns: ts,
                equity: eq,
            });
            info!(%account_id, %eq, "equity_snapshot");
        }
        out
    }

    pub fn fills(&self) -> &[FillRecord] {
        &self.fills
    }

    pub fn clock(&self) -> SimClock {
        self.clock.clone()
    }

    pub fn positions(&self) -> Vec<(String, PositionState)> {
        let mut out = Vec::new();
        for acc in self.accounts.values() {
            for (sym, pos) in &acc.positions {
                out.push((sym.clone(), pos.clone()));
            }
        }
        out
    }

    pub fn portfolio_point(&self) -> (EquityPoint, analytics::LeveragePoint) {
        let ts_ns = self.clock.now();
        let mut equity_total = 0.0;
        for acc in self.accounts.values() {
            equity_total += acc.equity(&self.marks);
        }
        let mut gross_exposure = 0.0;
        for (sym, pos) in self.positions() {
            if let Some(mark) = self.marks.get(&sym) {
                gross_exposure += (pos.qty.abs() as f64) * (*mark as f64);
            }
        }
        let leverage = if equity_total.abs() < 1e-9 {
            0.0
        } else {
            gross_exposure / equity_total.abs()
        };
        (
            EquityPoint {
                ts_ns,
                equity: equity_total,
            },
            analytics::LeveragePoint {
                ts_ns,
                gross_exposure,
                leverage,
            },
        )
    }

    pub fn pnl_per_instrument(&self) -> HashMap<String, f64> {
        let mut out = self.pnl_by_symbol.clone();
        for (sym, pos) in self.positions() {
            if let Some(mark) = self.marks.get(&sym) {
                let unrealized = pos.unrealized(*mark);
                *out.entry(sym.clone()).or_insert(0.0) += unrealized;
            }
        }
        out
    }
}

/// Merge and sort historical events from multiple symbols.
pub fn merge_events(
    trades: HashMap<String, Vec<TradeRecord>>,
    bars: HashMap<String, Vec<BarRecord>>,
    mode: DataMode,
) -> Vec<HistoricalEvent> {
    let mut combined: Vec<(u64, HistoricalEvent)> = Vec::new();
    match mode {
        DataMode::Trades => {
            for (_sym, list) in trades {
                for rec in list {
                    combined.push((rec.ts_ns, HistoricalEvent::Trade(rec)));
                }
            }
        }
        DataMode::Bars => {
            for (_sym, list) in bars {
                for rec in list {
                    combined.push((rec.end_ts, HistoricalEvent::Bar(rec)));
                }
            }
        }
    }
    combined.sort_by_key(|(ts, _)| *ts);
    combined.into_iter().map(|(_, ev)| ev).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merge_orders_events_ordered() {
        let mut trades = HashMap::new();
        trades.insert(
            "A".to_string(),
            vec![
                TradeRecord {
                    symbol: "A".into(),
                    price: 10,
                    size: 1,
                    ts_ns: 2,
                    exchange: None,
                },
                TradeRecord {
                    symbol: "A".into(),
                    price: 11,
                    size: 1,
                    ts_ns: 1,
                    exchange: None,
                },
            ],
        );
        let events = merge_events(trades, HashMap::new(), DataMode::Trades);
        let ts: Vec<u64> = events
            .iter()
            .map(|e| match e {
                HistoricalEvent::Trade(t) => t.ts_ns,
                HistoricalEvent::Bar(b) => b.end_ts,
            })
            .collect();
        assert_eq!(ts, vec![1, 2]);
    }

    #[test]
    fn sim_engine_applies_liquidation() {
        let clock = SimClock::new(0);
        let mut engine = SimEngine::new(
            &["acct".into()],
            100.0,
            vec![InstrumentConfig {
                symbol: "A".into(),
                tick_size: 1,
                qty_step: 1,
                im_bps: 500,
                mm_bps: 500,
                funding_interval_secs: 3600,
                funding_bps: 0,
            }],
            clock,
            FeeSlippageModel::default(),
            1,
        );
        engine
            .submit_order(SimOrderRequest {
                account: "acct".into(),
                symbol: "A".into(),
                side: shared::Side::Bid,
                qty: 1,
                price: Some(100),
                tif: Tif::Gtc,
                order_type: OrderType::Limit,
            })
            .unwrap();
        // price drop should trigger liquidation when marked low
        engine.apply_event(HistoricalEvent::Trade(TradeRecord {
            symbol: "A".into(),
            price: 1,
            size: 1,
            ts_ns: 1,
            exchange: None,
        }));
        let positions = engine.positions();
        let pos = positions.iter().find(|(s, _)| s == "A");
        assert!(pos.is_none() || pos.unwrap().1.qty == 0);
    }

    #[test]
    fn deterministic_slippage_with_seed_is_reproducible() {
        let clock = SimClock::new(0);
        let fee_model = FeeSlippageModel {
            fixed_fee: None,
            bps_fee: None,
            slippage_ticks: Some(1),
            linear_slippage_per_qty: Some(1.0),
        };
        let instruments = vec![InstrumentConfig {
            symbol: "A".into(),
            tick_size: 1,
            qty_step: 1,
            im_bps: 100,
            mm_bps: 100,
            funding_interval_secs: 3600,
            funding_bps: 0,
        }];
        let mut engine_a = SimEngine::new(
            &["acct".into()],
            1_000.0,
            instruments.clone(),
            clock.clone(),
            fee_model.clone(),
            7,
        );
        let mut engine_b =
            SimEngine::new(&["acct".into()], 1_000.0, instruments, clock, fee_model, 7);
        let exec = matcher::ExecEvent {
            order_id: 1,
            client_id: 1,
            trader: 1,
            side: shared_book::Side::Bid,
            order_type: OrderType::Limit,
            tif: Tif::Gtc,
            price: 100,
            qty: 2,
            seq: 1,
            ts_ns: 1,
        };
        engine_a.record_fill("acct", "A", &exec);
        engine_b.record_fill("acct", "A", &exec);
        assert_eq!(engine_a.fills()[0].price, engine_b.fills()[0].price);
    }

    #[test]
    fn pnl_and_metrics_reflect_simple_round_trip() {
        let clock = SimClock::new(0);
        let instruments = vec![InstrumentConfig {
            symbol: "A".into(),
            tick_size: 1,
            qty_step: 1,
            im_bps: 100,
            mm_bps: 100,
            funding_interval_secs: 3600,
            funding_bps: 0,
        }];
        let mut engine = SimEngine::new(
            &["acct".into()],
            1_000.0,
            instruments,
            clock.clone(),
            FeeSlippageModel::default(),
            11,
        );

        let (eq0, lev0) = engine.portfolio_point();
        let mut equity_series = vec![eq0];
        let mut leverage_series = vec![lev0];

        engine.apply_event(HistoricalEvent::Trade(TradeRecord {
            symbol: "A".into(),
            price: 100,
            size: 1,
            ts_ns: 1,
            exchange: None,
        }));
        let buy = matcher::ExecEvent {
            order_id: 1,
            client_id: 1,
            trader: 1,
            side: shared_book::Side::Bid,
            order_type: OrderType::Limit,
            tif: Tif::Gtc,
            price: 100,
            qty: 1,
            seq: 1,
            ts_ns: 1,
        };
        engine.record_fill("acct", "A", &buy);
        let (eq1, lev1) = engine.portfolio_point();
        equity_series.push(eq1);
        leverage_series.push(lev1);

        engine.apply_event(HistoricalEvent::Trade(TradeRecord {
            symbol: "A".into(),
            price: 110,
            size: 1,
            ts_ns: 2,
            exchange: None,
        }));
        let sell = matcher::ExecEvent {
            order_id: 2,
            client_id: 1,
            trader: 1,
            side: shared_book::Side::Ask,
            order_type: OrderType::Limit,
            tif: Tif::Gtc,
            price: 110,
            qty: 1,
            seq: 2,
            ts_ns: 2,
        };
        engine.record_fill("acct", "A", &sell);
        let (eq2, lev2) = engine.portfolio_point();
        equity_series.push(eq2);
        leverage_series.push(lev2);

        let analytics = analytics::compute_analytics(
            &equity_series,
            &leverage_series,
            engine.fills(),
            &engine.pnl_per_instrument(),
            0.0,
        );
        let pnl = analytics
            .metrics
            .pnl_per_instrument
            .get("A")
            .copied()
            .unwrap_or(0.0);
        assert!((pnl - 10.0).abs() < 1e-6);
        assert!(analytics.metrics.total_return > 0.009);
        assert!(analytics.metrics.time_in_market > 0.2);
        assert!(analytics.metrics.max_leverage >= 0.09);
    }
}
