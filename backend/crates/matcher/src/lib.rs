use anyhow::{anyhow, Result};
use blake3::Hasher as Blake3;
use serde::{Deserialize, Serialize};
use shared_book::{compute_crc, BookDelta, BookSnapshot, MergeEngine, PriceLevel, Side};
use std::collections::HashMap;
use std::sync::Arc;
use std::{
    env,
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
};
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, oneshot};
use tracing::{info, warn};

const CHANNEL_DEPTH: usize = 1024;
#[allow(dead_code)]
const DEFAULT_WAL_PATH: &str = "data/wal.log";
#[allow(dead_code)]
const DEFAULT_SNAPSHOT_PATH: &str = "data/snapshot.bin";
const DEFAULT_SNAPSHOT_EVERY: u64 = 1_000;
const DEFAULT_MAX_QTY: i64 = 1_000_000;
const DEFAULT_MAX_NOTIONAL: i128 = 100_000_000_000;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum OrderType {
    Limit = 1,
    Market = 2,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum Tif {
    Gtc = 1,
    Ioc = 2,
    Fok = 3,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct LimitOrder {
    pub side: Side,
    pub price: i64,
    pub qty: i64,
    pub order_type: OrderType,
    pub tif: Tif,
    pub client_id: u64,
    pub trader: u64,
    pub tp: Option<i64>,
    pub sl: Option<i64>,
    pub reduce_only: bool,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub enum RejectReason {
    CommandQueueFull = 1,
    DeltaQueueFull = 2,
    InvalidQty = 3,
    Risk = 4,
    PersistenceFailed = 5,
    InsufficientLiquidity = 6,
    InvalidPrice = 7,
    PriceGuard = 8,
    ReduceOnly = 9,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderAck {
    pub accepted: bool,
    pub seq: u64,
    pub order_id: u64,
    pub reason: Option<RejectReason>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecEvent {
    pub order_id: u64,
    pub client_id: u64,
    pub trader: u64,
    pub side: Side,
    pub order_type: OrderType,
    pub tif: Tif,
    pub price: i64,
    pub qty: i64,
    pub seq: u64,
    pub ts_ns: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubmitResult {
    pub ack: OrderAck,
    pub execs: Vec<ExecEvent>,
}

/// Optional external mark/price source. Implemented by gateway or oracle adapter.
pub trait PriceOracle: Send + Sync {
    /// Returns a mark price in the same integer scale as book prices.
    fn mark_price(&self) -> Option<i64>;
}

#[derive(Debug, Clone)]
struct OrderState {
    side: Side,
    price: i64,
    leaves_qty: i64,
    _client_id: u64,
    _trader: u64,
    _tp: Option<i64>,
    _sl: Option<i64>,
    _tif: Tif,
}

#[derive(Debug)]
enum MatchCommand {
    Submit(LimitOrder, oneshot::Sender<SubmitResult>),
    Cancel(u64, oneshot::Sender<OrderAck>),
    Replace(u64, LimitOrder, oneshot::Sender<SubmitResult>),
    CancelAll(oneshot::Sender<CancelAllResult>),
    Snapshot(oneshot::Sender<BookSnapshot>),
}

#[derive(Clone)]
pub struct MatcherHandle {
    tx: mpsc::Sender<MatchCommand>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CancelAllResult {
    pub cancelled: u64,
    pub reason: Option<RejectReason>,
}

impl MatcherHandle {
    pub async fn submit(&self, order: LimitOrder) -> Result<SubmitResult> {
        let (tx, rx) = oneshot::channel();
        match self.tx.try_send(MatchCommand::Submit(order, tx)) {
            Ok(()) => Ok(rx.await?),
            Err(TrySendError::Full(_)) => Ok(SubmitResult {
                ack: OrderAck {
                    accepted: false,
                    seq: 0,
                    order_id: 0,
                    reason: Some(RejectReason::CommandQueueFull),
                },
                execs: Vec::new(),
            }),
            Err(TrySendError::Closed(_)) => Err(anyhow!("matcher offline")),
        }
    }

    pub async fn snapshot(&self) -> Result<BookSnapshot> {
        let (tx, rx) = oneshot::channel();
        self.tx.send(MatchCommand::Snapshot(tx)).await?;
        Ok(rx.await?)
    }

    pub async fn cancel(&self, order_id: u64) -> Result<OrderAck> {
        let (tx, rx) = oneshot::channel();
        match self.tx.try_send(MatchCommand::Cancel(order_id, tx)) {
            Ok(()) => Ok(rx.await?),
            Err(TrySendError::Full(_)) => Ok(OrderAck {
                accepted: false,
                seq: 0,
                order_id,
                reason: Some(RejectReason::CommandQueueFull),
            }),
            Err(TrySendError::Closed(_)) => Err(anyhow!("matcher offline")),
        }
    }

    pub async fn replace(&self, order_id: u64, order: LimitOrder) -> Result<SubmitResult> {
        let (tx, rx) = oneshot::channel();
        match self.tx.try_send(MatchCommand::Replace(order_id, order, tx)) {
            Ok(()) => Ok(rx.await?),
            Err(TrySendError::Full(_)) => Ok(SubmitResult {
                ack: OrderAck {
                    accepted: false,
                    seq: 0,
                    order_id,
                    reason: Some(RejectReason::CommandQueueFull),
                },
                execs: Vec::new(),
            }),
            Err(TrySendError::Closed(_)) => Err(anyhow!("matcher offline")),
        }
    }

    pub async fn cancel_all(&self) -> Result<CancelAllResult> {
        let (tx, rx) = oneshot::channel();
        match self.tx.try_send(MatchCommand::CancelAll(tx)) {
            Ok(()) => Ok(rx.await?),
            Err(TrySendError::Full(_)) => Ok(CancelAllResult {
                cancelled: 0,
                reason: Some(RejectReason::CommandQueueFull),
            }),
            Err(TrySendError::Closed(_)) => Err(anyhow!("matcher offline")),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Config {
    wal_path: PathBuf,
    snapshot_path: PathBuf,
    snapshot_every: u64,
    max_qty: i64,
    max_notional: i128,
    price_guard_bps: Option<u32>,
}

impl Config {
    pub fn from_env(symbol: &str) -> Self {
        let wal_path = env::var("WAL_PATH").unwrap_or_else(|_| format!("data/{symbol}-wal.log"));
        let snapshot_path =
            env::var("SNAPSHOT_PATH").unwrap_or_else(|_| format!("data/{symbol}-snapshot.bin"));
        let snapshot_every = env::var("SNAPSHOT_EVERY")
            .ok()
            .and_then(|s| s.parse().ok())
            .filter(|v| *v > 0)
            .unwrap_or(DEFAULT_SNAPSHOT_EVERY);
        let max_qty = env::var("MAX_QTY")
            .ok()
            .and_then(|s| s.parse().ok())
            .filter(|v: &i64| *v > 0)
            .unwrap_or(DEFAULT_MAX_QTY);
        let max_notional = env::var("MAX_NOTIONAL")
            .ok()
            .and_then(|s| s.parse().ok())
            .filter(|v: &i128| *v > 0)
            .unwrap_or(DEFAULT_MAX_NOTIONAL);
        let price_guard_bps = env::var("PRICE_GUARD_BPS")
            .ok()
            .and_then(|s| s.parse().ok())
            .filter(|v: &u32| *v > 0);
        Self {
            wal_path: PathBuf::from(wal_path),
            snapshot_path: PathBuf::from(snapshot_path),
            snapshot_every,
            max_qty,
            max_notional,
            price_guard_bps,
        }
    }
}

#[derive(Debug)]
pub struct RestoreState {
    pub engine: MergeEngine,
    pub next_seq: u64,
}

pub fn spawn(
    symbol: impl Into<String>,
) -> (
    MatcherHandle,
    mpsc::Receiver<BookDelta>,
    mpsc::Receiver<ExecEvent>,
) {
    let symbol = symbol.into();
    let cfg = Config::from_env(&symbol);
    spawn_with_config_and_oracle(symbol, cfg, None)
}

/// Spawn a matcher with an explicit configuration, enabling callers to supply
/// pre-validated settings instead of relying on env-only configuration.
pub fn spawn_with_config(
    symbol: impl Into<String>,
    cfg: Config,
) -> (
    MatcherHandle,
    mpsc::Receiver<BookDelta>,
    mpsc::Receiver<ExecEvent>,
) {
    spawn_with_config_and_oracle(symbol, cfg, None)
}

/// Spawn a matcher with explicit configuration and an optional price oracle.
pub fn spawn_with_config_and_oracle(
    symbol: impl Into<String>,
    cfg: Config,
    oracle: Option<Arc<dyn PriceOracle>>,
) -> (
    MatcherHandle,
    mpsc::Receiver<BookDelta>,
    mpsc::Receiver<ExecEvent>,
) {
    let symbol = symbol.into();
    let (cmd_tx, mut cmd_rx) = mpsc::channel::<MatchCommand>(CHANNEL_DEPTH);
    let (delta_tx, delta_rx) = mpsc::channel::<BookDelta>(CHANNEL_DEPTH);
    let (exec_tx, exec_rx) = mpsc::channel::<ExecEvent>(CHANNEL_DEPTH);
    let cfg_clone = cfg.clone();
    let oracle = oracle.clone();

    tokio::spawn(async move {
        let mut engine = MergeEngine::new(symbol.clone());
        let mut seq: u64 = 1;
        let mut order_id: u64 = 1;
        let mut orders: HashMap<u64, OrderState> = HashMap::new();

        match restore_state(&cfg_clone, &symbol) {
            Ok(restored) => {
                seq = restored.next_seq;
                engine = restored.engine;
            }
            Err(err) => {
                warn!("state restore failed: {err}");
            }
        }

        let mut wal = WalWriter::open(&cfg_clone.wal_path)
            .or_else(|_| WalWriter::create(&cfg_clone.wal_path))
            .expect("wal open");
        let mut snapshotter = Snapshotter::new(
            cfg_clone.snapshot_path.clone(),
            cfg_clone.snapshot_every,
            SnapshotMeta::from_config(&cfg_clone, &symbol),
        );

        info!(seq, "matcher started for {symbol}");
        let mut applied: u64 = 0;
        let mut rejected_risk: u64 = 0;
        let mut rejected_price_guard: u64 = 0;
        let mut wal_fail: u64 = 0;
        let mut snapshots: u64 = 0;

        while let Some(cmd) = cmd_rx.recv().await {
            match cmd {
                MatchCommand::Submit(order, reply) => {
                    let mut ack = OrderAck {
                        accepted: false,
                        seq,
                        order_id,
                        reason: None,
                    };
                    let mut execs: Vec<ExecEvent> = Vec::new();

                    if let Some(reason) = risk_check(&cfg_clone, &order) {
                        if reason == RejectReason::Risk {
                            rejected_risk += 1;
                        }
                        ack.reason = Some(reason);
                        let _ = reply.send(SubmitResult { ack, execs });
                        continue;
                    }

                    if let Some(guard) = cfg_clone.price_guard_bps {
                        if let Some(reason) =
                            price_guard_check(&engine.book, oracle.as_ref(), &order, guard)
                        {
                            if reason == RejectReason::PriceGuard {
                                rejected_price_guard += 1;
                            }
                            ack.reason = Some(reason);
                            let _ = reply.send(SubmitResult { ack, execs });
                            continue;
                        }
                    }

                    let limit_price = match order.order_type {
                        OrderType::Limit => order.price,
                        OrderType::Market => {
                            if order.side == Side::Bid {
                                i64::MAX / 4
                            } else {
                                i64::MIN / 4
                            }
                        }
                    };
                    if matches!(order.tif, Tif::Fok) {
                        let available = available_liquidity(&engine.book, order.side, limit_price);
                        if available < order.qty.abs() {
                            ack.reason = Some(RejectReason::InsufficientLiquidity);
                            let _ = reply.send(SubmitResult { ack, execs });
                            continue;
                        }
                    }

                    let ts_ns = current_time_ns();
                    let (deltas, exec_list, leaves) =
                        match_and_apply(&mut engine.book, &order, ack.order_id, seq, ts_ns);
                    execs.extend(exec_list);

                    if let Err(reason) = persist_and_fanout(&mut wal, &delta_tx, &deltas) {
                        wal_fail += 1;
                        ack.reason = Some(reason);
                        let _ = reply.send(SubmitResult { ack, execs });
                        continue;
                    }

                    if order.tif == Tif::Gtc && leaves > 0 {
                        orders.insert(
                            ack.order_id,
                            OrderState {
                                side: order.side,
                                price: limit_price,
                                leaves_qty: leaves,
                                _client_id: order.client_id,
                                _trader: order.trader,
                                _tp: order.tp,
                                _sl: order.sl,
                                _tif: order.tif,
                            },
                        );
                    }

                    for ev in &execs {
                        let _ = exec_tx.try_send(ev.clone());
                    }

                    if let Some(last) = deltas.last() {
                        seq = last.seq + 1;
                    } else {
                        seq += 1;
                    }
                    applied += deltas.len() as u64;
                    ack.accepted = true;
                    ack.seq = seq.saturating_sub(1);
                    let _ = reply.send(SubmitResult {
                        ack: ack.clone(),
                        execs,
                    });
                    if applied % snapshotter.every == 0 {
                        if let Err(err) = snapshotter.write_snapshot(&engine.book) {
                            warn!("snapshot write failed: {err}");
                        } else if let Err(err) = wal.reset() {
                            warn!("wal reset failed: {err}");
                        } else {
                            snapshots += 1;
                        }
                    }
                    order_id += 1;
                }
                MatchCommand::Cancel(id, reply) => {
                    let mut ack = OrderAck {
                        accepted: false,
                        seq,
                        order_id: id,
                        reason: Some(RejectReason::InvalidQty),
                    };
                    if let Some(state) = orders.remove(&id) {
                        let current = if state.side == Side::Bid {
                            level_qty(&engine.book.bids, state.price)
                        } else {
                            level_qty(&engine.book.asks, state.price)
                        };
                        let new_qty = current.saturating_sub(state.leaves_qty);
                        let delta = BookDelta {
                            side: state.side,
                            price: state.price,
                            qty: new_qty,
                            seq,
                            ts_ns: current_time_ns(),
                        };
                        if let Err(reason) =
                            persist_and_fanout(&mut wal, &delta_tx, std::slice::from_ref(&delta))
                        {
                            ack.reason = Some(reason);
                        } else {
                            engine.book.apply_delta(&delta);
                            seq = delta.seq + 1;
                            ack.accepted = true;
                            ack.reason = None;
                        }
                    }
                    let _ = reply.send(ack);
                }
                MatchCommand::Replace(id, order, reply) => {
                    // cancel old if exists, then submit new with same client_id
                    let _ = orders.remove(&id);
                    let mut ack = OrderAck {
                        accepted: false,
                        seq,
                        order_id: id,
                        reason: None,
                    };
                    let mut execs: Vec<ExecEvent> = Vec::new();
                    if let Some(reason) = risk_check(&cfg_clone, &order) {
                        ack.reason = Some(reason);
                        let _ = reply.send(SubmitResult { ack, execs });
                        continue;
                    }
                    if let Some(guard) = cfg_clone.price_guard_bps {
                        if let Some(reason) =
                            price_guard_check(&engine.book, oracle.as_ref(), &order, guard)
                        {
                            ack.reason = Some(reason);
                            let _ = reply.send(SubmitResult { ack, execs });
                            continue;
                        }
                    }
                    let ts_ns = current_time_ns();
                    let (deltas, exec_list, leaves) =
                        match_and_apply(&mut engine.book, &order, id, seq, ts_ns);
                    execs.extend(exec_list);
                    if let Err(reason) = persist_and_fanout(&mut wal, &delta_tx, &deltas) {
                        ack.reason = Some(reason);
                        let _ = reply.send(SubmitResult { ack, execs });
                        continue;
                    }
                    if order.tif == Tif::Gtc && leaves > 0 {
                        let book_price = match order.order_type {
                            OrderType::Limit => order.price,
                            OrderType::Market => {
                                if order.side == Side::Bid {
                                    i64::MAX / 4
                                } else {
                                    i64::MIN / 4
                                }
                            }
                        };
                        orders.insert(
                            id,
                            OrderState {
                                side: order.side,
                                price: book_price,
                                leaves_qty: leaves,
                                _client_id: order.client_id,
                                _trader: order.trader,
                                _tp: order.tp,
                                _sl: order.sl,
                                _tif: order.tif,
                            },
                        );
                    }
                    if let Some(last) = deltas.last() {
                        seq = last.seq + 1;
                    } else {
                        seq += 1;
                    }
                    ack.accepted = true;
                    ack.seq = seq.saturating_sub(1);
                    let _ = reply.send(SubmitResult { ack, execs });
                }
                MatchCommand::CancelAll(reply) => {
                    let mut cancelled = 0u64;
                    let mut reason: Option<RejectReason> = None;
                    let ts_ns = current_time_ns();
                    // drain orders to avoid double-cancel; operate on collected entries
                    let pending: Vec<(u64, OrderState)> = orders.drain().collect();
                    for (_id, state) in pending {
                        let current = if state.side == Side::Bid {
                            level_qty(&engine.book.bids, state.price)
                        } else {
                            level_qty(&engine.book.asks, state.price)
                        };
                        let new_qty = current.saturating_sub(state.leaves_qty);
                        let delta = BookDelta {
                            side: state.side,
                            price: state.price,
                            qty: new_qty,
                            seq,
                            ts_ns,
                        };
                        match persist_and_fanout(&mut wal, &delta_tx, std::slice::from_ref(&delta))
                        {
                            Ok(_) => {
                                engine.book.apply_delta(&delta);
                                seq = delta.seq.saturating_add(1);
                                cancelled = cancelled.saturating_add(1);
                            }
                            Err(r) => {
                                reason = Some(r);
                                break;
                            }
                        }
                    }
                    let _ = reply.send(CancelAllResult { cancelled, reason });
                }
                MatchCommand::Snapshot(reply) => {
                    let bids = collect_levels(&engine.book.bids, true);
                    let asks = collect_levels(&engine.book.asks, false);
                    let snap = BookSnapshot {
                        bids,
                        asks,
                        seq: engine.book.seq,
                        ts_ns: engine.book.ts_ns,
                    };
                    let _ = reply.send(snap);
                }
            }
        }
        info!(
            %symbol,
            applied,
            rejected_risk,
            rejected_price_guard,
            wal_fail,
            snapshots,
            "matcher stopped"
        );
    });

    (MatcherHandle { tx: cmd_tx }, delta_rx, exec_rx)
}

fn risk_check(cfg: &Config, order: &LimitOrder) -> Option<RejectReason> {
    risk_check_values(cfg.max_qty, cfg.max_notional, order)
}

fn risk_check_values(max_qty: i64, max_notional: i128, order: &LimitOrder) -> Option<RejectReason> {
    if order.qty <= 0 {
        return Some(RejectReason::InvalidQty);
    }
    if order.order_type == OrderType::Limit && order.price <= 0 {
        return Some(RejectReason::InvalidPrice);
    }
    if order.qty.abs() > max_qty {
        return Some(RejectReason::Risk);
    }
    if order.order_type == OrderType::Limit {
        let notional = (order.price as i128)
            .saturating_mul(order.qty as i128)
            .abs();
        if notional > max_notional {
            return Some(RejectReason::Risk);
        }
    }
    None
}

fn price_guard_check(
    book: &shared_book::OrderBook,
    oracle: Option<&Arc<dyn PriceOracle>>,
    order: &LimitOrder,
    guard_bps: u32,
) -> Option<RejectReason> {
    if order.order_type == OrderType::Market {
        return None;
    }
    let guard = guard_bps as i64;
    let limit = order.price;
    if let Some(o) = oracle {
        if let Some(mark) = o.mark_price() {
            let max_ok = mark.saturating_mul(10_000 + guard) / 10_000;
            let min_ok = mark.saturating_mul(10_000 - guard) / 10_000;
            match order.side {
                Side::Bid if limit > max_ok => return Some(RejectReason::PriceGuard),
                Side::Ask if limit < min_ok => return Some(RejectReason::PriceGuard),
                _ => {}
            }
        }
    }
    match order.side {
        Side::Bid => {
            if let Some(ask) = book.best_ask() {
                let max_ok = ask.price.saturating_mul(10_000 + guard) / 10_000;
                if limit > max_ok {
                    return Some(RejectReason::PriceGuard);
                }
            }
        }
        Side::Ask => {
            if let Some(bid) = book.best_bid() {
                let min_ok = bid.price.saturating_mul(10_000 - guard) / 10_000;
                if limit < min_ok {
                    return Some(RejectReason::PriceGuard);
                }
            }
        }
    }
    None
}

fn collect_levels(side: &shared_book::BookSide, desc: bool) -> Vec<PriceLevel> {
    let mut out = Vec::with_capacity(side.len());
    if desc {
        for idx in (0..side.len()).rev() {
            if let Some(lvl) = side.level(idx) {
                out.push(lvl);
            }
        }
    } else {
        for idx in 0..side.len() {
            if let Some(lvl) = side.level(idx) {
                out.push(lvl);
            }
        }
    }
    out
}

fn current_time_ns() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    now.as_nanos() as u64
}

/// Clock used by the deterministic simulation engine.
pub trait SimClock: Send + Sync {
    fn now_ns(&self) -> u64;
}

/// Configuration for the deterministic simulation matcher.
#[derive(Debug, Clone)]
pub struct SimConfig {
    pub max_qty: i64,
    pub max_notional: i128,
    pub price_guard_bps: Option<u32>,
}

impl Default for SimConfig {
    fn default() -> Self {
        Self {
            max_qty: DEFAULT_MAX_QTY,
            max_notional: DEFAULT_MAX_NOTIONAL,
            price_guard_bps: None,
        }
    }
}

/// In-memory, deterministic matcher for simulations/backtests.
/// Mirrors the live matcher semantics but runs synchronously with an injected clock.
#[derive(Debug)]
pub struct SimMatchEngine<C: SimClock> {
    book: shared_book::OrderBook,
    orders: HashMap<u64, OrderState>,
    next_order_id: u64,
    next_seq: u64,
    cfg: SimConfig,
    clock: C,
}

impl<C: SimClock> SimMatchEngine<C> {
    pub fn new(cfg: SimConfig, clock: C, symbol: impl Into<String>) -> Self {
        let mut book = shared_book::OrderBook::new(symbol.into());
        book.seq = 1;
        Self {
            book,
            orders: HashMap::new(),
            next_order_id: 1,
            next_seq: 1,
            cfg,
            clock,
        }
    }

    pub fn snapshot(&self) -> BookSnapshot {
        BookSnapshot {
            bids: collect_levels(&self.book.bids, true),
            asks: collect_levels(&self.book.asks, false),
            seq: self.book.seq,
            ts_ns: self.book.ts_ns,
        }
    }

    pub fn submit(
        &mut self,
        order: LimitOrder,
        oracle: Option<&Arc<dyn PriceOracle>>,
    ) -> SubmitResult {
        let mut ack = OrderAck {
            accepted: false,
            seq: self.next_seq,
            order_id: self.next_order_id,
            reason: None,
        };
        let mut execs = Vec::new();

        if let Some(reason) = risk_check_values(self.cfg.max_qty, self.cfg.max_notional, &order) {
            ack.reason = Some(reason);
            return SubmitResult { ack, execs };
        }

        if let Some(guard) = self.cfg.price_guard_bps {
            if let Some(reason) = price_guard_check(&self.book, oracle, &order, guard) {
                ack.reason = Some(reason);
                return SubmitResult { ack, execs };
            }
        }

        // Market orders translate to extreme limit prices, same as live matcher.
        let limit_price = match order.order_type {
            OrderType::Limit => order.price,
            OrderType::Market => {
                if order.side == Side::Bid {
                    i64::MAX / 4
                } else {
                    i64::MIN / 4
                }
            }
        };

        if matches!(order.tif, Tif::Fok) {
            let available = available_liquidity(&self.book, order.side, limit_price);
            if available < order.qty.abs() {
                ack.reason = Some(RejectReason::InsufficientLiquidity);
                return SubmitResult { ack, execs };
            }
        }

        let ts_ns = self.clock.now_ns();
        let (deltas, exec_list, leaves) =
            match_and_apply(&mut self.book, &order, ack.order_id, self.next_seq, ts_ns);
        execs.extend(exec_list);

        if order.tif == Tif::Gtc && leaves > 0 {
            let book_price = match order.order_type {
                OrderType::Limit => order.price,
                OrderType::Market => {
                    if order.side == Side::Bid {
                        i64::MAX / 4
                    } else {
                        i64::MIN / 4
                    }
                }
            };
            self.orders.insert(
                ack.order_id,
                OrderState {
                    side: order.side,
                    price: book_price,
                    leaves_qty: leaves,
                    _client_id: order.client_id,
                    _trader: order.trader,
                    _tp: order.tp,
                    _sl: order.sl,
                    _tif: order.tif,
                },
            );
        }

        if let Some(last) = deltas.last() {
            self.next_seq = last.seq + 1;
            self.book.seq = last.seq;
            self.book.ts_ns = last.ts_ns;
        } else {
            self.next_seq += 1;
        }
        ack.accepted = true;
        ack.seq = self.next_seq.saturating_sub(1);
        ack.reason = None;
        self.next_order_id += 1;
        SubmitResult { ack, execs }
    }

    pub fn cancel(&mut self, order_id: u64) -> OrderAck {
        let mut ack = OrderAck {
            accepted: false,
            seq: self.next_seq,
            order_id,
            reason: Some(RejectReason::InvalidQty),
        };
        if let Some(state) = self.orders.remove(&order_id) {
            let current = if state.side == Side::Bid {
                level_qty(&self.book.bids, state.price)
            } else {
                level_qty(&self.book.asks, state.price)
            };
            let new_qty = current.saturating_sub(state.leaves_qty);
            let delta = BookDelta {
                side: state.side,
                price: state.price,
                qty: new_qty,
                seq: self.next_seq,
                ts_ns: self.clock.now_ns(),
            };
            self.book.apply_delta(&delta);
            self.next_seq = delta.seq + 1;
            ack.accepted = true;
            ack.reason = None;
            ack.seq = delta.seq;
        }
        ack
    }

    pub fn replace(
        &mut self,
        order_id: u64,
        order: LimitOrder,
        oracle: Option<&Arc<dyn PriceOracle>>,
    ) -> SubmitResult {
        self.orders.remove(&order_id);
        let mut ack = OrderAck {
            accepted: false,
            seq: self.next_seq,
            order_id,
            reason: None,
        };
        let mut execs = Vec::new();

        if let Some(reason) = risk_check_values(self.cfg.max_qty, self.cfg.max_notional, &order) {
            ack.reason = Some(reason);
            return SubmitResult { ack, execs };
        }
        if let Some(guard) = self.cfg.price_guard_bps {
            if let Some(reason) = price_guard_check(&self.book, oracle, &order, guard) {
                ack.reason = Some(reason);
                return SubmitResult { ack, execs };
            }
        }
        let ts_ns = self.clock.now_ns();
        let (deltas, exec_list, leaves) =
            match_and_apply(&mut self.book, &order, order_id, self.next_seq, ts_ns);
        execs.extend(exec_list);
        if order.tif == Tif::Gtc && leaves > 0 {
            let book_price = match order.order_type {
                OrderType::Limit => order.price,
                OrderType::Market => {
                    if order.side == Side::Bid {
                        i64::MAX / 4
                    } else {
                        i64::MIN / 4
                    }
                }
            };
            self.orders.insert(
                order_id,
                OrderState {
                    side: order.side,
                    price: book_price,
                    leaves_qty: leaves,
                    _client_id: order.client_id,
                    _trader: order.trader,
                    _tp: order.tp,
                    _sl: order.sl,
                    _tif: order.tif,
                },
            );
        }
        if let Some(last) = deltas.last() {
            self.next_seq = last.seq + 1;
            self.book.seq = last.seq;
            self.book.ts_ns = last.ts_ns;
        } else {
            self.next_seq += 1;
        }
        ack.accepted = true;
        ack.seq = self.next_seq.saturating_sub(1);
        SubmitResult { ack, execs }
    }
}

fn level_qty(side: &shared_book::BookSide, price: i64) -> i64 {
    match side.prices.binary_search(&price) {
        Ok(idx) => side.qtys.get(idx).copied().unwrap_or(0),
        Err(_) => 0,
    }
}

fn available_liquidity(book: &shared_book::OrderBook, side: Side, limit_price: i64) -> i64 {
    let mut total = 0;
    match side {
        Side::Bid => {
            for idx in 0..book.asks.len() {
                if let Some(lvl) = book.asks.level(idx) {
                    if limit_price < lvl.price {
                        break;
                    }
                    total += lvl.qty;
                }
            }
        }
        Side::Ask => {
            for idx in (0..book.bids.len()).rev() {
                if let Some(lvl) = book.bids.level(idx) {
                    if limit_price > lvl.price {
                        break;
                    }
                    total += lvl.qty;
                }
            }
        }
    }
    total
}

fn match_and_apply(
    book: &mut shared_book::OrderBook,
    order: &LimitOrder,
    order_id: u64,
    mut seq: u64,
    ts_ns: u64,
) -> (Vec<BookDelta>, Vec<ExecEvent>, i64) {
    let mut deltas = Vec::with_capacity(8);
    let mut execs = Vec::with_capacity(8);
    let mut remaining = order.qty;
    let limit_price = match order.order_type {
        OrderType::Limit => order.price,
        OrderType::Market => {
            if order.side == Side::Bid {
                i64::MAX / 4
            } else {
                i64::MIN / 4
            }
        }
    };

    match order.side {
        Side::Bid => {
            while remaining > 0 {
                let best = book.best_ask();
                if let Some(ask) = best {
                    if limit_price < ask.price {
                        break;
                    }
                    let fill = remaining.min(ask.qty);
                    remaining -= fill;
                    let new_qty = ask.qty - fill;
                    let event_seq = seq;
                    let delta = BookDelta {
                        side: Side::Ask,
                        price: ask.price,
                        qty: new_qty,
                        seq: event_seq,
                        ts_ns,
                    };
                    book.apply_delta(&delta);
                    deltas.push(delta);
                    seq += 1;
                    execs.push(ExecEvent {
                        order_id,
                        client_id: order.client_id,
                        trader: order.trader,
                        side: order.side,
                        order_type: order.order_type,
                        tif: order.tif,
                        price: ask.price,
                        qty: fill,
                        seq: event_seq,
                        ts_ns,
                    });
                } else {
                    break;
                }
            }
            if remaining > 0 && order.tif != Tif::Ioc {
                let existing = level_qty(&book.bids, limit_price);
                let delta = BookDelta {
                    side: Side::Bid,
                    price: limit_price,
                    qty: existing.saturating_add(remaining),
                    seq,
                    ts_ns,
                };
                book.apply_delta(&delta);
                deltas.push(delta);
            }
        }
        Side::Ask => {
            while remaining > 0 {
                let best = book.best_bid();
                if let Some(bid) = best {
                    if limit_price > bid.price {
                        break;
                    }
                    let fill = remaining.min(bid.qty);
                    remaining -= fill;
                    let new_qty = bid.qty - fill;
                    let event_seq = seq;
                    let delta = BookDelta {
                        side: Side::Bid,
                        price: bid.price,
                        qty: new_qty,
                        seq: event_seq,
                        ts_ns,
                    };
                    book.apply_delta(&delta);
                    deltas.push(delta);
                    seq += 1;
                    execs.push(ExecEvent {
                        order_id,
                        client_id: order.client_id,
                        trader: order.trader,
                        side: order.side,
                        order_type: order.order_type,
                        tif: order.tif,
                        price: bid.price,
                        qty: fill,
                        seq: event_seq,
                        ts_ns,
                    });
                } else {
                    break;
                }
            }
            if remaining > 0 && order.tif != Tif::Ioc {
                let existing = level_qty(&book.asks, limit_price);
                let delta = BookDelta {
                    side: Side::Ask,
                    price: limit_price,
                    qty: existing.saturating_add(remaining),
                    seq,
                    ts_ns,
                };
                book.apply_delta(&delta);
                deltas.push(delta);
            }
        }
    }

    (deltas, execs, remaining.max(0))
}

fn persist_and_fanout(
    wal: &mut WalWriter,
    delta_tx: &mpsc::Sender<BookDelta>,
    deltas: &[BookDelta],
) -> std::result::Result<(), RejectReason> {
    for delta in deltas {
        wal.append(delta)
            .map_err(|_| RejectReason::PersistenceFailed)?;
        match delta_tx.try_send(delta.clone()) {
            Ok(_) => {}
            Err(TrySendError::Full(_)) => return Err(RejectReason::DeltaQueueFull),
            Err(TrySendError::Closed(_)) => return Err(RejectReason::PersistenceFailed),
        }
    }
    Ok(())
}

struct Snapshotter {
    path: PathBuf,
    every: u64,
    meta: SnapshotMeta,
}

impl Snapshotter {
    fn new(path: PathBuf, every: u64, meta: SnapshotMeta) -> Self {
        Self { path, every, meta }
    }

    fn write_snapshot(&mut self, book: &shared_book::OrderBook) -> Result<()> {
        let snapshot = BookSnapshot {
            bids: collect_levels(&book.bids, true),
            asks: collect_levels(&book.asks, false),
            seq: book.seq,
            ts_ns: book.ts_ns,
        };
        let payload = bincode::serialize(&snapshot)?;
        let hash = hash_bytes(&payload);
        let envelope = SnapshotFile {
            version: 2,
            hash,
            snapshot,
            meta: self.meta.clone(),
        };
        let data = bincode::serialize(&envelope)?;
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent)?;
        }
        let tmp = self.path.with_extension("tmp");
        {
            let mut f = File::create(&tmp)?;
            f.write_all(&data)?;
            f.sync_all()?;
        }
        fs::rename(tmp, &self.path)?;
        Ok(())
    }
}

#[derive(Serialize, Deserialize, Clone)]
struct SnapshotMeta {
    symbol: String,
    max_qty: i64,
    max_notional: i128,
    price_guard_bps: Option<u32>,
}

impl SnapshotMeta {
    fn from_config(cfg: &Config, symbol: &str) -> Self {
        Self {
            symbol: symbol.to_string(),
            max_qty: cfg.max_qty,
            max_notional: cfg.max_notional,
            price_guard_bps: cfg.price_guard_bps,
        }
    }
}

#[derive(Serialize, Deserialize)]
struct SnapshotFile {
    version: u16,
    hash: [u8; 32],
    snapshot: BookSnapshot,
    meta: SnapshotMeta,
}

fn load_snapshot(path: &Path) -> Result<Option<SnapshotFile>> {
    if !path.exists() {
        return Ok(None);
    }
    let mut buf = Vec::new();
    let mut file = File::open(path)?;
    file.read_to_end(&mut buf)?;
    let snapshot: SnapshotFile = bincode::deserialize(&buf)?;
    let expected = hash_bytes(&bincode::serialize(&snapshot.snapshot)?);
    if snapshot.hash != expected {
        warn!("snapshot hash mismatch on load");
        return Ok(None);
    }
    Ok(Some(snapshot))
}

struct WalWriter {
    path: PathBuf,
    file: File,
}

impl WalWriter {
    fn create(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Self {
            path: path.to_path_buf(),
            file,
        })
    }

    fn open(path: &Path) -> Result<Self> {
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Self {
            path: path.to_path_buf(),
            file,
        })
    }

    fn append(&mut self, delta: &BookDelta) -> Result<()> {
        let payload = bincode::serialize(delta)?;
        let crc = compute_crc(&payload);
        let len = payload.len() as u32;
        self.file.write_all(&len.to_le_bytes())?;
        self.file.write_all(&crc.to_le_bytes())?;
        self.file.write_all(&payload)?;
        self.file.sync_data()?;
        Ok(())
    }

    fn reset(&mut self) -> Result<()> {
        self.file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&self.path)?;
        Ok(())
    }
}

fn restore_state(cfg: &Config, symbol: &str) -> Result<RestoreState> {
    let mut engine = MergeEngine::new(symbol.to_string());
    let mut next_seq: u64 = 1;

    if cfg.snapshot_path.exists() {
        if let Some(snapshot) = load_snapshot(&cfg.snapshot_path)? {
            engine.book.apply_snapshot(snapshot.snapshot);
            next_seq = engine.book.seq.saturating_add(1);
        }
    }

    if cfg.wal_path.exists() {
        let mut file = File::open(&cfg.wal_path)?;
        loop {
            let mut len_buf = [0u8; 4];
            if file.read_exact(&mut len_buf).is_err() {
                break;
            }
            let len = u32::from_le_bytes(len_buf) as usize;
            let mut crc_buf = [0u8; 4];
            if file.read_exact(&mut crc_buf).is_err() {
                break;
            }
            let crc = u32::from_le_bytes(crc_buf);
            let mut payload = vec![0u8; len];
            if file.read_exact(&mut payload).is_err() {
                break;
            }
            if compute_crc(&payload) != crc {
                warn!("wal crc mismatch, stopping replay");
                break;
            }
            let delta: BookDelta = bincode::deserialize(&payload)?;
            if delta.seq < next_seq.saturating_sub(1) {
                continue;
            }
            engine.book.apply_delta(&delta);
            next_seq = delta.seq.saturating_add(1);
        }
    }

    let final_hash = hash_bytes(&bincode::serialize(&BookSnapshot {
        bids: collect_levels(&engine.book.bids, true),
        asks: collect_levels(&engine.book.asks, false),
        seq: engine.book.seq,
        ts_ns: engine.book.ts_ns,
    })?);
    info!(
        next_seq,
        hash_prefix = format_hash_prefix(final_hash),
        "state restored"
    );
    Ok(RestoreState { engine, next_seq })
}

fn hash_bytes(data: &[u8]) -> [u8; 32] {
    let mut hasher = Blake3::new();
    hasher.update(data);
    hasher.finalize().into()
}

fn format_hash_prefix(hash: [u8; 32]) -> String {
    hash[..4]
        .iter()
        .map(|b| format!("{:02x}", b))
        .collect::<Vec<_>>()
        .join("")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::SystemTime;
    use tokio::task;

    struct StaticOracle(i64);
    impl PriceOracle for StaticOracle {
        fn mark_price(&self) -> Option<i64> {
            Some(self.0)
        }
    }

    #[test]
    fn price_guard_rejects_outside_mark() {
        let book = shared_book::OrderBook::default();
        let order = LimitOrder {
            side: Side::Bid,
            price: 120,
            qty: 1,
            order_type: OrderType::Limit,
            tif: Tif::Gtc,
            client_id: 1,
            trader: 1,
            tp: None,
            sl: None,
            reduce_only: false,
        };
        let oracle: Arc<dyn PriceOracle> = Arc::new(StaticOracle(100));
        let reason = price_guard_check(&book, Some(&oracle), &order, 500);
        assert_eq!(reason, Some(RejectReason::PriceGuard));
    }

    #[tokio::test]
    async fn burst_orders_do_not_panic_or_starve() {
        std::env::set_var("WAL_PATH", "/tmp/matcher-burst-wal.log");
        std::env::set_var("SNAPSHOT_PATH", "/tmp/matcher-burst-snap.bin");
        let (handle, mut delta_rx, mut exec_rx) = spawn_with_config_and_oracle(
            "BURST",
            Config::from_env("BURST"),
            Some(Arc::new(StaticOracle(100))),
        );
        tokio::spawn(async move { while delta_rx.recv().await.is_some() {} });
        tokio::spawn(async move { while exec_rx.recv().await.is_some() {} });

        let mut tasks = Vec::new();
        for i in 0..50 {
            let h = handle.clone();
            tasks.push(task::spawn(async move {
                let order = LimitOrder {
                    side: Side::Bid,
                    price: 100 + i,
                    qty: 1,
                    order_type: OrderType::Limit,
                    tif: Tif::Gtc,
                    client_id: i as u64,
                    trader: i as u64,
                    tp: None,
                    sl: None,
                    reduce_only: false,
                };
                let res = h.submit(order).await.expect("submit");
                assert!(
                    res.ack.seq > 0,
                    "ack seq should be positive and monotonic per submit"
                );
            }));
        }
        for t in tasks {
            let _ = t.await;
        }
        let snapshot = handle.snapshot().await.expect("snapshot");
        assert!(!snapshot.bids.is_empty());
    }

    #[test]
    fn wal_crc_mismatch_does_not_panic() {
        let dir = env::temp_dir().join(format!(
            "wal-test-{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        let wal_path = dir.join("wal.log");
        let snapshot_path = dir.join("snap.bin");
        let cfg = Config {
            wal_path,
            snapshot_path,
            snapshot_every: 100,
            max_qty: DEFAULT_MAX_QTY,
            max_notional: DEFAULT_MAX_NOTIONAL,
            price_guard_bps: None,
        };
        {
            let mut file = File::create(&cfg.wal_path).unwrap();
            file.write_all(&4u32.to_le_bytes()).unwrap();
            file.write_all(&0u32.to_le_bytes()).unwrap();
            file.write_all(&[1u8, 2, 3, 4]).unwrap();
            file.sync_all().unwrap();
        }
        let restored = restore_state(&cfg, "TEST").unwrap();
        assert_eq!(restored.next_seq, 1);
    }

    #[tokio::test]
    async fn wal_replay_restores_book_state() {
        let dir = env::temp_dir().join(format!(
            "wal-roundtrip-{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        let wal_path = dir.join("wal.log");
        let snapshot_path = dir.join("snap.bin");
        let cfg = Config {
            wal_path,
            snapshot_path,
            snapshot_every: 1,
            max_qty: DEFAULT_MAX_QTY,
            max_notional: DEFAULT_MAX_NOTIONAL,
            price_guard_bps: None,
        };

        let (handle, mut delta_rx, mut exec_rx) =
            spawn_with_config_and_oracle("ROUND", cfg.clone(), None);
        tokio::spawn(async move { while delta_rx.recv().await.is_some() {} });
        tokio::spawn(async move { while exec_rx.recv().await.is_some() {} });

        let buy = LimitOrder {
            side: Side::Bid,
            price: 100,
            qty: 2,
            order_type: OrderType::Limit,
            tif: Tif::Gtc,
            client_id: 1,
            trader: 1,
            tp: None,
            sl: None,
            reduce_only: false,
        };
        let sell = LimitOrder {
            side: Side::Ask,
            price: 101,
            qty: 1,
            order_type: OrderType::Limit,
            tif: Tif::Gtc,
            client_id: 2,
            trader: 2,
            tp: None,
            sl: None,
            reduce_only: false,
        };
        handle.submit(buy).await.unwrap();
        handle.submit(sell).await.unwrap();
        let snap_before = handle.snapshot().await.unwrap();

        drop(handle);
        // allow task to flush
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let restored = restore_state(&cfg, "ROUND").unwrap();
        let restored_snap = BookSnapshot {
            bids: collect_levels(&restored.engine.book.bids, true),
            asks: collect_levels(&restored.engine.book.asks, false),
            seq: restored.engine.book.seq,
            ts_ns: restored.engine.book.ts_ns,
        };

        assert_eq!(snap_before.seq, restored_snap.seq);
        assert_eq!(snap_before.bids, restored_snap.bids);
        assert_eq!(snap_before.asks, restored_snap.asks);
    }

    #[test]
    fn wal_partial_entry_is_ignored() {
        let dir = env::temp_dir().join(format!(
            "wal-partial-{}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        let wal_path = dir.join("wal.log");
        let snapshot_path = dir.join("snap.bin");
        let cfg = Config {
            wal_path: wal_path.clone(),
            snapshot_path,
            snapshot_every: 100,
            max_qty: DEFAULT_MAX_QTY,
            max_notional: DEFAULT_MAX_NOTIONAL,
            price_guard_bps: None,
        };

        // write one valid delta then an incomplete entry
        let mut wal = WalWriter::create(&cfg.wal_path).unwrap();
        let delta = BookDelta {
            side: Side::Bid,
            price: 100,
            qty: 5,
            seq: 1,
            ts_ns: 1,
        };
        wal.append(&delta).unwrap();
        {
            use std::io::Write;
            let mut file = fs::OpenOptions::new()
                .append(true)
                .open(&cfg.wal_path)
                .unwrap();
            let len: u32 = 8; // claim 8 bytes, write fewer to trigger partial read
            file.write_all(&len.to_le_bytes()).unwrap();
            file.write_all(&0u32.to_le_bytes()).unwrap();
            file.write_all(&[1u8, 2]).unwrap();
            file.sync_all().unwrap();
        }

        let restored = restore_state(&cfg, "PARTIAL").unwrap();
        // partial entry should be ignored; next_seq should advance by one valid delta
        assert_eq!(restored.next_seq, 2);
        let best_bid = restored.engine.book.best_bid().unwrap();
        assert_eq!(best_bid.price, 100);
        assert_eq!(best_bid.qty, 5);
    }
}
