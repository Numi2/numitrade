use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::StreamExt;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::{broadcast, mpsc};
use tokio_util::time::delay_queue;
use uuid::Uuid;

pub type Result<T> = std::result::Result<T, AppError>;

/// Thin error wrapper used across services.
#[derive(Debug, Error)]
pub enum AppError {
    #[error("{0}")]
    Message(String),
}

impl From<anyhow::Error> for AppError {
    fn from(err: anyhow::Error) -> Self {
        AppError::Message(err.to_string())
    }
}

/// Generate unique ids with a per-process prefix to avoid collisions.
#[derive(Clone)]
pub struct IdGen {
    prefix: Uuid,
    counter: Arc<AtomicU64>,
}

impl Default for IdGen {
    fn default() -> Self {
        Self::new()
    }
}

impl IdGen {
    pub fn new() -> Self {
        Self {
            prefix: Uuid::new_v4(),
            counter: Arc::new(AtomicU64::new(1)),
        }
    }

    pub fn next(&self) -> u128 {
        let local = self.counter.fetch_add(1, Ordering::Relaxed) as u128;
        (self.prefix.as_u128() << 64) | local
    }
}

pub fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_else(|_| Duration::from_secs(0))
        .as_nanos() as u64
}

/// Market data primitives shared across services.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Quote {
    pub symbol: String,
    pub bid_px: i64,
    pub bid_sz: i64,
    pub ask_px: i64,
    pub ask_sz: i64,
    pub ts_ns: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Trade {
    pub symbol: String,
    pub side: Side,
    pub price: i64,
    pub qty: i64,
    pub ts_ns: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexValue {
    pub symbol: String,
    pub index_px: i64,
    pub mark_px: i64,
    pub ts_ns: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum Side {
    Bid,
    Ask,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MarketEvent {
    Quote(Quote),
    Trade(Trade),
    Index(IndexValue),
    Mark(IndexValue),
}

/// Order lifecycle events used by gateway and persistence.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum OrderEvent {
    Ack(OrderAck),
    Exec(Exec),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderAck {
    pub order_id: u64,
    pub client_id: u64,
    pub accepted: bool,
    pub reason: Option<String>,
    pub ts_ns: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Exec {
    pub order_id: u64,
    pub client_id: u64,
    pub side: Side,
    pub qty: i64,
    pub price: i64,
    pub ts_ns: u64,
    pub seq: u64,
}

/// Simple in-process pub/sub with bounded buffers.
#[derive(Clone)]
pub struct InProcBus<T: Clone + Send + 'static> {
    tx: broadcast::Sender<T>,
}

impl<T: Clone + Send + 'static> InProcBus<T> {
    pub fn new(depth: usize) -> Self {
        let (tx, _) = broadcast::channel(depth);
        Self { tx }
    }

    pub fn publish(&self, msg: T) -> Result<()> {
        let _ = self
            .tx
            .send(msg)
            .map_err(|e| AppError::Message(format!("bus publish failed: {e}")))?;
        Ok(())
    }

    pub fn subscribe(&self) -> broadcast::Receiver<T> {
        self.tx.subscribe()
    }
}

/// Ordered work queue used for persistence/write heavy paths.
#[derive(Clone)]
pub struct InProcQueue<T: Send + 'static> {
    tx: mpsc::Sender<T>,
}

impl<T: Send + 'static> InProcQueue<T> {
    pub fn new(depth: usize) -> (Self, mpsc::Receiver<T>) {
        let (tx, rx) = mpsc::channel(depth);
        (Self { tx }, rx)
    }

    pub async fn push(&self, item: T) -> Result<()> {
        self.tx
            .send(item)
            .await
            .map_err(|e| AppError::Message(format!("queue send failed: {e}")))
    }
}

/// Lightweight timer wheel for scheduling retries/backoff.
pub struct DelayWheel {
    queue: delay_queue::DelayQueue<()>,
}

impl DelayWheel {
    pub fn new() -> Self {
        Self {
            queue: delay_queue::DelayQueue::new(),
        }
    }

    pub fn push(&mut self, after: Duration) {
        self.queue.insert((), after);
    }

    pub async fn wait(&mut self) {
        let _ = self.queue.next().await;
    }
}

impl Default for DelayWheel {
    fn default() -> Self {
        Self::new()
    }
}
