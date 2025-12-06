use std::collections::VecDeque;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, mpsc};

use crate::model::instrument::InstrumentId;
use crate::state::StatefulComponent;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RawTick {
    pub ts: SystemTime,
    pub bid: f64,
    pub ask: f64,
    pub last: f64,
    pub volume: f64,
    /// Instrument identifier supplied by the feed/task that owns the stream.
    pub instrument: InstrumentId,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MarkPrice {
    pub ts: SystemTime,
    pub fast_mid: f64,
    pub risk_mid: f64,
    pub bid: f64,
    pub ask: f64,
    pub instrument: InstrumentId,
}

#[derive(Clone, Debug, thiserror::Error)]
pub enum OracleError {
    #[error("stale data: last tick {0:?} older than {1:?}")]
    Stale(SystemTime, Duration),
    #[error("invalid tick data")]
    InvalidTick,
}

pub struct OracleAggregator {
    stale_after: Duration,
    max_window: usize,
    mids: VecDeque<(SystemTime, f64)>,
    ema_mid: f64,
    ema_var: f64,
    alpha: f64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OracleAggregatorSnapshot {
    pub stale_after_secs: u64,
    pub max_window: usize,
    pub mids: Vec<(u128, f64)>,
    pub ema_mid: f64,
    pub ema_var: f64,
    pub alpha: f64,
}

impl OracleAggregator {
    pub fn new(stale_after: Duration, max_window: usize, alpha: f64) -> Self {
        Self {
            stale_after,
            max_window,
            mids: VecDeque::with_capacity(max_window),
            ema_mid: 0.0,
            ema_var: 0.0,
            alpha,
        }
    }

    fn validate_tick(&self, t: &RawTick) -> Result<(), OracleError> {
        if t.bid <= 0.0 || t.ask <= 0.0 || t.last <= 0.0 {
            return Err(OracleError::InvalidTick);
        }
        if t.bid > t.ask {
            return Err(OracleError::InvalidTick);
        }
        Ok(())
    }

    fn update_stats(&mut self, mid: f64) {
        if self.ema_mid == 0.0 {
            self.ema_mid = mid;
            self.ema_var = 0.0;
            return;
        }
        let diff = mid - self.ema_mid;
        self.ema_mid += self.alpha * diff;
        self.ema_var = (1.0 - self.alpha) * (self.ema_var + self.alpha * diff * diff);
    }

    fn is_outlier(&self, mid: f64, z_thresh: f64) -> bool {
        if self.ema_var <= 0.0 {
            return false;
        }
        let sigma = self.ema_var.sqrt();
        let z = (mid - self.ema_mid).abs() / sigma;
        z > z_thresh
    }

    fn push_mid(&mut self, ts: SystemTime, mid: f64) {
        self.mids.push_back((ts, mid));
        if self.mids.len() > self.max_window {
            self.mids.pop_front();
        }
    }

    fn fast_mid(&self) -> Option<f64> {
        if self.mids.is_empty() {
            return None;
        }
        let mut vals: Vec<f64> = self.mids.iter().map(|(_, m)| *m).collect();
        vals.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let len = vals.len();
        if len % 2 == 1 {
            Some(vals[len / 2])
        } else {
            Some(0.5 * (vals[len / 2 - 1] + vals[len / 2]))
        }
    }

    fn risk_mid(&self, half_life: Duration) -> Option<f64> {
        if self.mids.is_empty() {
            return None;
        }

        let now = SystemTime::now();
        let hl_secs = half_life.as_secs_f64();
        if hl_secs <= 0.0 {
            return self.fast_mid();
        }

        let lambda = (0.5f64).ln() / -hl_secs;
        let mut num = 0.0;
        let mut den = 0.0;

        for (ts, mid) in &self.mids {
            let age = now.duration_since(*ts).unwrap_or_default().as_secs_f64();
            let w = (-lambda * age).exp();
            num += w * mid;
            den += w;
        }

        if den > 0.0 {
            Some(num / den)
        } else {
            None
        }
    }

    pub fn on_tick(&mut self, t: RawTick) -> Result<MarkPrice, OracleError> {
        self.validate_tick(&t)?;

        let now = SystemTime::now();
        match now.duration_since(t.ts) {
            Ok(age) => {
                if age > self.stale_after {
                    return Err(OracleError::Stale(t.ts, self.stale_after));
                }
            }
            // future-dated ticks are invalid
            Err(_) => return Err(OracleError::InvalidTick),
        }

        let mid = 0.5 * (t.bid + t.ask);
        if self.is_outlier(mid, 5.0) {
            return Err(OracleError::InvalidTick);
        }

        self.update_stats(mid);
        self.push_mid(t.ts, mid);

        let fast_mid = self.fast_mid().unwrap_or(mid);
        let risk_mid = self.risk_mid(Duration::from_secs(10)).unwrap_or(fast_mid);

        Ok(MarkPrice {
            ts: t.ts,
            fast_mid,
            risk_mid,
            bid: t.bid,
            ask: t.ask,
            instrument: t.instrument,
        })
    }
}

impl StatefulComponent<OracleAggregatorSnapshot> for OracleAggregator {
    fn snapshot(&self) -> OracleAggregatorSnapshot {
        OracleAggregatorSnapshot {
            stale_after_secs: self.stale_after.as_secs(),
            max_window: self.max_window,
            mids: self
                .mids
                .iter()
                .map(|(ts, mid)| (to_nanos(*ts), *mid))
                .collect(),
            ema_mid: self.ema_mid,
            ema_var: self.ema_var,
            alpha: self.alpha,
        }
    }

    fn restore(&mut self, snap: OracleAggregatorSnapshot) {
        self.stale_after = Duration::from_secs(snap.stale_after_secs);
        self.max_window = snap.max_window;
        self.mids = snap
            .mids
            .iter()
            .map(|(ts, mid)| (from_nanos(*ts), *mid))
            .collect();
        self.ema_mid = snap.ema_mid;
        self.ema_var = snap.ema_var;
        self.alpha = snap.alpha;
    }
}

fn to_nanos(ts: SystemTime) -> u128 {
    ts.duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos()
}

fn from_nanos(nanos: u128) -> SystemTime {
    // Saturate to prevent overflow on malformed or future timestamps.
    let capped = nanos.min(u64::MAX as u128) as u64;
    UNIX_EPOCH + Duration::from_nanos(capped)
}

pub struct OracleHandle {
    pub mark_rx: broadcast::Receiver<MarkPrice>,
}

pub fn spawn_oracle(mut raw_tick_rx: mpsc::Receiver<RawTick>) -> OracleHandle {
    let (mark_tx, mark_rx) = broadcast::channel::<MarkPrice>(1024);
    tokio::spawn(async move {
        let mut agg = OracleAggregator::new(Duration::from_secs(3), 200, 0.05);
        while let Some(tick) = raw_tick_rx.recv().await {
            match agg.on_tick(tick) {
                Ok(mark) => {
                    let _ = mark_tx.send(mark);
                }
                Err(e) => {
                    eprintln!("oracle error: {:?}", e);
                }
            }
        }
    });

    OracleHandle { mark_rx }
}
