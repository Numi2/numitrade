use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::model::instrument::InstrumentId;
use crate::state::StatefulComponent;

use super::provider::{RealizedVolConfig, RealizedVolProvider};
use super::realized::{RealizedVolEstimator, RealizedVolSnapshot};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RealizedVolSnapshotState {
    pub ts_nanos: u128,
    pub sigma_annualized: f64,
    pub window_secs: f64,
    pub n_increments: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RealizedVolEstimatorSnapshot {
    pub window_secs: u64,
    pub increments: Vec<(u128, f64)>, // (ts_unix_nanos, log_return)
    pub sum_sq: f64,
    pub last_log_price: Option<(u128, f64)>,
    pub min_dt_millis: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VolStateSnapshot {
    pub estimator: RealizedVolEstimatorSnapshot,
    pub last_snapshot: RealizedVolSnapshotState,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RealizedVolProviderSnapshot {
    pub cfg: RealizedVolConfig,
    pub per_underlying: HashMap<InstrumentId, VolStateSnapshot>,
}

impl From<RealizedVolSnapshot> for RealizedVolSnapshotState {
    fn from(s: RealizedVolSnapshot) -> Self {
        Self {
            ts_nanos: to_nanos(s.ts),
            sigma_annualized: s.sigma_annualized,
            window_secs: s.window_secs,
            n_increments: s.n_increments,
        }
    }
}

impl From<RealizedVolSnapshotState> for RealizedVolSnapshot {
    fn from(s: RealizedVolSnapshotState) -> Self {
        RealizedVolSnapshot {
            ts: from_nanos(s.ts_nanos),
            sigma_annualized: s.sigma_annualized,
            window_secs: s.window_secs,
            n_increments: s.n_increments,
        }
    }
}

impl StatefulComponent<RealizedVolEstimatorSnapshot> for RealizedVolEstimator {
    fn snapshot(&self) -> RealizedVolEstimatorSnapshot {
        RealizedVolEstimatorSnapshot {
            window_secs: self.window.as_secs(),
            increments: self
                .increments
                .iter()
                .map(|(ts, r)| (to_nanos(*ts), *r))
                .collect(),
            sum_sq: self.sum_sq,
            last_log_price: self.last_log_price.map(|(ts, lp)| (to_nanos(ts), lp)),
            min_dt_millis: self.min_dt.as_millis() as u64,
        }
    }

    fn restore(&mut self, snap: RealizedVolEstimatorSnapshot) {
        self.window = Duration::from_secs(snap.window_secs);
        self.increments = snap
            .increments
            .iter()
            .map(|(ts, r)| (from_nanos(*ts), *r))
            .collect();
        self.sum_sq = snap.sum_sq;
        self.last_log_price = snap.last_log_price.map(|(ts, lp)| (from_nanos(ts), lp));
        self.min_dt = Duration::from_millis(snap.min_dt_millis);
    }
}

impl StatefulComponent<RealizedVolProviderSnapshot> for RealizedVolProvider {
    fn snapshot(&self) -> RealizedVolProviderSnapshot {
        let guard = super::provider::RealizedVolProvider::read_guard(&self.state);
        let mut per_underlying = HashMap::new();
        for (id, state) in guard.iter() {
            per_underlying.insert(
                *id,
                VolStateSnapshot {
                    estimator: <RealizedVolEstimator as StatefulComponent<
                        RealizedVolEstimatorSnapshot,
                    >>::snapshot(&state.estimator),
                    last_snapshot: state.last_snapshot.clone().into(),
                },
            );
        }

        RealizedVolProviderSnapshot {
            cfg: self.cfg.clone(),
            per_underlying,
        }
    }

    fn restore(&mut self, snap: RealizedVolProviderSnapshot) {
        self.cfg = snap.cfg;
        let mut guard = super::provider::RealizedVolProvider::write_guard(&self.state);
        guard.clear();
        for (id, state_snap) in snap.per_underlying {
            let mut estimator =
                RealizedVolEstimator::new(Duration::from_secs(state_snap.estimator.window_secs));
            estimator.restore(state_snap.estimator);
            guard.insert(
                id,
                super::provider::VolState {
                    estimator,
                    last_snapshot: state_snap.last_snapshot.into(),
                },
            );
        }
    }
}

fn to_nanos(ts: SystemTime) -> u128 {
    ts.duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos()
}

fn from_nanos(nanos: u128) -> SystemTime {
    // Saturate to the maximum representable Duration to avoid panics on corrupt inputs.
    let capped = nanos.min(u64::MAX as u128) as u64;
    UNIX_EPOCH + Duration::from_nanos(capped)
}
