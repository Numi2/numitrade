use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;

use crate::model::instrument::InstrumentId;
use crate::oracle::MarkPrice;
use crate::perp::index::VolProvider;
use crate::vol::realized::{RealizedVolEstimator, RealizedVolSnapshot};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RealizedVolConfig {
    pub window: Duration,
    pub vol_floor: f64,
    pub vol_cap: f64,
    pub risk_premium: f64,
}

impl Default for RealizedVolConfig {
    fn default() -> Self {
        Self {
            window: Duration::from_secs(60 * 30),
            vol_floor: 0.10,
            vol_cap: 5.0,
            risk_premium: 1.2,
        }
    }
}

pub(crate) struct VolState {
    pub(crate) estimator: RealizedVolEstimator,
    pub(crate) last_snapshot: RealizedVolSnapshot,
}

pub struct RealizedVolProvider {
    pub(crate) cfg: RealizedVolConfig,
    pub(crate) state: RwLock<HashMap<InstrumentId, VolState>>,
}

impl RealizedVolProvider {
    pub fn new(cfg: RealizedVolConfig) -> Self {
        Self {
            cfg,
            state: RwLock::new(HashMap::new()),
        }
    }

    /// Spawn a task that listens to a MarkPrice stream and feeds the realized vol estimators.
    /// Expects MarkPrice to already carry the underlying InstrumentId.
    pub fn spawn_mark_listener(
        self: Arc<Self>,
        mut mark_rx: broadcast::Receiver<MarkPrice>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            while let Ok(mark) = mark_rx.recv().await {
                self.on_underlying_mark(mark.instrument, &mark);
            }
        })
    }

    pub fn on_underlying_mark(&self, underlying: InstrumentId, mark: &MarkPrice) {
        let mut guard = Self::write_guard(&self.state);
        let state = guard.entry(underlying).or_insert_with(|| VolState {
            estimator: RealizedVolEstimator::new(self.cfg.window),
            last_snapshot: RealizedVolSnapshot {
                ts: mark.ts,
                sigma_annualized: 0.0,
                window_secs: 0.0,
                n_increments: 0,
            },
        });

        state.estimator.on_mid_price(mark.ts, mark.risk_mid);
        state.last_snapshot = state.estimator.snapshot(mark.ts);
    }

    pub fn latest_snapshot(&self, underlying: InstrumentId) -> Option<RealizedVolSnapshot> {
        let guard = Self::read_guard(&self.state);
        guard.get(&underlying).map(|s| s.last_snapshot.clone())
    }

    fn adjusted_vol(&self, sigma_realized: f64) -> f64 {
        let mut sigma = sigma_realized * self.cfg.risk_premium;
        sigma = sigma.max(self.cfg.vol_floor);
        sigma = sigma.min(self.cfg.vol_cap);
        sigma
    }
}

impl VolProvider for RealizedVolProvider {
    fn implied_vol(&self, underlying: InstrumentId, _strike: f64, _tenor_years: f64) -> f64 {
        let snapshot = {
            let guard = Self::read_guard(&self.state);
            guard.get(&underlying).map(|s| s.last_snapshot.clone())
        };

        let sigma_realized = snapshot
            .map(|s| s.sigma_annualized)
            .unwrap_or(self.cfg.vol_floor);

        self.adjusted_vol(sigma_realized)
    }
}

impl RealizedVolProvider {
    pub(crate) fn read_guard<'a>(
        lock: &'a RwLock<HashMap<InstrumentId, VolState>>,
    ) -> std::sync::RwLockReadGuard<'a, HashMap<InstrumentId, VolState>> {
        match lock.read() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    pub(crate) fn write_guard<'a>(
        lock: &'a RwLock<HashMap<InstrumentId, VolState>>,
    ) -> std::sync::RwLockWriteGuard<'a, HashMap<InstrumentId, VolState>> {
        match lock.write() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, SystemTime};

    #[test]
    fn implied_vol_is_clamped() {
        let cfg = RealizedVolConfig {
            window: Duration::from_secs(60),
            vol_floor: 0.1,
            vol_cap: 0.3,
            risk_premium: 5.0,
        };
        let provider = RealizedVolProvider::new(cfg.clone());
        let underlying = InstrumentId(1);
        let t0 = SystemTime::now();

        let mark0 = MarkPrice {
            ts: t0,
            fast_mid: 100.0,
            risk_mid: 100.0,
            bid: 99.0,
            ask: 101.0,
            instrument: underlying,
        };
        let mark1 = MarkPrice {
            ts: t0 + Duration::from_millis(200),
            fast_mid: 200.0,
            risk_mid: 200.0,
            bid: 199.0,
            ask: 201.0,
            instrument: underlying,
        };

        provider.on_underlying_mark(underlying, &mark0);
        provider.on_underlying_mark(underlying, &mark1);

        let iv = provider.implied_vol(underlying, 0.0, 0.0);
        assert!(
            iv <= cfg.vol_cap + 1e-9 && iv >= cfg.vol_floor - 1e-9,
            "implied vol should be clamped; got {}",
            iv
        );
    }

    #[test]
    fn implied_vol_monotone_in_realized() {
        let cfg = RealizedVolConfig {
            window: Duration::from_secs(60),
            vol_floor: 0.05,
            vol_cap: 10.0,
            risk_premium: 1.0,
        };
        let provider = RealizedVolProvider::new(cfg.clone());
        let under = InstrumentId(2);
        let t0 = SystemTime::now();
        let marks = [
            MarkPrice {
                ts: t0,
                fast_mid: 100.0,
                risk_mid: 100.0,
                bid: 99.0,
                ask: 101.0,
                instrument: under,
            },
            MarkPrice {
                ts: t0 + Duration::from_millis(200),
                fast_mid: 105.0,
                risk_mid: 105.0,
                bid: 104.0,
                ask: 106.0,
                instrument: under,
            },
        ];
        provider.on_underlying_mark(under, &marks[0]);
        provider.on_underlying_mark(under, &marks[1]);
        let iv1 = provider.implied_vol(under, 0.0, 0.0);

        let mark2 = MarkPrice {
            ts: t0 + Duration::from_secs(1),
            fast_mid: 120.0,
            risk_mid: 120.0,
            bid: 119.0,
            ask: 121.0,
            instrument: under,
        };
        provider.on_underlying_mark(under, &mark2);
        let iv2 = provider.implied_vol(under, 0.0, 0.0);
        assert!(iv2 >= iv1);
    }
}
