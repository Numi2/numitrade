// synthetic/vol/provider.rs

use std::collections::HashMap;
use std::sync::RwLock;
use std::time::{Duration, SystemTime};

use super::realized::{RealizedVolEstimator, RealizedVolSnapshot};
use crate::model::instrument::InstrumentId;
use crate::oracle::MarkPrice;
use crate::perp::index::VolProvider; // the trait we defined earlier

#[derive(Clone, Debug)]
pub struct RealizedVolConfig {
    pub window: Duration,
    /// Floor vol to avoid zero-vol pathologies
    pub vol_floor: f64,
    /// Cap vol to prevent blowups in pricing
    pub vol_cap: f64,
    /// Risk premium factor: σ_implied = risk_premium * σ_realized
    pub risk_premium: f64,
}

impl Default for RealizedVolConfig {
    fn default() -> Self {
        Self {
            window: Duration::from_secs(60 * 30), // 30 minutes
            vol_floor: 0.10,   // 10%
            vol_cap: 5.0,      // 500%
            risk_premium: 1.2, // implied > realized
        }
    }
}

struct VolState {
    estimator: RealizedVolEstimator,
    last_snapshot: RealizedVolSnapshot,
}

pub struct RealizedVolProvider {
    cfg: RealizedVolConfig,
    state: RwLock<HashMap<InstrumentId, VolState>>,
}

impl RealizedVolProvider {
    pub fn new(cfg: RealizedVolConfig) -> Self {
        Self {
            cfg,
            state: RwLock::new(HashMap::new()),
        }
    }

    /// Call this from your underlying mark price stream for each instrument.
    pub fn on_underlying_mark(
        &self,
        underlying: InstrumentId,
        mark: &MarkPrice,
    ) {
        let mut guard = self.state.write().unwrap();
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
        let guard = self.state.read().unwrap();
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
    /// Ignore strike/tenor for now; we treat vol as flat across strikes/tenors.
    fn implied_vol(&self, underlying: InstrumentId, _strike: f64, _tenor_years: f64) -> f64 {
        let snapshot = {
            let guard = self.state.read().unwrap();
            guard.get(&underlying).map(|s| s.last_snapshot.clone())
        };

        let sigma_realized = snapshot
            .map(|s| s.sigma_annualized)
            .unwrap_or(self.cfg.vol_floor);

        self.adjusted_vol(sigma_realized)
    }
}