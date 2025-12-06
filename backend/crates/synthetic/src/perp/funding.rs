use std::sync::Mutex;
use std::time::{Duration, SystemTime};

use super::index::PerpOptionIndex;
use crate::state::StatefulComponent;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FundingConfig {
    /// α in f = α*(P/I-1) + β*(θ/I)
    pub mispricing_weight: f64,
    /// β in f = α*(P/I-1) + β*(θ/I)
    pub theta_weight: f64,
    pub base_interval: Duration,
    /// Clamp annualized funding rate to +/- max_rate to avoid blowups.
    #[serde(alias = "max_abs_rate")]
    pub max_rate: f64,
    /// Optional exponential smoothing factor in [0,1]; None disables smoothing.
    #[serde(alias = "ema_alpha")]
    pub smoothing_alpha: Option<f64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FundingRateSnapshot {
    pub ts: SystemTime,
    pub funding_rate_annualized: f64,
    pub mispricing_component: f64,
    pub theta_component: f64,
    pub raw_funding_rate: f64,
    pub clamped_funding_rate: f64,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct FundingEngineSnapshot {
    pub cfg: Option<FundingConfig>,
    pub filter: Option<FundingRateFilterSnapshot>,
}

#[derive(Clone, Debug)]
pub struct FundingPayment {
    pub account_id: u64,
    pub perp_series_id: u64,
    pub position: f64,
    pub funding_amount: f64,
    pub ts_start: SystemTime,
    pub ts_end: SystemTime,
}

#[derive(Clone, Debug)]
pub struct FundingPaymentInput {
    pub position: f64,
    pub perp_mark: f64,
    pub ts_start: SystemTime,
    pub ts_end: SystemTime,
    pub account_id: u64,
    pub perp_series_id: u64,
}

pub struct PerpOptionFundingEngine {
    pub cfg: FundingConfig,
    smoother: Mutex<Option<FundingRateFilter>>,
}

impl PerpOptionFundingEngine {
    pub fn new(cfg: FundingConfig) -> Self {
        Self {
            cfg,
            smoother: Mutex::new(None),
        }
    }

    pub fn compute_rate(
        &self,
        ts: SystemTime,
        perp_mark: f64,
        index: &PerpOptionIndex,
    ) -> FundingRateSnapshot {
        let i = index.index_price.max(1e-8);
        let mispricing = perp_mark / i - 1.0;
        let mispricing_component = self.cfg.mispricing_weight * mispricing;
        let theta_component = self.cfg.theta_weight * (index.theta / i);
        let raw_funding_rate = mispricing_component + theta_component;
        let clamped_funding_rate = raw_funding_rate
            .max(-self.cfg.max_rate)
            .min(self.cfg.max_rate);

        let funding_rate_annualized = if let Some(alpha) = self.cfg.smoothing_alpha {
            let mut guard = self.smoother.lock().unwrap();
            let filter = guard.get_or_insert_with(|| FundingRateFilter::new(alpha));
            filter.update(clamped_funding_rate)
        } else {
            clamped_funding_rate
        };

        FundingRateSnapshot {
            ts,
            funding_rate_annualized,
            mispricing_component,
            theta_component,
            raw_funding_rate,
            clamped_funding_rate,
        }
    }

    pub fn compute_payment(
        &self,
        rate: &FundingRateSnapshot,
        input: &FundingPaymentInput,
    ) -> FundingPayment {
        let dt_secs = input
            .ts_end
            .duration_since(input.ts_start)
            .unwrap_or_default()
            .as_secs_f64();
        let year_secs = 365.0 * 24.0 * 3600.0;
        let dt_years = dt_secs / year_secs;
        let raw = input.position * input.perp_mark * rate.funding_rate_annualized * dt_years;
        let funding_amount = -raw;

        FundingPayment {
            account_id: input.account_id,
            perp_series_id: input.perp_series_id,
            position: input.position,
            funding_amount,
            ts_start: input.ts_start,
            ts_end: input.ts_end,
        }
    }
}

const YEAR_SECS: f64 = 365.0 * 24.0 * 3600.0;

impl StatefulComponent<FundingEngineSnapshot> for PerpOptionFundingEngine {
    fn snapshot(&self) -> FundingEngineSnapshot {
        let guard = self.smoother.lock().unwrap();
        FundingEngineSnapshot {
            cfg: Some(self.cfg.clone()),
            filter: guard.as_ref().map(|f| f.snapshot()),
        }
    }

    fn restore(&mut self, snap: FundingEngineSnapshot) {
        let mut guard = self.smoother.lock().unwrap();
        if let Some(cfg) = snap.cfg {
            self.cfg = cfg;
        }
        if let (Some(alpha), Some(filter_snap)) = (self.cfg.smoothing_alpha, snap.filter) {
            *guard = Some(FundingRateFilter {
                alpha,
                last_rate: filter_snap.last_rate,
            });
        } else {
            guard.take();
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct FundingRateFilter {
    alpha: f64,
    last_rate: f64,
}

impl FundingRateFilter {
    fn new(alpha: f64) -> Self {
        Self {
            alpha,
            last_rate: 0.0,
        }
    }

    fn update(&mut self, raw_rate: f64) -> f64 {
        self.last_rate = self.alpha * raw_rate + (1.0 - self.alpha) * self.last_rate;
        self.last_rate
    }

    fn snapshot(&self) -> FundingRateFilterSnapshot {
        FundingRateFilterSnapshot {
            alpha: self.alpha,
            last_rate: self.last_rate,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FundingRateFilterSnapshot {
    pub alpha: f64,
    pub last_rate: f64,
}

/// Solve for mispricing weight α given a desired cost fraction over a horizon.
pub fn alpha_for_target_cost(
    mispricing_fraction: f64,
    target_cost_fraction: f64,
    horizon: Duration,
) -> f64 {
    let dt_years = horizon.as_secs_f64() / YEAR_SECS;
    if mispricing_fraction.abs() < 1e-12 || dt_years <= 0.0 {
        return 0.0;
    }
    target_cost_fraction / (mispricing_fraction * dt_years)
}

/// Solve for theta weight β given desired carry fraction (positive number for cost to longs).
pub fn beta_for_theta_share(theta_over_index: f64, target_carry_fraction: f64) -> f64 {
    if theta_over_index.abs() < 1e-12 {
        return 0.0;
    }
    -target_carry_fraction / theta_over_index
}

/// Solve α for a target annualized rate given a specific mispricing level.
pub fn alpha_from_anchor(mispricing_fraction: f64, target_rate: f64) -> f64 {
    if mispricing_fraction.abs() < 1e-12 {
        return 0.0;
    }
    target_rate / mispricing_fraction
}

/// Solve β for a target theta compensation fraction relative to index.
pub fn beta_from_theta_share(theta_over_index: f64, target_fraction_of_theta: f64) -> f64 {
    if theta_over_index.abs() < 1e-12 {
        return 0.0;
    }
    target_fraction_of_theta / theta_over_index
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::perp::index::PerpOptionIndex;

    fn sample_index() -> PerpOptionIndex {
        PerpOptionIndex {
            index_price: 100.0,
            theta: 0.0,
            delta: 0.0,
        }
    }

    #[test]
    fn zero_mispricing_zero_theta_gives_zero_rate() {
        let cfg = FundingConfig {
            mispricing_weight: 500.0,
            theta_weight: 0.0,
            base_interval: Duration::from_secs(3600),
            max_rate: 10.0,
            smoothing_alpha: None,
        };
        let engine = PerpOptionFundingEngine::new(cfg);
        let idx = sample_index();

        let rate = engine.compute_rate(SystemTime::now(), idx.index_price, &idx);
        assert!(rate.funding_rate_annualized.abs() < 1e-12);
    }

    #[test]
    fn mispricing_sign_drives_funding() {
        let cfg = FundingConfig {
            mispricing_weight: 100.0,
            theta_weight: 0.0,
            base_interval: Duration::from_secs(3600),
            max_rate: 10.0,
            smoothing_alpha: None,
        };
        let engine = PerpOptionFundingEngine::new(cfg);
        let mut idx = sample_index();
        idx.theta = 0.0;

        let rich_rate = engine.compute_rate(SystemTime::now(), 105.0, &idx);
        let cheap_rate = engine.compute_rate(SystemTime::now(), 95.0, &idx);
        assert!(rich_rate.funding_rate_annualized > 0.0);
        assert!(cheap_rate.funding_rate_annualized < 0.0);
    }

    #[test]
    fn clamp_applies() {
        let cfg = FundingConfig {
            mispricing_weight: 10_000.0,
            theta_weight: 0.0,
            base_interval: Duration::from_secs(3600),
            max_rate: 1.0,
            smoothing_alpha: None,
        };
        let engine = PerpOptionFundingEngine::new(cfg);
        let idx = sample_index();

        let rate = engine.compute_rate(SystemTime::now(), 120.0, &idx);
        assert!(
            rate.funding_rate_annualized.abs() <= 1.0 + 1e-9,
            "funding rate should be clamped"
        );
    }

    #[test]
    fn smoothing_applies() {
        let cfg = FundingConfig {
            mispricing_weight: 100.0,
            theta_weight: 0.0,
            base_interval: Duration::from_secs(3600),
            max_rate: 10.0,
            smoothing_alpha: Some(0.5),
        };
        let engine = PerpOptionFundingEngine::new(cfg);
        let idx = sample_index();
        let r1 = engine.compute_rate(SystemTime::now(), 110.0, &idx);
        let r2 = engine.compute_rate(SystemTime::now(), 110.0, &idx);
        assert!(r2.funding_rate_annualized.abs() < r1.raw_funding_rate + 1e-9);
    }

    #[test]
    fn payment_scales_with_time() {
        let cfg = FundingConfig {
            mispricing_weight: 100.0,
            theta_weight: 0.0,
            base_interval: Duration::from_secs(3600),
            max_rate: 10.0,
            smoothing_alpha: None,
        };
        let engine = PerpOptionFundingEngine::new(cfg);
        let idx = sample_index();
        let rate = engine.compute_rate(SystemTime::now(), 110.0, &idx);
        let input_short = FundingPaymentInput {
            position: -1.0,
            perp_mark: 110.0,
            ts_start: SystemTime::UNIX_EPOCH,
            ts_end: SystemTime::UNIX_EPOCH + Duration::from_secs(3600),
            account_id: 1,
            perp_series_id: 1,
        };
        let input_longer = FundingPaymentInput {
            ts_end: SystemTime::UNIX_EPOCH + Duration::from_secs(7200),
            ..input_short.clone()
        };
        let p1 = engine.compute_payment(&rate, &input_short).funding_amount;
        let p2 = engine.compute_payment(&rate, &input_longer).funding_amount;
        assert!(p2.abs() > p1.abs() && p2.abs() >= 2.0 * p1.abs() - 1e-6);
    }

    #[test]
    fn snapshot_round_trip() {
        let cfg = FundingConfig {
            mispricing_weight: 10.0,
            theta_weight: 1.0,
            base_interval: Duration::from_secs(3600),
            max_rate: 2.0,
            smoothing_alpha: Some(0.8),
        };
        let engine = PerpOptionFundingEngine::new(cfg.clone());
        let idx = sample_index();
        let _ = engine.compute_rate(SystemTime::now(), 105.0, &idx);
        let snap = engine.snapshot();
        let mut engine2 = PerpOptionFundingEngine::new(cfg);
        engine2.restore(snap);
        let r = engine2.compute_rate(SystemTime::now(), 105.0, &idx);
        assert!(r.funding_rate_annualized.is_finite());
    }
}
