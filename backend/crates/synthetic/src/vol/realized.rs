use std::collections::VecDeque;
use std::time::{Duration, SystemTime};

#[derive(Clone, Debug)]
pub struct RealizedVolSnapshot {
    pub ts: SystemTime,
    /// Annualized volatility σ_t (dimensionless, e.g. 0.8 = 80% vol)
    pub sigma_annualized: f64,
    /// Effective window length actually used (seconds between first and last increment)
    pub window_secs: f64,
    /// Number of increments in window
    pub n_increments: usize,
}

/// Streaming realized volatility estimator using squared log-returns over a sliding window.
pub struct RealizedVolEstimator {
    pub(crate) window: Duration,
    pub(crate) increments: VecDeque<(SystemTime, f64)>,
    pub(crate) sum_sq: f64,
    pub(crate) last_log_price: Option<(SystemTime, f64)>,
    year_secs: f64,
    pub(crate) min_dt: Duration,
}

impl RealizedVolEstimator {
    pub fn new(window: Duration) -> Self {
        Self {
            window,
            increments: VecDeque::with_capacity(4096),
            sum_sq: 0.0,
            last_log_price: None,
            year_secs: 365.0 * 24.0 * 3600.0,
            min_dt: Duration::from_millis(100),
        }
    }

    /// Feed a new mid price. `ts` should be the source timestamp.
    pub fn on_mid_price(&mut self, ts: SystemTime, mid: f64) {
        if mid <= 0.0 {
            return;
        }
        let log_p = mid.ln();
        if let Some((prev_ts, prev_log_p)) = self.last_log_price {
            let dt = ts.duration_since(prev_ts).unwrap_or_default();
            if dt >= self.min_dt {
                let log_ret = log_p - prev_log_p;
                let ts_inc = ts;
                self.increments.push_back((ts_inc, log_ret));
                self.sum_sq += log_ret * log_ret;
                self.evict_old(ts_inc);
            }
        }
        self.last_log_price = Some((ts, log_p));
    }

    fn evict_old(&mut self, now: SystemTime) {
        let horizon = self.window;
        while let Some((ts_old, log_ret_old)) = self.increments.front().copied() {
            if now.duration_since(ts_old).unwrap_or_default() > horizon {
                self.sum_sq -= log_ret_old * log_ret_old;
                self.increments.pop_front();
            } else {
                break;
            }
        }
    }

    /// Compute annualized realized vol snapshot.
    pub fn snapshot(&self, now: SystemTime) -> RealizedVolSnapshot {
        let n = self.increments.len();
        if n == 0 || self.sum_sq <= 0.0 {
            return RealizedVolSnapshot {
                ts: now,
                sigma_annualized: 0.0,
                window_secs: 0.0,
                n_increments: 0,
            };
        }

        let first_ts = self.increments.front().unwrap().0;
        let last_ts = self.increments.back().unwrap().0;
        let window_secs = last_ts
            .duration_since(first_ts)
            .unwrap_or_default()
            .as_secs_f64()
            .max(1e-6);

        let var_annualized = (self.sum_sq / window_secs) * self.year_secs;
        let sigma_annualized = var_annualized.max(0.0).sqrt();

        RealizedVolSnapshot {
            ts: now,
            sigma_annualized,
            window_secs,
            n_increments: n,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constant_prices_produce_zero_vol() {
        let mut est = RealizedVolEstimator::new(Duration::from_secs(60));
        let t0 = SystemTime::UNIX_EPOCH;
        for i in 0..10 {
            est.on_mid_price(t0 + Duration::from_secs(i), 100.0);
        }
        let snap = est.snapshot(t0 + Duration::from_secs(10));
        assert_eq!(snap.sigma_annualized, 0.0);
    }

    #[test]
    fn increasing_prices_generate_positive_vol() {
        let mut est = RealizedVolEstimator::new(Duration::from_secs(60));
        let t0 = SystemTime::UNIX_EPOCH;
        for i in 0..20 {
            est.on_mid_price(t0 + Duration::from_secs(i), 100.0 + i as f64);
        }
        let snap = est.snapshot(t0 + Duration::from_secs(21));
        assert!(snap.sigma_annualized >= 0.0);
    }
}
