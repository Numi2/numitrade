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
    window: Duration,
    increments: VecDeque<(SystemTime, f64)>, // (ts, log_return)
    sum_sq: f64,
    last_log_price: Option<(SystemTime, f64)>,
    year_secs: f64,
    /// Ignore ticks with dt < min_dt to reduce microstructure noise
    min_dt: Duration,
}

impl RealizedVolEstimator {
    pub fn new(window: Duration) -> Self {
        Self {
            window,
            increments: VecDeque::with_capacity(4096),
            sum_sq: 0.0,
            last_log_price: None,
            year_secs: 365.0 * 24.0 * 3600.0,
            min_dt: Duration::from_millis(100), // tune based on your feed
        }
    }

    /// Feed a new mid price. `ts` should be the source timestamp (exchange time if possible).
    pub fn on_mid_price(&mut self, ts: SystemTime, mid: f64) {
        if mid <= 0.0 {
            return; // ignore invalid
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

        // realized variance over [0, window_secs]
        // RV ≈ ∑ (Δlog S)^2; annualize: σ^2_year ≈ (∑ / window_secs) * year_secs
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
