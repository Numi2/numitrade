use std::time::{Duration, SystemTime};

use super::realized::RealizedVolEstimator;

const YEAR_SECS: f64 = 365.0 * 24.0 * 3600.0;

/// Input series produced by replaying historical mids through the realized vol estimator.
#[derive(Debug, Clone)]
pub struct HistoricalPoint {
    pub ts: SystemTime,
    pub spot: f64,
    pub sigma_realized: f64,
    pub notional: f64,
    pub pnl: f64,
}

#[derive(Debug, Clone, Default)]
pub struct HistoricalSeries {
    pub points: Vec<HistoricalPoint>,
}

#[derive(Debug, Clone, Copy)]
pub struct VolCalibParams {
    pub vol_floor: f64,
    pub vol_cap: f64,
    pub risk_premium: f64,
}

#[derive(Debug, Clone, Copy)]
pub struct CalibScore {
    pub loss: f64,
    pub breach_rate: f64,
    pub avg_margin: f64,
}

#[derive(Debug, Clone, Copy)]
pub struct ParamRange {
    pub start: f64,
    pub end: f64,
    pub step: f64,
}

#[derive(Debug, Clone, Copy)]
pub struct GridSpec {
    pub vol_floor: ParamRange,
    pub vol_cap: ParamRange,
    pub risk_premium: ParamRange,
}

#[derive(Debug, Clone)]
pub struct CalibResult {
    pub params: VolCalibParams,
    pub score: CalibScore,
}

/// Replay mid prices to build realized vol and forward PnL/Notional pairs.
///
/// `prices` must be time ordered. `position` is the delta exposure (e.g. 1.0 for long
/// one unit of the underlying). `margin_horizon` is the lookahead horizon used to
/// compute the forward PnL.
pub fn build_historical_series(
    prices: &[(SystemTime, f64)],
    window: Duration,
    margin_horizon: Duration,
    position: f64,
) -> HistoricalSeries {
    if prices.is_empty() {
        return HistoricalSeries::default();
    }

    let mut est = RealizedVolEstimator::new(window);
    let mut points = Vec::with_capacity(prices.len());

    // two-pointer walk to find forward price after horizon
    let mut j = 0usize;
    for i in 0..prices.len() {
        let (ts_i, mid_i) = prices[i];
        if mid_i <= 0.0 {
            continue;
        }

        est.on_mid_price(ts_i, mid_i);
        let snap = est.snapshot(ts_i);

        while j < prices.len()
            && prices[j].0.duration_since(ts_i).unwrap_or_default() < margin_horizon
        {
            j += 1;
        }

        if j >= prices.len() {
            break; // no forward point available
        }

        let (_, mid_j) = prices[j];
        if mid_j <= 0.0 {
            continue;
        }

        let log_ret = (mid_j / mid_i).ln();
        let notional = position.abs() * mid_i;
        if notional == 0.0 {
            continue;
        }
        let pnl = position * mid_i * log_ret;

        points.push(HistoricalPoint {
            ts: ts_i,
            spot: mid_i,
            sigma_realized: snap.sigma_annualized,
            notional,
            pnl,
        });
    }

    HistoricalSeries { points }
}

/// Backwards-compatible wrapper to the more explicitly named builder.
pub fn build_series_from_prices(
    prices: &[(SystemTime, f64)],
    window: Duration,
    margin_horizon: Duration,
    position: f64,
) -> HistoricalSeries {
    build_historical_series(prices, window, margin_horizon, position)
}

/// Evaluate calibration parameters against a historical series using the breach + margin loss.
pub fn evaluate_params(
    params: VolCalibParams,
    hist: &HistoricalSeries,
    k_shock: f64,
    delta_t_margin_years: f64,
    target_breach: f64,
    lambda: f64,
) -> CalibScore {
    let mut breaches = 0.0;
    let mut margin_pct_acc = 0.0;
    let mut n = 0.0;

    for point in &hist.points {
        let sigma_realized = point.sigma_realized;
        let mut sigma_implied = sigma_realized * params.risk_premium;
        sigma_implied = sigma_implied.max(params.vol_floor).min(params.vol_cap);

        let margin = k_shock * point.notional * sigma_implied * delta_t_margin_years.sqrt();
        let breach = if -point.pnl > margin { 1.0 } else { 0.0 };

        breaches += breach;
        margin_pct_acc += margin / point.notional;
        n += 1.0;
    }

    if n == 0.0 {
        return CalibScore {
            loss: f64::INFINITY,
            breach_rate: 0.0,
            avg_margin: 0.0,
        };
    }

    let breach_rate = breaches / n;
    let avg_margin = margin_pct_acc / n;
    let penalty_breach = ((breach_rate - target_breach).max(0.0) / target_breach).powi(2);
    let loss = penalty_breach + lambda * avg_margin;

    CalibScore {
        loss,
        breach_rate,
        avg_margin,
    }
}

/// Grid search over vol floor/cap/risk premium ranges; returns the best result by lowest loss.
pub fn grid_search(
    grid: GridSpec,
    hist: &HistoricalSeries,
    k_shock: f64,
    delta_t_margin_years: f64,
    target_breach: f64,
    lambda: f64,
) -> Option<CalibResult> {
    let mut best: Option<CalibResult> = None;

    for vol_floor in range_iter(grid.vol_floor) {
        for vol_cap in range_iter(grid.vol_cap) {
            if vol_cap <= vol_floor {
                continue;
            }
            for risk_premium in range_iter(grid.risk_premium) {
                let params = VolCalibParams {
                    vol_floor,
                    vol_cap,
                    risk_premium,
                };
                let score = evaluate_params(
                    params,
                    hist,
                    k_shock,
                    delta_t_margin_years,
                    target_breach,
                    lambda,
                );

                if let Some(ref mut current_best) = best {
                    if score.loss < current_best.score.loss {
                        *current_best = CalibResult { params, score };
                    }
                } else {
                    best = Some(CalibResult { params, score });
                }
            }
        }
    }

    best
}

fn range_iter(range: ParamRange) -> impl Iterator<Item = f64> {
    let mut values = Vec::new();
    if range.step <= 0.0 {
        return values.into_iter();
    }
    let mut v = range.start;
    while v <= range.end + 1e-12 {
        values.push(v);
        v += range.step;
    }
    values.into_iter()
}

/// Helper to convert a duration horizon to year fraction.
pub fn duration_to_years(d: Duration) -> f64 {
    d.as_secs_f64() / YEAR_SECS
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand_distr::{Distribution, Normal};

    fn synthetic_prices(
        s0: f64,
        sigma: f64,
        dt: Duration,
        steps: usize,
    ) -> Vec<(SystemTime, f64)> {
        let mut out = Vec::with_capacity(steps);
        let mut p = s0;
        let mut ts = SystemTime::UNIX_EPOCH;
        let normal = Normal::new(0.0, 1.0).unwrap();
        for _ in 0..steps {
            let z = normal.sample(&mut rand::thread_rng());
            let dt_s = dt.as_secs_f64();
            let drift = -0.5 * sigma * sigma * dt_s;
            let diff = sigma * dt_s.sqrt() * z;
            p *= (drift + diff).exp();
            ts = ts + dt;
            out.push((ts, p));
        }
        out
    }

    #[test]
    fn build_series_generates_pnl_and_notional() {
        let prices = vec![
            (SystemTime::UNIX_EPOCH, 100.0),
            (SystemTime::UNIX_EPOCH + Duration::from_secs(60), 101.0),
            (SystemTime::UNIX_EPOCH + Duration::from_secs(120), 102.0),
        ];
        let series = build_series_from_prices(
            &prices,
            Duration::from_secs(60),
            Duration::from_secs(60),
            1.0,
        );
        assert!(!series.points.is_empty());
        for p in &series.points {
            assert!(p.notional > 0.0);
        }
    }

    #[test]
    fn grid_search_prefers_lower_loss() {
        let prices = synthetic_prices(100.0, 0.2, Duration::from_secs(60), 200);
        let hist = build_series_from_prices(
            &prices,
            Duration::from_secs(300),
            Duration::from_secs(300),
            1.0,
        );
        let grid = GridSpec {
            vol_floor: ParamRange {
                start: 0.05,
                end: 0.10,
                step: 0.05,
            },
            vol_cap: ParamRange {
                start: 0.5,
                end: 1.0,
                step: 0.5,
            },
            risk_premium: ParamRange {
                start: 1.0,
                end: 1.5,
                step: 0.5,
            },
        };
        let res = grid_search(
            grid,
            &hist,
            1.0,
            duration_to_years(Duration::from_secs(300)),
            0.05,
            0.1,
        )
        .expect("grid search should yield a result");
        assert!(res.score.loss.is_finite());
    }

    #[test]
    fn evaluate_params_zero_margin_when_no_series() {
        let score = evaluate_params(
            VolCalibParams {
                vol_floor: 0.1,
                vol_cap: 1.0,
                risk_premium: 1.0,
            },
            &HistoricalSeries::default(),
            1.0,
            0.01,
            0.05,
            0.1,
        );
        assert!(score.loss.is_infinite());
    }
}
