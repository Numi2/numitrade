use std::collections::HashMap;

use crate::{EquityPoint, FillRecord};
use serde::{Deserialize, Serialize};

/// Per-period return derived from the equity curve.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ReturnPoint {
    pub ts_ns: u64,
    pub return_pct: f64,
}

/// Drawdown observation against the running equity peak.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct DrawdownPoint {
    pub ts_ns: u64,
    pub equity: f64,
    pub drawdown_pct: f64,
}

/// Leverage/exposure snapshot at a point in time.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct LeveragePoint {
    pub ts_ns: u64,
    pub gross_exposure: f64,
    pub leverage: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct BacktestMetrics {
    /// (final_equity - start_equity) / start_equity
    pub total_return: f64,
    /// Annualized geometric return using wall clock span.
    pub annualized_return: f64,
    /// Peak-to-trough percentage drawdown.
    pub max_drawdown: f64,
    /// Duration of the worst drawdown window in nanoseconds.
    pub max_drawdown_duration: u64,
    /// Standard deviation of per-period returns.
    pub volatility: f64,
    /// Sharpe-like ratio using the provided risk-free rate (currently 0).
    pub sharpe_like: f64,
    /// Risk-free rate assumed for the Sharpe-like ratio.
    pub risk_free_rate: f64,
    /// Fraction of winning fills.
    pub win_rate: f64,
    /// Average positive PnL per winning fill.
    pub avg_win: f64,
    /// Average absolute PnL per losing fill.
    pub avg_loss: f64,
    /// avg_win / avg_loss.
    pub payoff: f64,
    /// Average leverage across snapshots.
    pub exposure: f64,
    /// Percentage of snapshots where gross_exposure > 0.
    pub time_in_market: f64,
    /// Maximum leverage observed during the run.
    pub max_leverage: f64,
    /// Aggregated PnL by instrument symbol (realized + unrealized at end).
    pub pnl_per_instrument: HashMap<String, f64>,
}

pub struct AnalyticsResult {
    pub metrics: BacktestMetrics,
    pub return_series: Vec<ReturnPoint>,
    pub drawdown_series: Vec<DrawdownPoint>,
}

pub fn compute_analytics(
    equity: &[EquityPoint],
    leverage: &[LeveragePoint],
    fills: &[FillRecord],
    pnl_per_instrument: &HashMap<String, f64>,
    risk_free_rate: f64,
) -> AnalyticsResult {
    if equity.is_empty() {
        return AnalyticsResult {
            metrics: BacktestMetrics::default(),
            return_series: Vec::new(),
            drawdown_series: Vec::new(),
        };
    }
    let start = equity.first().unwrap().equity;
    let end = equity.last().unwrap().equity;
    let total_return = if start == 0.0 {
        0.0
    } else {
        (end - start) / start
    };

    let mut return_series = Vec::new();
    for window in equity.windows(2) {
        let prev = window[0].equity;
        let cur = window[1].equity;
        if prev != 0.0 {
            return_series.push(ReturnPoint {
                ts_ns: window[1].ts_ns,
                return_pct: (cur - prev) / prev,
            });
        }
    }
    let volatility = if return_series.is_empty() {
        0.0
    } else {
        let mean =
            return_series.iter().map(|r| r.return_pct).sum::<f64>() / return_series.len() as f64;
        let var = return_series
            .iter()
            .map(|r| (r.return_pct - mean).powi(2))
            .sum::<f64>()
            / return_series.len() as f64;
        var.sqrt()
    };
    let annualized_return = if equity.len() < 2 {
        total_return
    } else {
        let start_ts = equity.first().unwrap().ts_ns;
        let end_ts = equity.last().unwrap().ts_ns;
        let span_secs = ((end_ts as i128 - start_ts as i128).max(1) as f64) / 1_000_000_000.0;
        let years = span_secs / (365.0 * 24.0 * 3600.0);
        if years <= 0.0 {
            total_return
        } else {
            (1.0 + total_return).powf(1.0 / years) - 1.0
        }
    };
    let avg_ret = if return_series.is_empty() {
        0.0
    } else {
        return_series.iter().map(|r| r.return_pct).sum::<f64>() / return_series.len() as f64
    };
    let sharpe_like = (avg_ret - risk_free_rate) / volatility.max(1e-9);

    let mut peak = equity.first().unwrap().equity;
    let mut max_dd = 0.0;
    let mut max_dd_duration = 0u64;
    let mut dd_start_ts = equity.first().unwrap().ts_ns;
    let mut drawdown_series = Vec::new();
    for pt in equity {
        if pt.equity > peak {
            peak = pt.equity;
            dd_start_ts = pt.ts_ns;
        }
        let dd = if peak > 0.0 {
            (peak - pt.equity) / peak
        } else {
            0.0
        };
        if dd > max_dd {
            max_dd = dd;
            max_dd_duration = pt.ts_ns.saturating_sub(dd_start_ts);
        }
        drawdown_series.push(DrawdownPoint {
            ts_ns: pt.ts_ns,
            equity: pt.equity,
            drawdown_pct: dd,
        });
    }

    let mut wins = 0u64;
    let mut losses = 0u64;
    let mut win_sum = 0.0;
    let mut loss_sum = 0.0;
    for fill in fills {
        if fill.qty == 0 {
            continue;
        }
        // PnL proxy per fill; strategy attribution happens at the series level.
        let pnl = (fill.price as f64) * (fill.qty as f64);
        if pnl > 0.0 {
            wins += 1;
            win_sum += pnl;
        } else if pnl < 0.0 {
            losses += 1;
            loss_sum += pnl.abs();
        }
    }
    let win_rate = if wins + losses == 0 {
        0.0
    } else {
        wins as f64 / (wins + losses) as f64
    };
    let avg_win = if wins == 0 {
        0.0
    } else {
        win_sum / wins as f64
    };
    let avg_loss = if losses == 0 {
        0.0
    } else {
        loss_sum / losses as f64
    };
    let payoff = if avg_loss == 0.0 {
        0.0
    } else {
        avg_win / avg_loss
    };

    let time_in_market = if leverage.is_empty() {
        0.0
    } else {
        leverage.iter().filter(|l| l.gross_exposure > 0.0).count() as f64 / leverage.len() as f64
    };
    let exposure = if leverage.is_empty() {
        0.0
    } else {
        leverage.iter().map(|l| l.leverage).sum::<f64>() / leverage.len() as f64
    };
    let max_leverage =
        leverage
            .iter()
            .map(|l| l.leverage)
            .fold(0.0_f64, |max, v| if v > max { v } else { max });

    AnalyticsResult {
        metrics: BacktestMetrics {
            total_return,
            annualized_return,
            max_drawdown: max_dd,
            max_drawdown_duration: max_dd_duration,
            volatility,
            sharpe_like,
            risk_free_rate,
            win_rate,
            avg_win,
            avg_loss,
            payoff,
            exposure,
            time_in_market,
            max_leverage,
            pnl_per_instrument: pnl_per_instrument.clone(),
        },
        return_series,
        drawdown_series,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::EquityPoint;

    fn equity_points(levels: &[f64], step_ns: u64) -> Vec<EquityPoint> {
        levels
            .iter()
            .enumerate()
            .map(|(idx, eq)| EquityPoint {
                ts_ns: idx as u64 * step_ns,
                equity: *eq,
            })
            .collect()
    }

    fn leverage_points(len: usize, exposure: f64, step_ns: u64) -> Vec<LeveragePoint> {
        (0..len)
            .map(|idx| LeveragePoint {
                ts_ns: idx as u64 * step_ns,
                gross_exposure: exposure,
                leverage: exposure,
            })
            .collect()
    }

    #[test]
    fn steady_up_trend_has_zero_drawdown_and_positive_return() {
        let equity = equity_points(&[100.0, 110.0, 121.0], 86_400_000_000);
        let leverage = leverage_points(equity.len(), 0.5, 86_400_000_000);
        let mut pnl = HashMap::new();
        pnl.insert("SYM".to_string(), 21.0);
        let result = compute_analytics(&equity, &leverage, &[], &pnl, 0.0);
        assert!((result.metrics.total_return - 0.21).abs() < 1e-9);
        assert_eq!(result.metrics.max_drawdown, 0.0);
        assert_eq!(result.metrics.max_drawdown_duration, 0);
        assert_eq!(result.metrics.time_in_market, 1.0);
        assert!((result.metrics.exposure - 0.5).abs() < 1e-9);
        assert_eq!(
            result
                .metrics
                .pnl_per_instrument
                .get("SYM")
                .copied()
                .unwrap_or_default(),
            21.0
        );
        for r in result.return_series {
            assert!((r.return_pct - 0.10).abs() < 1e-9);
        }
    }

    #[test]
    fn drawdown_series_tracks_peak_to_trough() {
        let equity = equity_points(&[100.0, 80.0, 70.0, 90.0], 1_000_000_000);
        let leverage = leverage_points(equity.len(), 1.0, 1_000_000_000);
        let res = compute_analytics(&equity, &leverage, &[], &HashMap::new(), 0.0);
        // peak 100 to trough 70 -> 30% drawdown
        assert!((res.metrics.max_drawdown - 0.30).abs() < 1e-6);
        assert_eq!(res.drawdown_series.len(), equity.len());
        assert_eq!(
            res.metrics.max_drawdown_duration,
            // from peak at t0 to trough at t2
            2_000_000_000
        );
    }

    #[test]
    fn sharpe_respects_risk_free_rate() {
        let equity = equity_points(&[100.0, 110.0], 86_400_000_000);
        let leverage = leverage_points(equity.len(), 1.0, 86_400_000_000);
        let res_zero = compute_analytics(&equity, &leverage, &[], &HashMap::new(), 0.0);
        let res_rfr = compute_analytics(&equity, &leverage, &[], &HashMap::new(), 0.05);
        assert!(res_rfr.metrics.sharpe_like < res_zero.metrics.sharpe_like);
    }
}
