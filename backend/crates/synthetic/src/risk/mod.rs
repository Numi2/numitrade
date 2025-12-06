use std::collections::HashMap;

use crate::model::instrument::InstrumentId;

pub mod scheduler;

pub use scheduler::{
    key_from, BucketCache, BucketKey, PriorityScheduler, WorkItem, WorkKind, classify_priority,
};

/// Aggregated Greeks per underlying.
#[derive(Debug, Clone, Copy, Default)]
pub struct UnderlyingRisk {
    pub delta: f64,
    pub gamma: f64,
    pub vega: f64,
}

impl UnderlyingRisk {
    pub fn add(&mut self, delta: f64, gamma: f64, vega: f64) {
        self.delta += delta;
        self.gamma += gamma;
        self.vega += vega;
    }
}

/// Risk bucketed by underlying.
#[derive(Debug, Clone, Default)]
pub struct AccountRisk {
    pub per_underlying: HashMap<InstrumentId, UnderlyingRisk>,
}

impl AccountRisk {
    pub fn add_position(&mut self, underlying: InstrumentId, delta: f64, gamma: f64, vega: f64) {
        self.per_underlying
            .entry(underlying)
            .or_default()
            .add(delta, gamma, vega);
    }
}

/// Composite portfolio with spot/futures and option Greeks for cross-margin.
#[derive(Debug, Clone, Default)]
pub struct AccountScenarioPortfolio {
    pub spot: HashMap<InstrumentId, f64>,
    pub futures: HashMap<InstrumentId, f64>,
    pub option_risk: AccountRisk,
    /// Optional funding PnL adjustments per underlying under a scenario.
    pub funding_pnl: HashMap<InstrumentId, f64>,
}

impl AccountScenarioPortfolio {
    pub fn add_spot(&mut self, underlying: InstrumentId, qty: f64) {
        *self.spot.entry(underlying).or_default() += qty;
    }

    pub fn add_future(&mut self, underlying: InstrumentId, qty: f64) {
        *self.futures.entry(underlying).or_default() += qty;
    }

    pub fn add_option_greeks(
        &mut self,
        underlying: InstrumentId,
        delta: f64,
        gamma: f64,
        vega: f64,
    ) {
        self.option_risk
            .add_position(underlying, delta, gamma, vega);
    }

    pub fn add_funding_pnl(&mut self, underlying: InstrumentId, pnl: f64) {
        *self.funding_pnl.entry(underlying).or_default() += pnl;
    }
}

impl ScenarioPricer for AccountScenarioPortfolio {
    fn pnl_under_scenario(&self, scenario: &Scenario) -> f64 {
        let mut pnl = 0.0;
        for (underlying, qty) in &self.spot {
            let ds = *scenario.spot_shock.get(underlying).unwrap_or(&0.0);
            pnl += qty * ds;
        }
        for (underlying, qty) in &self.futures {
            let ds = *scenario.spot_shock.get(underlying).unwrap_or(&0.0);
            pnl += qty * ds;
        }
        pnl += self.option_risk.pnl_under_scenario(scenario);
        for (underlying, funding) in &self.funding_pnl {
            let _ = underlying;
            pnl += funding;
        }
        pnl
    }
}

/// Price/vol shock scenario.
#[derive(Debug, Clone, Default)]
pub struct Scenario {
    pub id: u32,
    pub spot_shock: HashMap<InstrumentId, f64>, // ΔS in price units
    pub vol_shock: HashMap<InstrumentId, f64>,  // Δσ absolute
}

impl Scenario {
    pub fn new(id: u32) -> Self {
        Self {
            id,
            spot_shock: HashMap::new(),
            vol_shock: HashMap::new(),
        }
    }
}

/// Implement for any portfolio that can reprice under a scenario.
pub trait ScenarioPricer {
    fn pnl_under_scenario(&self, scenario: &Scenario) -> f64;
}

impl ScenarioPricer for AccountRisk {
    fn pnl_under_scenario(&self, scenario: &Scenario) -> f64 {
        let mut pnl = 0.0;
        for (underlying, risk) in &self.per_underlying {
            let ds = *scenario.spot_shock.get(underlying).unwrap_or(&0.0);
            let dvol = *scenario.vol_shock.get(underlying).unwrap_or(&0.0);
            pnl += risk.delta * ds + 0.5 * risk.gamma * ds * ds + risk.vega * dvol;
        }
        pnl
    }
}

#[derive(Debug, Clone, Copy)]
pub struct MarginParams {
    /// Additive buffer multiplier on top of worst-case loss.
    pub buffer: f64,
    /// Maintenance is derived as initial_margin * maintenance_factor.
    pub maintenance_factor: f64,
}

impl Default for MarginParams {
    fn default() -> Self {
        Self {
            buffer: 0.10,
            maintenance_factor: 0.5,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct MarginResult {
    pub initial_margin: f64,
    pub maintenance_margin: f64,
    pub worst_scenario: Option<u32>,
}

/// Compute worst-scenario loss and derive initial/maintenance margins.
pub fn compute_margin<P: ScenarioPricer>(
    portfolio: &P,
    scenarios: &[Scenario],
    params: MarginParams,
) -> MarginResult {
    let mut worst_loss = 0.0;
    let mut worst_id = None;

    for sc in scenarios {
        let pnl = portfolio.pnl_under_scenario(sc);
        let loss = (-pnl).max(0.0);
        if loss > worst_loss {
            worst_loss = loss;
            worst_id = Some(sc.id);
        }
    }

    let initial_margin = worst_loss * (1.0 + params.buffer);
    let maintenance_margin = initial_margin * params.maintenance_factor;

    MarginResult {
        initial_margin,
        maintenance_margin,
        worst_scenario: worst_id,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarginStatus {
    Ok,
    Restricted,
    Liquidation,
}

pub fn evaluate_margin_status(equity: f64, margin: &MarginResult) -> MarginStatus {
    evaluate_margin_status_simple(equity, margin.initial_margin, margin.maintenance_margin)
}

/// Margin status using explicit inputs.
pub fn evaluate_margin_status_simple(
    equity: f64,
    initial_margin: f64,
    maintenance_margin: f64,
) -> MarginStatus {
    if equity < maintenance_margin {
        MarginStatus::Liquidation
    } else if equity < initial_margin {
        MarginStatus::Restricted
    } else {
        MarginStatus::Ok
    }
}

/// Gamma risk cap measure using max absolute price move.
pub fn gamma_risk_measure(gamma: f64, max_price_move: f64) -> f64 {
    0.5 * gamma.abs() * max_price_move * max_price_move
}

pub fn exceeds_gamma_cap(account: &AccountRisk, max_price_move: f64, gamma_cap: f64) -> bool {
    account
        .per_underlying
        .values()
        .any(|r| gamma_risk_measure(r.gamma, max_price_move) > gamma_cap)
}

/// Gamma risk for an underlying using fractional price move.
pub fn gamma_risk(underlying: &UnderlyingRisk, spot: f64, max_move_frac: f64) -> f64 {
    let max_move = spot.abs() * max_move_frac;
    gamma_risk_measure(underlying.gamma, max_move)
}

#[derive(Debug, Clone, PartialEq)]
pub enum GammaStatus {
    Ok,
    Breached {
        instrument: InstrumentId,
        risk: f64,
        cap: f64,
    },
}

pub fn check_gamma_caps(
    account: &AccountRisk,
    spot_map: &HashMap<InstrumentId, f64>,
    max_move_frac: f64,
    cap_map: &HashMap<InstrumentId, f64>,
) -> GammaStatus {
    for (inst, risk) in &account.per_underlying {
        let spot = *spot_map.get(inst).unwrap_or(&0.0);
        let cap = *cap_map.get(inst).unwrap_or(&f64::INFINITY);
        let g_risk = gamma_risk(risk, spot, max_move_frac);
        if g_risk > cap {
            return GammaStatus::Breached {
                instrument: *inst,
                risk: g_risk,
                cap,
            };
        }
    }
    GammaStatus::Ok
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn margin_aggregates_spot_and_greeks() {
        let mut portfolio = AccountScenarioPortfolio::default();
        let under = InstrumentId(1);
        portfolio.add_spot(under, 1.0); // long 1 unit
        portfolio.add_option_greeks(under, -0.5, -0.2, 0.0); // short delta, short gamma

        let mut sc = Scenario::new(1);
        sc.spot_shock.insert(under, -10.0); // price drop by 10

        let margin = compute_margin(
            &portfolio,
            &[sc],
            MarginParams {
                buffer: 0.0,
                maintenance_factor: 0.5,
            },
        );
        // spot pnl = -10, option delta pnl = +5, gamma pnl = -0.5 * 0.2 * 100
        // approx loss = -10 + 5 - 2 = -7
        assert!(
            margin.initial_margin > 0.0,
            "margin should reflect worst loss"
        );
        assert_eq!(margin.worst_scenario, Some(1));
    }

    #[test]
    fn gamma_cap_trips() {
        let mut risk = AccountRisk::default();
        let under = InstrumentId(1);
        risk.add_position(under, 0.0, -5.0, 0.0);
        assert!(exceeds_gamma_cap(&risk, 20.0, 900.0));
        assert!(!exceeds_gamma_cap(&risk, 5.0, 900.0));
    }

    #[test]
    fn margin_status_transitions() {
        let margin = MarginResult {
            initial_margin: 100.0,
            maintenance_margin: 60.0,
            worst_scenario: None,
        };
        assert_eq!(evaluate_margin_status(120.0, &margin), MarginStatus::Ok);
        assert_eq!(evaluate_margin_status(80.0, &margin), MarginStatus::Restricted);
        assert_eq!(
            evaluate_margin_status(50.0, &margin),
            MarginStatus::Liquidation
        );
    }

    #[test]
    fn gamma_cap_status() {
        let mut risk = AccountRisk::default();
        let under = InstrumentId(1);
        risk.add_position(under, 0.0, 5.0, 0.0);
        let mut spot = HashMap::new();
        spot.insert(under, 100.0);
        let mut caps = HashMap::new();
        caps.insert(under, 100.0); // small cap
        let status = check_gamma_caps(&risk, &spot, 0.2, &caps);
        assert!(matches!(status, GammaStatus::Breached { .. }));
    }
}
