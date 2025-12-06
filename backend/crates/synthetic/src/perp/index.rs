use std::sync::Arc;
use std::time::SystemTime;

use crate::model::instrument::InstrumentId;
use crate::perp::instrument::PerpOptionInstrument;
use crate::pricing::perpetual_american::{PerpetualAmericanOption, PerpetualAmericanPricer};
use crate::pricing::{OptionPricer, PriceResult, Pricer};

pub trait VolProvider: Send + Sync {
    fn implied_vol(&self, underlying: InstrumentId, strike: f64, tenor_years: f64) -> f64;
}

pub trait RateProvider: Send + Sync {
    fn risk_free_rate(&self, ccy: &str) -> f64;
    fn carry_rate(&self, underlying: InstrumentId) -> f64;
}

#[derive(Clone, Debug)]
pub struct PerpOptionIndex {
    pub index_price: f64,
    pub theta: f64,
    pub delta: f64,
}

pub struct PerpOptionIndexEngine<V: VolProvider, R: RateProvider> {
    pub pricer: Arc<OptionPricer>,
    pub vol_provider: V,
    pub rate_provider: R,
    pub ccy: String,
}

impl<V: VolProvider, R: RateProvider> PerpOptionIndexEngine<V, R> {
    pub fn compute_index(
        &self,
        inst: &PerpOptionInstrument,
        spot: f64,
        now: SystemTime,
    ) -> PerpOptionIndex {
        let anchor = inst.anchor_option(now);
        let t_years = inst.anchor_tenor.as_secs_f64() / (365.0 * 24.0 * 3600.0);
        let vol = self
            .vol_provider
            .implied_vol(anchor.underlying, anchor.strike, t_years);
        let r = self.rate_provider.risk_free_rate(&self.ccy);
        let q = self.rate_provider.carry_rate(anchor.underlying);
        let res: PriceResult = self.pricer.price(&anchor, spot, vol, r, q);

        PerpOptionIndex {
            index_price: res.price,
            theta: res.theta,
            delta: res.delta,
        }
    }
}

/// Index engine that prices perpetual-American options directly off realized-vol implied vol.
pub struct PerpetualAmericanIndexEngine<V: VolProvider, R: RateProvider> {
    pub pricer: PerpetualAmericanPricer,
    pub vol_provider: V,
    pub rate_provider: R,
    pub ccy: String,
}

impl<V: VolProvider, R: RateProvider> PerpetualAmericanIndexEngine<V, R> {
    pub fn compute_index(&self, inst: &PerpetualAmericanOption, spot: f64) -> PerpOptionIndex {
        // Tenor is infinite; we pass 0.0 to implied_vol to express "flat" surface.
        let vol = self
            .vol_provider
            .implied_vol(inst.underlying, inst.strike, 0.0);
        let r = self.rate_provider.risk_free_rate(&self.ccy);
        let q = self.rate_provider.carry_rate(inst.underlying);
        let res: PriceResult = self.pricer.price(inst, spot, vol, r, q);

        PerpOptionIndex {
            index_price: res.price,
            theta: res.theta,
            delta: res.delta,
        }
    }
}
