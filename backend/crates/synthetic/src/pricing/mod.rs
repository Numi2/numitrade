pub mod lsm_american;
pub mod perpetual_american;

use crate::model::instrument::OptionInstrument;

#[derive(Clone, Debug)]
pub struct PriceResult {
    pub price: f64,
    pub delta: f64,
    pub gamma: f64,
    pub vega: f64,
    pub theta: f64,
    pub rho: f64,
}

pub trait Pricer<I> {
    fn price(&self, inst: &I, spot: f64, vol: f64, rate: f64, carry: f64) -> PriceResult;
}

pub type OptionPricer = dyn Pricer<OptionInstrument> + Send + Sync;

pub use lsm_american::LsmAmericanPricer;
pub use perpetual_american::{PerpetualAmericanOption, PerpetualAmericanPricer};
