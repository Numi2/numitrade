use super::instrument::{OptionInstrument, OptionSide};

pub trait Payoff {
    fn payoff(&self, spot: f64) -> f64;
}

#[derive(Clone, Debug)]
pub struct VanillaOptionPayoff {
    pub side: OptionSide,
    pub strike: f64,
}

impl Payoff for VanillaOptionPayoff {
    fn payoff(&self, spot: f64) -> f64 {
        match self.side {
            OptionSide::Call => (spot - self.strike).max(0.0),
            OptionSide::Put => (self.strike - spot).max(0.0),
        }
    }
}

impl From<&OptionInstrument> for VanillaOptionPayoff {
    fn from(inst: &OptionInstrument) -> Self {
        Self {
            side: inst.side,
            strike: inst.strike,
        }
    }
}
