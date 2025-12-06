use std::time::{Duration, SystemTime};

use crate::model::instrument::{ExerciseStyle, InstrumentId, OptionInstrument, OptionSide};

#[derive(Clone, Debug)]
pub struct PerpOptionInstrument {
    pub perp_series_id: u64,
    pub underlying: InstrumentId,
    pub side: OptionSide,
    pub strike: f64,
    pub anchor_tenor: Duration,
    pub reference_style: ExerciseStyle,
}

impl PerpOptionInstrument {
    /// Build the finite-tenor anchor option as of `now`.
    pub fn anchor_option(&self, now: SystemTime) -> OptionInstrument {
        OptionInstrument {
            series_id: self.perp_series_id,
            underlying: self.underlying,
            strike: self.strike,
            expiry: now + self.anchor_tenor,
            side: self.side,
            style: self.reference_style,
        }
    }
}
