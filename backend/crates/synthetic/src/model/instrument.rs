use std::time::SystemTime;

use serde::{Deserialize, Serialize};

#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct InstrumentId(pub u64);

#[derive(Copy, Clone, Debug, Serialize, Deserialize)]
pub enum ExerciseStyle {
    European,
    American,
}

#[derive(Copy, Clone, Debug, Serialize, Deserialize)]
pub enum OptionSide {
    Call,
    Put,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OptionInstrument {
    pub series_id: u64,
    pub underlying: InstrumentId,
    pub strike: f64,
    pub expiry: SystemTime,
    pub side: OptionSide,
    pub style: ExerciseStyle,
}

pub trait Instrument {
    fn id(&self) -> u64;
}

impl Instrument for OptionInstrument {
    fn id(&self) -> u64 {
        self.series_id
    }
}
