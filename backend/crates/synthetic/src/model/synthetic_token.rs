use super::instrument::OptionInstrument;

#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash)]
pub struct SyntheticTokenId(pub u64);

#[derive(Clone, Debug)]
pub struct SyntheticToken {
    pub token_id: SyntheticTokenId,
    pub option: OptionInstrument,
    pub auto_exercise: bool,
    pub physically_settled: bool,
}
