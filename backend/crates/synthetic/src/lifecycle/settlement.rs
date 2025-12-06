use std::time::SystemTime;

use crate::model::instrument::{OptionInstrument, OptionSide};
use crate::model::synthetic_token::SyntheticTokenId;
use crate::oracle::MarkPrice;

#[derive(Clone, Debug)]
pub enum SettlementEvent {
    AutoExercise {
        token_id: SyntheticTokenId,
        series_id: u64,
        holder_account: u64,
        quantity: f64,
        strike: f64,
        side: OptionSide,
        mark_price: f64,
        ts: SystemTime,
    },
    ExpireWorthless {
        token_id: SyntheticTokenId,
        series_id: u64,
        holder_account: u64,
        quantity: f64,
        ts: SystemTime,
    },
}

pub trait SettlementEngine {
    fn on_expiry(
        &self,
        token_id: SyntheticTokenId,
        option: &OptionInstrument,
        mark: &MarkPrice,
        holder_account: u64,
        quantity: f64,
    ) -> SettlementEvent;

    fn on_manual_exercise(
        &self,
        token_id: SyntheticTokenId,
        option: &OptionInstrument,
        spot: f64,
        holder_account: u64,
        quantity: f64,
        ts: SystemTime,
    ) -> SettlementEvent;
}

pub struct DefaultSettlementEngine;

impl SettlementEngine for DefaultSettlementEngine {
    fn on_expiry(
        &self,
        token_id: SyntheticTokenId,
        option: &OptionInstrument,
        mark: &MarkPrice,
        holder_account: u64,
        quantity: f64,
    ) -> SettlementEvent {
        let s = mark.risk_mid;
        let intrinsic = match option.side {
            OptionSide::Call => (s - option.strike).max(0.0),
            OptionSide::Put => (option.strike - s).max(0.0),
        };

        if intrinsic > 0.0 {
            SettlementEvent::AutoExercise {
                token_id,
                series_id: option.series_id,
                holder_account,
                quantity,
                strike: option.strike,
                side: option.side,
                mark_price: s,
                ts: mark.ts,
            }
        } else {
            SettlementEvent::ExpireWorthless {
                token_id,
                series_id: option.series_id,
                holder_account,
                quantity,
                ts: mark.ts,
            }
        }
    }

    fn on_manual_exercise(
        &self,
        token_id: SyntheticTokenId,
        option: &OptionInstrument,
        spot: f64,
        holder_account: u64,
        quantity: f64,
        ts: SystemTime,
    ) -> SettlementEvent {
        SettlementEvent::AutoExercise {
            token_id,
            series_id: option.series_id,
            holder_account,
            quantity,
            strike: option.strike,
            side: option.side,
            mark_price: spot,
            ts,
        }
    }
}
