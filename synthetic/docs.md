

Below is a focused design and Rust code for the genuinely hard parts:
	•	Robust oracle aggregation for tradable + risk “mark prices”
	•	Composable derivative / option model for synthetic tokenized assets
	•	American option pricing engine (Longstaff–Schwartz LSMC) with a clean trait layer
	•	Settlement hooks for tokenized options on your existing exchange/risk infra

I skip trivial plumbing (HTTP/WebSocket setup, logging, basic structs, etc.).

⸻

1. Architecture sketch (what this plugs into)

Assumptions:
	•	You already have:
	•	Matching engine, order books, positions, PnL, margin framework
	•	A WebSocket feed from a trusted market data source
	•	Persistence, accounts, balances, etc.
	•	You want:
	•	A “product engine” for synthetic options/tokenized assets
	•	Oracle → Mark price stream that is robust and suitable for trading + risk
	•	American options (early exercise) pricing that is production quality
	•	Clean API for your existing exchange components to call

Modules:

synthetic/
  oracle/
    mod.rs            // robust mark price aggregation, circuit breakers
  model/
    instrument.rs     // OptionInstrument, SyntheticToken, etc.
    payoff.rs         // payoff abstraction / DSL hooks
  pricing/
    mod.rs            // Pricer trait, PriceResult
    lsm_american.rs   // Longstaff–Schwartz Monte Carlo
  lifecycle/
    settlement.rs     // exercise/expiry events, hooks to existing ledgers / risk


⸻

2. Oracle: robust mark price aggregation (trading + risk marks)

Core ideas:
	•	Consume raw ticks from your existing WebSocket task via a channel
	•	Maintain rolling windows and produce:
	•	FastMark: robust mid for trading (median/trimmed mean, latency-optimized)
	•	RiskMark: short TWAP/vwap for risk, more smoothed
	•	Detect:
	•	Staleness (no ticks for > threshold)
	•	Outliers (jump larger than X standard deviations vs rolling volatility)
	•	Source glitches (bid > ask, negative prices, etc.)
	•	Expose async subscription via tokio::sync::broadcast

Types

// synthetic/oracle/mod.rs

use std::time::{Duration, SystemTime};
use tokio::sync::{mpsc, broadcast};

#[derive(Clone, Debug)]
pub struct RawTick {
    pub ts: SystemTime,
    pub bid: f64,
    pub ask: f64,
    pub last: f64,
    pub volume: f64,
}

#[derive(Clone, Debug)]
pub struct MarkPrice {
    pub ts: SystemTime,
    pub fast_mid: f64,  // for trading / display
    pub risk_mid: f64,  // smoothed, risk engine input
    pub bid: f64,
    pub ask: f64,
}

#[derive(Clone, Debug, thiserror::Error)]
pub enum OracleError {
    #[error("stale data: last tick {0:?} older than {1:?}")]
    Stale(SystemTime, Duration),
    #[error("invalid tick data")]
    InvalidTick,
}

Aggregator

This is where the non-trivial logic lives. It maintains a small rolling window, estimates volatility, rejects outliers, and maintains risk TWAP.

use std::collections::VecDeque;
use std::f64::consts::E;

pub struct OracleAggregator {
    stale_after: Duration,
    max_window: usize,
    // rolling window of last N mids
    mids: VecDeque<(SystemTime, f64)>,
    // exponential moving stats for volatility estimation
    ema_mid: f64,
    ema_var: f64,
    alpha: f64, // smoothing parameter for EMA
}

impl OracleAggregator {
    pub fn new(stale_after: Duration, max_window: usize, alpha: f64) -> Self {
        Self {
            stale_after,
            max_window,
            mids: VecDeque::with_capacity(max_window),
            ema_mid: 0.0,
            ema_var: 0.0,
            alpha,
        }
    }

    fn validate_tick(&self, t: &RawTick) -> Result<(), OracleError> {
        if t.bid <= 0.0 || t.ask <= 0.0 || t.last <= 0.0 {
            return Err(OracleError::InvalidTick);
        }
        if t.bid > t.ask {
            return Err(OracleError::InvalidTick);
        }
        Ok(())
    }

    fn update_stats(&mut self, mid: f64) {
        if self.ema_mid == 0.0 {
            self.ema_mid = mid;
            self.ema_var = 0.0;
            return;
        }
        let diff = mid - self.ema_mid;
        self.ema_mid += self.alpha * diff;
        self.ema_var = (1.0 - self.alpha) * (self.ema_var + self.alpha * diff * diff);
    }

    fn is_outlier(&self, mid: f64, z_thresh: f64) -> bool {
        if self.ema_var <= 0.0 {
            return false;
        }
        let sigma = self.ema_var.sqrt();
        let z = (mid - self.ema_mid).abs() / sigma;
        z > z_thresh
    }

    fn push_mid(&mut self, ts: SystemTime, mid: f64) {
        self.mids.push_back((ts, mid));
        if self.mids.len() > self.max_window {
            self.mids.pop_front();
        }
    }

    fn fast_mid(&self) -> Option<f64> {
        if self.mids.is_empty() {
            return None;
        }
        let mut vals: Vec<f64> = self.mids.iter().map(|(_, m)| *m).collect();
        vals.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let len = vals.len();
        if len % 2 == 1 {
            Some(vals[len / 2])
        } else {
            Some(0.5 * (vals[len / 2 - 1] + vals[len / 2]))
        }
    }

    fn risk_mid(&self, half_life: Duration) -> Option<f64> {
        if self.mids.is_empty() {
            return None;
        }
        let now = SystemTime::now();
        let hl_secs = half_life.as_secs_f64();
        if hl_secs <= 0.0 {
            return self.fast_mid();
        }

        let lambda = (0.5f64).ln() / -hl_secs; // decay rate
        let mut num = 0.0;
        let mut den = 0.0;

        for (ts, mid) in &self.mids {
            let age = now.duration_since(*ts).unwrap_or_default().as_secs_f64();
            let w = ( -lambda * age ).exp();
            num += w * mid;
            den += w;
        }
        if den > 0.0 { Some(num / den) } else { None }
    }

    pub fn on_tick(&mut self, t: RawTick) -> Result<MarkPrice, OracleError> {
        self.validate_tick(&t)?;

        let now = SystemTime::now();
        if now.duration_since(t.ts).unwrap_or_default() > self.stale_after {
            return Err(OracleError::Stale(t.ts, self.stale_after));
        }

        let mid = 0.5 * (t.bid + t.ask);

        // outlier detection
        if self.is_outlier(mid, 5.0) {
            // drop the tick, keep previous marks
            // Depending on your policy you might log & return last mark instead.
            return Err(OracleError::InvalidTick);
        }

        // update state
        self.update_stats(mid);
        self.push_mid(t.ts, mid);

        let fast_mid = self.fast_mid().unwrap_or(mid);
        let risk_mid = self.risk_mid(Duration::from_secs(10)).unwrap_or(fast_mid);

        Ok(MarkPrice {
            ts: t.ts,
            fast_mid,
            risk_mid,
            bid: t.bid,
            ask: t.ask,
        })
    }
}

Async orchestration

This task consumes raw ticks from your WebSocket code; publishes MarkPrice via broadcast.

pub struct OracleHandle {
    pub mark_rx: broadcast::Receiver<MarkPrice>,
}

pub fn spawn_oracle(
    mut raw_tick_rx: mpsc::Receiver<RawTick>,
) -> OracleHandle {
    let (mark_tx, mark_rx) = broadcast::channel::<MarkPrice>(1024);

    tokio::spawn(async move {
        let mut agg = OracleAggregator::new(
            Duration::from_secs(3),
            200,
            0.05,
        );

        while let Some(tick) = raw_tick_rx.recv().await {
            match agg.on_tick(tick) {
                Ok(mark) => {
                    let _ = mark_tx.send(mark);
                }
                Err(e) => {
                    // log, metrics, etc.
                    eprintln!("oracle error: {:?}", e);
                }
            }
        }
    });

    OracleHandle { mark_rx }
}

Your pricing engine, risk engine, etc. can subscribe to this mark_rx and always get up-to-date robust marks.

⸻

3. Product model: options + synthetic token abstraction

Goal: A clean representation of:
	•	Underlying (your existing spot/futures products)
	•	Option series (American vs European)
	•	Tokenized representation (ERC-20–like fungible token) on top of your ledger

Instruments

// synthetic/model/instrument.rs

use std::time::SystemTime;

#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash)]
pub struct InstrumentId(pub u64); // underlying from existing exchange

#[derive(Copy, Clone, Debug)]
pub enum ExerciseStyle {
    European,
    American,
}

#[derive(Copy, Clone, Debug)]
pub enum OptionSide {
    Call,
    Put,
}

#[derive(Clone, Debug)]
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

Payoff abstraction

Payoffs need to be flexible (for future exotics), so define a trait. You can plug in a DSL/WASM layer later.

// synthetic/model/payoff.rs

use super::instrument::{OptionSide, OptionInstrument};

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
            OptionSide::Put  => (self.strike - spot).max(0.0),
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

Synthetic token representation

This is deliberately minimal and meant to hook into your ledger / balance system.

// synthetic/model/synthetic_token.rs

use super::instrument::OptionInstrument;

#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash)]
pub struct SyntheticTokenId(pub u64);

#[derive(Clone, Debug)]
pub struct SyntheticToken {
    pub token_id: SyntheticTokenId,
    pub option: OptionInstrument,
    // policy flags, settlement type etc.
    pub auto_exercise: bool,
    pub physically_settled: bool,
}


⸻

4. Pricing trait + American LSMC engine

Generic pricing trait

// synthetic/pricing/mod.rs

use crate::synthetic::model::instrument::OptionInstrument;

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

// For convenience
pub type OptionPricer = dyn Pricer<OptionInstrument> + Send + Sync;

We pass:
	•	spot: underlying mark (from oracle)
	•	vol: implied volatility (or local vol)
	•	rate: risk-free or funding rate
	•	carry: dividend or basis (q)

American LSMC implementation

Key characteristics for production quality:
	•	Path simulation under risk-neutral measure
	•	Least squares regression with stable linear algebra (nalgebra)
	•	Bump-and-reprice Greeks (can be replaced with pathwise / adjoint later)
	•	Parallel Monte Carlo using rayon (or tokio tasks) for speed

Below is a focused but complete implementation of LSMC for 1D American options.

Dependencies (conceptual)
In Cargo.toml you will need something like:

[dependencies]
rand = "0.8"
rand_distr = "0.4"
nalgebra = "0.33"
rayon = "1.10"

Code

// synthetic/pricing/lsm_american.rs

use std::time::{SystemTime, UNIX_EPOCH};

use rand::prelude::*;
use rand_distr::StandardNormal;
use rayon::prelude::*;
use nalgebra::{DMatrix, DVector};

use crate::synthetic::model::instrument::{OptionInstrument, ExerciseStyle, OptionSide};
use crate::synthetic::model::payoff::{VanillaOptionPayoff, Payoff};
use super::{Pricer, PriceResult};

pub struct LsmAmericanPricer {
    pub n_paths: usize,
    pub n_steps: usize,
    pub basis_degree: usize, // number of polynomial basis functions
}

impl LsmAmericanPricer {
    pub fn new(n_paths: usize, n_steps: usize, basis_degree: usize) -> Self {
        Self { n_paths, n_steps, basis_degree }
    }

    fn year_fraction(expiry: SystemTime) -> f64 {
        let now = SystemTime::now();
        let t_secs = expiry.duration_since(now)
            .unwrap_or_default()
            .as_secs_f64();
        t_secs / (365.0 * 24.0 * 3600.0)
    }

    fn simulate_paths(
        &self,
        spot: f64,
        vol: f64,
        rate: f64,
        carry: f64,
        t: f64,
    ) -> Vec<Vec<f64>> {
        let dt = t / self.n_steps as f64;
        let drift = (rate - carry - 0.5 * vol * vol) * dt;
        let vol_sqrt_dt = vol * dt.sqrt();

        // Each path is generated independently; parallelize with rayon
        (0..self.n_paths).into_par_iter()
            .map(|seed_offset| {
                let mut rng = StdRng::seed_from_u64(
                    // deterministic-ish per worker/snapshot seed
                    (seed_offset as u64)
                    ^ (SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_nanos() as u64)
                );

                let mut s = spot;
                let mut path = Vec::with_capacity(self.n_steps + 1);
                path.push(s);

                for _ in 0..self.n_steps {
                    let z: f64 = rng.sample(StandardNormal);
                    let incr = drift + vol_sqrt_dt * z;
                    s *= (incr).exp();
                    path.push(s);
                }

                path
            })
            .collect()
    }

    fn basis(&self, x: f64) -> Vec<f64> {
        // Polynomial basis 1, x, x^2, ..., x^{degree-1}
        let mut v = Vec::with_capacity(self.basis_degree);
        let mut current = 1.0;
        for _ in 0..self.basis_degree {
            v.push(current);
            current *= x;
        }
        v
    }

    fn regress(&self, xs: &[f64], ys: &[f64]) -> Vec<f64> {
        // Solve (X^T X) beta = X^T y via nalgebra
        let n = xs.len();
        let k = self.basis_degree;

        assert_eq!(n, ys.len());
        if n == 0 {
            return vec![0.0; k];
        }

        let mut x_data = Vec::with_capacity(n * k);
        for &x in xs {
            let b = self.basis(x);
            x_data.extend_from_slice(&b);
        }

        let x_mat = DMatrix::from_row_slice(n, k, &x_data);
        let y_vec = DVector::from_column_slice(ys);

        let xtx = &x_mat.transpose() * &x_mat;
        let xty = &x_mat.transpose() * y_vec;

        match xtx.lu().solve(&xty) {
            Some(beta) => beta.iter().cloned().collect(),
            None => vec![0.0; k],
        }
    }

    fn continuation_value(&self, beta: &[f64], x: f64) -> f64 {
        let mut cv = 0.0;
        let mut power = 1.0;
        for &b in beta {
            cv += b * power;
            power *= x;
        }
        cv
    }

    fn lsm_price(
        &self,
        inst: &OptionInstrument,
        spot: f64,
        vol: f64,
        rate: f64,
        carry: f64,
    ) -> f64 {
        assert!(matches!(inst.style, ExerciseStyle::American));

        let payoff_fn: VanillaOptionPayoff = inst.into();
        let t = Self::year_fraction(inst.expiry).max(1e-6);
        let dt = t / self.n_steps as f64;
        let disc = (-rate * dt).exp();

        let paths = self.simulate_paths(spot, vol, rate, carry, t);

        let m = self.n_paths;
        let n = self.n_steps;

        // cashflows[p][j] = CF realized at time step j for path p
        let mut cashflows: Vec<Vec<f64>> = vec![vec![0.0; n + 1]; m];

        // terminal payoff at maturity
        for (p, path) in paths.iter().enumerate() {
            let s_t = path[n];
            cashflows[p][n] = payoff_fn.payoff(s_t);
        }

        // backward induction
        for j in (1..=n-1).rev() {
            // X: spots at time j, Y: discounted future cashflows
            let mut xs = Vec::new();
            let mut ys = Vec::new();

            for (p, path) in paths.iter().enumerate() {
                let s_j = path[j];
                let exercise_value = payoff_fn.payoff(s_j);
                if exercise_value <= 0.0 {
                    continue;
                }

                // discounted continuation cashflow from j+1 onward
                let mut cf = 0.0;
                let mut disc_pow = 1.0;
                for k in (j+1)..=n {
                    disc_pow *= disc;
                    cf += cashflows[p][k] * disc_pow;
                }

                if cf > 0.0 {
                    xs.push(s_j);
                    ys.push(cf);
                }
            }

            // regression step
            let beta = self.regress(&xs, &ys);

            // exercise vs continuation decision
            for (p, path) in paths.iter().enumerate() {
                let s_j = path[j];
                let exercise_value = payoff_fn.payoff(s_j);
                if exercise_value <= 0.0 {
                    continue;
                }

                let cv = self.continuation_value(&beta, s_j);

                // if exercising is better, overwrite all future CFs
                if exercise_value > cv {
                    // zero future CFs
                    for k in (j+1)..=n {
                        cashflows[p][k] = 0.0;
                    }
                    cashflows[p][j] = exercise_value;
                }
            }
        }

        // discount cashflows back to t0 and average
        let mut price = 0.0;
        for p in 0..m {
            let mut path_value = 0.0;
            let mut disc_pow = 1.0;
            for j in 0..=n {
                if cashflows[p][j] != 0.0 {
                    path_value += cashflows[p][j] * disc_pow;
                }
                disc_pow *= disc;
            }
            price += path_value;
        }

        price / (m as f64)
    }

    fn bump_greek(
        &self,
        inst: &OptionInstrument,
        spot: f64,
        vol: f64,
        rate: f64,
        carry: f64,
        bump: f64,
        kind: GreekKind,
    ) -> f64 {
        let base = self.lsm_price(inst, spot, vol, rate, carry);
        match kind {
            GreekKind::Delta => {
                let up = self.lsm_price(inst, spot * (1.0 + bump), vol, rate, carry);
                (up - base) / (spot * bump)
            }
            GreekKind::Gamma => {
                let up = self.lsm_price(inst, spot * (1.0 + bump), vol, rate, carry);
                let down = self.lsm_price(inst, spot * (1.0 - bump), vol, rate, carry);
                (up - 2.0 * base + down) / ((spot * bump).powi(2))
            }
            GreekKind::Vega => {
                let up = self.lsm_price(inst, spot, vol * (1.0 + bump), rate, carry);
                (up - base) / (vol * bump)
            }
            GreekKind::Rho => {
                let up = self.lsm_price(inst, spot, vol, rate * (1.0 + bump), carry);
                (up - base) / (rate * bump)
            }
            GreekKind::Theta => {
                // approximate by reducing expiry slightly
                // For a better implementation, adjust t directly
                let mut inst_shorter = inst.clone();
                let eps_t = 1.0 / 365.0; // 1 day
                // crude: reduce expiry by one day if possible
                inst_shorter.expiry = inst.expiry - std::time::Duration::from_secs(24*3600);
                let shorter = self.lsm_price(&inst_shorter, spot, vol, rate, carry);
                (shorter - base) / eps_t // per year
            }
        }
    }
}

enum GreekKind {
    Delta,
    Gamma,
    Vega,
    Rho,
    Theta,
}

impl Pricer<OptionInstrument> for LsmAmericanPricer {
    fn price(
        &self,
        inst: &OptionInstrument,
        spot: f64,
        vol: f64,
        rate: f64,
        carry: f64,
    ) -> PriceResult {
        let base_price = match inst.style {
            ExerciseStyle::American => self.lsm_price(inst, spot, vol, rate, carry),
            ExerciseStyle::European => {
                // you can plug an analytic Black–Scholes
                self.lsm_price(inst, spot, vol, rate, carry)
            }
        };

        let bump = 0.01;

        let delta = self.bump_greek(inst, spot, vol, rate, carry, bump, GreekKind::Delta);
        let gamma = self.bump_greek(inst, spot, vol, rate, carry, bump, GreekKind::Gamma);
        let vega  = self.bump_greek(inst, spot, vol, rate, carry, bump, GreekKind::Vega);
        let rho   = self.bump_greek(inst, spot, vol, rate, carry, bump, GreekKind::Rho);
        let theta = self.bump_greek(inst, spot, vol, rate, carry, bump, GreekKind::Theta);

        PriceResult {
            price: base_price,
            delta,
            gamma,
            vega,
            theta,
            rho,
        }
    }
}

This is computationally heavy but embarrassingly parallel; your production setup can:
	•	Share random seeds for pathwise risk
	•	Use multi-core scaling via Rayon
	•	Precompute vol surfaces and pass vol at the series’s strike/expiry

⸻

5. Lifecycle + settlement for tokenized American options

Here we focus on the non-trivial bits: how to hook exercise/expiry into your existing engine with clean events. No balances or DB code.

Events

// synthetic/lifecycle/settlement.rs

use std::time::SystemTime;

use crate::synthetic::model::instrument::OptionInstrument;
use crate::synthetic::model::synthetic_token::{SyntheticTokenId};
use crate::synthetic::oracle::MarkPrice;

#[derive(Clone, Debug)]
pub enum SettlementEvent {
    AutoExercise {
        token_id: SyntheticTokenId,
        series_id: u64,
        holder_account: u64,
        quantity: f64,
        strike: f64,
        side: super::super::model::instrument::OptionSide,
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

Settlement engine surface

We generate events; your exchange consumes them and updates balances, margin, PnL.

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
        use crate::synthetic::model::instrument::OptionSide;

        let s = mark.risk_mid;
        let intrinsic = match option.side {
            OptionSide::Call => (s - option.strike).max(0.0),
            OptionSide::Put  => (option.strike - s).max(0.0),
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
        use crate::synthetic::model::instrument::OptionSide;
        let intrinsic = match option.side {
            OptionSide::Call => (spot - option.strike).max(0.0),
            OptionSide::Put  => (option.strike - spot).max(0.0),
        };

        if intrinsic <= 0.0 {
            // You might reject the exercise or treat as zero payoff
            SettlementEvent::ExpireWorthless {
                token_id,
                series_id: option.series_id,
                holder_account,
                quantity,
                ts,
            }
        } else {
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
}

Your existing risk engine can:
	•	Subscribe to MarkPrice for mark-to-market
	•	Consume SettlementEvent to close positions, update collateral, etc.
	•	Use PriceResult (LSM) for theoretical, margin-based pricing, and scenario shocks

⸻

6. How to wire it in your stack (minimal surface)

At a high level:

// pseudo-wiring

use synthetic::oracle::{spawn_oracle, RawTick};
use synthetic::pricing::lsm_american::LsmAmericanPricer;
use synthetic::pricing::Pricer;
use synthetic::model::instrument::OptionInstrument;

fn main() {
    // 1) Somewhere in your bootstrap:
    // - You spawn WebSocket reader -> raw_tick_tx
    // - You spawn oracle aggregator
    let (raw_tick_tx, raw_tick_rx) = tokio::sync::mpsc::channel::<RawTick>(2048);
    let oracle = spawn_oracle(raw_tick_rx);

    let pricer = LsmAmericanPricer::new(50_000, 50, 3);

    // 2) For each option series, your pricing service:
    // - Reads MarkPrice from oracle
    // - Reads vol/rate from your surfaces
    // - Calls pricer.price(...) and distributes theoretical quote
    // - Feeds risk engine + margin with PriceResult
}


⸻



---


Perpetual options here = “option perps” with funding, not infinite-maturity vanilla.

I will focus on the hard parts:
	•	Coherent model for perp options anchored to a finite tenor (e.g. 30d).
	•	High‑frequency index + theta-aware funding mechanics.
	•	Rust implementation for: instrument, index engine, funding engine, with hooks for your existing risk/matching/routing.

Everything below is meant to plug into the modules I gave you earlier (oracle, LSM pricer, etc.).

⸻

1. Model: perp options with anchor tenor + funding

Definitions:
	•	Underlying mark: S_t (from your existing oracle).
	•	Perp option mid price: P_t (from your perp option order book).
	•	Anchor tenor: T^\* (e.g. 30 days, 7 days).
	•	Reference (“shadow”) option: a standard European option with maturity T^\*, same strike/side, priced off your vol surface:
I_t = C(S_t, K, T^\*; \sigma_t, r_t, q_t)
	•	Goal: perp option behaves like a rolling exposure to a T^\* option:
	•	When the surface is stationary, P_t \approx I_t.
	•	Deviations create funding flows that pull P_t back to I_t.

Funding logic (continuous-time intuition):
	•	Let:
	•	Mispricing term: m_t = \frac{P_t}{I_t} - 1.
	•	Theta term: \theta_t = annualized theta of the anchor option.
	•	Define an effective annualized funding rate:
f_t = \alpha \, m_t + \beta \frac{\theta_t}{I_t}
where:
	•	\alpha controls how aggressively funding punishes mispricing.
	•	\beta controls how much we compensate time decay / carry.

Discrete funding over interval [t_0, t_1]:
	•	Let \Delta t in years.
	•	For a position q (positive for long, negative for short) and mark P_t:
\text{Funding}(q) = - q \, P_t \, f_t \, \Delta t
	•	If P_t > I_t (mispricing positive), f_t > 0, longs pay shorts.
	•	If option is decaying (\theta<0) and \beta < 0, longs pay carry for holding.

This gives:
	•	A clean anchor (finite-tenor option) with known Greeks.
	•	Perp that trades continuously with no expiry.
	•	Funding that is computable in real time and is fully explainable.

⸻

2. Perp option instrument type

Anchor the perp to a synthetic finite-tenor option built on the fly.

// synthetic/perp/instrument.rs

use std::time::{Duration, SystemTime};
use crate::synthetic::model::instrument::{
    InstrumentId, OptionInstrument, OptionSide, ExerciseStyle,
};

#[derive(Clone, Debug)]
pub struct PerpOptionInstrument {
    pub perp_series_id: u64,
    pub underlying: InstrumentId,
    pub side: OptionSide,
    pub strike: f64,
    pub anchor_tenor: Duration,          // e.g. 30 days
    pub reference_style: ExerciseStyle,  // usually European
}

impl PerpOptionInstrument {
    /// Build the reference ("shadow") finite-tenor option at time `now`.
    pub fn anchor_option(&self, now: SystemTime) -> OptionInstrument {
        OptionInstrument {
            series_id: self.perp_series_id, // or a separate anchor id
            underlying: self.underlying,
            strike: self.strike,
            expiry: now + self.anchor_tenor,
            side: self.side,
            style: self.reference_style,
        }
    }
}


⸻

3. Index engine: real-time shadow price + theta

We need:
	•	Vol provider: get implied vol for (underlying, strike, tenor).
	•	Rate provider: risk-free and carry (funding, dividend, basis).
	•	Option pricer: your LSM or BS pricer from the previous answer.

// synthetic/perp/index.rs

use std::sync::Arc;
use std::time::SystemTime;

use crate::synthetic::pricing::{OptionPricer, PriceResult, Pricer};
use crate::synthetic::model::instrument::InstrumentId;
use super::instrument::PerpOptionInstrument;

pub trait VolProvider: Send + Sync {
    fn implied_vol(&self, underlying: InstrumentId, strike: f64, tenor_years: f64) -> f64;
}

pub trait RateProvider: Send + Sync {
    fn risk_free_rate(&self, ccy: &str) -> f64;
    fn carry_rate(&self, underlying: InstrumentId) -> f64;
}

#[derive(Clone, Debug)]
pub struct PerpOptionIndex {
    pub index_price: f64,  // I_t
    pub theta: f64,        // annualized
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
        let vol = self.vol_provider.implied_vol(anchor.underlying, anchor.strike, t_years);
        let r   = self.rate_provider.risk_free_rate(&self.ccy);
        let q   = self.rate_provider.carry_rate(anchor.underlying);

        let res: PriceResult = self.pricer.price(&anchor, spot, vol, r, q);

        PerpOptionIndex {
            index_price: res.price,
            theta: res.theta, // should be per-year in your pricer
            delta: res.delta,
        }
    }
}

You supply:
	•	A production vol surface implementation for VolProvider.
	•	Funding/dividend data for RateProvider.

This index engine is called at tick frequency (or slightly slower) to update I_t, \theta_t, etc. for every perp series.

⸻

4. Funding engine: mispricing + theta components

Hard part: compute a funding rate that:
	•	Pulls P_t toward I_t (mispricing term).
	•	Properly pays for time decay (theta term).
	•	Scales correctly with actual funding interval.

// synthetic/perp/funding.rs

use std::time::{Duration, SystemTime};

use super::index::PerpOptionIndex;

#[derive(Clone, Debug)]
pub struct FundingConfig {
    /// α: how strongly funding punishes mispricing P/I - 1
    pub mispricing_weight: f64,
    /// β: weight on theta / index_price (theta is annualized)
    pub theta_weight: f64,
    /// Base reference interval (e.g. 1 hour). Used for tuning α, β.
    pub base_interval: Duration,
}

#[derive(Clone, Debug)]
pub struct FundingRateSnapshot {
    pub ts: SystemTime,
    /// Annualized effective funding rate (dimensionless)
    pub funding_rate_annualized: f64,
    pub mispricing_component: f64,
    pub theta_component: f64,
}

#[derive(Clone, Debug)]
pub struct FundingPayment {
    pub account_id: u64,
    pub perp_series_id: u64,
    /// Positive for long, negative for short
    pub position: f64,
    /// Positive => credit to account, negative => debit from account
    pub funding_amount: f64,
    pub ts_start: SystemTime,
    pub ts_end: SystemTime,
}

pub struct PerpOptionFundingEngine {
    pub cfg: FundingConfig,
}

impl PerpOptionFundingEngine {
    pub fn compute_rate(
        &self,
        ts: SystemTime,
        perp_mark: f64,
        index: &PerpOptionIndex,
    ) -> FundingRateSnapshot {
        let i = index.index_price.max(1e-8);

        // mispricing term: (P / I - 1)
        let mispricing = perp_mark / i - 1.0;
        let mispricing_component = self.cfg.mispricing_weight * mispricing;

        // theta term: theta / I
        // theta is per-year; this becomes a pure rate component.
        let theta_component = self.cfg.theta_weight * (index.theta / i);

        let funding_rate_annualized = mispricing_component + theta_component;

        FundingRateSnapshot {
            ts,
            funding_rate_annualized,
            mispricing_component,
            theta_component,
        }
    }

    pub fn compute_payment(
        &self,
        rate: &FundingRateSnapshot,
        position: f64,
        perp_mark: f64,
        ts_start: SystemTime,
        ts_end: SystemTime,
        account_id: u64,
        perp_series_id: u64,
    ) -> FundingPayment {
        let dt_secs = ts_end
            .duration_since(ts_start)
            .unwrap_or_default()
            .as_secs_f64();

        let year_secs = 365.0 * 24.0 * 3600.0;
        let dt_years  = dt_secs / year_secs;

        // Raw funding cashflow: q * P * f * Δt
        let raw = position * perp_mark * rate.funding_rate_annualized * dt_years;

        // Convention: raw > 0 means longs owe shorts.
        // So payment credited to account is -raw.
        let funding_amount = -raw;

        FundingPayment {
            account_id,
            perp_series_id,
            position,
            funding_amount,
            ts_start,
            ts_end,
        }
    }
}

Tuning:
	•	mispricing_weight (α):
	•	For a 1-hour funding interval, set α ≈ 1.0 / base_interval_in_years to make funding roughly neutral if perp is at index; highly punitive if persistent mispricing.
	•	theta_weight (β):
	•	Negative, magnitude tuned so that a long perp option roughly pays the theta (time decay) of the anchor option.

Example:
	•	Anchor tenor 30 days.
	•	Time-decay of anchor is −2% of its price per day.
	•	If you want longs to pay ~100% of theta via funding, set β ≈ 1.0.

⸻

5. Integration for max leverage

Given your existing exchange and risk engine:
	1.	Marking:
	•	Underlying mark S_t from your current oracle.
	•	Perp option mid P_t from your perp-option order book (you already have market data infra).
	•	Option vol from your vol surface engine.
	2.	Perp option index loop (fast):
At each underlying or vol tick:
	•	Compute PerpOptionIndex for every perp series using PerpOptionIndexEngine.
	•	Store (index_price, theta, delta).
	3.	Funding loop (periodic, e.g. every minute or hour):
For each perp series:
	•	Take latest perp_mark (mid), PerpOptionIndex.
	•	Compute FundingRateSnapshot via PerpOptionFundingEngine::compute_rate.
	•	For every account with non-zero position q:
	•	Compute FundingPayment with compute_payment.
	•	Hand that to your existing ledger / risk engine.
	4.	High leverage:
	•	Your margin engine already knows how to use price + Greeks:
	•	For perp options, feed it:
	•	Mark price = perp_mark.
	•	Greeks = from the same anchor pricer (delta, gamma, vega etc.) or from a dedicated pricer for perp options (you can start with anchor Greeks).
	•	Because the index/pricing and funding are cheap and run at tick speed, you can:
	•	Recompute required margin per account on every tick (or every few ticks).
	•	Push leverage near the theoretical limit defined by your stress scenarios instead of using blunt static haircuts.

DELIVERABLES:
	•	A perpetual option product that is mathematically anchored to a finite-tenor option.
	•	A funding mechanism that uses mispricing + theta in a clean way.
	•	Rust components focused on the non-trivial parts: real-time index computation and coherent funding rate generation.

