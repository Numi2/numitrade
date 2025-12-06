use std::time::{SystemTime, UNIX_EPOCH};

use nalgebra::{DMatrix, DVector};
use rand::prelude::*;
use rand::rngs::StdRng;
use rand_distr::StandardNormal;
use rayon::prelude::*;

use super::{PriceResult, Pricer};
use crate::model::instrument::{ExerciseStyle, OptionInstrument};
use crate::model::payoff::{Payoff, VanillaOptionPayoff};

pub struct LsmAmericanPricer {
    pub n_paths: usize,
    pub n_steps: usize,
    pub basis_degree: usize,
}

impl LsmAmericanPricer {
    pub fn new(n_paths: usize, n_steps: usize, basis_degree: usize) -> Self {
        Self {
            n_paths,
            n_steps,
            basis_degree,
        }
    }

    fn time_to_expiry(expiry: SystemTime) -> f64 {
        let now = SystemTime::now();
        match expiry.duration_since(now) {
            Ok(dur) => dur.as_secs_f64() / (365.0 * 24.0 * 3600.0),
            Err(_) => 0.0,
        }
    }

    fn intrinsic_value(inst: &OptionInstrument, spot: f64) -> f64 {
        let payoff_fn: VanillaOptionPayoff = inst.into();
        payoff_fn.payoff(spot)
    }

    fn simulate_paths(&self, spot: f64, vol: f64, rate: f64, carry: f64, t: f64) -> Vec<Vec<f64>> {
        assert!(self.n_steps > 0, "n_steps must be positive");
        assert!(self.n_paths > 0, "n_paths must be positive");

        let dt = t / self.n_steps as f64;
        let drift = (rate - carry - 0.5 * vol * vol) * dt;
        let vol_sqrt_dt = vol * dt.sqrt();

        (0..self.n_paths)
            .into_par_iter()
            .map(|seed_offset| {
                let mut rng = StdRng::seed_from_u64(
                    (seed_offset as u64)
                        ^ (SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_nanos() as u64),
                );
                let mut s = spot;
                let mut path = Vec::with_capacity(self.n_steps + 1);
                path.push(s);
                for _ in 0..self.n_steps {
                    let z: f64 = rng.sample(StandardNormal);
                    let incr = drift + vol_sqrt_dt * z;
                    s *= incr.exp();
                    path.push(s);
                }
                path
            })
            .collect()
    }

    fn basis(&self, x: f64) -> Vec<f64> {
        let mut v = Vec::with_capacity(self.basis_degree);
        let mut current = 1.0;
        for _ in 0..self.basis_degree {
            v.push(current);
            current *= x;
        }
        v
    }

    fn regress(&self, xs: &[f64], ys: &[f64]) -> Vec<f64> {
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
        t: f64,
    ) -> f64 {
        let payoff_fn: VanillaOptionPayoff = inst.into();
        let t = t.max(1e-8);
        let dt = t / self.n_steps as f64;
        let disc = (-rate * dt).exp();
        let paths = self.simulate_paths(spot, vol, rate, carry, t);
        let m = self.n_paths;
        let n = self.n_steps;

        let mut cashflows: Vec<Vec<f64>> = vec![vec![0.0; n + 1]; m];

        for (p, path) in paths.iter().enumerate() {
            let s_t = path[n];
            cashflows[p][n] = payoff_fn.payoff(s_t);
        }

        // include j=0 so immediate exercise is considered
        for j in (0..=n - 1).rev() {
            let mut xs = Vec::new();
            let mut ys = Vec::new();

            for (p, path) in paths.iter().enumerate() {
                let s_j = path[j];
                let exercise_value = payoff_fn.payoff(s_j);
                if exercise_value <= 0.0 {
                    continue;
                }

                let mut cf = 0.0;
                let mut disc_pow = 1.0;
                for k in (j + 1)..=n {
                    disc_pow *= disc;
                    cf += cashflows[p][k] * disc_pow;
                }

                if cf > 0.0 {
                    xs.push(s_j);
                    ys.push(cf);
                }
            }

            let beta = self.regress(&xs, &ys);

            for (p, path) in paths.iter().enumerate() {
                let s_j = path[j];
                let exercise_value = payoff_fn.payoff(s_j);
                if exercise_value <= 0.0 {
                    continue;
                }

                let cv = self.continuation_value(&beta, s_j);
                if exercise_value > cv {
                    for k in (j + 1)..=n {
                        cashflows[p][k] = 0.0;
                    }
                    cashflows[p][j] = exercise_value;
                }
            }
        }

        let mut price = 0.0;
        for path_cf in cashflows.iter().take(m) {
            let mut path_value = 0.0;
            let mut disc_pow = 1.0;
            for cf in path_cf.iter().take(n + 1) {
                if *cf != 0.0 {
                    path_value += *cf * disc_pow;
                }
                disc_pow *= disc;
            }
            price += path_value;
        }

        price / (m as f64)
    }

    fn european_price_mc(
        &self,
        inst: &OptionInstrument,
        spot: f64,
        vol: f64,
        rate: f64,
        carry: f64,
        t: f64,
    ) -> f64 {
        let payoff_fn: VanillaOptionPayoff = inst.into();
        let paths = self.simulate_paths(spot, vol, rate, carry, t);
        let disc = (-rate * t).exp();
        let mut acc = 0.0;
        for path in paths.iter() {
            let s_t = path.last().copied().unwrap_or(spot);
            acc += payoff_fn.payoff(s_t) * disc;
        }
        acc / (self.n_paths as f64)
    }

    fn base_price(&self, inst: &OptionInstrument, ctx: &MarketCtx) -> f64 {
        if ctx.t <= 0.0 {
            return Self::intrinsic_value(inst, ctx.spot);
        }

        match inst.style {
            ExerciseStyle::American => {
                self.lsm_price(inst, ctx.spot, ctx.vol, ctx.rate, ctx.carry, ctx.t)
            }
            ExerciseStyle::European => {
                self.european_price_mc(inst, ctx.spot, ctx.vol, ctx.rate, ctx.carry, ctx.t)
            }
        }
    }

    fn bump_greek(
        &self,
        inst: &OptionInstrument,
        ctx: &MarketCtx,
        bump: f64,
        kind: GreekKind,
    ) -> f64 {
        if ctx.t <= 0.0 {
            return 0.0;
        }

        let base = self.base_price(inst, ctx);
        match kind {
            GreekKind::Delta => {
                let up_ctx = MarketCtx {
                    spot: ctx.spot * (1.0 + bump),
                    ..*ctx
                };
                let up = self.base_price(inst, &up_ctx);
                let denom = ctx.spot * bump;
                if denom.abs() < f64::EPSILON {
                    0.0
                } else {
                    (up - base) / denom
                }
            }
            GreekKind::Gamma => {
                let up_ctx = MarketCtx {
                    spot: ctx.spot * (1.0 + bump),
                    ..*ctx
                };
                let down_ctx = MarketCtx {
                    spot: ctx.spot * (1.0 - bump),
                    ..*ctx
                };
                let up = self.base_price(inst, &up_ctx);
                let down = self.base_price(inst, &down_ctx);
                let denom = (ctx.spot * bump).powi(2);
                if denom.abs() < f64::EPSILON {
                    0.0
                } else {
                    (up - 2.0 * base + down) / denom
                }
            }
            GreekKind::Vega => {
                let up_ctx = MarketCtx {
                    vol: ctx.vol * (1.0 + bump),
                    ..*ctx
                };
                let up = self.base_price(inst, &up_ctx);
                let denom = ctx.vol * bump;
                if denom.abs() < f64::EPSILON {
                    0.0
                } else {
                    (up - base) / denom
                }
            }
            GreekKind::Rho => {
                let up_ctx = MarketCtx {
                    rate: ctx.rate * (1.0 + bump),
                    ..*ctx
                };
                let up = self.base_price(inst, &up_ctx);
                let denom = ctx.rate * bump;
                if denom.abs() < f64::EPSILON {
                    0.0
                } else {
                    (up - base) / denom
                }
            }
            GreekKind::Theta => {
                let one_day = 1.0 / 365.0;
                let t_shorter = (ctx.t - one_day).max(0.0);
                let shorter_ctx = MarketCtx {
                    t: t_shorter,
                    ..*ctx
                };
                let shorter = self.base_price(inst, &shorter_ctx);
                (shorter - base) / one_day
            }
        }
    }
}

#[derive(Clone, Copy)]
struct MarketCtx {
    spot: f64,
    vol: f64,
    rate: f64,
    carry: f64,
    t: f64,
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
        let t = Self::time_to_expiry(inst.expiry);

        if t <= 0.0 {
            let intrinsic = Self::intrinsic_value(inst, spot);
            return PriceResult {
                price: intrinsic,
                delta: 0.0,
                gamma: 0.0,
                vega: 0.0,
                theta: 0.0,
                rho: 0.0,
            };
        }

        let ctx = MarketCtx {
            spot,
            vol,
            rate,
            carry,
            t,
        };
        let base_price = self.base_price(inst, &ctx);
        let bump = 0.01;
        let delta = self.bump_greek(inst, &ctx, bump, GreekKind::Delta);
        let gamma = self.bump_greek(inst, &ctx, bump, GreekKind::Gamma);
        let vega = self.bump_greek(inst, &ctx, bump, GreekKind::Vega);
        let rho = self.bump_greek(inst, &ctx, bump, GreekKind::Rho);
        let theta = self.bump_greek(inst, &ctx, bump, GreekKind::Theta);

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
