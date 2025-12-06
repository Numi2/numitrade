// synthetic/pricing/perpetual_american.rs

use crate::model::instrument::{InstrumentId, OptionSide};
use crate::pricing::{PriceResult, Pricer};

#[derive(Clone, Debug)]
pub struct PerpetualAmericanOption {
    pub series_id: u64,
    pub underlying: InstrumentId,
    pub side: OptionSide,
    pub strike: f64,
}

pub struct PerpetualAmericanPricer;

impl PerpetualAmericanPricer {
    fn roots_gamma(sigma: f64, r: f64, q: f64) -> (f64, f64) {
        // Solve: 0.5 σ^2 γ^2 + (r - q - 0.5σ^2) γ - r = 0
        let a = 0.5 * sigma * sigma;
        let b = (r - q) - 0.5 * sigma * sigma;
        let c = -r;

        let disc = b * b - 4.0 * a * c;
        let disc = disc.max(0.0).sqrt();

        let gamma1 = (-b + disc) / (2.0 * a);
        let gamma2 = (-b - disc) / (2.0 * a);

        // One root > 1, one < 0
        if gamma1 > gamma2 {
            (gamma1, gamma2)
        } else {
            (gamma2, gamma1)
        }
    }

    fn price_call(s: f64, k: f64, sigma: f64, r: f64, q: f64) -> f64 {
        // With non-positive carry, early exercise is never optimal; the perpetual
        // call converges to the spot value as expiry → ∞ (PV(strike) → 0).
        if q <= 0.0 {
            return s.max((s - k).max(0.0)).max(0.0);
        }

        let (gamma1, _gamma2) = Self::roots_gamma(sigma, r, q);
        // require gamma1 > 1 for well-defined solution
        if gamma1 <= 1.0 {
            return 0.0;
        }

        let s_star = (gamma1 / (gamma1 - 1.0)) * k;
        if s >= s_star {
            return (s - k).max(0.0);
        }

        let a = (s_star - k) / s_star.powf(gamma1);
        (a * s.powf(gamma1)).max(0.0)
    }

    fn price_put(s: f64, k: f64, sigma: f64, r: f64, q: f64) -> f64 {
        let (_gamma1, gamma2) = Self::roots_gamma(sigma, r, q);
        // gamma2 should be < 0
        if gamma2 >= 0.0 {
            return (k - s).max(0.0).max(0.0);
        }

        let s_star = (gamma2 / (gamma2 - 1.0)) * k;
        if s <= s_star {
            return (k - s).max(0.0);
        }

        let b = (k - s_star) / s_star.powf(gamma2);
        (b * s.powf(gamma2)).max(0.0)
    }

    fn price_raw(side: OptionSide, s: f64, k: f64, sigma: f64, r: f64, q: f64) -> f64 {
        match side {
            OptionSide::Call => Self::price_call(s, k, sigma, r, q),
            OptionSide::Put => Self::price_put(s, k, sigma, r, q),
        }
    }

    /// Simple finite-difference Greeks via bump-and-reprice around the closed-form price.
    fn greeks_fd(side: OptionSide, s: f64, k: f64, sigma: f64, r: f64, q: f64) -> PriceResult {
        let base = Self::price_raw(side, s, k, sigma, r, q);

        let bump_s = 0.01;
        let bump_vol = 0.01;
        let bump_r = 0.0001;

        let up_s = Self::price_raw(side, s * (1.0 + bump_s), k, sigma, r, q);
        let down_s = Self::price_raw(side, s * (1.0 - bump_s), k, sigma, r, q);

        let delta = (up_s - down_s) / (2.0 * s * bump_s);
        let gamma = (up_s - 2.0 * base + down_s) / ((s * bump_s).powi(2));

        let up_vol = Self::price_raw(side, s, k, sigma * (1.0 + bump_vol), r, q);
        let vega = (up_vol - base) / (sigma * bump_vol);

        let up_r = Self::price_raw(side, s, k, sigma, r + bump_r, q);
        let rho = (up_r - base) / bump_r;

        // There's no explicit "theta" here; the product has no expiry.
        // You can define an effective theta via drift of discounted price;
        // here we set theta=0 and let funding/carry handle economics.
        PriceResult {
            price: base,
            delta,
            gamma,
            vega,
            theta: 0.0,
            rho,
        }
    }
}

impl Pricer<PerpetualAmericanOption> for PerpetualAmericanPricer {
    fn price(
        &self,
        inst: &PerpetualAmericanOption,
        spot: f64,
        vol: f64,
        rate: f64,
        carry: f64,
    ) -> PriceResult {
        // Here `carry` plays role of q (dividend yield / funding on the underlying)
        Self::greeks_fd(inst.side, spot, inst.strike, vol, rate, carry)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pricing::Pricer;

    #[test]
    fn call_price_above_intrinsic() {
        let pricer = PerpetualAmericanPricer;
        let inst = PerpetualAmericanOption {
            series_id: 1,
            underlying: InstrumentId(1),
            side: OptionSide::Call,
            strike: 80.0,
        };

        let res = pricer.price(&inst, 100.0, 0.5, 0.02, 0.01);
        assert!(
            res.price >= (100.0_f64 - 80.0_f64).max(0.0_f64),
            "call price should be above intrinsic"
        );
    }

    #[test]
    fn call_price_monotone_in_spot() {
        let pricer = PerpetualAmericanPricer;
        let inst = PerpetualAmericanOption {
            series_id: 1,
            underlying: InstrumentId(1),
            side: OptionSide::Call,
            strike: 100.0,
        };

        let low = pricer.price(&inst, 90.0, 0.4, 0.02, 0.01).price;
        let high = pricer.price(&inst, 110.0, 0.4, 0.02, 0.01).price;
        assert!(
            high >= low,
            "call price should increase with higher spot; low={}, high={}",
            low,
            high
        );
    }

    #[test]
    fn put_price_monotone_in_strike() {
        let pricer = PerpetualAmericanPricer;
        let base_inst = PerpetualAmericanOption {
            series_id: 1,
            underlying: InstrumentId(1),
            side: OptionSide::Put,
            strike: 90.0,
        };
        let higher_k = PerpetualAmericanOption {
            strike: 110.0,
            ..base_inst
        };

        let low_k = pricer.price(&base_inst, 100.0, 0.3, 0.02, 0.0).price;
        let high_k = pricer.price(&higher_k, 100.0, 0.3, 0.02, 0.0).price;
        assert!(
            high_k >= low_k,
            "put price should be non-decreasing in strike"
        );
    }

    #[test]
    fn call_price_bounded_by_spot() {
        let pricer = PerpetualAmericanPricer;
        let inst = PerpetualAmericanOption {
            series_id: 1,
            underlying: InstrumentId(1),
            side: OptionSide::Call,
            strike: 50.0,
        };
        let res = pricer.price(&inst, 80.0, 0.5, 0.02, 0.0);
        assert!(res.price <= 80.0 + 1e-8);
    }

    #[test]
    fn zero_vol_limit_is_non_negative() {
        let pricer = PerpetualAmericanPricer;
        let call = PerpetualAmericanOption {
            series_id: 1,
            underlying: InstrumentId(1),
            side: OptionSide::Call,
            strike: 100.0,
        };
        let put = PerpetualAmericanOption {
            side: OptionSide::Put,
            ..call
        };
        let call_price = pricer.price(&call, 100.0, 1e-6, 0.01, 0.0).price;
        let put_price = pricer.price(&put, 100.0, 1e-6, 0.01, 0.0).price;
        assert!(call_price >= 0.0 && put_price >= 0.0);
    }
}
