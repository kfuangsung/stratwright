//! European Black-Scholes-Merton. `s` spot, `k` strike, `t` years, `r`
//! continuously compounded rate, `q` dividend yield, `v` volatility.

use stratwright_core::Right;

/// Standard normal CDF: Hart (1968), West (2005), |err| < 1e-16. In the
/// lower tail the relative error is under 1e-10 to x = -7.07, and under
/// 1e-8 beyond, where a five-term continued fraction takes over.
pub fn ncdf(x: f64) -> f64 {
    let xa = x.abs();
    let c = if xa > 37.0 {
        0.0
    } else {
        let e = (-xa * xa / 2.0).exp();
        if xa < 7.071_067_811_865_47 {
            let mut b = 3.526_249_659_989_11e-2 * xa + 0.700_383_064_443_688;
            b = b * xa + 6.373_962_203_531_65;
            b = b * xa + 33.912_866_078_383;
            b = b * xa + 112.079_291_497_871;
            b = b * xa + 221.213_596_169_931;
            b = b * xa + 220.206_867_912_376;
            let mut d = 8.838_834_764_831_84e-2 * xa + 1.755_667_163_182_64;
            d = d * xa + 16.064_177_579_207;
            d = d * xa + 86.780_732_202_946_1;
            d = d * xa + 296.564_248_779_674;
            d = d * xa + 637.333_633_378_831;
            d = d * xa + 793.826_512_519_948;
            d = d * xa + 440.413_735_824_752;
            e * b / d
        } else {
            let mut b = xa + 0.65;
            b = xa + 4.0 / b;
            b = xa + 3.0 / b;
            b = xa + 2.0 / b;
            b = xa + 1.0 / b;
            e / b / 2.506_628_274_631
        }
    };
    if x > 0.0 { 1.0 - c } else { c }
}

pub fn npdf(x: f64) -> f64 {
    (-0.5 * x * x).exp() / 2.506_628_274_631_000_2
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Greeks {
    pub price: f64,
    pub delta: f64,
    pub gamma: f64,
    /// Per 1.00 of volatility.
    pub vega: f64,
    /// Per calendar year of time passing (∂V/∂t, usually negative).
    pub theta: f64,
    /// Per 1.00 of the interest rate.
    pub rho: f64,
}

/// Price and Greeks. At or past expiry, or with no volatility, the value is
/// intrinsic and only delta survives.
pub fn greeks(right: Right, s: f64, k: f64, t: f64, r: f64, q: f64, v: f64) -> Greeks {
    if t <= 0.0 || v <= 0.0 {
        let (p, d) = match right {
            Right::Call => ((s - k).max(0.0), if s > k { 1.0 } else { 0.0 }),
            Right::Put => ((k - s).max(0.0), if s < k { -1.0 } else { 0.0 }),
        };
        return Greeks {
            price: p,
            delta: d,
            gamma: 0.0,
            vega: 0.0,
            theta: 0.0,
            rho: 0.0,
        };
    }
    let st = v * t.sqrt();
    let d1 = ((s / k).ln() + (r - q + 0.5 * v * v) * t) / st;
    let d2 = d1 - st;
    let (dq, dr) = ((-q * t).exp(), (-r * t).exp());
    let pdf = npdf(d1);
    let gamma = dq * pdf / (s * st);
    let vega = s * dq * pdf * t.sqrt();
    let decay = -s * dq * pdf * v / (2.0 * t.sqrt());
    match right {
        Right::Call => {
            let (n1, n2) = (ncdf(d1), ncdf(d2));
            Greeks {
                price: s * dq * n1 - k * dr * n2,
                delta: dq * n1,
                gamma,
                vega,
                theta: decay + q * s * dq * n1 - r * k * dr * n2,
                rho: k * t * dr * n2,
            }
        }
        Right::Put => {
            let (n1, n2) = (ncdf(-d1), ncdf(-d2));
            Greeks {
                price: k * dr * n2 - s * dq * n1,
                delta: -dq * n1,
                gamma,
                vega,
                theta: decay - q * s * dq * n1 + r * k * dr * n2,
                rho: -k * t * dr * n2,
            }
        }
    }
}

/// The price alone: [`greeks`]`.price`, bit for bit, without the Greeks.
pub fn price(right: Right, s: f64, k: f64, t: f64, r: f64, q: f64, v: f64) -> f64 {
    if t <= 0.0 || v <= 0.0 {
        return match right {
            Right::Call => (s - k).max(0.0),
            Right::Put => (k - s).max(0.0),
        };
    }
    let st = v * t.sqrt();
    let d1 = ((s / k).ln() + (r - q + 0.5 * v * v) * t) / st;
    let d2 = d1 - st;
    let (dq, dr) = ((-q * t).exp(), (-r * t).exp());
    match right {
        Right::Call => s * dq * ncdf(d1) - k * dr * ncdf(d2),
        Right::Put => k * dr * ncdf(-d2) - s * dq * ncdf(-d1),
    }
}

/// Price and vega, for the implied-vol solver. `t > 0` and `v > 0`.
fn price_vega(right: Right, s: f64, k: f64, t: f64, r: f64, q: f64, v: f64) -> (f64, f64) {
    let sq = t.sqrt();
    let st = v * sq;
    let d1 = ((s / k).ln() + (r - q + 0.5 * v * v) * t) / st;
    let d2 = d1 - st;
    let (dq, dr) = ((-q * t).exp(), (-r * t).exp());
    let vega = s * dq * npdf(d1) * sq;
    let px = match right {
        Right::Call => s * dq * ncdf(d1) - k * dr * ncdf(d2),
        Right::Put => k * dr * ncdf(-d2) - s * dq * ncdf(-d1),
    };
    (px, vega)
}

/// Implied volatility on [1e-4, 5]. `None` outside the no-arbitrage bounds
/// (at or below intrinsic, or above the upper bound).
///
/// Newton steps inside a bisection bracket: the price rises with
/// volatility, so every evaluation narrows the bracket, and a step that
/// would leave it (flat vega far from the money) bisects instead. Stops
/// when the Newton step or the bracket is under 1e-12. Typically 4 to 6
/// evaluations, where bisection alone takes about 33; only prices far
/// below a cent, where vega vanishes, fall back to bisecting all the way.
pub fn implied_vol(right: Right, px: f64, s: f64, k: f64, t: f64, r: f64, q: f64) -> Option<f64> {
    solve_iv(right, px, s, k, t, r, q).0
}

/// [`implied_vol`], with the number of price evaluations it took.
fn solve_iv(right: Right, px: f64, s: f64, k: f64, t: f64, r: f64, q: f64) -> (Option<f64>, u32) {
    if !(t > 0.0 && px.is_finite()) {
        return (None, 0);
    }
    let (fs, fk) = (s * (-q * t).exp(), k * (-r * t).exp());
    let (lo_b, hi_b) = match right {
        Right::Call => ((fs - fk).max(0.0), fs),
        Right::Put => ((fk - fs).max(0.0), fk),
    };
    if !(px > lo_b + 1e-10 && px < hi_b) {
        return (None, 0);
    }
    let (mut lo, mut hi) = (1e-4_f64, 5.0_f64);
    // Brenner-Subrahmanyam: exact at the money forward, a fair start
    // elsewhere.
    let mut v = (px / fs * (2.0 * std::f64::consts::PI / t).sqrt()).clamp(0.05, 1.0);
    for n in 1..=100 {
        let (p, vega) = price_vega(right, s, k, t, r, q, v);
        let diff = p - px;
        if diff > 0.0 {
            hi = v;
        } else {
            lo = v;
        }
        if vega > 0.0 {
            let step = diff / vega;
            // Converged: tested before the bracket, because a converged
            // step can land on the bound just set to `v`.
            if step.abs() < 1e-12 {
                return (Some(v - step), n);
            }
            if v - step > lo && v - step < hi {
                v -= step;
                continue;
            }
        }
        v = 0.5 * (lo + hi);
        if hi - lo < 1e-12 {
            return (Some(v), n);
        }
    }
    (Some(v), 100)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ncdf_reference_values() {
        // scipy.stats.norm.cdf
        assert!((ncdf(0.0) - 0.5).abs() < 1e-15);
        assert!((ncdf(1.0) - 0.841_344_746_068_542_9).abs() < 1e-13);
        assert!((ncdf(-2.5) - 0.006_209_665_325_776_132).abs() < 1e-14);
    }

    #[test]
    fn hull_example_and_put_call_parity() {
        // Hull 15.6: S=42, K=40, r=10%, v=20%, T=0.5 → c=4.7594, p=0.8086.
        assert!((price(Right::Call, 42.0, 40.0, 0.5, 0.10, 0.0, 0.20) - 4.7594).abs() < 1e-4);
        assert!((price(Right::Put, 42.0, 40.0, 0.5, 0.10, 0.0, 0.20) - 0.8086).abs() < 1e-4);
        let (s, k, t, r, q, v) = (750.0, 820.0, 1.1, 0.04, 0.012, 0.18);
        let c = price(Right::Call, s, k, t, r, q, v);
        let p = price(Right::Put, s, k, t, r, q, v);
        assert!((c - p - (s * (-q * t).exp() - k * (-r * t).exp())).abs() < 1e-8);
    }

    #[test]
    fn greeks_match_finite_differences_and_iv_round_trips() {
        let (s, k, t, r, q, v) = (749.93, 790.0, 0.6, 0.04, 0.012, 0.15);
        for right in [Right::Call, Right::Put] {
            let g = greeks(right, s, k, t, r, q, v);
            let h = 1e-4;
            let f = |s: f64, t: f64, v: f64| price(right, s, k, t, r, q, v);
            assert!(((f(s + h, t, v) - f(s - h, t, v)) / (2.0 * h) - g.delta).abs() < 1e-6);
            assert!(((f(s, t, v + h) - f(s, t, v - h)) / (2.0 * h) - g.vega).abs() < 1e-4);
            assert!((-(f(s, t + h, v) - f(s, t - h, v)) / (2.0 * h) - g.theta).abs() < 1e-4);
            let fr = |r: f64| price(right, s, k, t, r, q, v);
            assert!(((fr(r + h) - fr(r - h)) / (2.0 * h) - g.rho).abs() < 1e-4);
            let gm = (f(s + 0.01, t, v) - 2.0 * g.price + f(s - 0.01, t, v)) / 1e-4;
            assert!((gm - g.gamma).abs() < 1e-5);
            let iv = implied_vol(right, g.price, s, k, t, r, q).unwrap();
            assert!((iv - v).abs() < 1e-7, "{right:?} {iv}");
        }
        assert_eq!(implied_vol(Right::Call, 0.0, s, k, t, r, q), None);
    }

    #[test]
    fn price_is_greeks_price_bit_for_bit() {
        for right in [Right::Call, Right::Put] {
            for s in [50.0, 99.5, 100.0, 140.0] {
                for t in [0.0, 1.0 / 365.0, 0.25, 2.0] {
                    for v in [0.0, 0.05, 0.3, 1.5] {
                        let (k, r, q) = (100.0, 0.04, 0.01);
                        let g = greeks(right, s, k, t, r, q, v).price;
                        assert_eq!(price(right, s, k, t, r, q, v).to_bits(), g.to_bits());
                    }
                }
            }
        }
    }

    /// The solver recovers the volatility a price was made from, across
    /// moneyness, expiry and volatility, including the flat-vega corners
    /// where Newton alone would overshoot.
    #[test]
    fn implied_vol_round_trips_over_a_grid() {
        let (k, r, q) = (100.0, 0.04, 0.012);
        let mut solved = 0;
        for right in [Right::Call, Right::Put] {
            for s in [60.0, 85.0, 99.0, 100.0, 101.0, 115.0, 160.0] {
                for t in [2.0 / 365.0, 30.0 / 365.0, 0.5, 3.0] {
                    for v in [0.02, 0.1, 0.25, 0.6, 1.2, 3.0] {
                        let px = price(right, s, k, t, r, q, v);
                        // Prices within 1e-10 of a bound carry no
                        // volatility information and are refused.
                        let Some(iv) = implied_vol(right, px, s, k, t, r, q) else {
                            continue;
                        };
                        solved += 1;
                        let back = price(right, s, k, t, r, q, iv);
                        assert!(
                            (back - px).abs() < 1e-9,
                            "{right:?} s={s} t={t} v={v}: {iv}"
                        );
                        // Volatility is pinned wherever vega is not tiny.
                        let vega = greeks(right, s, k, t, r, q, v).vega;
                        if vega > 1e-3 {
                            assert!((iv - v).abs() < 1e-8, "{right:?} s={s} t={t} v={v}: {iv}");
                        }
                    }
                }
            }
        }
        assert!(solved > 250, "{solved}");
    }

    #[test]
    fn ncdf_keeps_its_relative_accuracy_in_the_tails() {
        // The Mills-ratio continued fraction to 4,000 terms, in 60-digit
        // decimal arithmetic.
        for (x, want) in [
            (-37.0, 5.725_571_222_524_577e-300),
            (-30.0, 4.906_713_927_148_187e-198),
            (-20.0, 2.753_624_118_606_233_7e-89),
            (-10.0, 7.619_853_024_160_525e-24),
            (-8.0, 6.220_960_574_271_784e-16),
            (-7.5, 3.190_891_672_910_896_3e-14),
            (-5.0, 2.866_515_718_791_939e-7),
            (-3.0, 0.001_349_898_031_630_094_6),
            (-1.5, 0.066_807_201_268_858_07),
        ] {
            let got = ncdf(x);
            let tol = if x < -7.07 { 1e-8 } else { 1e-10 };
            assert!((got - want).abs() < 1e-16, "ncdf({x}) = {got:e}");
            assert!(
                ((got - want) / want).abs() < tol,
                "ncdf({x}) = {got:e}, want {want:e}"
            );
            assert_eq!(ncdf(-x), 1.0 - got, "symmetric");
        }
        // Past 37 the answer is below the smallest normal f64.
        assert_eq!((ncdf(-38.0), ncdf(38.0)), (0.0, 1.0));
    }

    #[test]
    fn at_expiry_or_without_vol_only_intrinsic_and_its_delta_remain() {
        let z = |price, delta| Greeks {
            price,
            delta,
            gamma: 0.0,
            vega: 0.0,
            theta: 0.0,
            rho: 0.0,
        };
        let g = |right, s, t, v| greeks(right, s, 100.0, t, 0.04, 0.01, v);
        assert_eq!(g(Right::Call, 103.0, 0.0, 0.2), z(3.0, 1.0));
        assert_eq!(g(Right::Call, 100.0, 0.0, 0.2), z(0.0, 0.0), "at the money");
        assert_eq!(g(Right::Call, 97.0, -1.0, 0.2), z(0.0, 0.0));
        assert_eq!(g(Right::Put, 97.0, 0.0, 0.2), z(3.0, -1.0));
        assert_eq!(g(Right::Put, 100.0, 0.5, 0.0), z(0.0, 0.0), "at the money");
        assert_eq!(g(Right::Put, 103.0, 0.5, -0.1), z(0.0, 0.0));
    }

    /// Newton from the Brenner-Subrahmanyam start: three evaluations at
    /// the money forward, about six on average, and never the 100-step cap.
    #[test]
    fn implied_vol_takes_few_evaluations() {
        let (k, r) = (100.0, 0.04);
        let (mut solves, mut evals, mut worst) = (0, 0, 0);
        for q in [0.0, 0.012, 0.3] {
            for right in [Right::Call, Right::Put] {
                for s in [60.0, 85.0, 99.0, 100.0, 101.0, 115.0, 160.0] {
                    for t in [2.0 / 365.0, 30.0 / 365.0, 0.5, 3.0] {
                        for v in [0.02, 0.1, 0.25, 0.6, 1.2, 3.0] {
                            let px = price(right, s, k, t, r, q, v);
                            let (Some(_), n) = solve_iv(right, px, s, k, t, r, q) else {
                                continue;
                            };
                            worst = worst.max(n);
                            if greeks(right, s, k, t, r, q, v).vega > 1e-3 {
                                solves += 1;
                                evals += n;
                            }
                        }
                    }
                }
            }
        }
        assert!(solves > 700, "{solves}");
        assert!(worst <= 32, "worst {worst}");
        assert!(
            f64::from(evals) / f64::from(solves) < 6.2,
            "{evals} evaluations for {solves} solves"
        );
        for t in [30.0 / 365.0, 0.5, 2.0] {
            for q in [0.0, 0.3] {
                let fwd = 100.0 * ((r - q) * t).exp();
                let px = price(Right::Call, 100.0, fwd, t, r, q, 0.2);
                let (iv, n) = solve_iv(Right::Call, px, 100.0, fwd, t, r, q);
                assert!(
                    n <= 3 && (iv.unwrap() - 0.2).abs() < 1e-12,
                    "t={t} q={q}: {iv:?} in {n}"
                );
            }
        }
    }

    #[test]
    fn a_price_beyond_the_bracket_settles_on_its_edge_by_bisection() {
        // 99 for a half-year at-the-money call is more than 500 % vol makes.
        let (iv, n) = solve_iv(Right::Call, 99.0, 100.0, 100.0, 0.5, 0.04, 0.0);
        assert!((iv.unwrap() - 5.0).abs() < 1e-9 && n < 50, "{iv:?} in {n}");
    }

    #[test]
    fn implied_vol_refuses_prices_outside_the_bounds() {
        let (s, k, t, r, q): (f64, f64, f64, f64, f64) = (100.0, 90.0, 0.5, 0.04, 0.0);
        let intrinsic_fwd = s - k * (-r * t).exp();
        assert_eq!(implied_vol(Right::Call, intrinsic_fwd, s, k, t, r, q), None);
        assert_eq!(implied_vol(Right::Call, s, s, k, t, r, q), None);
        assert_eq!(implied_vol(Right::Call, f64::NAN, s, k, t, r, q), None);
        assert_eq!(implied_vol(Right::Put, 1.0, s, k, 0.0, r, q), None);
        // Within 1e-10 of the lower bound is refused; 2e-10 is not.
        assert_eq!(implied_vol(Right::Put, 1e-10, s, k, t, r, q), None);
        assert!(implied_vol(Right::Put, 2e-10, s, k, t, r, q).is_some());
        // The upper bound is spot discounted at the dividend yield.
        let q = 0.3;
        let fs = s * (-q * t).exp();
        assert_eq!(implied_vol(Right::Call, fs + 1e-6, s, k, t, r, q), None);
        assert!(implied_vol(Right::Call, fs - 1e-3, s, k, t, r, q).is_some());
    }
}
