//! European Black-Scholes-Merton. `s` spot, `k` strike, `t` years, `r`
//! continuously compounded rate, `q` dividend yield, `v` volatility.

use stratwright_core::Right;

/// Standard normal CDF: Hart (1968), West (2005), |err| ~ 1e-14.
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
            }
        }
    }
}

pub fn price(right: Right, s: f64, k: f64, t: f64, r: f64, q: f64, v: f64) -> f64 {
    greeks(right, s, k, t, r, q, v).price
}

/// Implied volatility by bisection on [1e-4, 5]. `None` outside the
/// no-arbitrage bounds (at or below intrinsic, or above the upper bound).
pub fn implied_vol(right: Right, px: f64, s: f64, k: f64, t: f64, r: f64, q: f64) -> Option<f64> {
    if !(t > 0.0 && px.is_finite()) {
        return None;
    }
    let (fs, fk) = (s * (-q * t).exp(), k * (-r * t).exp());
    let (lo_b, hi_b) = match right {
        Right::Call => ((fs - fk).max(0.0), fs),
        Right::Put => ((fk - fs).max(0.0), fk),
    };
    if !(px > lo_b + 1e-10 && px < hi_b) {
        return None;
    }
    let (mut lo, mut hi) = (1e-4, 5.0);
    for _ in 0..100 {
        let mid = 0.5 * (lo + hi);
        if price(right, s, k, t, r, q, mid) > px {
            hi = mid;
        } else {
            lo = mid;
        }
        if hi - lo < 1e-9 {
            break;
        }
    }
    Some(0.5 * (lo + hi))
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
            let gm = (f(s + 0.01, t, v) - 2.0 * g.price + f(s - 0.01, t, v)) / 1e-4;
            assert!((gm - g.gamma).abs() < 1e-5);
            let iv = implied_vol(right, g.price, s, k, t, r, q).unwrap();
            assert!((iv - v).abs() < 1e-7, "{right:?} {iv}");
        }
        assert_eq!(implied_vol(Right::Call, 0.0, s, k, t, r, q), None);
    }
}
