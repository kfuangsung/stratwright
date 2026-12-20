//! Historical volatility estimators, as published:
//!
//! - close-to-close: the sample standard deviation of log returns;
//! - Parkinson (1980): the high-low range;
//! - Garman and Klass (1980): range plus open-to-close;
//! - Rogers and Satchell (1991): drift-independent range;
//! - Yang and Zhang (2000): overnight + open-to-close + Rogers-Satchell,
//!   minimum-variance weighted, drift- and gap-robust;
//! - EWMA (RiskMetrics, 1996): exponentially weighted squared returns.
//!
//! Every estimator reads the last `window` periods of chronological bars
//! and is annualised by `periods_per_year` (252 for US equity sessions, 365
//! for crypto days, 252 × 6.5 × 60 for regular-hours minutes). They return
//! `None` for too little data, a non-positive price, or `window` below what
//! the estimator needs.

/// One period's open, high, low and close.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Ohlc {
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
}

impl Ohlc {
    pub fn new(open: f64, high: f64, low: f64, close: f64) -> Self {
        Self {
            open,
            high,
            low,
            close,
        }
    }

    fn valid(&self) -> bool {
        [self.open, self.high, self.low, self.close]
            .iter()
            .all(|p| p.is_finite() && *p > 0.0)
    }
}

impl From<&stratwright_core::Bar> for Ohlc {
    fn from(b: &stratwright_core::Bar) -> Self {
        Self::new(b.open, b.high, b.low, b.close)
    }
}

/// The last `n` bars, or `None` if there are fewer or any is unusable.
fn last(bars: &[Ohlc], n: usize) -> Option<&[Ohlc]> {
    let tail = bars.get(bars.len().checked_sub(n)?..)?;
    tail.iter().all(Ohlc::valid).then_some(tail)
}

fn sample_var(xs: &[f64]) -> f64 {
    let n = xs.len() as f64;
    let mean = xs.iter().sum::<f64>() / n;
    xs.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / (n - 1.0)
}

fn annualise(var: f64, periods_per_year: f64) -> Option<f64> {
    (var.is_finite() && var >= 0.0).then(|| (var * periods_per_year).sqrt())
}

/// Sample standard deviation of `ln(C_t / C_{t−1})` over `window` returns
/// (`window + 1` bars), mean removed. `window ≥ 2`.
pub fn close_to_close(bars: &[Ohlc], window: usize, periods_per_year: f64) -> Option<f64> {
    if window < 2 {
        return None;
    }
    let b = last(bars, window + 1)?;
    let r: Vec<f64> = b
        .windows(2)
        .map(|w| (w[1].close / w[0].close).ln())
        .collect();
    annualise(sample_var(&r), periods_per_year)
}

/// Parkinson: `σ² = Σ ln(H/L)² / (4 n ln 2)` over `window` bars.
pub fn parkinson(bars: &[Ohlc], window: usize, periods_per_year: f64) -> Option<f64> {
    if window == 0 {
        return None;
    }
    let b = last(bars, window)?;
    let s: f64 = b.iter().map(|x| (x.high / x.low).ln().powi(2)).sum();
    annualise(
        s / (4.0 * window as f64 * std::f64::consts::LN_2),
        periods_per_year,
    )
}

/// Garman-Klass: `σ² = mean(½ ln(H/L)² − (2 ln 2 − 1) ln(C/O)²)`.
pub fn garman_klass(bars: &[Ohlc], window: usize, periods_per_year: f64) -> Option<f64> {
    if window == 0 {
        return None;
    }
    let b = last(bars, window)?;
    let c = 2.0 * std::f64::consts::LN_2 - 1.0;
    let s: f64 = b
        .iter()
        .map(|x| 0.5 * (x.high / x.low).ln().powi(2) - c * (x.close / x.open).ln().powi(2))
        .sum();
    annualise(s / window as f64, periods_per_year)
}

fn rs_term(x: &Ohlc) -> f64 {
    (x.high / x.close).ln() * (x.high / x.open).ln()
        + (x.low / x.close).ln() * (x.low / x.open).ln()
}

/// Rogers-Satchell: `σ² = mean(ln(H/C) ln(H/O) + ln(L/C) ln(L/O))`.
pub fn rogers_satchell(bars: &[Ohlc], window: usize, periods_per_year: f64) -> Option<f64> {
    if window == 0 {
        return None;
    }
    let b = last(bars, window)?;
    annualise(
        b.iter().map(rs_term).sum::<f64>() / window as f64,
        periods_per_year,
    )
}

/// Yang-Zhang: `σ² = σ²_overnight + k σ²_open-close + (1 − k) σ²_RS` with
/// `k = 0.34 / (1.34 + (n + 1) / (n − 1))`. The overnight return needs the
/// prior close, so it reads `window + 1` bars. `window ≥ 2`.
pub fn yang_zhang(bars: &[Ohlc], window: usize, periods_per_year: f64) -> Option<f64> {
    if window < 2 {
        return None;
    }
    let b = last(bars, window + 1)?;
    let n = window as f64;
    let overnight: Vec<f64> = b
        .windows(2)
        .map(|w| (w[1].open / w[0].close).ln())
        .collect();
    let open_close: Vec<f64> = b[1..].iter().map(|x| (x.close / x.open).ln()).collect();
    let rs = b[1..].iter().map(rs_term).sum::<f64>() / n;
    let k = 0.34 / (1.34 + (n + 1.0) / (n - 1.0));
    annualise(
        sample_var(&overnight) + k * sample_var(&open_close) + (1.0 - k) * rs,
        periods_per_year,
    )
}

/// RiskMetrics EWMA variance: `σ²_t = λ σ²_{t−1} + (1 − λ) r²_t`, seeded
/// with the first squared return. Feed it per-period returns.
#[derive(Debug, Clone, PartialEq)]
pub struct Ewma {
    lambda: f64,
    var: Option<f64>,
}

impl Ewma {
    /// `lambda` in (0, 1); RiskMetrics uses 0.94 for daily returns.
    pub fn new(lambda: f64) -> Self {
        assert!(lambda > 0.0 && lambda < 1.0, "lambda must be in (0, 1)");
        Self { lambda, var: None }
    }

    pub fn update(&mut self, ret: f64) -> Option<f64> {
        if ret.is_finite() {
            let r2 = ret * ret;
            self.var = Some(match self.var {
                Some(v) => self.lambda * v + (1.0 - self.lambda) * r2,
                None => r2,
            });
        }
        self.var
    }

    /// The annualised volatility.
    pub fn vol(&self, periods_per_year: f64) -> Option<f64> {
        self.var.and_then(|v| annualise(v, periods_per_year))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn flat(n: usize) -> Vec<Ohlc> {
        vec![Ohlc::new(10.0, 10.0, 10.0, 10.0); n]
    }

    #[test]
    fn need_enough_valid_bars() {
        let f = flat(11);
        assert_eq!(yang_zhang(&f, 10, 252.0), Some(0.0));
        assert_eq!(yang_zhang(&f[..10], 10, 252.0), None, "needs window + 1");
        assert_eq!(close_to_close(&f, 1, 252.0), None);
        assert_eq!(parkinson(&f, 0, 252.0), None);
        let mut bad = f.clone();
        bad[10].low = 0.0;
        for est in [
            close_to_close,
            parkinson,
            garman_klass,
            rogers_satchell,
            yang_zhang,
        ] {
            assert_eq!(est(&bad, 10, 252.0), None);
        }
        // An unusable bar outside the window does not matter.
        let mut old = f.clone();
        old[0].low = f64::NAN;
        assert_eq!(parkinson(&old, 5, 252.0), Some(0.0));
    }

    #[test]
    fn known_values() {
        // Alternating ±ln(1.01) close-to-close, no intraday range.
        let mut b = vec![Ohlc::new(100.0, 100.0, 100.0, 100.0)];
        for i in 0..10 {
            let p = if i % 2 == 0 { 101.0 } else { 100.0 };
            b.push(Ohlc::new(p, p, p, p));
        }
        let r = 1.01f64.ln();
        // Returns +r, −r, … (5 each): mean 0, sample var = 10 r² / 9.
        let cc = close_to_close(&b, 10, 1.0).unwrap();
        assert!((cc - (10.0 * r * r / 9.0).sqrt()).abs() < 1e-15);
        // With no range, Yang-Zhang is the overnight term alone.
        let yz = yang_zhang(&b, 10, 1.0).unwrap();
        assert!((yz - cc).abs() < 1e-15);
        assert_eq!(parkinson(&b, 10, 252.0), Some(0.0));

        // One bar: H/L = e^0.1, O = L, C = H.
        let x = Ohlc::new(100.0, 100.0 * 0.1f64.exp(), 100.0, 100.0 * 0.1f64.exp());
        let pk = parkinson(&[x], 1, 1.0).unwrap();
        assert!((pk * pk - 0.01 / (4.0 * std::f64::consts::LN_2)).abs() < 1e-15);
        let gk = garman_klass(&[x], 1, 1.0).unwrap();
        let c = 2.0 * std::f64::consts::LN_2 - 1.0;
        assert!((gk * gk - (0.5 * 0.01 - c * 0.01)).abs() < 1e-15);
        // RS: ln(H/C) = 0 and ln(L/O) = 0, so both products vanish.
        assert_eq!(rogers_satchell(&[x], 1, 1.0), Some(0.0));
    }

    #[test]
    fn every_estimator_by_hand_over_a_three_bar_window() {
        // Bars built from log prices, so every log ratio is a difference.
        let e = |o: f64, h: f64, l: f64, c: f64| {
            Ohlc::new(
                100.0 * o.exp(),
                100.0 * h.exp(),
                100.0 * l.exp(),
                100.0 * c.exp(),
            )
        };
        let b = [
            e(0.0, 0.02, -0.01, 0.01),
            e(0.015, 0.04, 0.0, 0.03),
            e(0.02, 0.05, 0.01, 0.045),
            e(0.05, 0.06, 0.03, 0.035),
        ];
        let var = |v: Option<f64>| v.unwrap().powi(2);
        let ln2 = std::f64::consts::LN_2;
        // Returns 0.02, 0.015, -0.01: sample variance 31/120000.
        let cc = var(close_to_close(&b, 3, 1.0));
        assert!((cc - 31.0 / 120_000.0).abs() < 1e-15, "{cc}");
        // Ranges 0.04, 0.04, 0.03 over the last three bars.
        let pk = var(parkinson(&b, 3, 1.0));
        assert!((pk - 0.0041 / (12.0 * ln2)).abs() < 1e-15, "{pk}");
        // Open to close 0.015, 0.025, -0.015: squares sum to 0.001075.
        let gk = var(garman_klass(&b, 3, 1.0));
        let want = (0.5 * 0.0041 - (2.0 * ln2 - 1.0) * 0.001075) / 3.0;
        assert!((gk - want).abs() < 1e-15, "{gk}");
        // Rogers-Satchell terms 7e-4, 5e-4 and 3.5e-4.
        let rs = var(rogers_satchell(&b, 3, 1.0));
        assert!((rs - 31.0 / 60_000.0).abs() < 1e-15, "{rs}");
        // Overnight 0.005, -0.01, 0.005 (variance 3/40000), open to close
        // variance 13/30000, k = 0.34 / (1.34 + 4/2) = 17/167.
        let yz = var(yang_zhang(&b, 3, 1.0));
        assert!((yz - 11_687.0 / 20_040_000.0).abs() < 1e-15, "{yz}");
        // Each needs its whole window; two returns are enough.
        assert_eq!(close_to_close(&b[1..], 3, 1.0), None);
        assert_eq!(yang_zhang(&b[1..], 3, 1.0), None);
        assert!(close_to_close(&b, 2, 1.0).is_some() && yang_zhang(&b, 2, 1.0).is_some());
        // A close outside the bar's range makes Garman-Klass negative: no
        // answer rather than a NaN.
        let odd = Ohlc::new(100.0, 100.0, 100.0, 110.0);
        assert_eq!(garman_klass(&[odd], 1, 1.0), None);
    }

    #[test]
    fn annualisation_scales_with_sqrt_periods() {
        let b: Vec<Ohlc> = (0..30)
            .map(|i| {
                let p = 100.0 + (i as f64 * 0.7).sin() * 3.0;
                Ohlc::new(p * 0.995, p * 1.01, p * 0.99, p)
            })
            .collect();
        for est in [
            close_to_close,
            parkinson,
            garman_klass,
            rogers_satchell,
            yang_zhang,
        ] {
            let d = est(&b, 20, 1.0).unwrap();
            let y = est(&b, 20, 252.0).unwrap();
            assert!(d > 0.0 && (y - d * 252f64.sqrt()).abs() < 1e-12);
        }
    }

    #[test]
    fn ewma_follows_the_recursion() {
        let mut e = Ewma::new(0.94);
        assert_eq!(e.vol(252.0), None);
        assert_eq!(e.update(0.02), Some(0.0004));
        let v = e.update(0.01).unwrap();
        assert!((v - (0.94 * 0.0004 + 0.06 * 0.0001)).abs() < 1e-18);
        assert_eq!(e.update(f64::NAN), Some(v), "a NaN return is skipped");
        assert!((e.vol(252.0).unwrap() - (v * 252.0).sqrt()).abs() < 1e-15);
    }
}
