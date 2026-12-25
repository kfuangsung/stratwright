//! O(1) incremental indicators over `f64` signals.
//!
//! Each `update` is constant time and allocation-free after construction,
//! and returns `None` until the indicator has seen enough data. Inputs that
//! are not finite are ignored (they leave the state unchanged), so one bad
//! print cannot poison an average forever.
//!
//! With the `serde` feature each serializes whole, running sums included,
//! so a strategy can carry its indicators in [`Strategy::save`]: restored,
//! they go on bit for bit as if never stopped. (JSON has no NaN or
//! infinity, and a sum can only become one by overflowing, past 1e308.)
//!
//! [`Strategy::save`]: crate::Strategy::save

use std::collections::VecDeque;

/// Simple moving average over the last `n` values.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Sma {
    n: usize,
    window: VecDeque<f64>,
    sum: f64,
}

impl Sma {
    pub fn new(n: usize) -> Self {
        assert!(n > 0, "window must be positive");
        Self {
            n,
            window: VecDeque::with_capacity(n),
            sum: 0.0,
        }
    }

    pub fn update(&mut self, x: f64) -> Option<f64> {
        if x.is_finite() {
            if self.window.len() == self.n {
                self.sum -= self.window.pop_front().expect("full window");
            }
            self.window.push_back(x);
            self.sum += x;
        }
        self.value()
    }

    pub fn value(&self) -> Option<f64> {
        (self.window.len() == self.n).then_some(self.sum / self.n as f64)
    }
}

/// Exponential moving average with `alpha = 2 / (n + 1)`, seeded with the
/// SMA of the first `n` values.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Ema {
    n: usize,
    alpha: f64,
    seen: usize,
    seed_sum: f64,
    value: Option<f64>,
}

impl Ema {
    pub fn new(n: usize) -> Self {
        assert!(n > 0, "period must be positive");
        Self {
            n,
            alpha: 2.0 / (n as f64 + 1.0),
            seen: 0,
            seed_sum: 0.0,
            value: None,
        }
    }

    pub fn update(&mut self, x: f64) -> Option<f64> {
        if !x.is_finite() {
            return self.value;
        }
        match self.value {
            Some(v) => self.value = Some(v + self.alpha * (x - v)),
            None => {
                self.seen += 1;
                self.seed_sum += x;
                if self.seen == self.n {
                    self.value = Some(self.seed_sum / self.n as f64);
                }
            }
        }
        self.value
    }

    pub fn value(&self) -> Option<f64> {
        self.value
    }
}

/// Population standard deviation over the last `n` values, from running
/// sums of `x` and `x²` (centred on the first value to limit cancellation).
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct RollingStd {
    n: usize,
    window: VecDeque<f64>,
    shift: Option<f64>,
    sum: f64,
    sum_sq: f64,
}

impl RollingStd {
    pub fn new(n: usize) -> Self {
        assert!(n > 0, "window must be positive");
        Self {
            n,
            window: VecDeque::with_capacity(n),
            shift: None,
            sum: 0.0,
            sum_sq: 0.0,
        }
    }

    pub fn update(&mut self, x: f64) -> Option<f64> {
        if x.is_finite() {
            let k = *self.shift.get_or_insert(x);
            if self.window.len() == self.n {
                let old = self.window.pop_front().expect("full window") - k;
                self.sum -= old;
                self.sum_sq -= old * old;
            }
            self.window.push_back(x);
            let d = x - k;
            self.sum += d;
            self.sum_sq += d * d;
        }
        self.value()
    }

    pub fn value(&self) -> Option<f64> {
        if self.window.len() < self.n {
            return None;
        }
        let n = self.n as f64;
        let var = (self.sum_sq - self.sum * self.sum / n) / n;
        Some(var.max(0.0).sqrt())
    }
}

/// Wilder's relative strength index.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Rsi {
    n: usize,
    prev: Option<f64>,
    seen: usize,
    avg_gain: f64,
    avg_loss: f64,
}

impl Rsi {
    pub fn new(n: usize) -> Self {
        assert!(n > 0, "period must be positive");
        Self {
            n,
            prev: None,
            seen: 0,
            avg_gain: 0.0,
            avg_loss: 0.0,
        }
    }

    pub fn update(&mut self, x: f64) -> Option<f64> {
        if !x.is_finite() {
            return self.value();
        }
        // The first value only primes `prev`.
        let prev = self.prev.replace(x)?;
        let (gain, loss) = ((x - prev).max(0.0), (prev - x).max(0.0));
        let n = self.n as f64;
        if self.seen < self.n {
            self.avg_gain += gain / n;
            self.avg_loss += loss / n;
            self.seen += 1;
        } else {
            self.avg_gain = (self.avg_gain * (n - 1.0) + gain) / n;
            self.avg_loss = (self.avg_loss * (n - 1.0) + loss) / n;
        }
        self.value()
    }

    pub fn value(&self) -> Option<f64> {
        if self.seen < self.n {
            return None;
        }
        if self.avg_loss == 0.0 {
            return Some(if self.avg_gain == 0.0 { 50.0 } else { 100.0 });
        }
        Some(100.0 - 100.0 / (1.0 + self.avg_gain / self.avg_loss))
    }
}

/// Wilder's average true range, from bars' high, low and close.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Atr {
    n: usize,
    prev_close: Option<f64>,
    seen: usize,
    value: f64,
}

impl Atr {
    pub fn new(n: usize) -> Self {
        assert!(n > 0, "period must be positive");
        Self {
            n,
            prev_close: None,
            seen: 0,
            value: 0.0,
        }
    }

    pub fn update(&mut self, high: f64, low: f64, close: f64) -> Option<f64> {
        if !(high.is_finite() && low.is_finite() && close.is_finite()) {
            return self.value();
        }
        let tr = match self.prev_close {
            Some(pc) => (high - low).max((high - pc).abs()).max((low - pc).abs()),
            None => high - low,
        };
        self.prev_close = Some(close);
        let n = self.n as f64;
        if self.seen < self.n {
            self.value += tr / n;
            self.seen += 1;
        } else {
            self.value = (self.value * (n - 1.0) + tr) / n;
        }
        self.value()
    }

    pub fn value(&self) -> Option<f64> {
        (self.seen >= self.n).then_some(self.value)
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn close(a: f64, b: f64) -> bool {
        (a - b).abs() <= 1e-6 * (1.0 + a.abs().max(b.abs()))
    }

    #[test]
    fn sma_and_ema_basics() {
        let mut s = Sma::new(3);
        assert_eq!(s.update(1.0), None);
        assert_eq!(s.update(2.0), None);
        assert_eq!(s.update(3.0), Some(2.0));
        assert_eq!(s.update(f64::NAN), Some(2.0), "non-finite input ignored");
        assert_eq!(s.update(4.0), Some(3.0));

        let mut e = Ema::new(3);
        e.update(1.0);
        e.update(2.0);
        assert_eq!(e.update(3.0), Some(2.0), "seeded with the SMA");
        assert_eq!(e.update(4.0), Some(3.0), "2 + 0.5 × (4 − 2)");
        assert_eq!(e.value(), Some(3.0));
        assert_eq!(Ema::new(3).value(), None);
    }

    #[test]
    fn rsi_seeds_with_simple_averages_then_smooths_wilder_style() {
        let mut r = Rsi::new(2);
        assert_eq!(r.update(10.0), None, "primes");
        assert_eq!(r.update(11.0), None, "one change of two");
        // Gains 1, 0 and losses 0, 0.5: averages 0.5 and 0.25.
        let v = r.update(10.5).unwrap();
        assert!(close(v, 100.0 - 100.0 / 3.0), "{v}");
        // (0.5 × 1 + 1.5) / 2 = 1, (0.25 × 1 + 0) / 2 = 0.125.
        let v = r.update(12.0).unwrap();
        assert!(close(v, 100.0 - 100.0 / 9.0), "{v}");
        // (1 + 0) / 2 = 0.5, (0.125 + 1) / 2 = 0.5625.
        let v = r.update(11.0).unwrap();
        assert!(close(v, 100.0 - 100.0 / (1.0 + 0.5 / 0.5625)), "{v}");
        assert_eq!(r.value(), Some(v));
    }

    #[test]
    fn rsi_extremes() {
        let mut r = Rsi::new(3);
        for x in [1.0, 2.0, 3.0] {
            assert_eq!(r.update(x), None);
        }
        assert_eq!(r.update(4.0), Some(100.0));
        let mut flat = Rsi::new(2);
        for _ in 0..5 {
            flat.update(7.0);
        }
        assert_eq!(flat.value(), Some(50.0));
    }

    #[test]
    fn atr_uses_true_range() {
        let mut a = Atr::new(2);
        assert_eq!(a.update(10.0, 8.0, 9.0), None);
        // Gap up: true range is high − previous close = 13 − 9 = 4.
        assert_eq!(a.update(13.0, 12.0, 12.5), Some(3.0));
    }

    proptest! {
        /// Saved and restored at any point, every indicator goes on exactly
        /// as the one that never stopped.
        #[cfg(feature = "serde")]
        #[test]
        fn a_restored_indicator_goes_on_bit_for_bit(
            xs in prop::collection::vec(-1e6f64..1e6, 2..120),
            cut in 0usize..120,
            n in 1usize..12,
        ) {
            fn copy<T: serde::Serialize + serde::de::DeserializeOwned>(x: &T) -> T {
                serde_json::from_str(&serde_json::to_string(x).unwrap()).unwrap()
            }
            let cut = cut % xs.len();
            let (mut sma, mut ema, mut sd, mut rsi, mut atr) =
                (Sma::new(n), Ema::new(n), RollingStd::new(n), Rsi::new(n), Atr::new(n));
            for &x in &xs[..cut] {
                sma.update(x);
                ema.update(x);
                sd.update(x);
                rsi.update(x);
                atr.update(x + 1.0, x - 1.0, x);
            }
            let (mut sma2, mut ema2, mut sd2, mut rsi2, mut atr2) =
                (copy(&sma), copy(&ema), copy(&sd), copy(&rsi), copy(&atr));
            prop_assert_eq!(&sma2, &sma);
            prop_assert_eq!(&atr2, &atr);
            for &x in &xs[cut..] {
                let bits = |v: Option<f64>| v.map(f64::to_bits);
                prop_assert_eq!(bits(sma2.update(x)), bits(sma.update(x)));
                prop_assert_eq!(bits(ema2.update(x)), bits(ema.update(x)));
                prop_assert_eq!(bits(sd2.update(x)), bits(sd.update(x)));
                prop_assert_eq!(bits(rsi2.update(x)), bits(rsi.update(x)));
                prop_assert_eq!(
                    bits(atr2.update(x + 1.0, x - 1.0, x)),
                    bits(atr.update(x + 1.0, x - 1.0, x))
                );
            }
            prop_assert_eq!((sma2, ema2, sd2, rsi2, atr2), (sma, ema, sd, rsi, atr));
        }

        #[test]
        fn rolling_windows_match_naive(xs in prop::collection::vec(-1e6f64..1e6, 1..200), n in 1usize..20) {
            let mut sma = Sma::new(n);
            let mut sd = RollingStd::new(n);
            for (i, &x) in xs.iter().enumerate() {
                let got_mean = sma.update(x);
                let got_sd = sd.update(x);
                if i + 1 < n {
                    prop_assert!(got_mean.is_none() && got_sd.is_none());
                    continue;
                }
                let w = &xs[i + 1 - n..=i];
                let mean = w.iter().sum::<f64>() / n as f64;
                let var = w.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / n as f64;
                prop_assert!(close(got_mean.unwrap(), mean), "sma {:?} vs {mean}", got_mean);
                // std of values ~1e6 over long runs: compare at the scale of the data
                prop_assert!((got_sd.unwrap() - var.sqrt()).abs() <= 1e-4 * (1.0 + var.sqrt()), "sd {:?} vs {}", got_sd, var.sqrt());
            }
        }

        #[test]
        fn ema_matches_recursive_definition(xs in prop::collection::vec(-1e3f64..1e3, 1..100), n in 1usize..15) {
            let mut e = Ema::new(n);
            let alpha = 2.0 / (n as f64 + 1.0);
            let mut want: Option<f64> = None;
            for (i, &x) in xs.iter().enumerate() {
                let got = e.update(x);
                want = match want {
                    Some(v) => Some(v + alpha * (x - v)),
                    None if i + 1 == n => Some(xs[..n].iter().sum::<f64>() / n as f64),
                    None => None,
                };
                prop_assert_eq!(got.is_some(), want.is_some());
                if let (Some(g), Some(w)) = (got, want) { prop_assert!(close(g, w)); }
            }
        }

        #[test]
        fn rsi_stays_in_range(xs in prop::collection::vec(1f64..1e4, 2..200), n in 1usize..20) {
            let mut r = Rsi::new(n);
            for x in xs {
                if let Some(v) = r.update(x) {
                    prop_assert!((0.0..=100.0).contains(&v), "{v}");
                }
            }
        }
    }
}
