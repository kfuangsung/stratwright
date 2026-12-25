//! Ranking against history, and drawdown from a high-water mark.

/// Where `x` sits in the range of `history`: `(x − min) / (max − min)`,
/// clamped to [0, 1] (the usual "IV rank"). `None` for an empty or flat
/// history or a non-finite `x`. Non-finite history values are skipped.
pub fn rank(history: &[f64], x: f64) -> Option<f64> {
    if !x.is_finite() {
        return None;
    }
    let (lo, hi) = history
        .iter()
        .filter(|v| v.is_finite())
        .fold((f64::INFINITY, f64::NEG_INFINITY), |(lo, hi), v| {
            (lo.min(*v), hi.max(*v))
        });
    (hi > lo).then(|| ((x - lo) / (hi - lo)).clamp(0.0, 1.0))
}

/// The fraction of `history` strictly below `x` (the usual "IV
/// percentile"). `None` for an empty history or a non-finite `x`.
/// Non-finite history values are skipped.
pub fn percentile(history: &[f64], x: f64) -> Option<f64> {
    if !x.is_finite() {
        return None;
    }
    let usable = history.iter().filter(|v| v.is_finite());
    let (below, n) = usable.fold((0usize, 0usize), |(b, n), v| {
        (b + usize::from(*v < x), n + 1)
    });
    (n > 0).then_some(below as f64 / n as f64)
}

/// Drawdown from the running high-water mark.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Drawdown {
    hwm: Option<f64>,
    max: f64,
}

impl Drawdown {
    pub fn new() -> Self {
        Self::default()
    }

    /// Starts from a known high-water mark (a restart).
    pub fn with_hwm(hwm: f64) -> Self {
        Self {
            hwm: (hwm.is_finite() && hwm > 0.0).then_some(hwm),
            max: 0.0,
        }
    }

    /// Feeds one equity value and returns the current drawdown as a
    /// fraction of the high-water mark (0 at a new high). Non-finite or
    /// non-positive values are ignored.
    pub fn update(&mut self, equity: f64) -> f64 {
        if equity.is_finite() && equity > 0.0 {
            let hwm = self.hwm.map_or(equity, |h| h.max(equity));
            self.hwm = Some(hwm);
            self.max = self.max.max(1.0 - equity / hwm);
            1.0 - equity / hwm
        } else {
            0.0
        }
    }

    /// The drawdown `equity` would be at, without recording it.
    pub fn at(&self, equity: f64) -> Option<f64> {
        let hwm = self.hwm?;
        (equity.is_finite() && equity > 0.0).then(|| (1.0 - equity / hwm).max(0.0))
    }

    pub fn hwm(&self) -> Option<f64> {
        self.hwm
    }

    /// The deepest drawdown seen.
    pub fn max(&self) -> f64 {
        self.max
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rank_and_percentile() {
        let h = [1.0, 3.0, 2.0, f64::NAN, 5.0];
        assert_eq!(rank(&h, 3.0), Some(0.5));
        assert_eq!(rank(&h, 9.0), Some(1.0));
        assert_eq!(rank(&h, 0.5), Some(0.0));
        assert_eq!(rank(&[0.3, 0.3], 0.3), None, "flat history");
        assert_eq!(rank(&[], 0.3), None);
        assert_eq!(percentile(&h, 3.0), Some(0.5));
        assert_eq!(percentile(&h, 1.0), Some(0.0));
        assert_eq!(percentile(&h, 7.0), Some(1.0));
        assert_eq!(percentile(&[], 0.7), None);
        assert_eq!(percentile(&h, f64::NAN), None);
    }

    #[test]
    fn drawdown_tracks_the_high_water_mark() {
        let mut d = Drawdown::new();
        assert_eq!(d.at(100.0), None);
        assert_eq!(d.update(100.0), 0.0);
        assert!((d.update(80.0) - 0.2).abs() < 1e-15);
        assert_eq!(d.update(f64::NAN), 0.0);
        assert_eq!(d.update(120.0), 0.0);
        assert!((d.update(90.0) - 0.25).abs() < 1e-15);
        assert_eq!(d.hwm(), Some(120.0));
        assert!((d.max() - 0.25).abs() < 1e-15);
        assert!((d.at(108.0).unwrap() - 0.1).abs() < 1e-15);
        assert_eq!(d.at(130.0), Some(0.0));
        let r = Drawdown::with_hwm(200.0);
        assert_eq!(r.at(150.0), Some(0.25));
        // Only a positive, finite equity counts, or starts a mark.
        for bad in [0.0, -5.0, f64::INFINITY] {
            assert_eq!(d.update(bad), 0.0, "{bad}");
            assert_eq!(d.at(bad), None, "{bad}");
            assert_eq!(Drawdown::with_hwm(bad).hwm(), None, "{bad}");
        }
        assert_eq!((d.hwm(), d.max()), (Some(120.0), 0.25));
    }
}
