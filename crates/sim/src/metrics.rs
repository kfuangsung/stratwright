//! Equity sampling and the performance report.

use std::fmt::Write as _;

use stratwright_core::{Ledger, Price, Side, SymbolId, Timestamp};

use crate::broker::FillRecord;

const DAY_NS: i64 = 86_400_000_000_000;

fn utc_day(t: Timestamp) -> i64 {
    t.as_nanos().div_euclid(DAY_NS)
}

/// Samples equity once per session (at the end of the instant that closed
/// it) and once per UTC day. Sessions win when the data has them; 24/7
/// markets fall back to UTC days. A sample is NaN when a position has no
/// mark at all.
#[derive(Debug, Default, Clone)]
pub struct Recorder {
    pub sessions: Vec<(Timestamp, f64)>,
    pub days: Vec<(Timestamp, f64)>,
    close_pending: bool,
}

impl Recorder {
    pub(crate) fn saw_close(&mut self) {
        self.close_pending = true;
    }

    /// Values `ledger` with `mark` if `at` closed a session or a UTC day.
    pub(crate) fn end_instant(
        &mut self,
        at: Timestamp,
        next: Timestamp,
        ledger: &Ledger,
        mark: impl Fn(SymbolId) -> Option<Price>,
    ) {
        let new_day = utc_day(next) != utc_day(at);
        if !self.close_pending && !new_day {
            return;
        }
        let eq = ledger.equity(mark).map(|m| m.to_f64()).unwrap_or(f64::NAN);
        if self.close_pending {
            self.sessions.push((at, eq));
            self.close_pending = false;
        }
        if new_day {
            self.days.push((at, eq));
        }
    }
}

/// The headline numbers of a run, from the equity samples and the fills.
#[derive(Debug, Clone)]
pub struct Report {
    /// "session" or "utc-day".
    pub period: &'static str,
    pub periods_per_year: f64,
    pub initial: f64,
    pub final_equity: f64,
    pub curve: Vec<(Timestamp, f64)>,
    /// Simple return per period.
    pub returns: Vec<f64>,
    pub total_return: f64,
    pub mean: f64,
    pub sd: f64,
    pub sharpe: f64,
    pub sortino: f64,
    pub max_drawdown: f64,
    pub fills: usize,
    pub fees: f64,
    pub traded_notional: f64,
    /// Traded notional over mean equity.
    pub turnover: f64,
    /// Notional-weighted cost against the quote mid at fill time, in basis
    /// points (positive = paid); fills without a quote are left out.
    pub slippage_bps: f64,
    pub halted: Option<String>,
}

pub fn mean(x: &[f64]) -> f64 {
    if x.is_empty() {
        f64::NAN
    } else {
        x.iter().sum::<f64>() / x.len() as f64
    }
}

/// Sample standard deviation.
pub fn sd(x: &[f64]) -> f64 {
    if x.len() < 2 {
        return f64::NAN;
    }
    let m = mean(x);
    (x.iter().map(|v| (v - m).powi(2)).sum::<f64>() / (x.len() - 1) as f64).sqrt()
}

/// Compounded maximum drawdown of a return series, as a positive fraction.
/// NaN if any return is not finite (an equity sample was missing): no
/// drawdown can be told then, and none must read as zero.
pub fn max_drawdown(returns: &[f64]) -> f64 {
    if returns.iter().any(|r| !r.is_finite()) {
        return f64::NAN;
    }
    let (mut eq, mut peak, mut dd) = (1.0f64, 1.0f64, 0.0f64);
    for r in returns {
        eq *= 1.0 + r;
        peak = peak.max(eq);
        dd = dd.max(1.0 - eq / peak);
    }
    dd
}

impl Report {
    pub fn build(
        initial: f64,
        rec: &Recorder,
        ledger: &Ledger,
        fills: &[FillRecord],
        halted: Option<String>,
    ) -> Self {
        let (period, periods_per_year, curve) = if rec.sessions.is_empty() {
            ("utc-day", 365.0, rec.days.clone())
        } else {
            ("session", 252.0, rec.sessions.clone())
        };
        let mut prev = initial;
        let returns: Vec<f64> = curve
            .iter()
            .map(|&(_, e)| {
                let r = e / prev - 1.0;
                prev = e;
                r
            })
            .collect();
        let final_equity = curve.last().map(|c| c.1).unwrap_or(initial);
        let (m, s) = (mean(&returns), sd(&returns));
        let downside: Vec<f64> = returns.iter().map(|r| r.min(0.0)).collect();
        let dsd =
            (downside.iter().map(|r| r * r).sum::<f64>() / returns.len().max(1) as f64).sqrt();
        let traded: f64 = fills.iter().map(|f| f.qty.to_f64() * f.px.to_f64()).sum();
        let mean_eq = mean(&curve.iter().map(|c| c.1).collect::<Vec<_>>());
        let (mut slip, mut slip_w) = (0.0, 0.0);
        for f in fills {
            if let Some(mid) = f.mid.filter(|m| *m > 0.0) {
                let px = f.px.to_f64();
                let n = f.qty.to_f64() * px;
                let bps = match f.side {
                    Side::Buy => (px - mid) / mid,
                    Side::Sell => (mid - px) / mid,
                } * 1e4;
                slip += bps * n;
                slip_w += n;
            }
        }
        Report {
            period,
            periods_per_year,
            initial,
            final_equity,
            total_return: final_equity / initial - 1.0,
            mean: m,
            sd: s,
            sharpe: m / s * periods_per_year.sqrt(),
            sortino: m / dsd * periods_per_year.sqrt(),
            max_drawdown: max_drawdown(&returns),
            fills: fills.len(),
            fees: ledger.fees().to_f64(),
            traded_notional: traded,
            turnover: if mean_eq > 0.0 {
                traded / mean_eq
            } else {
                f64::NAN
            },
            slippage_bps: if slip_w > 0.0 {
                slip / slip_w
            } else {
                f64::NAN
            },
            curve,
            returns,
            halted,
        }
    }

    /// A few lines for a terminal.
    pub fn summary(&self) -> String {
        let mut s = String::new();
        let _ = writeln!(
            s,
            "equity {:.2} → {:.2} ({:+.2}%) over {} {}s",
            self.initial,
            self.final_equity,
            self.total_return * 100.0,
            self.returns.len(),
            self.period
        );
        let _ = writeln!(
            s,
            "sharpe {:.2}  sortino {:.2}  max drawdown {:.2}%",
            self.sharpe,
            self.sortino,
            self.max_drawdown * 100.0
        );
        let slip = if self.slippage_bps.is_finite() {
            format!("{:.2} bp", self.slippage_bps)
        } else {
            "n/a (no quotes)".to_owned()
        };
        let _ = writeln!(
            s,
            "fills {}  fees {:.2}  turnover {:.1}×  slippage vs mid {slip}",
            self.fills, self.fees, self.turnover
        );
        if let Some(h) = &self.halted {
            let _ = writeln!(s, "HALTED: {h}");
        }
        s
    }

    /// Equity curve as CSV: `ts_ns,equity`.
    pub fn curve_csv(&self) -> String {
        let mut s = String::from("ts_ns,equity\n");
        for (t, e) in &self.curve {
            let _ = writeln!(s, "{},{e}", t.as_nanos());
        }
        s
    }

    /// A self-contained HTML page: headline figures and an SVG equity curve.
    pub fn to_html(&self, title: &str) -> String {
        let esc = |t: &str| {
            t.replace('&', "&amp;")
                .replace('<', "&lt;")
                .replace('>', "&gt;")
        };
        let (w, h) = (900.0, 260.0);
        let vals: Vec<f64> = self
            .curve
            .iter()
            .map(|c| c.1)
            .filter(|v| v.is_finite())
            .collect();
        let (lo, hi) = vals
            .iter()
            .fold((f64::INFINITY, f64::NEG_INFINITY), |(a, b), v| {
                (a.min(*v), b.max(*v))
            });
        let span = if hi > lo { hi - lo } else { 1.0 };
        let n = vals.len().max(2) as f64 - 1.0;
        let pts: Vec<String> = vals
            .iter()
            .enumerate()
            .map(|(i, v)| format!("{:.1},{:.1}", i as f64 / n * w, h - (v - lo) / span * h))
            .collect();
        let row = |k: &str, v: String| format!("<tr><th>{k}</th><td>{v}</td></tr>");
        let rows = [
            row(
                "Period",
                format!("{} ({} of them)", self.period, self.returns.len()),
            ),
            row(
                "Equity",
                format!("{:.2} → {:.2}", self.initial, self.final_equity),
            ),
            row(
                "Total return",
                format!("{:+.2}%", self.total_return * 100.0),
            ),
            row("Sharpe", format!("{:.2}", self.sharpe)),
            row("Sortino", format!("{:.2}", self.sortino)),
            row("Max drawdown", format!("{:.2}%", self.max_drawdown * 100.0)),
            row("Fills", self.fills.to_string()),
            row("Fees", format!("{:.2}", self.fees)),
            row("Turnover", format!("{:.1}×", self.turnover)),
            row("Slippage vs mid", format!("{:.2} bp", self.slippage_bps)),
        ]
        .concat();
        let halted = self
            .halted
            .as_deref()
            .map(|h| format!("<p class=\"halt\">Halted: {}</p>", esc(h)))
            .unwrap_or_default();
        format!(
            r#"<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>{t}</title>
<style>:root{{color-scheme:light dark}}body{{font:15px/1.5 system-ui,sans-serif;max-width:960px;margin:24px auto;padding:0 16px}}
table{{border-collapse:collapse}}th,td{{text-align:left;padding:4px 14px 4px 0;border-bottom:1px solid #8884}}td{{text-align:right;font-variant-numeric:tabular-nums}}
svg{{width:100%;height:auto;border:1px solid #8884}}polyline{{fill:none;stroke:#0b5d63;stroke-width:1.5}}.halt{{color:#c1121f;font-weight:600}}</style></head>
<body><h1>{t}</h1>{halted}<svg viewBox="0 0 {w} {h}" role="img" aria-label="Equity curve"><polyline points="{pts}"/></svg>
<table>{rows}</table></body></html>"#,
            t = esc(title),
            pts = pts.join(" "),
        )
    }
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;
    use stratwright_core::{ClientOrderId, Money, Qty};

    use super::*;

    fn close(a: f64, b: f64) -> bool {
        (a - b).abs() <= 1e-9 * (1.0 + b.abs())
    }

    fn fill(
        side: Side,
        qty: rust_decimal::Decimal,
        px: rust_decimal::Decimal,
        mid: Option<f64>,
    ) -> FillRecord {
        FillRecord {
            ts: Timestamp::from_secs(1),
            cid: ClientOrderId::from_random_bits(1),
            sym: SymbolId(0),
            side,
            qty: Qty(qty),
            px: Price(px),
            fee: Money::ZERO,
            maker: false,
            mid,
        }
    }

    #[test]
    fn the_recorder_samples_at_a_close_and_at_a_new_utc_day() {
        let day = 86_400;
        let t = Timestamp::from_secs;
        let mut l = Ledger::new(Money(dec!(100)));
        let mut rec = Recorder::default();
        let none = |_| None;
        // Neither: nothing.
        rec.end_instant(t(10), t(20), &l, none);
        assert!(rec.sessions.is_empty() && rec.days.is_empty());
        // A close: a session sample, once.
        rec.saw_close();
        rec.end_instant(t(30), t(40), &l, none);
        rec.end_instant(t(40), t(50), &l, none);
        assert_eq!(rec.sessions, [(t(30), 100.0)]);
        assert!(rec.days.is_empty());
        // The next instant on another UTC day: a day sample.
        l.apply_account(&stratwright_core::AccountEvent::Cash {
            amount: Money(dec!(5)),
            reason: stratwright_core::CashReason::Interest,
        })
        .unwrap();
        rec.end_instant(t(day - 1), t(day), &l, none);
        assert_eq!(rec.days, [(t(day - 1), 105.0)]);
        assert_eq!(rec.sessions.len(), 1);
        // A position with no mark: NaN, not a guess.
        l.apply(&stratwright_core::Fill::at_price(
            SymbolId(0),
            Side::Buy,
            Qty(dec!(1)),
            Price(dec!(1)),
            Money::ZERO,
            1,
        ))
        .unwrap();
        rec.saw_close();
        rec.end_instant(t(day + 5), t(day + 6), &l, none);
        assert!(rec.sessions[1].1.is_nan());
    }

    /// Three sessions: +10%, −10%, +10%; three fills, two of them against a
    /// quote.
    fn report() -> Report {
        let t = Timestamp::from_secs;
        let rec = Recorder {
            sessions: vec![(t(1), 110.0), (t(2), 99.0), (t(3), 108.9)],
            days: vec![(t(3), 1.0)],
            ..Recorder::default()
        };
        let fills = [
            fill(Side::Buy, dec!(10), dec!(101), Some(100.0)), // 100 bp paid on 1010
            fill(Side::Sell, dec!(5), dec!(99.5), Some(100.0)), // 50 bp paid on 497.5
            fill(Side::Buy, dec!(1), dec!(50), None),
            fill(Side::Buy, dec!(1), dec!(50), Some(0.0)),
        ];
        Report::build(
            100.0,
            &rec,
            &Ledger::new(Money::ZERO),
            &fills,
            Some("a <b> & c".into()),
        )
    }

    #[test]
    fn a_report_by_hand() {
        let r = report();
        assert_eq!(
            (r.period, r.periods_per_year),
            ("session", 252.0),
            "sessions win"
        );
        assert_eq!((r.initial, r.final_equity), (100.0, 108.9));
        for (got, want) in r.returns.iter().zip([0.1, -0.1, 0.1]) {
            assert!(close(*got, want), "{:?}", r.returns);
        }
        assert!(close(r.total_return, 0.089));
        let (m, s) = (0.1 / 3.0, (0.08f64 / 6.0).sqrt());
        assert!(close(r.mean, m) && close(r.sd, s), "{} {}", r.mean, r.sd);
        assert!(close(r.sharpe, m / s * 252f64.sqrt()), "{}", r.sharpe);
        // Downside deviation over all three periods: √(0.01 / 3).
        assert!(
            close(r.sortino, m / (0.01f64 / 3.0).sqrt() * 252f64.sqrt()),
            "{}",
            r.sortino
        );
        assert!(close(r.max_drawdown, 0.1));
        assert_eq!(r.fills, 4);
        assert!(close(r.traded_notional, 1010.0 + 497.5 + 50.0 + 50.0));
        assert!(close(
            r.turnover,
            r.traded_notional / ((110.0 + 99.0 + 108.9) / 3.0)
        ));
        assert!(
            close(r.slippage_bps, (100.0 * 1010.0 + 50.0 * 497.5) / 1507.5),
            "{}",
            r.slippage_bps
        );

        // Without sessions, UTC days; no quotes, no slippage; no equity, no
        // turnover.
        let rec = Recorder {
            days: vec![(Timestamp::from_secs(1), 0.0)],
            ..Recorder::default()
        };
        let r = Report::build(
            100.0,
            &rec,
            &Ledger::new(Money::ZERO),
            &[fill(Side::Buy, dec!(1), dec!(5), None)],
            None,
        );
        assert_eq!((r.period, r.periods_per_year), ("utc-day", 365.0));
        assert!(r.slippage_bps.is_nan() && r.turnover.is_nan());
        assert!(close(r.total_return, -1.0));
    }

    #[test]
    fn a_report_prints_as_text_csv_and_html() {
        let r = report();
        let s = r.summary();
        assert!(
            s.starts_with("equity 100.00 → 108.90 (+8.90%) over 3 sessions\n"),
            "{s}"
        );
        assert!(s.contains("max drawdown 10.00%"), "{s}");
        assert!(s.contains("fills 4  fees 0.00  turnover "), "{s}");
        assert!(s.contains("slippage vs mid 83.50 bp"), "{s}");
        assert!(s.ends_with("HALTED: a <b> & c\n"), "{s}");
        let mut quiet = report();
        quiet.slippage_bps = f64::NAN;
        quiet.halted = None;
        let s = quiet.summary();
        assert!(
            s.contains("slippage vs mid n/a (no quotes)") && !s.contains("HALTED"),
            "{s}"
        );

        assert_eq!(
            r.curve_csv(),
            "ts_ns,equity\n1000000000,110\n2000000000,99\n3000000000,108.9\n"
        );

        let h = r.to_html("Run <1> & co");
        assert!(h.starts_with("<!DOCTYPE html>"), "{h}");
        assert!(h.contains("<title>Run &lt;1&gt; &amp; co</title>"), "{h}");
        assert!(
            h.contains("<p class=\"halt\">Halted: a &lt;b&gt; &amp; c</p>"),
            "{h}"
        );
        // 110 at the top, 99 at the bottom, 108.9 nine tenths of the way up.
        assert!(
            h.contains(r#"<polyline points="0.0,0.0 450.0,260.0 900.0,26.0"/>"#),
            "{h}"
        );
        assert!(
            h.contains("<tr><th>Period</th><td>session (3 of them)</td></tr>"),
            "{h}"
        );
        // A flat curve sits on the floor of the chart.
        let mut flat = report();
        flat.curve = vec![
            (Timestamp::from_secs(1), 5.0),
            (Timestamp::from_secs(2), 5.0),
        ];
        assert!(
            flat.to_html("f")
                .contains(r#"points="0.0,260.0 900.0,260.0""#)
        );
    }

    #[test]
    fn drawdown_and_moments() {
        assert!((max_drawdown(&[0.1, -0.5, 0.2]) - 0.5).abs() < 1e-12);
        assert_eq!(max_drawdown(&[0.01, 0.02]), 0.0);
        assert!((mean(&[1.0, 2.0, 3.0]) - 2.0).abs() < 1e-12);
        assert!((sd(&[1.0, 2.0, 3.0]) - 1.0).abs() < 1e-12);
        assert!(sd(&[1.0]).is_nan());
        assert!(sd(&[]).is_nan() && mean(&[]).is_nan());
        assert!(
            (sd(&[1.0, 3.0]) - 2f64.sqrt()).abs() < 1e-12,
            "two are enough"
        );
    }

    #[test]
    fn a_missing_sample_makes_the_drawdown_unknown_not_zero() {
        assert_eq!(max_drawdown(&[]), 0.0);
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(max_drawdown(&[0.01, bad, 0.02]).is_nan());
            assert!(max_drawdown(&[bad]).is_nan());
        }
        // A curve with a NaN sample in the middle: the report says so.
        let t = Timestamp::from_secs;
        let rec = Recorder {
            days: vec![(t(1), 100.0), (t(2), f64::NAN), (t(3), 90.0)],
            ..Recorder::default()
        };
        let r = Report::build(
            100.0,
            &rec,
            &Ledger::new(stratwright_core::Money::ZERO),
            &[],
            None,
        );
        assert!(r.max_drawdown.is_nan(), "{}", r.max_drawdown);
        assert!(r.sharpe.is_nan() && r.mean.is_nan());
        assert!(
            (r.total_return + 0.1).abs() < 1e-12,
            "the last sample is known"
        );
        // And a curve without one has its drawdown.
        let rec = Recorder {
            days: vec![(t(1), 100.0), (t(2), 80.0), (t(3), 90.0)],
            ..Recorder::default()
        };
        let r = Report::build(
            100.0,
            &rec,
            &Ledger::new(stratwright_core::Money::ZERO),
            &[],
            None,
        );
        assert!((r.max_drawdown - 0.2).abs() < 1e-12);
    }
}
