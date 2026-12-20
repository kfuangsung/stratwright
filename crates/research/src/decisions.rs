//! Decision logs: export a run's [`Decision`]s as JSON lines, read any log
//! in that format, and diff two logs day by day.
//!
//! The format is one object per line:
//!
//! ```json
//! {"ts":"2026-01-05T15:00:00Z","strategy":"s0","key":"entry/SPY","outcome":"blocked:vol","fields":{"iv":0.31}}
//! ```
//!
//! Any system can write it, so a strategy running here can be compared with
//! the same rules running somewhere else (another engine, a spreadsheet, a
//! bot's own telemetry) without either side knowing the other's code.

use std::{
    collections::BTreeMap,
    fmt::Write as _,
    io::{BufRead, Write},
};

use serde::{Deserialize, Serialize};
use stratwright_core::{Command, Decision, Field, StrategyId, Timestamp};

/// One line of a decision log.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Row {
    pub ts: jiff::Timestamp,
    #[serde(default)]
    pub strategy: String,
    pub key: String,
    pub outcome: String,
    #[serde(default)]
    pub fields: BTreeMap<String, serde_json::Value>,
}

impl Row {
    pub fn from_decision(ts: Timestamp, strategy: &str, d: &Decision) -> Option<Self> {
        Some(Self {
            ts: ts.to_jiff().ok()?,
            strategy: strategy.into(),
            key: d.key.clone(),
            outcome: d.outcome.clone(),
            fields: d
                .fields
                .iter()
                .map(|(k, v)| {
                    let v = match v {
                        Field::Num(x) => serde_json::Number::from_f64(*x)
                            .map_or(serde_json::Value::Null, serde_json::Value::Number),
                        Field::Text(s) => serde_json::Value::String(s.clone()),
                        Field::Flag(b) => serde_json::Value::Bool(*b),
                    };
                    (k.clone(), v)
                })
                .collect(),
        })
    }
}

/// The decisions in a run's commands (a backtest journal, or a live
/// journal's `Out` records), named by `name`.
pub fn from_commands<'a>(
    cmds: impl IntoIterator<Item = (Timestamp, &'a Command)>,
    name: impl Fn(StrategyId) -> String,
) -> Vec<Row> {
    cmds.into_iter()
        .filter_map(|(ts, c)| match c {
            Command::Decision { strategy, decision } => {
                Row::from_decision(ts, &name(*strategy), decision)
            }
            _ => None,
        })
        .collect()
}

pub fn write_jsonl(rows: &[Row], mut w: impl Write) -> std::io::Result<()> {
    for r in rows {
        serde_json::to_writer(&mut w, r)?;
        w.write_all(b"\n")?;
    }
    Ok(())
}

/// Reads a log; blank lines are skipped. Errors name the line.
pub fn read_jsonl(r: impl BufRead) -> Result<Vec<Row>, String> {
    let mut out = vec![];
    for (i, line) in r.lines().enumerate() {
        let line = line.map_err(|e| e.to_string())?;
        if line.trim().is_empty() {
            continue;
        }
        out.push(serde_json::from_str(&line).map_err(|e| format!("line {}: {e}", i + 1))?);
    }
    Ok(out)
}

/// How to pair decisions.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DiffOptions {
    /// Two decisions with the same key pair up if they are at most this far
    /// apart.
    pub window_secs: i64,
    /// Days are cut at midnight of this UTC offset (−5 h for New York
    /// winter time, say).
    pub day_offset_secs: i32,
}

impl Default for DiffOptions {
    fn default() -> Self {
        Self {
            window_secs: 60,
            day_offset_secs: 0,
        }
    }
}

/// A numeric field's disagreement over the paired decisions.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct FieldStat {
    pub n: usize,
    pub max_abs: f64,
    pub sum_abs: f64,
}

/// One day of a diff.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Day {
    pub a: usize,
    pub b: usize,
    pub same: usize,
    pub different: usize,
    pub only_a: usize,
    pub only_b: usize,
    pub fields: BTreeMap<String, FieldStat>,
}

/// A paired decision whose outcomes differ, or an unpaired one.
#[derive(Debug, Clone, PartialEq)]
pub struct Mismatch {
    pub a: Option<Row>,
    pub b: Option<Row>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Diff {
    pub days: BTreeMap<jiff::civil::Date, Day>,
    pub mismatches: Vec<Mismatch>,
}

fn day_of(r: &Row, o: &DiffOptions) -> jiff::civil::Date {
    let off = jiff::tz::Offset::from_seconds(o.day_offset_secs).unwrap_or(jiff::tz::Offset::UTC);
    off.to_datetime(r.ts).date()
}

type Groups<'r> = BTreeMap<(jiff::civil::Date, &'r str), Vec<&'r Row>>;

fn group<'r>(rows: &'r [Row], o: &DiffOptions) -> Groups<'r> {
    let mut g: Groups<'r> = BTreeMap::new();
    for r in rows {
        g.entry((day_of(r, o), r.key.as_str())).or_default().push(r);
    }
    for v in g.values_mut() {
        v.sort_by_key(|r| r.ts);
    }
    g
}

/// Pairs `a` with `b` per day and key, nearest in time first, within the
/// window; then compares outcomes and every numeric field both sides have.
pub fn diff(a: &[Row], b: &[Row], o: DiffOptions) -> Diff {
    let (ga, gb) = (group(a, &o), group(b, &o));
    let mut out = Diff::default();
    let keys: std::collections::BTreeSet<_> = ga.keys().chain(gb.keys()).copied().collect();
    for k in keys {
        let (ra, rb) = (
            ga.get(&k).map_or(&[][..], |v| &v[..]),
            gb.get(&k).map_or(&[][..], |v| &v[..]),
        );
        let day = out.days.entry(k.0).or_default();
        day.a += ra.len();
        day.b += rb.len();
        let mut used = vec![false; rb.len()];
        for x in ra {
            let best = rb
                .iter()
                .enumerate()
                .filter(|(j, _)| !used[*j])
                .map(|(j, y)| (j, (y.ts.as_second() - x.ts.as_second()).abs()))
                .filter(|(_, d)| *d <= o.window_secs)
                .min_by_key(|(j, d)| (*d, *j));
            let Some((j, _)) = best else {
                day.only_a += 1;
                out.mismatches.push(Mismatch {
                    a: Some((*x).clone()),
                    b: None,
                });
                continue;
            };
            used[j] = true;
            let y = rb[j];
            if x.outcome == y.outcome {
                day.same += 1;
            } else {
                day.different += 1;
                out.mismatches.push(Mismatch {
                    a: Some((*x).clone()),
                    b: Some(y.clone()),
                });
            }
            for (name, va) in &x.fields {
                if let (Some(va), Some(vb)) =
                    (va.as_f64(), y.fields.get(name).and_then(|v| v.as_f64()))
                {
                    let s = day.fields.entry(name.clone()).or_default();
                    let d = (va - vb).abs();
                    s.n += 1;
                    s.max_abs = s.max_abs.max(d);
                    s.sum_abs += d;
                }
            }
        }
        for (j, y) in rb.iter().enumerate() {
            if !used[j] {
                day.only_b += 1;
                out.mismatches.push(Mismatch {
                    a: None,
                    b: Some((*y).clone()),
                });
            }
        }
    }
    out
}

/// The diff as Markdown: totals, a table per day, field disagreements, and
/// the first `max_listed` mismatches.
pub fn markdown(d: &Diff, a_name: &str, b_name: &str, max_listed: usize) -> String {
    let mut s = String::new();
    let tot = d.days.values().fold(Day::default(), |mut t, x| {
        t.a += x.a;
        t.b += x.b;
        t.same += x.same;
        t.different += x.different;
        t.only_a += x.only_a;
        t.only_b += x.only_b;
        t
    });
    let paired = tot.same + tot.different;
    let _ = writeln!(s, "# Decision diff: {a_name} vs {b_name}\n");
    let _ = writeln!(
        s,
        "{} days. {} decisions in {a_name}, {} in {b_name}; {paired} paired, {} with the same outcome ({:.1} %), {} different; {} only in {a_name}, {} only in {b_name}.\n",
        d.days.len(),
        tot.a,
        tot.b,
        tot.same,
        if paired > 0 {
            100.0 * tot.same as f64 / paired as f64
        } else {
            0.0
        },
        tot.different,
        tot.only_a,
        tot.only_b,
    );
    let _ = writeln!(
        s,
        "| day | {a_name} | {b_name} | same | different | only {a_name} | only {b_name} |"
    );
    let _ = writeln!(s, "|---|---:|---:|---:|---:|---:|---:|");
    for (day, x) in &d.days {
        let _ = writeln!(
            s,
            "| {day} | {} | {} | {} | {} | {} | {} |",
            x.a, x.b, x.same, x.different, x.only_a, x.only_b
        );
    }
    let mut fields: BTreeMap<&str, FieldStat> = BTreeMap::new();
    for x in d.days.values() {
        for (k, f) in &x.fields {
            let t = fields.entry(k).or_default();
            t.n += f.n;
            t.max_abs = t.max_abs.max(f.max_abs);
            t.sum_abs += f.sum_abs;
        }
    }
    if !fields.is_empty() {
        let _ = writeln!(s, "\n## Numeric fields on paired decisions\n");
        let _ = writeln!(s, "| field | pairs | mean abs diff | max abs diff |");
        let _ = writeln!(s, "|---|---:|---:|---:|");
        for (k, f) in fields {
            let _ = writeln!(
                s,
                "| {k} | {} | {:.6} | {:.6} |",
                f.n,
                f.sum_abs / f.n.max(1) as f64,
                f.max_abs
            );
        }
    }
    if !d.mismatches.is_empty() {
        let _ = writeln!(
            s,
            "\n## Mismatches (first {} of {})\n",
            max_listed.min(d.mismatches.len()),
            d.mismatches.len()
        );
        let _ = writeln!(s, "| time | key | {a_name} | {b_name} |");
        let _ = writeln!(s, "|---|---|---|---|");
        for m in d.mismatches.iter().take(max_listed) {
            let r = m.a.as_ref().or(m.b.as_ref()).expect("one side");
            let o = |x: &Option<Row>| x.as_ref().map_or("—".to_string(), |x| x.outcome.clone());
            let _ = writeln!(s, "| {} | {} | {} | {} |", r.ts, r.key, o(&m.a), o(&m.b));
        }
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(secs: i64, key: &str, outcome: &str, iv: f64) -> Row {
        Row {
            ts: jiff::Timestamp::from_second(1_767_621_600 + secs).unwrap(), // 2026-01-05T14:00Z
            strategy: "s".into(),
            key: key.into(),
            outcome: outcome.into(),
            fields: [("iv".to_string(), serde_json::json!(iv))]
                .into_iter()
                .collect(),
        }
    }

    #[test]
    fn pairs_nearest_within_the_window_per_day_and_key() {
        let a = vec![
            row(0, "entry", "taken", 0.30),
            row(600, "entry", "blocked", 0.31),
            row(1200, "exit", "hold", 0.0),
            row(86_400, "entry", "taken", 0.40),
        ];
        let b = vec![
            row(30, "entry", "taken", 0.32),
            row(590, "entry", "taken", 0.31),
            row(5000, "exit", "hold", 0.0), // outside the window
            row(86_400 + 10, "entry", "taken", 0.40),
            row(86_400 + 20, "entry", "taken", 0.40),
        ];
        let d = diff(&a, &b, DiffOptions::default());
        let days: Vec<&Day> = d.days.values().collect();
        assert_eq!(days.len(), 2);
        let d0 = days[0];
        assert_eq!(
            (d0.a, d0.b, d0.same, d0.different, d0.only_a, d0.only_b),
            (3, 3, 1, 1, 1, 1)
        );
        let iv = &d0.fields["iv"];
        assert_eq!(iv.n, 2);
        assert!((iv.max_abs - 0.02).abs() < 1e-12);
        let d1 = days[1];
        assert_eq!((d1.same, d1.only_b), (1, 1));
        assert_eq!(d.mismatches.len(), 4);
        let md = markdown(&d, "here", "there", 10);
        assert!(
            md.contains("3 paired, 2 with the same outcome (66.7 %)"),
            "{md}"
        );
        assert!(md.contains("| iv | 3 |"));
    }

    #[test]
    fn totals_field_means_and_the_mismatch_list() {
        let a = vec![
            row(0, "entry", "taken", 0.30),
            row(600, "entry", "blocked", 0.31),
            row(1200, "exit", "hold", 0.0),
            row(86_400, "entry", "taken", 0.40),
        ];
        let b = vec![
            row(30, "entry", "taken", 0.32),
            row(590, "entry", "taken", 0.31),
            row(5000, "exit", "hold", 0.0),
            row(86_400 + 10, "entry", "taken", 0.40),
            row(86_400 + 20, "entry", "taken", 0.40),
        ];
        let d = diff(&a, &b, DiffOptions::default());
        let iv = &d.days.values().next().unwrap().fields["iv"];
        assert!((iv.sum_abs - 0.02).abs() < 1e-12, "{iv:?}");
        let md = markdown(&d, "here", "there", 2);
        assert!(
            md.contains(
                "2 days. 4 decisions in here, 5 in there; 3 paired, 2 with the same \
                 outcome (66.7 %), 1 different; 1 only in here, 2 only in there."
            ),
            "{md}"
        );
        // Three pairs, 0.02 apart in all: a mean of 0.006667.
        assert!(md.contains("| iv | 3 | 0.006667 | 0.020000 |"), "{md}");
        assert!(md.contains("## Mismatches (first 2 of 4)"), "{md}");
        // Agreement throughout: no mismatch section, and no field table
        // without numbers.
        let same = vec![Row {
            fields: BTreeMap::new(),
            ..row(0, "k", "x", 0.0)
        }];
        let md = markdown(&diff(&same, &same, DiffOptions::default()), "a", "b", 5);
        assert!(
            !md.contains("Mismatches") && !md.contains("Numeric"),
            "{md}"
        );
        assert!(
            md.contains("1 paired, 1 with the same outcome (100.0 %)"),
            "{md}"
        );
    }

    #[test]
    fn commands_give_their_decisions_named_with_typed_fields() {
        use stratwright_core::{OrderIntent, OrderKind, Qty, Side, SymbolId, TimeInForce};
        let t = Timestamp::from_secs(1_767_621_600);
        let decision = Command::Decision {
            strategy: StrategyId(3),
            decision: Decision {
                key: "entry/SPY".into(),
                outcome: "taken".into(),
                fields: vec![
                    ("iv".into(), Field::Num(0.25)),
                    ("bad".into(), Field::Num(f64::NAN)),
                    ("why".into(), Field::Text("cheap".into())),
                    ("ok".into(), Field::Flag(true)),
                ],
            },
        };
        let submit = Command::Submit {
            strategy: StrategyId(3),
            cid: stratwright_core::ClientOrderId::from_random_bits(1),
            intent: OrderIntent {
                sym: SymbolId(0),
                side: Side::Buy,
                qty: Qty(rust_decimal::Decimal::ONE),
                kind: OrderKind::Market,
                tif: TimeInForce::Day,
                extended_hours: false,
                position_intent: None,
            },
        };
        let rows = from_commands([(t, &submit), (t, &decision)], |id| format!("n{}", id.0));
        assert_eq!(
            rows,
            [Row {
                ts: t.to_jiff().unwrap(),
                strategy: "n3".into(),
                key: "entry/SPY".into(),
                outcome: "taken".into(),
                fields: [
                    ("iv".to_string(), serde_json::json!(0.25)),
                    ("bad".to_string(), serde_json::Value::Null),
                    ("why".to_string(), serde_json::json!("cheap")),
                    ("ok".to_string(), serde_json::json!(true)),
                ]
                .into_iter()
                .collect(),
            }]
        );
    }

    #[test]
    fn day_offset_moves_the_cut_and_jsonl_round_trips() {
        // 14:00Z and 04:00Z next day: the same New York (−5 h) day.
        let a = vec![row(0, "k", "x", 1.0), row(14 * 3600, "k", "x", 1.0)];
        let utc = diff(&a, &[], DiffOptions::default());
        assert_eq!(utc.days.len(), 2);
        let ny = diff(
            &a,
            &[],
            DiffOptions {
                window_secs: 60,
                day_offset_secs: -5 * 3600,
            },
        );
        assert_eq!(ny.days.len(), 1);
        let mut buf = vec![];
        write_jsonl(&a, &mut buf).unwrap();
        assert_eq!(read_jsonl(&buf[..]).unwrap(), a);
        assert!(
            read_jsonl(&b"{\"oops\":1}\n"[..])
                .unwrap_err()
                .starts_with("line 1")
        );
    }
}
