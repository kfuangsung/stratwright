//! `options-history`: how far back does each kind of Alpaca data go, and how
//! dense is option data around expiry?
//!
//! Uses raw REST (not alpacars' typed calls) so every data kind is probed the
//! same way, including historical option *quotes*, which alpacars 0.10 has no
//! call for. The question is what Alpaca serves, not what alpacars wraps.

use jiff::{civil::Date, SignedDuration, Timestamp};
use serde_json::Value;

use crate::{occ, Keys};

const DATA: &str = "https://data.alpaca.markets";

pub struct Resp {
    pub status: u16,
    pub body: Value,
}

pub async fn get(
    http: &reqwest::Client,
    keys: &Keys,
    path: &str,
    q: &[(&str, String)],
) -> Result<Resp, String> {
    let r = http
        .get(format!("{DATA}{path}"))
        .header("APCA-API-KEY-ID", &keys.id)
        .header("APCA-API-SECRET-KEY", &keys.secret)
        .query(q)
        .send()
        .await
        .map_err(|e| format!("GET {path}: {e}"))?;
    let status = r.status().as_u16();
    let text = r.text().await.map_err(|e| format!("GET {path}: {e}"))?;
    let body = serde_json::from_str(&text).unwrap_or(Value::String(text));
    Ok(Resp { status, body })
}

/// What one page of a bars/trades/quotes response says.
struct Page {
    first_ts: Option<String>,
    count: usize,
    more: bool,
}

fn page(body: &Value, key: &str) -> Page {
    let arr = match body.get(key) {
        Some(Value::Array(a)) => Some(a.as_slice()),
        // Multi-symbol endpoints: {"bars": {"SPY": [...]}}
        Some(Value::Object(m)) => m.values().find_map(|v| v.as_array().map(Vec::as_slice)),
        _ => None,
    }
    .unwrap_or(&[]);
    Page {
        first_ts: arr
            .first()
            .and_then(|x| x.get("t"))
            .and_then(Value::as_str)
            .map(String::from),
        count: arr.len(),
        more: body.get("next_page_token").is_some_and(|t| !t.is_null()),
    }
}

fn short(body: &Value) -> String {
    let s = match body.get("message") {
        Some(Value::String(m)) => m.clone(),
        _ => body.to_string(),
    };
    s.chars().take(80).collect::<String>().replace('|', "/")
}

/// (asset, kind, feed, path, query)
type Row = (
    &'static str,
    &'static str,
    &'static str,
    &'static str,
    Vec<(&'static str, String)>,
);

fn rfc3339(d: Date) -> String {
    format!("{d}T00:00:00Z")
}

pub async fn run(keys: &Keys) -> Result<(), String> {
    let http = reqwest::Client::new();
    // Every query ends a day ago: free plans may not query the last 15 minutes
    // of SIP, and "a day ago" is enough for an availability question.
    let end = (Timestamp::now() - SignedDuration::from_hours(24)).to_string();
    println!("# Alpaca data availability, probed {}\n", Timestamp::now());

    println!("## Earliest record per data kind\n");
    println!("| Asset | Kind | Feed | HTTP | Earliest record | Note |");
    println!("|---|---|---|---|---|---|");
    let far = |y: i16| rfc3339(Date::new(y, 1, 1).expect("valid date"));
    let mut rows: Vec<Row> = Vec::new();
    for feed in ["iex", "sip"] {
        for (kind, path) in [
            ("bars 1Day", "/v2/stocks/bars"),
            ("trades", "/v2/stocks/trades"),
            ("quotes", "/v2/stocks/quotes"),
        ] {
            let mut q = vec![
                ("symbols", "SPY".to_string()),
                ("start", far(2000)),
                ("feed", feed.to_string()),
            ];
            if kind.starts_with("bars") {
                q.push(("timeframe", "1Day".into()));
            }
            rows.push(("SPY", kind, feed, path, q));
        }
    }
    for (kind, path) in [
        ("bars 1Day", "/v1beta3/crypto/us/bars"),
        ("trades", "/v1beta3/crypto/us/trades"),
        ("quotes", "/v1beta3/crypto/us/quotes"),
    ] {
        let mut q = vec![("symbols", "BTC/USD".to_string()), ("start", far(2015))];
        if kind.starts_with("bars") {
            q.push(("timeframe", "1Day".into()));
        }
        rows.push(("BTC/USD", kind, "us", path, q));
    }
    for (asset, kind, feed, path, mut q) in rows {
        q.extend([
            ("limit", "1".to_string()),
            ("sort", "asc".to_string()),
            ("end", end.clone()),
        ]);
        let r = get(&http, keys, path, &q).await?;
        let key = kind.split_whitespace().next().unwrap_or(kind);
        let p = page(&r.body, key);
        let note = if r.status == 200 {
            String::new()
        } else {
            short(&r.body)
        };
        println!(
            "| {asset} | {kind} | {feed} | {} | {} | {note} |",
            r.status,
            p.first_ts.as_deref().unwrap_or("none")
        );
    }

    // Expired, liquid contracts spread over time. If the earliest ones come
    // back empty, the "options history starts Feb 2024" note in the design holds.
    let contracts = [
        "SPY230120P00380000",
        "SPY240119P00470000",
        "SPY240315P00500000",
        "IWM240621P00060000",
        "SPY250620P00580000",
        "IWM250620P00070000",
    ];
    println!("\n## Option contracts: last 30 days before expiry\n");
    println!("| Contract | Expiry | First bar (from expiry − 400d) | 1Day bars | Trades | Quotes HTTP | Quotes | Note |");
    println!("|---|---|---|---|---|---|---|---|");
    for sym in contracts {
        let o = occ::parse(sym).ok_or_else(|| format!("bad OCC symbol {sym}"))?;
        let from = o
            .expiry
            .checked_sub(jiff::Span::new().days(30))
            .map_err(|e| e.to_string())?;
        let early = o
            .expiry
            .checked_sub(jiff::Span::new().days(400))
            .map_err(|e| e.to_string())?;
        let to = o
            .expiry
            .checked_add(jiff::Span::new().days(1))
            .map_err(|e| e.to_string())?;
        let base = |start: Date, limit: &str| {
            vec![
                ("symbols", sym.to_string()),
                ("start", rfc3339(start)),
                ("end", rfc3339(to)),
                ("limit", limit.to_string()),
                ("sort", "asc".to_string()),
            ]
        };

        let mut q = base(early, "1");
        q.push(("timeframe", "1Day".into()));
        let first = get(&http, keys, "/v1beta1/options/bars", &q).await?;
        let first = page(&first.body, "bars")
            .first_ts
            .unwrap_or_else(|| "none".into());

        let mut q = base(from, "1000");
        q.push(("timeframe", "1Day".into()));
        let bars = get(&http, keys, "/v1beta1/options/bars", &q).await?;
        let nbars = page(&bars.body, "bars").count;

        let trades = get(&http, keys, "/v1beta1/options/trades", &base(from, "10000")).await?;
        let tp = page(&trades.body, "trades");

        let quotes = get(&http, keys, "/v1beta1/options/quotes", &base(from, "10000")).await?;
        let qp = page(&quotes.body, "quotes");

        let mut note = Vec::new();
        for (what, r) in [("bars", &bars), ("trades", &trades), ("quotes", &quotes)] {
            if r.status != 200 {
                note.push(format!("{what}: {}", short(&r.body)));
            }
        }
        let plus = |p: &Page| format!("{}{}", p.count, if p.more { "+" } else { "" });
        println!(
            "| {sym} | {} | {first} | {nbars} | {} | {} | {} | {} |",
            o.expiry,
            plus(&tp),
            quotes.status,
            plus(&qp),
            note.join("; ")
        );
    }
    println!("\n`N+` means the first page was full (more pages exist).");
    Ok(())
}
