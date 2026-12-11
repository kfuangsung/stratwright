//! `feed-rates`: count live messages per channel, per second.
//!
//! Callbacks do one thing: a Relaxed `fetch_add` on an atomic counter. That is
//! the design's rule for alpacars' sync callbacks (they run inside the socket
//! read loop, so they must never block), exercised for real. A 1-second
//! sampler turns counter deltas into per-second rates.

use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering::Relaxed},
        Arc,
    },
    time::Duration,
};

use alpacars::data::{
    enums::DataFeed,
    live::{crypto::CryptoDataStream, option::OptionDataStream, stock::StockDataStream},
};
use jiff::Timestamp;
use serde_json::Value;

use crate::{history, occ, Args, Keys};

pub const FLAGS: &[&str] = &[
    "minutes",
    "stocks",
    "stock-feed",
    "crypto",
    "options-underlying",
    "options",
    "options-feed",
];
pub const SWITCHES: &[&str] = &["alpacars-default-option-url", "raw"];

const CHANNELS: [&str; 8] = [
    "stock quotes",
    "stock trades",
    "stock bars",
    "option quotes",
    "option trades",
    "crypto quotes",
    "crypto trades",
    "crypto bars",
];
const SQ: usize = 0;
const ST: usize = 1;
const SB: usize = 2;
const OQ: usize = 3;
const OT: usize = 4;
const CQ: usize = 5;
const CT: usize = 6;
const CB: usize = 7;

struct Counters {
    ch: [AtomicU64; 8],
    /// Stock quotes per symbol: the busiest symbol sizes a conflation slot.
    per_sym: Vec<AtomicU64>,
    sym_ix: HashMap<String, usize>,
}

impl Counters {
    fn bump(&self, i: usize) {
        self.ch[i].fetch_add(1, Relaxed);
    }
}

/// Picks up to `n` contracts on the nearest expiry, strikes closest to spot.
async fn pick_options(
    http: &reqwest::Client,
    keys: &Keys,
    und: &str,
    n: usize,
    feed: &str,
) -> Result<Vec<String>, String> {
    let spot = history::get(
        http,
        keys,
        "/v2/stocks/trades/latest",
        &[("symbols", und.into()), ("feed", "iex".into())],
    )
    .await?;
    let spot = spot.body["trades"][und]["p"]
        .as_f64()
        .ok_or_else(|| format!("no latest trade for {und}: {}", spot.body))?;
    let snaps = history::get(
        http,
        keys,
        &format!("/v1beta1/options/snapshots/{und}"),
        &[("feed", feed.into()), ("limit", "1000".into())],
    )
    .await?;
    let Some(Value::Object(m)) = snaps.body.get("snapshots") else {
        return Err(format!(
            "no option snapshots for {und} (HTTP {}): {}",
            snaps.status, snaps.body
        ));
    };
    let today = jiff::tz::Offset::UTC.to_datetime(Timestamp::now()).date();
    let mut c: Vec<occ::Occ> = m
        .keys()
        .filter_map(|s| occ::parse(s))
        .filter(|o| o.expiry >= today)
        .collect();
    let Some(nearest) = c.iter().map(|o| o.expiry).min() else {
        return Err(format!("no unexpired {und} contracts in the snapshot page"));
    };
    c.retain(|o| o.expiry == nearest);
    let dist = |o: &occ::Occ| ((o.strike_milli as f64 / 1000.0) - spot).abs();
    c.sort_by(|a, b| dist(a).total_cmp(&dist(b)));
    let syms = m
        .keys()
        .filter(|s| c.iter().take(n).any(|o| occ::parse(s).as_ref() == Some(o)));
    Ok(syms.cloned().collect())
}

fn pct(sorted: &[u64], p: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let i = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[i]
}

pub async fn run(keys: &Keys, a: &Args) -> Result<(), String> {
    let minutes: u64 = a
        .get("minutes", "30")
        .parse()
        .map_err(|_| "--minutes must be a whole number")?;
    let stocks = a.list("stocks", "IWM,QQQ,SPY");
    let stock_feed = match a.get("stock-feed", "iex").as_str() {
        "iex" => DataFeed::Iex,
        "sip" => DataFeed::Sip,
        f => return Err(format!("--stock-feed {f:?}: expected iex or sip")),
    };
    let crypto = a.list("crypto", "BTC/USD,ETH/USD");
    let und = a.get("options-underlying", "IWM");
    let n_opts: usize = a
        .get("options", "20")
        .parse()
        .map_err(|_| "--options must be a whole number")?;
    let opt_feed = a.get("options-feed", "indicative");
    if opt_feed != "indicative" && opt_feed != "opra" {
        return Err(format!(
            "--options-feed {opt_feed:?}: expected indicative or opra"
        ));
    }

    let http = reqwest::Client::new();
    let options = if n_opts == 0 {
        vec![]
    } else {
        pick_options(&http, keys, &und, n_opts, &opt_feed).await?
    };

    let counters = Arc::new(Counters {
        ch: Default::default(),
        per_sym: stocks.iter().map(|_| AtomicU64::new(0)).collect(),
        sym_ix: stocks
            .iter()
            .enumerate()
            .map(|(i, s)| (s.clone(), i))
            .collect(),
    });

    let started = Timestamp::now();
    eprintln!(
        "feed-rates: {minutes} min from {started}; stocks {stocks:?} ({:?}), crypto {crypto:?}, {} {und} options ({opt_feed})",
        stock_feed,
        options.len()
    );

    let mut tasks = Vec::new();
    if a.switch("raw") {
        let feed = match stock_feed {
            DataFeed::Sip => "sip",
            _ => "iex",
        };
        let base = "wss://stream.data.alpaca.markets";
        let mut plan = Vec::new();
        if !stocks.is_empty() {
            plan.push(("stock", format!("{base}/v2/{feed}"), false,
                serde_json::json!({"action":"subscribe","quotes":stocks,"trades":stocks,"bars":stocks}),
                [SQ, ST, SB]));
        }
        if !options.is_empty() {
            plan.push((
                "option",
                format!("{base}/v1beta1/{opt_feed}"),
                true,
                serde_json::json!({"action":"subscribe","quotes":options,"trades":options}),
                [OQ, OT, OT],
            ));
        }
        if !crypto.is_empty() {
            plan.push(("crypto", format!("{base}/v1beta3/crypto/us"), false,
                serde_json::json!({"action":"subscribe","quotes":crypto,"trades":crypto,"bars":crypto}),
                [CQ, CT, CB]));
        }
        for (name, url, mp, sub, [q, t, b]) in plan {
            let c = counters.clone();
            let keys = Keys {
                id: keys.id.clone(),
                secret: keys.secret.clone(),
            };
            let stockish = name == "stock";
            tasks.push((
                name,
                tokio::spawn(async move {
                    crate::diag::raw_events(&keys, &url, mp, sub, |ty, sym| match ty {
                        "q" => {
                            c.bump(q);
                            if stockish {
                                if let Some(&i) = c.sym_ix.get(sym) {
                                    c.per_sym[i].fetch_add(1, Relaxed);
                                }
                            }
                        }
                        "t" => c.bump(t),
                        "b" if name != "option" => c.bump(b),
                        _ => {}
                    })
                    .await
                    .map_err(alpacars::error::AlpacaError::WebSocket)
                }),
            ));
        }
    }
    if !a.switch("raw") && !stocks.is_empty() {
        let mut s = StockDataStream::new(&keys.id, &keys.secret, stock_feed.clone());
        let c = counters.clone();
        s.subscribe_quotes(stocks.clone(), move |q| {
            c.bump(SQ);
            if let Some(&i) = c.sym_ix.get(&q.symbol) {
                c.per_sym[i].fetch_add(1, Relaxed);
            }
        });
        let c = counters.clone();
        s.subscribe_trades(stocks.clone(), move |_| c.bump(ST));
        let c = counters.clone();
        s.subscribe_bars(stocks.clone(), move |_| c.bump(SB));
        tasks.push(("stock", tokio::spawn(async move { s.run().await })));
    }
    if !a.switch("raw") && !options.is_empty() {
        let mut s = if a.switch("alpacars-default-option-url") {
            OptionDataStream::new(&keys.id, &keys.secret)
        } else {
            OptionDataStream::new_with_url(
                &keys.id,
                &keys.secret,
                &format!("wss://stream.data.alpaca.markets/v1beta1/{opt_feed}"),
            )
        };
        let c = counters.clone();
        s.subscribe_quotes(options.clone(), move |_| c.bump(OQ));
        let c = counters.clone();
        s.subscribe_trades(options.clone(), move |_| c.bump(OT));
        tasks.push(("option", tokio::spawn(async move { s.run().await })));
    }
    if !a.switch("raw") && !crypto.is_empty() {
        let mut s = CryptoDataStream::new(&keys.id, &keys.secret);
        let c = counters.clone();
        s.subscribe_quotes(crypto.clone(), move |_| c.bump(CQ));
        let c = counters.clone();
        s.subscribe_trades(crypto.clone(), move |_| c.bump(CT));
        let c = counters.clone();
        s.subscribe_bars(crypto.clone(), move |_| c.bump(CB));
        tasks.push(("crypto", tokio::spawn(async move { s.run().await })));
    }

    // Sample once a second. Per-second deltas per channel, plus the busiest
    // second per stock symbol.
    let mut series: Vec<Vec<u64>> = vec![Vec::new(); CHANNELS.len()];
    let mut last = [0u64; 8];
    let mut sym_last = vec![0u64; stocks.len()];
    let mut sym_peak = vec![0u64; stocks.len()];
    let mut busiest = (0u64, started);
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.tick().await;
    let total_secs = minutes * 60;
    for s in 1..=total_secs {
        tokio::select! {
            _ = tick.tick() => {}
            _ = tokio::signal::ctrl_c() => { eprintln!("interrupted after {s}s"); break; }
        }
        let mut this_sec = 0;
        for (i, prev) in last.iter_mut().enumerate() {
            let now = counters.ch[i].load(Relaxed);
            series[i].push(now - *prev);
            this_sec += now - *prev;
            *prev = now;
        }
        if this_sec > busiest.0 {
            busiest = (this_sec, Timestamp::now());
        }
        for (i, prev) in sym_last.iter_mut().enumerate() {
            let now = counters.per_sym[i].load(Relaxed);
            sym_peak[i] = sym_peak[i].max(now - *prev);
            *prev = now;
        }
        if s % 60 == 0 {
            let total: u64 = last.iter().sum();
            eprintln!("  {s:>5}s  {total} messages so far");
        }
        for (name, t) in &tasks {
            if t.is_finished() {
                eprintln!("  warning: {name} stream ended early");
            }
        }
    }

    println!("# Alpaca feed message rates\n");
    println!(
        "Run {started} → {}, stock feed {:?}, options feed {opt_feed}{}.\n",
        Timestamp::now(),
        stock_feed,
        if a.switch("raw") {
            " (raw client, correct frames)"
        } else if a.switch("alpacars-default-option-url") {
            " (alpacars default URL)"
        } else {
            ""
        }
    );
    println!(
        "Stocks: {}. Crypto: {}. Options ({}): {}.\n",
        stocks.join(", "),
        crypto.join(", "),
        options.len(),
        options.join(", ")
    );
    println!("| Channel | Total | Mean/s | p50/s | p99/s | Max/s |");
    println!("|---|---|---|---|---|---|");
    for (i, name) in CHANNELS.iter().enumerate() {
        let mut v = series[i].clone();
        let total: u64 = v.iter().sum();
        v.sort_unstable();
        let mean = if v.is_empty() {
            0.0
        } else {
            total as f64 / v.len() as f64
        };
        println!(
            "| {name} | {total} | {mean:.1} | {} | {} | {} |",
            pct(&v, 0.5),
            pct(&v, 0.99),
            v.last().copied().unwrap_or(0)
        );
    }
    println!(
        "\nBusiest second: {} messages at {}.\n",
        busiest.0, busiest.1
    );
    println!("| Stock | Peak quotes in one second |");
    println!("|---|---|");
    for (s, p) in stocks.iter().zip(&sym_peak) {
        println!("| {s} | {p} |");
    }

    for (name, t) in tasks {
        if t.is_finished() {
            match t.await {
                Ok(Ok(())) => println!("\n{name} stream: closed by server."),
                Ok(Err(e)) => println!("\n{name} stream: error: {e}"),
                Err(e) => println!("\n{name} stream: task panicked: {e}"),
            }
        } else {
            t.abort();
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::pct;

    #[test]
    fn percentiles() {
        let v: Vec<u64> = (1..=100).collect();
        assert_eq!(pct(&v, 0.5), 51);
        assert_eq!(pct(&v, 0.99), 99);
        assert_eq!(pct(&[], 0.5), 0);
    }
}
