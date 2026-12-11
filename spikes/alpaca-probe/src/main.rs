//! Phase 0 probe: what data does Alpaca actually have, and how fast does it
//! arrive?
//!
//! ```text
//! alpaca-probe options-history
//! alpaca-probe feed-rates [--minutes 30] [--stocks IWM,QQQ,SPY] [--stock-feed iex|sip]
//!                         [--crypto BTC/USD,ETH/USD] [--options-underlying IWM]
//!                         [--options N] [--options-feed indicative|opra]
//!                         [--alpacars-default-option-url]
//! ```
//!
//! Keys come only from `APCA_API_KEY_ID` / `APCA_API_SECRET_KEY`. Every call is
//! a read-only market-data endpoint; nothing touches the trading API.
//! Output is Markdown, ready to paste into `docs/phase0/`.

mod diag;
mod history;
mod occ;
mod rates;

use std::collections::BTreeMap;

pub struct Keys {
    pub id: String,
    pub secret: String,
}

impl Keys {
    fn from_env() -> Result<Self, String> {
        let get = |k: &str| std::env::var(k).map_err(|_| format!("{k} is not set"));
        Ok(Self {
            id: get("APCA_API_KEY_ID")?,
            secret: get("APCA_API_SECRET_KEY")?,
        })
    }
}

/// `--flag value` pairs plus bare `--flag` switches. Strict: an unknown flag is
/// an error, never silently ignored.
pub struct Args {
    map: BTreeMap<String, String>,
}

impl Args {
    fn parse(raw: &[String], known: &[&str], switches: &[&str]) -> Result<Self, String> {
        let mut map = BTreeMap::new();
        let mut it = raw.iter();
        while let Some(a) = it.next() {
            let name = a
                .strip_prefix("--")
                .ok_or_else(|| format!("unexpected argument {a:?}"))?;
            if switches.contains(&name) {
                map.insert(name.to_string(), "true".to_string());
            } else if known.contains(&name) {
                let v = it.next().ok_or_else(|| format!("--{name} needs a value"))?;
                map.insert(name.to_string(), v.clone());
            } else {
                return Err(format!("unknown flag --{name}"));
            }
        }
        Ok(Self { map })
    }

    pub fn get(&self, k: &str, default: &str) -> String {
        self.map
            .get(k)
            .cloned()
            .unwrap_or_else(|| default.to_string())
    }

    pub fn list(&self, k: &str, default: &str) -> Vec<String> {
        self.get(k, default)
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
            .collect()
    }

    pub fn switch(&self, k: &str) -> bool {
        self.map.contains_key(k)
    }
}

#[tokio::main]
async fn main() {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let Some((cmd, rest)) = argv.split_first() else {
        eprintln!("usage: alpaca-probe <options-history|feed-rates> [flags]");
        std::process::exit(2);
    };
    let keys = match Keys::from_env() {
        Ok(k) => k,
        Err(e) => {
            eprintln!("error: {e}");
            std::process::exit(2);
        }
    };
    let result = match cmd.as_str() {
        "options-history" => match Args::parse(rest, &[], &[]) {
            Ok(_) => history::run(&keys).await,
            Err(e) => Err(e),
        },
        "feed-rates" => match Args::parse(rest, rates::FLAGS, rates::SWITCHES) {
            Ok(a) => rates::run(&keys, &a).await,
            Err(e) => Err(e),
        },
        "ws-diag" => match Args::parse(rest, diag::FLAGS, diag::SWITCHES) {
            Ok(a) => diag::run(&keys, &a).await,
            Err(e) => Err(e),
        },
        // Read-only: today's crypto fee and fill activities on the paper
        // account, to see how Alpaca reports fees taken in the asset.
        "activities" => {
            let http = reqwest::Client::new();
            let url = "https://paper-api.alpaca.markets/v2/account/activities";
            match http
                .get(url)
                .header("APCA-API-KEY-ID", &keys.id)
                .header("APCA-API-SECRET-KEY", &keys.secret)
                .query(&[("activity_types", "FILL,CFEE"), ("page_size", "20")])
                .send()
                .await
            {
                Ok(r) => {
                    println!("{}", r.text().await.unwrap_or_default());
                    Ok(())
                }
                Err(e) => Err(e.to_string()),
            }
        }
        // Read-only: one position's quantity.
        "position" => {
            let sym = rest.first().cloned().unwrap_or_default();
            let http = reqwest::Client::new();
            let url = format!("https://paper-api.alpaca.markets/v2/positions/{sym}");
            match http
                .get(url)
                .header("APCA-API-KEY-ID", &keys.id)
                .header("APCA-API-SECRET-KEY", &keys.secret)
                .send()
                .await
            {
                Ok(r) => {
                    let v: serde_json::Value = r.json().await.unwrap_or_default();
                    println!(
                        "qty {} avg {} side {}",
                        v["qty"], v["avg_entry_price"], v["side"]
                    );
                    Ok(())
                }
                Err(e) => Err(e.to_string()),
            }
        }
        other => Err(format!("unknown command {other:?}")),
    };
    if let Err(e) = result {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
}
