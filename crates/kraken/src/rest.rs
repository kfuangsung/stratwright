//! Kraken REST: public GETs and signed private POSTs.

use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use serde_json::Value;
use stratwright_core::RejectReason;
use stratwright_live::VenueError;

use crate::sign::{KrakenKey, form};

pub const API: &str = "https://api.kraken.com";

/// Kraken answers `{"error": [...], "result": ...}`; a non-empty `error`
/// means the call failed.
pub fn check_errors(body: &Value) -> Result<(), String> {
    match body["error"].as_array() {
        Some(e) if !e.is_empty() => Err(e
            .iter()
            .map(|x| x.as_str().unwrap_or("?"))
            .collect::<Vec<_>>()
            .join("; ")),
        _ => Ok(()),
    }
}

/// How a Kraken error string reaches the runtime.
pub fn venue_error(msg: &str) -> VenueError {
    let m = msg.to_ascii_lowercase();
    if m.contains("rate limit") || m.contains("too many requests") {
        VenueError::RateLimited
    } else if m.starts_with("eservice:")
        || m.contains("internal error")
        // Calls are serialized, so a refused nonce is a clock step or a
        // second process on the key: the request did nothing; try again.
        || m.contains("invalid nonce")
    {
        VenueError::Transient(msg.to_string())
    } else if m.contains("insufficient funds") || m.contains("insufficient margin") {
        VenueError::Rejected(RejectReason::InsufficientBuyingPower)
    } else if m.contains("duplicate") {
        VenueError::Rejected(RejectReason::DuplicateClientId)
    } else if m.contains("market in cancel_only") || m.contains("market in post_only") {
        VenueError::Rejected(RejectReason::MarketClosed)
    } else {
        VenueError::Rejected(RejectReason::Other(msg.to_string()))
    }
}

/// Errors that mean the key itself is refused: nothing will work.
pub fn is_fatal(msg: &str) -> bool {
    [
        "EAPI:Invalid key",
        "EAPI:Invalid signature",
        "EGeneral:Permission denied",
    ]
    .iter()
    .any(|p| msg.starts_with(p))
}

#[derive(Debug)]
pub struct Rest {
    http: reqwest::Client,
    base: String,
    key: Option<KrakenKey>,
    nonce: AtomicU64,
    /// Held from nonce to response: Kraken refuses a nonce lower than one
    /// it has already seen, so signed calls must not overtake each other.
    serial: tokio::sync::Mutex<()>,
}

impl Rest {
    pub fn new(base: Option<String>, key: Option<KrakenKey>) -> Result<Self, String> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .user_agent("stratwright")
            .build()
            .map_err(|e| e.to_string())?;
        Ok(Self {
            http,
            base: base.unwrap_or_else(|| API.to_string()),
            key,
            nonce: AtomicU64::new(0),
            serial: tokio::sync::Mutex::new(()),
        })
    }

    pub fn base(&self) -> &str {
        &self.base
    }

    /// Strictly increasing across calls, and across restarts (microseconds
    /// since the epoch), as Kraken requires per key.
    fn next_nonce(&self) -> u64 {
        let now = u64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_micros(),
        )
        .unwrap_or(u64::MAX);
        let mut cur = self.nonce.load(Ordering::Relaxed);
        loop {
            let next = now.max(cur + 1);
            match self
                .nonce
                .compare_exchange(cur, next, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => return next,
                Err(seen) => cur = seen,
            }
        }
    }

    fn transport(e: &reqwest::Error) -> VenueError {
        if e.is_timeout() {
            VenueError::Timeout
        } else {
            VenueError::Transient(e.to_string())
        }
    }

    async fn body(r: reqwest::Response) -> Result<Value, VenueError> {
        let status = r.status();
        if status.as_u16() == 429 {
            return Err(VenueError::RateLimited);
        }
        if status.is_server_error() {
            return Err(VenueError::Transient(format!("HTTP {status}")));
        }
        r.json::<Value>().await.map_err(|e| Self::transport(&e))
    }

    /// `GET /0/public/{method}?query`; the `result` on success.
    pub async fn public(
        &self,
        method: &str,
        query: &[(&str, String)],
    ) -> Result<Value, VenueError> {
        let url = format!("{}/0/public/{method}", self.base);
        let r = self
            .http
            .get(url)
            .query(query)
            .send()
            .await
            .map_err(|e| Self::transport(&e))?;
        let b = Self::body(r).await?;
        check_errors(&b).map_err(|m| venue_error(&m))?;
        Ok(b["result"].clone())
    }

    /// `POST /0/private/{method}`, signed; the `result` on success, or the
    /// raw Kraken error text (for the caller to map) on a Kraken error.
    pub async fn private(
        &self,
        method: &str,
        fields: &[(&str, String)],
    ) -> Result<Result<Value, String>, VenueError> {
        let Some(key) = &self.key else {
            return Ok(Err("EAPI:Invalid key (no key configured)".into()));
        };
        let path = format!("/0/private/{method}");
        let _one_at_a_time = self.serial.lock().await;
        let nonce = self.next_nonce();
        let mut all = vec![("nonce", nonce.to_string())];
        all.extend(fields.iter().cloned());
        let body = form(&all);
        let r = self
            .http
            .post(format!("{}{path}", self.base))
            .header("API-Key", &key.key)
            .header("API-Sign", key.sign(&path, nonce, &body))
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(body)
            .send()
            .await
            .map_err(|e| Self::transport(&e))?;
        let b = Self::body(r).await?;
        Ok(match check_errors(&b) {
            Ok(()) => Ok(b["result"].clone()),
            Err(m) => Err(m),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors_map_to_the_runtimes_categories() {
        assert_eq!(
            venue_error("EAPI:Rate limit exceeded"),
            VenueError::RateLimited
        );
        assert_eq!(
            venue_error("EOrder:Rate limit exceeded"),
            VenueError::RateLimited
        );
        assert!(matches!(
            venue_error("EService:Unavailable"),
            VenueError::Transient(_)
        ));
        assert!(matches!(
            venue_error("EAPI:Invalid nonce"),
            VenueError::Transient(_)
        ));
        assert_eq!(
            venue_error("EOrder:Insufficient funds"),
            VenueError::Rejected(RejectReason::InsufficientBuyingPower)
        );
        assert!(matches!(
            venue_error(
                "EOrder:Invalid price:XBTUSD price can only be specified up to 1 decimals."
            ),
            VenueError::Rejected(RejectReason::Other(_))
        ));
        assert!(is_fatal("EAPI:Invalid key"));
        assert!(!is_fatal("EOrder:Unknown order"));
        assert_eq!(
            check_errors(&serde_json::json!({"error": ["EA:x", "EB:y"]})),
            Err("EA:x; EB:y".into())
        );
        assert_eq!(
            check_errors(&serde_json::json!({"error": [], "result": {}})),
            Ok(())
        );
    }

    #[test]
    fn nonces_only_rise() {
        let r = Rest::new(None, None).unwrap();
        let a = r.next_nonce();
        let b = r.next_nonce();
        assert!(b > a);
    }
}
