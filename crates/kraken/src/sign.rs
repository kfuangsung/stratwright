//! Kraken's private REST signature:
//! `API-Sign = base64(HMAC-SHA512(base64-decoded secret, path ‖ SHA-256(nonce ‖ body)))`,
//! where `body` is the urlencoded form, `nonce=` field included.

use base64::{Engine as _, engine::general_purpose::STANDARD};
use hmac::{Hmac, KeyInit, Mac};
use sha2::{Digest, Sha256, Sha512};

/// The API key pair. `Debug` never shows either half.
#[derive(Clone)]
pub struct KrakenKey {
    pub key: String,
    secret: Vec<u8>,
}

impl std::fmt::Debug for KrakenKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("KrakenKey(..)")
    }
}

impl KrakenKey {
    /// `secret` is the base64 private key Kraken shows once.
    pub fn new(key: impl Into<String>, secret_b64: &str) -> Result<Self, String> {
        let secret = STANDARD
            .decode(secret_b64.trim())
            .map_err(|_| "the Kraken private key is not base64".to_string())?;
        Ok(Self {
            key: key.into(),
            secret,
        })
    }

    /// From `KRAKEN_API_KEY` and `KRAKEN_API_SECRET`.
    pub fn from_env() -> Result<Self, String> {
        let k = std::env::var("KRAKEN_API_KEY").map_err(|_| "KRAKEN_API_KEY is not set")?;
        let s = std::env::var("KRAKEN_API_SECRET").map_err(|_| "KRAKEN_API_SECRET is not set")?;
        Self::new(k, &s)
    }

    /// The `API-Sign` header for a POST of `body` to `path`
    /// (e.g. `/0/private/AddOrder`).
    pub fn sign(&self, path: &str, nonce: u64, body: &str) -> String {
        let mut inner = Sha256::new();
        inner.update(nonce.to_string().as_bytes());
        inner.update(body.as_bytes());
        let mut mac = Hmac::<Sha512>::new_from_slice(&self.secret).expect("HMAC takes any key");
        mac.update(path.as_bytes());
        mac.update(&inner.finalize());
        STANDARD.encode(mac.finalize().into_bytes())
    }
}

/// `k=v&k=v`, percent-encoding values; keys are ours and plain.
pub fn form(fields: &[(&str, String)]) -> String {
    let mut out = String::new();
    for (i, (k, v)) in fields.iter().enumerate() {
        if i > 0 {
            out.push('&');
        }
        out.push_str(k);
        out.push('=');
        for b in v.bytes() {
            match b {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                    out.push(b as char)
                }
                _ => out.push_str(&format!("%{b:02X}")),
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The worked example in Kraken's REST authentication guide.
    #[test]
    fn matches_krakens_published_example() {
        let k = KrakenKey::new(
            "key",
            "kQH5HW/8p1uGOVjbgWA7FunAmGO8lsSUXNsu3eow76sz84Q18fWxnyRzBHCd3pd5nE9qa99HAZtuZuj6F1huXg==",
        )
        .unwrap();
        let body =
            "nonce=1616492376594&ordertype=limit&pair=XBTUSD&price=37500&type=buy&volume=1.25";
        assert_eq!(
            k.sign("/0/private/AddOrder", 1616492376594, body),
            "4/dpxb3iT4tp/ZCVEwSnEsLxx0bqyhLpdfOpc6fn7OR8+UClSV5n9E6aSS8MPtnRfp32bAb0nmbRn6H8ndwLUQ=="
        );
        assert_eq!(format!("{k:?}"), "KrakenKey(..)");
    }

    #[test]
    fn form_encodes_values() {
        assert_eq!(
            form(&[("pair", "BTC/USD".into()), ("price", "1.5".into())]),
            "pair=BTC%2FUSD&price=1.5"
        );
    }
}
