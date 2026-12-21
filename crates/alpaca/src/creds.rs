use std::fmt;

/// The only trading host this crate talks to until the phase 5 live gate.
pub const PAPER_TRADING_HOST: &str = "paper-api.alpaca.markets";

/// API keys, read from `APCA_API_KEY_ID` / `APCA_API_SECRET_KEY`
/// (`scripts/paper-env.sh` sets them from the paper keys only). Neither
/// `Debug` nor `Display` shows them.
#[derive(Clone)]
pub struct Credentials {
    pub(crate) key_id: String,
    pub(crate) secret: String,
}

impl Credentials {
    /// Keys given directly (tests against a mock Alpaca).
    pub fn new(key_id: impl Into<String>, secret: impl Into<String>) -> Self {
        Self {
            key_id: key_id.into(),
            secret: secret.into(),
        }
    }

    pub fn from_env() -> Result<Self, String> {
        let get = |k: &str| {
            std::env::var(k)
                .ok()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| format!("{k} is not set (run under scripts/paper-env.sh)"))
        };
        Ok(Self {
            key_id: get("APCA_API_KEY_ID")?,
            secret: get("APCA_API_SECRET_KEY")?,
        })
    }

    /// Alpaca paper key ids start with `PK`, live ones with `AK`.
    pub fn is_paper_key(&self) -> bool {
        self.key_id.starts_with("PK")
    }
}

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Credentials { <redacted> }")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn never_printed() {
        let c = Credentials {
            key_id: "PKTESTTESTTEST".into(),
            secret: "s3cr3t".into(),
        };
        let shown = format!("{c:?}");
        assert!(!shown.contains("PKTEST") && !shown.contains("s3cr3t"));
        assert_eq!(shown, "Credentials { <redacted> }", "says what it hides");
        assert!(c.is_paper_key());
    }
}
