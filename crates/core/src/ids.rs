//! Small, `Copy` identifiers. Strings live in registries at the edges; the hot
//! path moves integers.

use std::fmt;

macro_rules! int_id {
    ($(#[$doc:meta])* $name:ident($t:ty)) => {
        $(#[$doc])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
        #[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
        pub struct $name(pub $t);

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Display::fmt(&self.0, f)
            }
        }
    };
}

int_id!(
    /// An interned instrument: an index into [`crate::Instruments`].
    SymbolId(u32)
);
int_id!(
    /// A venue (broker or exchange). v1 runs one venue per process.
    VenueId(u16)
);
int_id!(
    /// A broker account. Every order, fill and position carries one.
    AccountId(u16)
);
int_id!(
    /// A strategy, assigned by the engine in registration order.
    StrategyId(u16)
);
int_id!(
    /// A timer set through `Ctx::schedule`.
    TimerId(u64)
);
int_id!(
    /// A data request set through `Ctx::request`; its reply carries the same id.
    RequestId(u64)
);

/// An order id the engine generates, unique across runs: a version-4 UUID
/// drawn from the engine's seeded RNG, so a replay generates the same ids.
///
/// Fresh on every replace (venues refuse or misattribute a reused id). The
/// venue adapter renders it as `{strategy}-{uuid}` or
/// maps it to whatever the venue requires (ADR-0002).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ClientOrderId(u128);

impl ClientOrderId {
    /// Builds an id from 128 random bits, setting the UUID version (4) and
    /// variant (RFC 4122) bits.
    pub const fn from_random_bits(bits: u128) -> Self {
        let v = (bits & !(0xF << 76)) | (0x4 << 76);
        let v = (v & !(0b11 << 62)) | (0b10 << 62);
        Self(v)
    }

    pub const fn as_u128(self) -> u128 {
        self.0
    }
}

impl fmt::Display for ClientOrderId {
    /// Hyphenated UUID form, e.g. `1b4e28ba-2fa1-41d2-883f-0016d3cca427`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let v = self.0;
        write!(
            f,
            "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
            (v >> 96) as u32,
            (v >> 80) as u16,
            (v >> 64) as u16,
            (v >> 48) as u16,
            v & 0xFFFF_FFFF_FFFF
        )
    }
}

/// Not a hyphenated UUID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BadClientOrderId;

impl fmt::Display for BadClientOrderId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("not a hyphenated UUID")
    }
}

impl std::error::Error for BadClientOrderId {}

impl std::str::FromStr for ClientOrderId {
    type Err = BadClientOrderId;

    /// Parses the [`Display`](fmt::Display) form exactly: 8-4-4-4-12
    /// lowercase or uppercase hex digits.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let b = s.as_bytes();
        if b.len() != 36 {
            return Err(BadClientOrderId);
        }
        let mut v: u128 = 0;
        for (i, &c) in b.iter().enumerate() {
            if matches!(i, 8 | 13 | 18 | 23) {
                if c != b'-' {
                    return Err(BadClientOrderId);
                }
                continue;
            }
            let d = (c as char).to_digit(16).ok_or(BadClientOrderId)?;
            v = (v << 4) | u128::from(d);
        }
        Ok(Self(v))
    }
}

#[cfg(feature = "serde")]
impl serde::Serialize for ClientOrderId {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(self)
    }
}

#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for ClientOrderId {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = <std::borrow::Cow<'de, str>>::deserialize(d)?;
        s.parse().map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_order_id_round_trips_through_its_text() {
        for bits in [0u128, u128::MAX, 0x0123_4567_89ab_cdef_0123_4567_89ab_cdef] {
            let id = ClientOrderId::from_random_bits(bits);
            assert_eq!(id.to_string().parse::<ClientOrderId>(), Ok(id));
            assert_eq!(
                id.to_string().to_uppercase().parse::<ClientOrderId>(),
                Ok(id)
            );
        }
        for bad in [
            "",
            "sw-1b4e28ba-2fa1-41d2-883f-0016d3cca427",
            "1b4e28ba2fa141d2883f0016d3cca427xxxx",
            "1b4e28ba-2fa1-41d2-883f-0016d3cca42g",
        ] {
            assert!(bad.parse::<ClientOrderId>().is_err(), "{bad}");
        }
    }

    #[test]
    fn client_order_id_is_a_v4_uuid() {
        for bits in [0u128, u128::MAX, 0x0123_4567_89ab_cdef_0123_4567_89ab_cdef] {
            let s = ClientOrderId::from_random_bits(bits).to_string();
            assert_eq!(s.len(), 36);
            assert_eq!(&s[14..15], "4", "version nibble in {s}");
            assert!(
                matches!(&s[19..20], "8" | "9" | "a" | "b"),
                "variant in {s}"
            );
        }
        assert_eq!(
            ClientOrderId::from_random_bits(0).to_string(),
            "00000000-0000-4000-8000-000000000000"
        );
    }
}
