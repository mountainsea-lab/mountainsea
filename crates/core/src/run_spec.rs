use crate::{RunId, StrategyRef, TradingProfile};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Returns an empty JSON object (`{}`) for runs whose strategy accepts no parameters.
#[must_use]
pub fn empty_strategy_parameters() -> Value {
    Value::Object(Map::new())
}

/// Execution intent category. A kind/profile can be represented before its runtime is enabled.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunKind {
    Backtest,
    Trading,
}

/// Venue and product are separate so validation can reject unsupported combinations explicitly.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Venue {
    Binance,
}

/// Market used by both data and execution clients.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Product {
    UsdM,
    Spot,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DataEnvironment {
    Live,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DataSubscription {
    Quotes,
    Trades,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketDataProfile {
    PublicStream,
    AuthenticatedStream,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionMode {
    Sandbox,
}

/// Stable runtime registration name. It is not an account identifier or an instrument identifier.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ClientId(pub String);

/// Logical account mapping used by execution setup; it must not contain account credentials.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AccountBinding(pub String);

/// Provider's canonical instrument identifier, kept independent from client and account IDs.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct InstrumentId(pub String);

/// Opaque secret reference only. This type must never contain credential bytes or provider URIs.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SecretRef(pub String);

/// Typed market-data client intent. `credential_ref` is an opaque reference, never resolved here.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataClientSpec {
    pub id: ClientId,
    pub venue: Venue,
    pub product: Product,
    pub environment: DataEnvironment,
    pub market_data_profile: MarketDataProfile,
    pub instruments: Vec<InstrumentId>,
    pub subscriptions: Vec<DataSubscription>,
    pub credential_ref: Option<SecretRef>,
}

/// Execution intent is separate from market-data credentials and routing.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionSpec {
    pub id: ClientId,
    pub mode: ExecutionMode,
    pub venue: Venue,
    pub product: Product,
    pub account_binding: AccountBinding,
}

/// Versioned, serializable user intent. It never stores resolved secret material or Nautilus types.
/// This domain type is distinct from both local TOML input and API/worker wire DTOs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunSpec {
    pub schema_version: u32,
    pub run_id: RunId,
    pub kind: RunKind,
    pub trading_profile: TradingProfile,
    pub strategy: StrategyRef,
    #[serde(default = "empty_strategy_parameters")]
    pub strategy_parameters: Value,
    pub data_clients: Vec<DataClientSpec>,
    pub execution: ExecutionSpec,
    pub risk_profile: String,
}

/// Stable SHA-256 digest of canonical JSON for the owned domain RunSpec.
/// References may affect this digest; the secret values behind them must never do so.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SpecHash(pub [u8; 32]);

impl SpecHash {
    #[must_use]
    pub fn to_hex(&self) -> String {
        use std::fmt::Write as _;

        let mut out = String::with_capacity(64);
        for byte in self.0 {
            let _ = write!(&mut out, "{byte:02x}");
        }
        out
    }

    #[must_use]
    pub fn from_hex(hex: &str) -> Option<Self> {
        let bytes = hex.as_bytes();
        if bytes.len() != 64 {
            return None;
        }
        let mut out = [0u8; 32];
        for (slot, pair) in out.iter_mut().zip(bytes.chunks_exact(2)) {
            let hi = decode_hex_nibble(pair[0])?;
            let lo = decode_hex_nibble(pair[1])?;
            *slot = (hi << 4) | lo;
        }
        Some(Self(out))
    }
}

const fn decode_hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::SpecHash;

    #[test]
    fn spec_hash_hex_roundtrip_and_invalid_input_rejection() {
        let hash = SpecHash([0xAB; 32]);
        let hex = hash.to_hex();
        assert_eq!(hex.len(), 64);
        assert_eq!(SpecHash::from_hex(&hex), Some(hash));
        assert_eq!(SpecHash::from_hex(&hex.to_uppercase()), Some(hash));
        assert_eq!(SpecHash::from_hex("short"), None);
        assert_eq!(SpecHash::from_hex(&"z".repeat(64)), None);
    }
}
