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

/// Supported K-line / bar intervals aligned with Binance USD-M Futures klines (minute and above;
/// second-level bars are intentionally excluded because Binance Futures does not support them).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum BarInterval {
    #[serde(rename = "1m")]
    Minute1,
    #[serde(rename = "3m")]
    Minute3,
    #[serde(rename = "5m")]
    Minute5,
    #[serde(rename = "15m")]
    Minute15,
    #[serde(rename = "30m")]
    Minute30,
    #[serde(rename = "1h")]
    Hour1,
    #[serde(rename = "2h")]
    Hour2,
    #[serde(rename = "4h")]
    Hour4,
    #[serde(rename = "6h")]
    Hour6,
    #[serde(rename = "8h")]
    Hour8,
    #[serde(rename = "12h")]
    Hour12,
    #[serde(rename = "1d")]
    Day1,
    #[serde(rename = "3d")]
    Day3,
    #[serde(rename = "1w")]
    Week1,
    #[serde(rename = "1M")]
    Month1,
}

impl BarInterval {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Minute1 => "1m",
            Self::Minute3 => "3m",
            Self::Minute5 => "5m",
            Self::Minute15 => "15m",
            Self::Minute30 => "30m",
            Self::Hour1 => "1h",
            Self::Hour2 => "2h",
            Self::Hour4 => "4h",
            Self::Hour6 => "6h",
            Self::Hour8 => "8h",
            Self::Hour12 => "12h",
            Self::Day1 => "1d",
            Self::Day3 => "3d",
            Self::Week1 => "1w",
            Self::Month1 => "1M",
        }
    }

    #[must_use]
    pub fn parse_label(raw: &str) -> Option<Self> {
        match raw {
            "1m" => Some(Self::Minute1),
            "3m" => Some(Self::Minute3),
            "5m" => Some(Self::Minute5),
            "15m" => Some(Self::Minute15),
            "30m" => Some(Self::Minute30),
            "1h" => Some(Self::Hour1),
            "2h" => Some(Self::Hour2),
            "4h" => Some(Self::Hour4),
            "6h" => Some(Self::Hour6),
            "8h" => Some(Self::Hour8),
            "12h" => Some(Self::Hour12),
            "1d" => Some(Self::Day1),
            "3d" => Some(Self::Day3),
            "1w" => Some(Self::Week1),
            "1M" => Some(Self::Month1),
            _ => None,
        }
    }

    #[must_use]
    pub const fn sort_order(self) -> u8 {
        match self {
            Self::Minute1 => 0,
            Self::Minute3 => 1,
            Self::Minute5 => 2,
            Self::Minute15 => 3,
            Self::Minute30 => 4,
            Self::Hour1 => 5,
            Self::Hour2 => 6,
            Self::Hour4 => 7,
            Self::Hour6 => 8,
            Self::Hour8 => 9,
            Self::Hour12 => 10,
            Self::Day1 => 11,
            Self::Day3 => 12,
            Self::Week1 => 13,
            Self::Month1 => 14,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DataSubscription {
    Quotes,
    Trades,
    Bars(BarInterval),
}

impl DataSubscription {
    /// Parses a TOML / wire subscription label such as `"quotes"`, `"trades"`, or `"bars:1m"`.
    #[must_use]
    pub fn parse_wire_label(raw: &str) -> Option<Self> {
        match raw {
            "quotes" => Some(Self::Quotes),
            "trades" => Some(Self::Trades),
            other => other
                .strip_prefix("bars:")
                .and_then(BarInterval::parse_label)
                .map(Self::Bars),
        }
    }

    /// Formats this subscription into its canonical TOML / wire label.
    #[must_use]
    pub fn to_wire_label(self) -> String {
        match self {
            Self::Quotes => "quotes".to_owned(),
            Self::Trades => "trades".to_owned(),
            Self::Bars(interval) => format!("bars:{}", interval.as_str()),
        }
    }
}

/// Validates that an instrument ID matches Binance USD-M USDT-margined perpetual canonical syntax
/// (`<BASE>USDT-PERP.BINANCE`, e.g. `BTCUSDT-PERP.BINANCE`, `ETHUSDT-PERP.BINANCE`).
#[must_use]
pub fn is_canonical_binance_usdm_instrument(id: &str) -> bool {
    let Some(base) = id.strip_suffix("USDT-PERP.BINANCE") else {
        return false;
    };
    !base.is_empty()
        && base.len() <= 16
        && base
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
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
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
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

/// Allowed trading direction policy enforced by the platform hard risk guard.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AllowedSides {
    #[default]
    Both,
    LongOnly,
    ShortOnly,
}

impl AllowedSides {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Both => "both",
            Self::LongOnly => "long_only",
            Self::ShortOnly => "short_only",
        }
    }
}

/// Optional platform-level hard risk limits attached to a [`RunSpec`] or [`BacktestRunSpec`].
///
/// Enforced uniformly across Backtest and Paper/Sandbox independently of strategy implementation.
/// `reduce_only` closing orders and cancel commands are always exempt from opening limits.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RiskLimitsSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_order_notional_usdt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_position_notional_usdt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_daily_loss_usdt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_orders_per_minute: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_sides: Option<AllowedSides>,
}

impl RiskLimitsSpec {
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.max_order_notional_usdt.is_none()
            && self.max_position_notional_usdt.is_none()
            && self.max_daily_loss_usdt.is_none()
            && self.max_orders_per_minute.is_none()
            && self.allowed_sides.is_none()
    }

    #[must_use]
    pub fn effective_allowed_sides(&self) -> AllowedSides {
        self.allowed_sides.unwrap_or(AllowedSides::Both)
    }
}

/// Resolves effective platform risk limits by merging explicit run overrides over known
/// `risk_profile` presets (`paper-conservative`, etc.).
#[must_use]
pub fn resolve_risk_limits(profile: &str, overrides: Option<&RiskLimitsSpec>) -> RiskLimitsSpec {
    let preset = match profile {
        "paper-conservative" => RiskLimitsSpec {
            max_order_notional_usdt: Some("5000.00".into()),
            max_position_notional_usdt: Some("10000.00".into()),
            max_daily_loss_usdt: Some("1000.00".into()),
            max_orders_per_minute: Some(30),
            allowed_sides: Some(AllowedSides::Both),
        },
        _ => RiskLimitsSpec::default(),
    };
    let Some(overrides) = overrides else {
        return preset;
    };
    RiskLimitsSpec {
        max_order_notional_usdt: overrides
            .max_order_notional_usdt
            .clone()
            .or(preset.max_order_notional_usdt),
        max_position_notional_usdt: overrides
            .max_position_notional_usdt
            .clone()
            .or(preset.max_position_notional_usdt),
        max_daily_loss_usdt: overrides
            .max_daily_loss_usdt
            .clone()
            .or(preset.max_daily_loss_usdt),
        max_orders_per_minute: overrides
            .max_orders_per_minute
            .or(preset.max_orders_per_minute),
        allowed_sides: overrides.allowed_sides.or(preset.allowed_sides),
    }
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub risk_limits: Option<RiskLimitsSpec>,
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
    use super::{BarInterval, DataSubscription, SpecHash, is_canonical_binance_usdm_instrument};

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

    #[test]
    fn bar_subscription_wire_labels_and_binance_usdm_instrument_validation() {
        assert_eq!(
            DataSubscription::parse_wire_label("quotes"),
            Some(DataSubscription::Quotes)
        );
        assert_eq!(
            DataSubscription::parse_wire_label("bars:1m"),
            Some(DataSubscription::Bars(BarInterval::Minute1))
        );
        assert_eq!(
            DataSubscription::parse_wire_label("bars:1M"),
            Some(DataSubscription::Bars(BarInterval::Month1))
        );
        assert_eq!(
            DataSubscription::Bars(BarInterval::Hour4).to_wire_label(),
            "bars:4h"
        );
        assert_eq!(DataSubscription::parse_wire_label("bars:1s"), None);
        assert_eq!(DataSubscription::parse_wire_label("bars:2m"), None);

        assert!(is_canonical_binance_usdm_instrument("BTCUSDT-PERP.BINANCE"));
        assert!(is_canonical_binance_usdm_instrument("ETHUSDT-PERP.BINANCE"));
        assert!(is_canonical_binance_usdm_instrument(
            "1000PEPEUSDT-PERP.BINANCE"
        ));
        assert!(!is_canonical_binance_usdm_instrument("BTCUSDT.BINANCE"));
        assert!(!is_canonical_binance_usdm_instrument("USDT-PERP.BINANCE"));
        assert!(!is_canonical_binance_usdm_instrument(
            "btcusdt-PERP.BINANCE"
        ));
    }
}
