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
    Polymarket,
}

/// Market used by both data and execution clients.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Product {
    UsdM,
    Spot,
    Prediction,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DataEnvironment {
    Live,
    Testnet,
    Demo,
}

impl DataEnvironment {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::Testnet => "testnet",
            Self::Demo => "demo",
        }
    }

    #[must_use]
    pub fn parse_label(raw: &str) -> Option<Self> {
        match raw {
            "live" => Some(Self::Live),
            "testnet" => Some(Self::Testnet),
            "demo" => Some(Self::Demo),
            _ => None,
        }
    }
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
    BookDeltas,
    Bars(BarInterval),
}

impl DataSubscription {
    /// Parses a TOML / wire subscription label such as `"quotes"`, `"trades"`, `"book_deltas"`,
    /// or `"bars:1m"`.
    #[must_use]
    pub fn parse_wire_label(raw: &str) -> Option<Self> {
        match raw {
            "quotes" => Some(Self::Quotes),
            "trades" => Some(Self::Trades),
            "book_deltas" => Some(Self::BookDeltas),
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
            Self::BookDeltas => "book_deltas".to_owned(),
            Self::Bars(interval) => format!("bars:{}", interval.as_str()),
        }
    }
}

/// Maximum unsigned 256-bit integer formatted in base-10 (`2^256 - 1`).
const U256_MAX_DECIMAL: &str =
    "115792089237316195423570985008687907853269984665640564039457584007913129639935";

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

/// Validates that an instrument ID matches Polymarket's canonical Nautilus syntax:
/// `<0x-prefixed 64-hex condition_id>-<decimal uint256 token_id>.POLYMARKET`.
#[must_use]
pub fn is_canonical_polymarket_instrument(id: &str) -> bool {
    let Some(symbol) = id.strip_suffix(".POLYMARKET") else {
        return false;
    };
    let Some((condition_id, token_id)) = symbol.rsplit_once('-') else {
        return false;
    };
    let Some(hex_body) = condition_id.strip_prefix("0x") else {
        return false;
    };
    if hex_body.len() != 64 || !hex_body.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return false;
    }
    if token_id.is_empty()
        || token_id.len() > 80
        || !token_id.bytes().all(|byte| byte.is_ascii_digit())
    {
        return false;
    }
    let trimmed = token_id.trim_start_matches('0');
    if trimmed.is_empty() {
        return true;
    }
    match trimmed.len().cmp(&U256_MAX_DECIMAL.len()) {
        std::cmp::Ordering::Less => true,
        std::cmp::Ordering::Equal => trimmed <= U256_MAX_DECIMAL,
        std::cmp::Ordering::Greater => false,
    }
}

/// Rolling short-horizon Up/Down event slug generator config for Polymarket
/// (maps 1:1 to upstream `PolymarketUpDownEventSlugConfig`).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolymarketUpDownSpec {
    pub assets: Vec<String>,
    pub interval_mins: u64,
    pub periods: u64,
    #[serde(default)]
    pub start_offset_periods: i64,
}

/// Explicit and/or rolling market discovery scope for Polymarket Gamma bootstrap
/// (maps to upstream `PolymarketInstrumentProviderConfig` with `load_all = false`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolymarketDiscoverySpec {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub event_slugs: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub market_slugs: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updown: Option<PolymarketUpDownSpec>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub series_ids: Vec<u64>,
}

impl PolymarketDiscoverySpec {
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.event_slugs.is_empty()
            && self.market_slugs.is_empty()
            && self.updown.is_none()
            && self.series_ids.is_empty()
    }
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
    Venue,
}

impl ExecutionMode {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Sandbox => "sandbox",
            Self::Venue => "venue",
        }
    }

    #[must_use]
    pub fn parse_label(raw: &str) -> Option<Self> {
        match raw {
            "sandbox" => Some(Self::Sandbox),
            "venue" => Some(Self::Venue),
            _ => None,
        }
    }
}

/// Target venue execution environment for [`ExecutionMode::Venue`].
///
/// Kept explicit and distinct from [`TradingProfile`] so exchange simulated environments
/// (`testnet` / `demo`) are never confused with local Sandbox or mainnet `live`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionEnvironment {
    Testnet,
    Demo,
    Live,
}

impl ExecutionEnvironment {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Testnet => "testnet",
            Self::Demo => "demo",
            Self::Live => "live",
        }
    }

    #[must_use]
    pub fn parse_label(raw: &str) -> Option<Self> {
        match raw {
            "testnet" => Some(Self::Testnet),
            "demo" => Some(Self::Demo),
            "live" => Some(Self::Live),
            _ => None,
        }
    }

    #[must_use]
    pub const fn is_simulated_venue(self) -> bool {
        matches!(self, Self::Testnet | Self::Demo)
    }

    #[must_use]
    pub const fn is_live(self) -> bool {
        matches!(self, Self::Live)
    }

    #[must_use]
    pub const fn expected_data_environment(self) -> DataEnvironment {
        match self {
            Self::Testnet => DataEnvironment::Testnet,
            Self::Demo => DataEnvironment::Demo,
            Self::Live => DataEnvironment::Live,
        }
    }
}

/// Position/OMS mode configured for a venue futures account.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionOmsMode {
    #[default]
    Netting,
    Hedging,
}

impl ExecutionOmsMode {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Netting => "netting",
            Self::Hedging => "hedging",
        }
    }

    #[must_use]
    pub fn parse_label(raw: &str) -> Option<Self> {
        match raw {
            "netting" => Some(Self::Netting),
            "hedging" => Some(Self::Hedging),
            _ => None,
        }
    }
}

/// Margin mode configured per futures symbol during venue client connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionMarginMode {
    Cross,
    Isolated,
}

impl ExecutionMarginMode {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Cross => "cross",
            Self::Isolated => "isolated",
        }
    }

    #[must_use]
    pub fn parse_label(raw: &str) -> Option<Self> {
        match raw {
            "cross" => Some(Self::Cross),
            "isolated" => Some(Self::Isolated),
            _ => None,
        }
    }
}

/// Explicit shutdown action executed when stopping a venue-connected trading worker.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StopExecutionPolicy {
    KeepPositions,
    #[default]
    CancelOpenOrders,
    CancelAndFlatten,
}

impl StopExecutionPolicy {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::KeepPositions => "keep_positions",
            Self::CancelOpenOrders => "cancel_open_orders",
            Self::CancelAndFlatten => "cancel_and_flatten",
        }
    }

    #[must_use]
    pub fn parse_label(raw: &str) -> Option<Self> {
        match raw {
            "keep_positions" => Some(Self::KeepPositions),
            "cancel_open_orders" => Some(Self::CancelOpenOrders),
            "cancel_and_flatten" => Some(Self::CancelAndFlatten),
            _ => None,
        }
    }
}

const fn default_reconciliation_enabled() -> bool {
    true
}

/// Startup reconciliation and periodic consistency-check settings for venue execution.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReconciliationSpec {
    #[serde(default = "default_reconciliation_enabled")]
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lookback_mins: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open_check_interval_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position_check_interval_secs: Option<u64>,
}

impl Default for ReconciliationSpec {
    fn default() -> Self {
        Self {
            enabled: true,
            lookback_mins: Some(60),
            open_check_interval_secs: Some(10),
            position_check_interval_secs: Some(30),
        }
    }
}

/// Opaque reference to a control-plane Live approval record. Never contains secret material.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ApprovalRef(pub String);

/// Stable runtime registration name. It is not an account identifier or an instrument identifier.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ClientId(pub String);

/// Logical account mapping used by execution setup; it must not contain account credentials.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub polymarket_discovery: Option<PolymarketDiscoverySpec>,
}

/// Execution intent is separate from market-data credentials and routing.
///
/// All venue-only optional fields skip serialization when `None` so existing `Sandbox` runs keep
/// byte-identical canonical JSON and unchanged `spec_hash` digests.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionSpec {
    pub id: ClientId,
    pub mode: ExecutionMode,
    pub venue: Venue,
    pub product: Product,
    pub account_binding: AccountBinding,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub environment: Option<ExecutionEnvironment>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential_ref: Option<SecretRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oms_mode: Option<ExecutionOmsMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub margin_mode: Option<ExecutionMarginMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_leverage: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub use_ws_trading: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconciliation: Option<ReconciliationSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_stop_policy: Option<StopExecutionPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live_approval_ref: Option<ApprovalRef>,
}

impl ExecutionSpec {
    /// Constructs a local Sandbox execution specification with all venue-only fields absent.
    #[must_use]
    pub const fn sandbox(
        id: ClientId,
        venue: Venue,
        product: Product,
        account_binding: AccountBinding,
    ) -> Self {
        Self {
            id,
            mode: ExecutionMode::Sandbox,
            venue,
            product,
            account_binding,
            environment: None,
            credential_ref: None,
            oms_mode: None,
            margin_mode: None,
            default_leverage: None,
            use_ws_trading: None,
            reconciliation: None,
            on_stop_policy: None,
            live_approval_ref: None,
        }
    }

    /// Returns whether any venue-only configuration option is populated.
    #[must_use]
    pub const fn has_venue_only_fields(&self) -> bool {
        self.environment.is_some()
            || self.credential_ref.is_some()
            || self.oms_mode.is_some()
            || self.margin_mode.is_some()
            || self.default_leverage.is_some()
            || self.use_ws_trading.is_some()
            || self.reconciliation.is_some()
            || self.on_stop_policy.is_some()
            || self.live_approval_ref.is_some()
    }

    /// Returns the effective `use_ws_trading` setting for Binance USD-M venue execution.
    ///
    /// Upstream `nautilus-binance` falls back to the Testnet WS API URL when `Demo` runs with
    /// `use_ws_trading = true`, so `Demo` defaults to `false` (signed REST + Demo user stream WS)
    /// unless explicitly overridden.
    #[must_use]
    pub const fn effective_use_ws_trading(&self) -> bool {
        match self.use_ws_trading {
            Some(explicit) => explicit,
            None => !matches!(self.environment, Some(ExecutionEnvironment::Demo)),
        }
    }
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
    use super::{
        BarInterval, DataSubscription, SpecHash, is_canonical_binance_usdm_instrument,
        is_canonical_polymarket_instrument,
    };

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
            DataSubscription::parse_wire_label("book_deltas"),
            Some(DataSubscription::BookDeltas)
        );
        assert_eq!(DataSubscription::BookDeltas.to_wire_label(), "book_deltas");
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

    #[test]
    fn polymarket_instrument_validation_enforces_condition_and_uint256_token_syntax() {
        let valid = "0x7ad403c3508f8e3912940fd1a913f227591145ca0614074208e0b962d5fcc422-16040015440196279900485035793550429453516625694844857319147506590755961451627.POLYMARKET";
        assert!(is_canonical_polymarket_instrument(valid));
        // Exact U256::MAX passes; U256::MAX + 1 fails.
        let cond = "0x0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        assert!(is_canonical_polymarket_instrument(&format!(
            "{cond}-115792089237316195423570985008687907853269984665640564039457584007913129639935.POLYMARKET"
        )));
        assert!(!is_canonical_polymarket_instrument(&format!(
            "{cond}-115792089237316195423570985008687907853269984665640564039457584007913129639936.POLYMARKET"
        )));
        assert!(!is_canonical_polymarket_instrument("BTCUSDT-PERP.BINANCE"));
        assert!(!is_canonical_polymarket_instrument(&format!(
            "{cond}-abc.POLYMARKET"
        )));
        assert!(!is_canonical_polymarket_instrument("0x1234-999.POLYMARKET"));
        assert!(!is_canonical_polymarket_instrument(&format!(
            "{cond}-12345.BINANCE"
        )));
    }
}
