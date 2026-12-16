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
