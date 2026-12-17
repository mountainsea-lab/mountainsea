use std::collections::HashSet;

use serde::Deserialize;
use serde_json::Value;

use crate::{
    AccountBinding, ClientId, DataClientSpec, DataEnvironment, DataSubscription, ExecutionMode,
    ExecutionSpec, InstrumentId, MarketDataProfile, Product, RiskLimitsSpec, RunId, RunKind,
    RunSpec, SecretRef, StrategyRef, TradingProfile, Venue, empty_strategy_parameters,
};

use super::migration::canonical_spec_hash;

/// Errors from parsing and pure static validation. This layer performs no secret lookup or I/O.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    #[error("unsupported input schema version: {0}")]
    UnsupportedSchemaVersion(u32),
    #[error("duplicate client ID: {0}")]
    DuplicateClientId(String),
    #[error("unsupported profile combination at {path}: {reason}")]
    UnsupportedProfileCombination { path: String, reason: String },
    #[error("unsupported value at {path}: {value}")]
    InvalidValue { path: String, value: String },
    #[error("invalid configuration: {0}")]
    Toml(String),
}

/// Strict local-operator TOML schema. Keep this separate from API and worker wire contracts.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocalRunFileV1 {
    pub schema_version: u32,
    pub run_id: String,
    pub trading_profile: String,
    pub strategy: StrategyFileV1,
    pub clients: ClientsFileV1,
    pub risk: RiskFileV1,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrategyFileV1 {
    pub key: String,
    pub version: String,
    #[serde(default = "empty_strategy_parameters")]
    pub parameters: Value,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClientsFileV1 {
    pub data: Vec<DataClientFileV1>,
    pub execution: ExecutionClientFileV1,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DataClientFileV1 {
    pub id: String,
    pub venue: String,
    pub product: String,
    pub environment: String,
    #[serde(default = "default_public_stream")]
    pub market_data_profile: String,
    pub instruments: Vec<String>,
    pub subscriptions: Vec<String>,
    pub credential_ref: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionClientFileV1 {
    pub id: String,
    pub mode: String,
    pub venue: String,
    pub product: String,
    pub account_binding: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RiskFileV1 {
    pub profile: String,
    #[serde(default)]
    pub limits: Option<RiskLimitsSpec>,
}

fn default_public_stream() -> String {
    "public_stream".to_owned()
}

pub fn parse_local_run_file(text: &str) -> Result<RunSpec, ConfigError> {
    let input = parse_local_run_file_input(text)?;
    if input.schema_version != 1 {
        return Err(ConfigError::UnsupportedSchemaVersion(input.schema_version));
    }
    // Dispatch the input version before mapping; domain schema versions evolve independently.
    map_v1_to_runspec(input)
}

/// Parses the strict local schema while discarding parser messages that can quote input values.
pub fn parse_local_run_file_safe(text: &str) -> Result<RunSpec, ConfigError> {
    let input = parse_local_run_file_input(text)?;
    if input.schema_version != 1 {
        return Err(ConfigError::UnsupportedSchemaVersion(input.schema_version));
    }
    map_v1_to_runspec(input)
}

fn parse_local_run_file_input(text: &str) -> Result<LocalRunFileV1, ConfigError> {
    toml::from_str(text).map_err(|_| ConfigError::Toml(String::new()))
}

fn map_v1_to_runspec(input: LocalRunFileV1) -> Result<RunSpec, ConfigError> {
    let profile = match input.trading_profile.as_str() {
        "paper" => TradingProfile::Paper,
        "live" => TradingProfile::Live,
        "backtest" => TradingProfile::Backtest,
        value => return Err(invalid("trading_profile", value)),
    };
    let data_clients = input
        .clients
        .data
        .into_iter()
        .enumerate()
        .map(|(index, item)| map_data_client(item, index))
        .collect::<Result<Vec<_>, _>>()?;
    let execution = map_execution(input.clients.execution)?;
    // V1's local file only describes trading runs. Backtest and Live remain representable in
    // the domain model but are rejected by validation until their runtime paths are implemented.
    let spec = RunSpec {
        schema_version: 1,
        run_id: RunId(input.run_id),
        kind: RunKind::Trading,
        trading_profile: profile,
        strategy: StrategyRef {
            key: input.strategy.key,
            version: input.strategy.version,
        },
        strategy_parameters: input.strategy.parameters,
        data_clients,
        execution,
        risk_profile: input.risk.profile,
        risk_limits: input.risk.limits.filter(|limits| !limits.is_empty()),
    };
    validate_static(&spec)?;
    Ok(spec)
}

fn map_data_client(item: DataClientFileV1, index: usize) -> Result<DataClientSpec, ConfigError> {
    let path = format!("clients.data[{index}]");
    let venue = parse_venue(&item.venue, &format!("{path}.venue"))?;
    let product = parse_product(&item.product, &format!("{path}.product"))?;
    let environment = match item.environment.as_str() {
        "live" => DataEnvironment::Live,
        value => return Err(invalid(&format!("{path}.environment"), value)),
    };
    let market_data_profile = match item.market_data_profile.as_str() {
        "public_stream" => MarketDataProfile::PublicStream,
        "authenticated_stream" => MarketDataProfile::AuthenticatedStream,
        value => return Err(invalid(&format!("{path}.market_data_profile"), value)),
    };
    let instruments = item.instruments.into_iter().map(InstrumentId).collect();
    let subscriptions = item
        .subscriptions
        .into_iter()
        .map(|value| {
            DataSubscription::parse_wire_label(&value)
                .ok_or_else(|| invalid(&format!("{path}.subscriptions"), &value))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(DataClientSpec {
        id: ClientId(item.id),
        venue,
        product,
        environment,
        market_data_profile,
        instruments,
        subscriptions,
        credential_ref: item.credential_ref.map(SecretRef),
    })
}

fn map_execution(item: ExecutionClientFileV1) -> Result<ExecutionSpec, ConfigError> {
    let mode = match item.mode.as_str() {
        "sandbox" => ExecutionMode::Sandbox,
        value => return Err(invalid("clients.execution.mode", value)),
    };
    Ok(ExecutionSpec {
        id: ClientId(item.id),
        mode,
        venue: parse_venue(&item.venue, "clients.execution.venue")?,
        product: parse_product(&item.product, "clients.execution.product")?,
        account_binding: AccountBinding(item.account_binding),
    })
}

fn parse_venue(value: &str, path: &str) -> Result<Venue, ConfigError> {
    match value {
        "binance" => Ok(Venue::Binance),
        _ => Err(invalid(path, value)),
    }
}

fn parse_product(value: &str, path: &str) -> Result<Product, ConfigError> {
    match value {
        "usd_m" => Ok(Product::UsdM),
        "spot" => Ok(Product::Spot),
        _ => Err(invalid(path, value)),
    }
}

fn invalid(path: &str, value: &str) -> ConfigError {
    ConfigError::InvalidValue {
        path: path.to_owned(),
        value: value.to_owned(),
    }
}

pub fn validate_static(spec: &RunSpec) -> Result<(), ConfigError> {
    if spec.kind != RunKind::Trading || spec.trading_profile != TradingProfile::Paper {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: "trading_profile".to_owned(),
            reason: "V1 currently accepts Paper only".to_owned(),
        });
    }
    if spec.execution.mode != ExecutionMode::Sandbox {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: "clients.execution.mode".to_owned(),
            reason: "Paper requires Sandbox execution".to_owned(),
        });
    }
    if !spec.strategy_parameters.is_object() {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: "strategy.parameters".to_owned(),
            reason: "strategy parameters must be a JSON/TOML object".to_owned(),
        });
    }
    if spec.data_clients.is_empty() {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: "clients.data".to_owned(),
            reason: "at least one data client is required".to_owned(),
        });
    }
    // Client IDs share one registration namespace, including the execution client.
    let mut ids = HashSet::new();
    for id in spec
        .data_clients
        .iter()
        .map(|client| &client.id)
        .chain(std::iter::once(&spec.execution.id))
    {
        if !ids.insert(id.0.as_str()) {
            return Err(ConfigError::DuplicateClientId(id.0.clone()));
        }
    }
    if spec.data_clients.len() != 1 {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: "clients.data".to_owned(),
            reason: "V1 supports exactly one data client".to_owned(),
        });
    }
    // V1 intentionally narrows the currently implemented vertical slice to one Binance USD-M
    // data route paired with Sandbox execution. These checks do not resolve credentials.
    for data in &spec.data_clients {
        if data.product != Product::UsdM || spec.execution.product != Product::UsdM {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "clients".to_owned(),
                reason: "V1 supports Binance USD-M only".to_owned(),
            });
        }
        if data.instruments.is_empty() || data.subscriptions.is_empty() {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "clients.data".to_owned(),
                reason: "instruments and subscriptions must be non-empty".to_owned(),
            });
        }
        if (data.market_data_profile == MarketDataProfile::PublicStream
            && data.credential_ref.is_some())
            || (data.market_data_profile == MarketDataProfile::AuthenticatedStream
                && data.credential_ref.is_none())
        {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "clients.data.credential_ref".to_owned(),
                reason: "credential reference does not match market_data_profile".to_owned(),
            });
        }
        if data.venue != spec.execution.venue || data.product != spec.execution.product {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "clients.execution".to_owned(),
                reason: "data and execution must use the same venue and product".to_owned(),
            });
        }
    }
    if let Some(ref limits) = spec.risk_limits {
        validate_risk_limits(limits, "risk.limits")?;
    }
    // Hash computation is deterministic over sorted sets and stable client ordering.
    let _ = canonical_spec_hash(spec);
    Ok(())
}

pub(crate) fn validate_risk_limits(
    limits: &RiskLimitsSpec,
    prefix: &str,
) -> Result<(), ConfigError> {
    if let Some(ref raw) = limits.max_order_notional_usdt {
        validate_strictly_positive_decimal(raw, &format!("{prefix}.max_order_notional_usdt"))?;
    }
    if let Some(ref raw) = limits.max_position_notional_usdt {
        validate_strictly_positive_decimal(raw, &format!("{prefix}.max_position_notional_usdt"))?;
    }
    if let Some(ref raw) = limits.max_daily_loss_usdt {
        validate_strictly_positive_decimal(raw, &format!("{prefix}.max_daily_loss_usdt"))?;
    }
    if matches!(limits.max_orders_per_minute, Some(0)) {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: format!("{prefix}.max_orders_per_minute"),
            reason: "max_orders_per_minute must be >= 1".to_owned(),
        });
    }
    Ok(())
}

fn validate_strictly_positive_decimal(raw: &str, path: &str) -> Result<(), ConfigError> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.bytes().any(|b| !matches!(b, b'0'..=b'9' | b'.'))
        || trimmed.matches('.').count() > 1
    {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: path.to_owned(),
            reason: "must be a plain positive decimal string".to_owned(),
        });
    }
    let parsed: f64 = trimmed
        .parse()
        .map_err(|_| ConfigError::UnsupportedProfileCombination {
            path: path.to_owned(),
            reason: "is not a valid decimal number".to_owned(),
        })?;
    if !parsed.is_finite() || parsed <= 0.0 {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: path.to_owned(),
            reason: "must be strictly greater than zero".to_owned(),
        });
    }
    Ok(())
}
