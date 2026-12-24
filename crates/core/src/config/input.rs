use std::collections::HashSet;

use serde::Deserialize;
use serde_json::Value;

use crate::{
    AccountBinding, ApprovalRef, ClientId, DataClientSpec, DataEnvironment, DataSubscription,
    ExecutionEnvironment, ExecutionMarginMode, ExecutionMode, ExecutionOmsMode, ExecutionSpec,
    InstrumentId, MarketDataProfile, PolymarketDiscoverySpec, Product, ReconciliationSpec,
    RiskLimitsSpec, RunId, RunKind, RunSpec, SecretRef, StopExecutionPolicy, StrategyRef,
    TradingProfile, Venue, empty_strategy_parameters, is_canonical_polymarket_instrument,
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
    #[serde(default)]
    pub instruments: Vec<String>,
    pub subscriptions: Vec<String>,
    pub credential_ref: Option<String>,
    #[serde(default)]
    pub polymarket_discovery: Option<PolymarketDiscoverySpec>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionClientFileV1 {
    pub id: String,
    pub mode: String,
    pub venue: String,
    pub product: String,
    pub account_binding: String,
    #[serde(default)]
    pub environment: Option<String>,
    #[serde(default)]
    pub credential_ref: Option<String>,
    #[serde(default)]
    pub oms_mode: Option<String>,
    #[serde(default)]
    pub margin_mode: Option<String>,
    #[serde(default)]
    pub default_leverage: Option<u32>,
    #[serde(default)]
    pub use_ws_trading: Option<bool>,
    #[serde(default)]
    pub reconciliation: Option<ReconciliationSpec>,
    #[serde(default)]
    pub on_stop_policy: Option<String>,
    #[serde(default)]
    pub live_approval_ref: Option<String>,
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
    let environment = DataEnvironment::parse_label(item.environment.as_str())
        .ok_or_else(|| invalid(&format!("{path}.environment"), &item.environment))?;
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
        polymarket_discovery: item
            .polymarket_discovery
            .filter(|discovery| !discovery.is_empty()),
    })
}

fn map_execution(item: ExecutionClientFileV1) -> Result<ExecutionSpec, ConfigError> {
    let mode = ExecutionMode::parse_label(item.mode.as_str())
        .ok_or_else(|| invalid("clients.execution.mode", &item.mode))?;
    let environment = item
        .environment
        .map(|value| {
            ExecutionEnvironment::parse_label(value.as_str())
                .ok_or_else(|| invalid("clients.execution.environment", &value))
        })
        .transpose()?;
    let oms_mode = item
        .oms_mode
        .map(|value| {
            ExecutionOmsMode::parse_label(value.as_str())
                .ok_or_else(|| invalid("clients.execution.oms_mode", &value))
        })
        .transpose()?;
    let margin_mode = item
        .margin_mode
        .map(|value| {
            ExecutionMarginMode::parse_label(value.as_str())
                .ok_or_else(|| invalid("clients.execution.margin_mode", &value))
        })
        .transpose()?;
    let on_stop_policy = item
        .on_stop_policy
        .map(|value| {
            StopExecutionPolicy::parse_label(value.as_str())
                .ok_or_else(|| invalid("clients.execution.on_stop_policy", &value))
        })
        .transpose()?;
    Ok(ExecutionSpec {
        id: ClientId(item.id),
        mode,
        venue: parse_venue(&item.venue, "clients.execution.venue")?,
        product: parse_product(&item.product, "clients.execution.product")?,
        account_binding: AccountBinding(item.account_binding),
        environment,
        credential_ref: item.credential_ref.map(SecretRef),
        oms_mode,
        margin_mode,
        default_leverage: item.default_leverage,
        use_ws_trading: item.use_ws_trading,
        reconciliation: item.reconciliation,
        on_stop_policy,
        live_approval_ref: item.live_approval_ref.map(ApprovalRef),
    })
}

fn parse_venue(value: &str, path: &str) -> Result<Venue, ConfigError> {
    match value {
        "binance" => Ok(Venue::Binance),
        "polymarket" => Ok(Venue::Polymarket),
        _ => Err(invalid(path, value)),
    }
}

fn parse_product(value: &str, path: &str) -> Result<Product, ConfigError> {
    match value {
        "usd_m" => Ok(Product::UsdM),
        "spot" => Ok(Product::Spot),
        "prediction" => Ok(Product::Prediction),
        _ => Err(invalid(path, value)),
    }
}

fn is_supported_trading_route(venue: Venue, product: Product) -> bool {
    matches!(
        (venue, product),
        (Venue::Binance, Product::UsdM) | (Venue::Polymarket, Product::Prediction)
    )
}

fn invalid(path: &str, value: &str) -> ConfigError {
    ConfigError::InvalidValue {
        path: path.to_owned(),
        value: value.to_owned(),
    }
}

pub fn validate_static(spec: &RunSpec) -> Result<(), ConfigError> {
    if spec.kind != RunKind::Trading {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: "kind".to_owned(),
            reason: "RunSpec validation accepts Trading runs only".to_owned(),
        });
    }
    if spec.run_id.0.trim().is_empty() || spec.run_id.0.chars().any(char::is_control) {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: "run_id".to_owned(),
            reason: "run_id must be non-empty and free of control characters".to_owned(),
        });
    }
    if spec.execution.account_binding.0.trim().is_empty()
        || spec
            .execution
            .account_binding
            .0
            .chars()
            .any(char::is_control)
    {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: "clients.execution.account_binding".to_owned(),
            reason: "account_binding must be non-empty and free of control characters".to_owned(),
        });
    }

    let expected_data_env = match (spec.trading_profile, spec.execution.mode) {
        (TradingProfile::Paper, ExecutionMode::Sandbox) => {
            if spec.execution.has_venue_only_fields() {
                return Err(ConfigError::UnsupportedProfileCombination {
                    path: "clients.execution".to_owned(),
                    reason: "Sandbox execution does not accept venue-only fields (environment, credential_ref, oms_mode, margin_mode, default_leverage, use_ws_trading, reconciliation, on_stop_policy, or live_approval_ref)".to_owned(),
                });
            }
            DataEnvironment::Live
        }
        (TradingProfile::Paper, ExecutionMode::Venue) => {
            if spec.execution.venue == Venue::Polymarket {
                return Err(ConfigError::UnsupportedProfileCombination {
                    path: "clients.execution.mode".to_owned(),
                    reason: "Polymarket has no Testnet or Demo venue; use mode = sandbox for Paper or trading_profile = live for Mainnet".to_owned(),
                });
            }
            let env = spec.execution.environment.ok_or_else(|| {
                ConfigError::UnsupportedProfileCombination {
                    path: "clients.execution.environment".to_owned(),
                    reason: "Paper venue execution requires environment = testnet or demo"
                        .to_owned(),
                }
            })?;
            if !env.is_simulated_venue() {
                return Err(ConfigError::UnsupportedProfileCombination {
                    path: "clients.execution.environment".to_owned(),
                    reason: "Paper venue execution must target testnet or demo, never live"
                        .to_owned(),
                });
            }
            validate_opaque_ref_field(
                spec.execution.credential_ref.as_ref().map(|r| r.0.as_str()),
                "clients.execution.credential_ref",
                "venue execution requires a non-empty opaque credential_ref",
            )?;
            if spec.execution.live_approval_ref.is_some() {
                return Err(ConfigError::UnsupportedProfileCombination {
                    path: "clients.execution.live_approval_ref".to_owned(),
                    reason: "Paper venue execution must not specify live_approval_ref".to_owned(),
                });
            }
            validate_venue_execution_options(&spec.execution)?;
            env.expected_data_environment()
        }
        (TradingProfile::Live, ExecutionMode::Venue) => {
            let env = spec.execution.environment.ok_or_else(|| {
                ConfigError::UnsupportedProfileCombination {
                    path: "clients.execution.environment".to_owned(),
                    reason: "Live execution requires environment = live".to_owned(),
                }
            })?;
            if !env.is_live() {
                return Err(ConfigError::UnsupportedProfileCombination {
                    path: "clients.execution.environment".to_owned(),
                    reason: "Live profile requires clients.execution.environment = live".to_owned(),
                });
            }
            validate_opaque_ref_field(
                spec.execution.credential_ref.as_ref().map(|r| r.0.as_str()),
                "clients.execution.credential_ref",
                "Live execution requires a non-empty opaque credential_ref",
            )?;
            validate_opaque_ref_field(
                spec.execution
                    .live_approval_ref
                    .as_ref()
                    .map(|r| r.0.as_str()),
                "clients.execution.live_approval_ref",
                "Live execution requires a non-empty live_approval_ref",
            )?;
            validate_venue_execution_options(&spec.execution)?;
            validate_mandatory_live_risk_limits(spec.risk_limits.as_ref())?;
            DataEnvironment::Live
        }
        (TradingProfile::Live, ExecutionMode::Sandbox) => {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "clients.execution.mode".to_owned(),
                reason: "Live trading profile requires Venue execution, not Sandbox".to_owned(),
            });
        }
        (TradingProfile::Backtest, _) => {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "trading_profile".to_owned(),
                reason: "Backtest runs must use BacktestRunSpec, not Trading RunSpec".to_owned(),
            });
        }
    };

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
    // V1 narrows data/execution pairing to one supported venue/product route with strictly
    // aligned venue, product, and environment. These checks never resolve credentials.
    for data in &spec.data_clients {
        if !is_supported_trading_route(data.venue, data.product)
            || !is_supported_trading_route(spec.execution.venue, spec.execution.product)
        {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "clients".to_owned(),
                reason: "supported trading routes are Binance USD-M and Polymarket Prediction"
                    .to_owned(),
            });
        }
        if data.venue != spec.execution.venue || data.product != spec.execution.product {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "clients.execution".to_owned(),
                reason: "data and execution must use the same venue and product".to_owned(),
            });
        }
        if data.environment != expected_data_env {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "clients.data.environment".to_owned(),
                reason: format!(
                    "data client environment must be `{}` to match execution profile",
                    expected_data_env.as_str()
                ),
            });
        }
        if data.venue == Venue::Polymarket && data.environment != DataEnvironment::Live {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "clients.data.environment".to_owned(),
                reason: "Polymarket only supports environment = live".to_owned(),
            });
        }
        if data.subscriptions.is_empty() {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "clients.data".to_owned(),
                reason: "instruments and subscriptions must be non-empty".to_owned(),
            });
        }
        match data.venue {
            Venue::Binance => {
                if data.instruments.is_empty() {
                    return Err(ConfigError::UnsupportedProfileCombination {
                        path: "clients.data".to_owned(),
                        reason: "instruments and subscriptions must be non-empty".to_owned(),
                    });
                }
                if data.polymarket_discovery.is_some() {
                    return Err(ConfigError::UnsupportedProfileCombination {
                        path: "clients.data.polymarket_discovery".to_owned(),
                        reason: "polymarket_discovery is only supported for venue = polymarket"
                            .to_owned(),
                    });
                }
            }
            Venue::Polymarket => {
                if data
                    .subscriptions
                    .iter()
                    .any(|sub| matches!(sub, DataSubscription::Bars(_)))
                {
                    return Err(ConfigError::UnsupportedProfileCombination {
                        path: "clients.data.subscriptions".to_owned(),
                        reason: "Polymarket does not support native bar/kline subscriptions; use quotes, trades, or book_deltas".to_owned(),
                    });
                }
                for instrument in &data.instruments {
                    if !is_canonical_polymarket_instrument(&instrument.0) {
                        return Err(ConfigError::UnsupportedProfileCombination {
                            path: "clients.data.instruments".to_owned(),
                            reason: "Polymarket instruments must use canonical <0x64-hex-condition_id>-<decimal-token_id>.POLYMARKET syntax".to_owned(),
                        });
                    }
                }
                let has_discovery = data
                    .polymarket_discovery
                    .as_ref()
                    .is_some_and(|discovery| !discovery.is_empty());
                if data.instruments.is_empty() && !has_discovery {
                    return Err(ConfigError::UnsupportedProfileCombination {
                        path: "clients.data".to_owned(),
                        reason:
                            "Polymarket data client requires non-empty instruments or polymarket_discovery"
                                .to_owned(),
                    });
                }
                if let Some(ref discovery) = data.polymarket_discovery {
                    validate_polymarket_discovery(discovery, "clients.data.polymarket_discovery")?;
                }
            }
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
    }
    if let Some(ref limits) = spec.risk_limits {
        validate_risk_limits(limits, "risk.limits")?;
    }
    // Hash computation is deterministic over sorted sets and stable client ordering.
    let _ = canonical_spec_hash(spec);
    Ok(())
}

fn validate_opaque_ref_field(
    value: Option<&str>,
    path: &str,
    reason: &str,
) -> Result<(), ConfigError> {
    let Some(raw) = value else {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: path.to_owned(),
            reason: reason.to_owned(),
        });
    };
    if raw.trim().is_empty() || raw.chars().any(char::is_control) {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: path.to_owned(),
            reason: reason.to_owned(),
        });
    }
    Ok(())
}

fn validate_venue_execution_options(execution: &ExecutionSpec) -> Result<(), ConfigError> {
    if execution.venue == Venue::Polymarket {
        if execution.default_leverage.is_some() {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "clients.execution.default_leverage".to_owned(),
                reason: "Polymarket Cash accounts do not support default_leverage".to_owned(),
            });
        }
        if execution.margin_mode.is_some() {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "clients.execution.margin_mode".to_owned(),
                reason: "Polymarket Cash accounts do not support margin_mode".to_owned(),
            });
        }
        if execution.oms_mode == Some(ExecutionOmsMode::Hedging) {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "clients.execution.oms_mode".to_owned(),
                reason: "Polymarket only supports oms_mode = netting".to_owned(),
            });
        }
        if execution.use_ws_trading.is_some() {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "clients.execution.use_ws_trading".to_owned(),
                reason: "Polymarket does not support Binance use_ws_trading".to_owned(),
            });
        }
    }
    if let Some(leverage) = execution.default_leverage
        && !(1..=125).contains(&leverage)
    {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: "clients.execution.default_leverage".to_owned(),
            reason: "default_leverage must be between 1 and 125".to_owned(),
        });
    }
    if let Some(ref rec) = execution.reconciliation {
        if !rec.enabled {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "clients.execution.reconciliation.enabled".to_owned(),
                reason: "startup reconciliation cannot be disabled for venue execution".to_owned(),
            });
        }
        if matches!(rec.lookback_mins, Some(0)) {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "clients.execution.reconciliation.lookback_mins".to_owned(),
                reason: "lookback_mins must be >= 1".to_owned(),
            });
        }
        if matches!(rec.open_check_interval_secs, Some(0)) {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "clients.execution.reconciliation.open_check_interval_secs".to_owned(),
                reason: "open_check_interval_secs must be >= 1".to_owned(),
            });
        }
        if matches!(rec.position_check_interval_secs, Some(0)) {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "clients.execution.reconciliation.position_check_interval_secs".to_owned(),
                reason: "position_check_interval_secs must be >= 1".to_owned(),
            });
        }
    }
    Ok(())
}

fn validate_mandatory_live_risk_limits(limits: Option<&RiskLimitsSpec>) -> Result<(), ConfigError> {
    let Some(limits) = limits else {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: "risk.limits".to_owned(),
            reason: "Live execution requires explicit hard risk.limits (max_order_notional_usdt, max_position_notional_usdt, max_daily_loss_usdt, max_orders_per_minute)".to_owned(),
        });
    };
    if limits.max_order_notional_usdt.is_none()
        || limits.max_position_notional_usdt.is_none()
        || limits.max_daily_loss_usdt.is_none()
        || limits.max_orders_per_minute.is_none()
    {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: "risk.limits".to_owned(),
            reason: "Live execution requires max_order_notional_usdt, max_position_notional_usdt, max_daily_loss_usdt, and max_orders_per_minute".to_owned(),
        });
    }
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

fn validate_polymarket_discovery(
    discovery: &PolymarketDiscoverySpec,
    prefix: &str,
) -> Result<(), ConfigError> {
    validate_unique_slugs(&discovery.event_slugs, &format!("{prefix}.event_slugs"))?;
    validate_unique_slugs(&discovery.market_slugs, &format!("{prefix}.market_slugs"))?;

    let mut seen_series = HashSet::with_capacity(discovery.series_ids.len());
    for &series_id in &discovery.series_ids {
        if !seen_series.insert(series_id) {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: format!("{prefix}.series_ids"),
                reason: "duplicate series_ids are not allowed".to_owned(),
            });
        }
    }

    if let Some(ref updown) = discovery.updown {
        if updown.interval_mins == 0 || updown.interval_mins > u64::MAX / 60 {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: format!("{prefix}.updown.interval_mins"),
                reason: "interval_mins must be positive and fit in seconds".to_owned(),
            });
        }
        if updown.periods == 0 {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: format!("{prefix}.updown.periods"),
                reason: "periods must be positive".to_owned(),
            });
        }
        if updown.assets.is_empty() {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: format!("{prefix}.updown.assets"),
                reason: "updown.assets must be non-empty".to_owned(),
            });
        }
        let mut seen_assets = HashSet::with_capacity(updown.assets.len());
        for raw_asset in &updown.assets {
            let trimmed = raw_asset.trim();
            if trimmed.is_empty()
                || trimmed.len() != raw_asset.len()
                || !trimmed
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
            {
                return Err(ConfigError::UnsupportedProfileCombination {
                    path: format!("{prefix}.updown.assets"),
                    reason: "updown assets must be non-empty ASCII alphanumeric, '-' or '_'"
                        .to_owned(),
                });
            }
            if !seen_assets.insert(trimmed.to_ascii_lowercase()) {
                return Err(ConfigError::UnsupportedProfileCombination {
                    path: format!("{prefix}.updown.assets"),
                    reason: "duplicate updown assets are not allowed".to_owned(),
                });
            }
        }
    }
    Ok(())
}

fn validate_unique_slugs(slugs: &[String], path: &str) -> Result<(), ConfigError> {
    let mut seen = HashSet::with_capacity(slugs.len());
    for slug in slugs {
        let trimmed = slug.trim();
        if trimmed.is_empty()
            || trimmed.len() != slug.len()
            || trimmed
                .chars()
                .any(|ch| ch.is_control() || ch.is_whitespace())
        {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: path.to_owned(),
                reason: "slugs must be non-empty and free of whitespace or control characters"
                    .to_owned(),
            });
        }
        if !seen.insert(trimmed) {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: path.to_owned(),
                reason: "duplicate slugs are not allowed".to_owned(),
            });
        }
    }
    Ok(())
}
