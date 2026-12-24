//! Four-layer fail-fast safety gates for Mainnet Live execution (Binance USD-M and Polymarket).
//!
//! All four layers execute BEFORE `LiveNode::build()` or any venue network connection:
//! 1. Compile-time feature gate (`binance-usdm-live-exec` or `polymarket-live-exec`)
//! 2. Control-plane approval gate (exact `(run_id, generation, spec_hash, approval_ref)` + TTL)
//! 3. Deployment arming & allowlist gate (`MOUNTAINSEA_LIVE_EXECUTION_ARMED=true` + account & instrument allowlists)
//! 4. Hard risk ceiling gate (all 4 limits explicitly configured and within deployment ceilings)

use std::{collections::BTreeSet, fs, io::Read as _, path::Path, str::FromStr};

use mountainsea_core::{
    AccountBinding, ApprovalRef, DataEnvironment, ExecutionEnvironment, ExecutionMode,
    InstrumentId, MarketDataProfile, Product, RunId, RunKind, RunSpec, SpecHash, TradingProfile,
    Venue,
    config::{canonical_spec_hash, validate_static},
};
use mountainsea_strategy::static_strategy;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

pub const LIVE_POLICY_SCHEMA_VERSION_V1: u32 = 1;
const MAX_POLICY_FILE_BYTES: u64 = 256 * 1024;

/// Deployment-level hard ceilings for Live trading risk parameters.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LiveRiskHardCeiling {
    pub max_order_notional_usdt: Decimal,
    pub max_position_notional_usdt: Decimal,
    pub max_daily_loss_usdt: Decimal,
    pub max_orders_per_minute: u32,
}

impl LiveRiskHardCeiling {
    pub fn validate(&self) -> Result<(), LiveGateError> {
        if self.max_order_notional_usdt <= Decimal::ZERO {
            return Err(LiveGateError::InvalidDeploymentPolicy {
                field: "hard_ceiling.max_order_notional_usdt",
            });
        }
        if self.max_position_notional_usdt <= Decimal::ZERO
            || self.max_position_notional_usdt < self.max_order_notional_usdt
        {
            return Err(LiveGateError::InvalidDeploymentPolicy {
                field: "hard_ceiling.max_position_notional_usdt",
            });
        }
        if self.max_daily_loss_usdt <= Decimal::ZERO {
            return Err(LiveGateError::InvalidDeploymentPolicy {
                field: "hard_ceiling.max_daily_loss_usdt",
            });
        }
        if self.max_orders_per_minute == 0 {
            return Err(LiveGateError::InvalidDeploymentPolicy {
                field: "hard_ceiling.max_orders_per_minute",
            });
        }
        Ok(())
    }
}

/// Deployment-level read-only Live arming policy (never part of `RunSpec`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveDeploymentPolicy {
    /// Must be explicitly armed via deployment environment (`MOUNTAINSEA_LIVE_EXECUTION_ARMED=true`).
    pub armed: bool,
    pub allowed_account_bindings: BTreeSet<AccountBinding>,
    pub allowed_instruments: BTreeSet<InstrumentId>,
    pub hard_ceiling: LiveRiskHardCeiling,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawLivePolicyFileV1 {
    schema_version: u32,
    allowed_account_bindings: Vec<String>,
    allowed_instruments: Vec<String>,
    hard_ceiling: RawHardCeilingV1,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawHardCeilingV1 {
    max_order_notional_usdt: String,
    max_position_notional_usdt: String,
    max_daily_loss_usdt: String,
    max_orders_per_minute: u32,
}

impl LiveDeploymentPolicy {
    /// Parses a deployment-level read-only Live policy file (`schema_version = 1`) and combines it
    /// with the process-level `armed` flag (`MOUNTAINSEA_LIVE_EXECUTION_ARMED=true`).
    pub fn from_file(path: &Path, armed: bool) -> Result<Self, LiveGateError> {
        let metadata = fs::metadata(path).map_err(|_| LiveGateError::InvalidDeploymentPolicy {
            field: "live_policy_file",
        })?;
        if !metadata.is_file() || metadata.len() > MAX_POLICY_FILE_BYTES {
            return Err(LiveGateError::InvalidDeploymentPolicy {
                field: "live_policy_file",
            });
        }
        let mut file =
            fs::File::open(path).map_err(|_| LiveGateError::InvalidDeploymentPolicy {
                field: "live_policy_file",
            })?;
        let mut raw = String::new();
        (&mut file)
            .take(MAX_POLICY_FILE_BYTES + 1)
            .read_to_string(&mut raw)
            .map_err(|_| LiveGateError::InvalidDeploymentPolicy {
                field: "live_policy_file",
            })?;
        if raw.len() as u64 > MAX_POLICY_FILE_BYTES {
            return Err(LiveGateError::InvalidDeploymentPolicy {
                field: "live_policy_file",
            });
        }
        Self::from_json_or_toml_str(&raw, armed)
    }

    /// Parses a read-only Live deployment policy document (JSON format) without touching disk.
    pub fn from_json_or_toml_str(text: &str, armed: bool) -> Result<Self, LiveGateError> {
        let parsed: RawLivePolicyFileV1 =
            serde_json::from_str(text).map_err(|_| LiveGateError::InvalidDeploymentPolicy {
                field: "live_policy",
            })?;
        if parsed.schema_version != LIVE_POLICY_SCHEMA_VERSION_V1 {
            return Err(LiveGateError::InvalidDeploymentPolicy {
                field: "schema_version",
            });
        }
        let allowed_account_bindings = parsed
            .allowed_account_bindings
            .into_iter()
            .filter(|s| !s.trim().is_empty() && !s.chars().any(char::is_control))
            .map(AccountBinding)
            .collect::<BTreeSet<_>>();
        let allowed_instruments = parsed
            .allowed_instruments
            .into_iter()
            .filter(|s| !s.trim().is_empty() && !s.chars().any(char::is_control))
            .map(InstrumentId)
            .collect::<BTreeSet<_>>();
        if allowed_account_bindings.is_empty() {
            return Err(LiveGateError::InvalidDeploymentPolicy {
                field: "allowed_account_bindings",
            });
        }
        if allowed_instruments.is_empty() {
            return Err(LiveGateError::InvalidDeploymentPolicy {
                field: "allowed_instruments",
            });
        }
        let hard_ceiling = LiveRiskHardCeiling {
            max_order_notional_usdt: Decimal::from_str(
                &parsed.hard_ceiling.max_order_notional_usdt,
            )
            .map_err(|_| LiveGateError::InvalidDeploymentPolicy {
                field: "hard_ceiling.max_order_notional_usdt",
            })?,
            max_position_notional_usdt: Decimal::from_str(
                &parsed.hard_ceiling.max_position_notional_usdt,
            )
            .map_err(|_| LiveGateError::InvalidDeploymentPolicy {
                field: "hard_ceiling.max_position_notional_usdt",
            })?,
            max_daily_loss_usdt: Decimal::from_str(&parsed.hard_ceiling.max_daily_loss_usdt)
                .map_err(|_| LiveGateError::InvalidDeploymentPolicy {
                    field: "hard_ceiling.max_daily_loss_usdt",
                })?,
            max_orders_per_minute: parsed.hard_ceiling.max_orders_per_minute,
        };
        hard_ceiling.validate()?;
        Ok(Self {
            armed,
            allowed_account_bindings,
            allowed_instruments,
            hard_ceiling,
        })
    }
}

/// Control-plane approval metadata passed into Gate 2 without coupling `trading` to `control`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveApprovalSnapshot {
    pub approval_ref: ApprovalRef,
    pub run_id: RunId,
    pub generation: u64,
    pub spec_hash: SpecHash,
    pub approved_by: String,
    pub approved_at_unix_ms: u64,
    pub expires_at_unix_ms: u64,
    pub reason: String,
}

/// Fail-fast Live safety gate errors (intentionally never echoing secret material or raw refs).
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum LiveGateError {
    #[error(
        "Mainnet Live execution is not compiled into this binary (required feature: {required_feature})"
    )]
    FeatureUnavailable { required_feature: &'static str },
    #[error("Live execution requires TradingProfile::Live + Venue + ExecutionEnvironment::Live")]
    UnsupportedProfile,
    #[error("strategy is not statically registered or incompatible with Live profile")]
    UnsupportedStrategy,
    #[error("Live run specification failed static validation or node assembly")]
    StaticValidationFailed,
    #[error("invalid Live deployment policy at {field}")]
    InvalidDeploymentPolicy { field: &'static str },
    #[error("Live execution approval record is missing")]
    ApprovalMissing,
    #[error("Live execution approval record has expired")]
    ApprovalExpired,
    #[error("Live execution approval mismatch: {reason}")]
    ApprovalMismatch { reason: &'static str },
    #[error("Live execution is disarmed (MOUNTAINSEA_LIVE_EXECUTION_ARMED must be true)")]
    NotArmed,
    #[error("account binding is not present in deployment Live allowlist")]
    AccountNotAllowlisted,
    #[error("one or more requested instruments are not in deployment Live allowlist")]
    InstrumentNotAllowlisted,
    #[error("Live execution requires explicit risk limit: {field}")]
    MissingRiskLimit { field: &'static str },
    #[error("invalid Live risk limit value at {field}")]
    InvalidRiskLimit { field: &'static str },
    #[error("Live risk limit {field} exceeds deployment hard ceiling")]
    RiskLimitExceedsHardCeiling { field: &'static str },
}

/// Evaluates all four Mainnet Live safety gates in strict fail-fast order without touching the
/// network, secrets, or Nautilus builders.
pub fn evaluate_live_execution_gates(
    spec: &RunSpec,
    generation: u64,
    approval: Option<&LiveApprovalSnapshot>,
    now_unix_ms: u64,
    policy: &LiveDeploymentPolicy,
) -> Result<SpecHash, LiveGateError> {
    // Gate 1: Compile-time feature gate (venue-isolated: `binance-usdm-live-exec` vs
    // `polymarket-live-exec`).
    let required_feature = match (spec.execution.venue, spec.execution.product) {
        (Venue::Binance, Product::UsdM) => "binance-usdm-live-exec",
        (Venue::Polymarket, Product::Prediction) => "polymarket-live-exec",
        _ => return Err(LiveGateError::UnsupportedProfile),
    };
    if !live_execution_compiled_for(spec.execution.venue) {
        return Err(LiveGateError::FeatureUnavailable { required_feature });
    }

    // Profile, static domain validation, and strategy check.
    if spec.kind != RunKind::Trading
        || spec.trading_profile != TradingProfile::Live
        || spec.execution.mode != ExecutionMode::Venue
        || spec.execution.environment != Some(ExecutionEnvironment::Live)
    {
        return Err(LiveGateError::UnsupportedProfile);
    }
    if spec.data_clients.iter().any(|client| {
        client.venue != spec.execution.venue
            || client.product != spec.execution.product
            || client.environment != DataEnvironment::Live
            || client.market_data_profile != MarketDataProfile::PublicStream
            || client.credential_ref.is_some()
    }) {
        return Err(LiveGateError::UnsupportedProfile);
    }
    validate_static(spec).map_err(|err| match err {
        mountainsea_core::config::ConfigError::UnsupportedProfileCombination {
            ref path, ..
        } => match path.as_str() {
            "clients.execution.live_approval_ref" => LiveGateError::ApprovalMissing,
            "risk.limits" => {
                let field = match spec.risk_limits.as_ref() {
                    None => "risk.limits",
                    Some(limits) if limits.max_order_notional_usdt.is_none() => {
                        "risk.limits.max_order_notional_usdt"
                    }
                    Some(limits) if limits.max_position_notional_usdt.is_none() => {
                        "risk.limits.max_position_notional_usdt"
                    }
                    Some(limits) if limits.max_daily_loss_usdt.is_none() => {
                        "risk.limits.max_daily_loss_usdt"
                    }
                    Some(limits) if limits.max_orders_per_minute.is_none() => {
                        "risk.limits.max_orders_per_minute"
                    }
                    Some(_) => "risk.limits",
                };
                LiveGateError::MissingRiskLimit { field }
            }
            "risk.limits.max_order_notional_usdt" => LiveGateError::MissingRiskLimit {
                field: "risk.limits.max_order_notional_usdt",
            },
            "risk.limits.max_position_notional_usdt" => LiveGateError::MissingRiskLimit {
                field: "risk.limits.max_position_notional_usdt",
            },
            "risk.limits.max_daily_loss_usdt" => LiveGateError::MissingRiskLimit {
                field: "risk.limits.max_daily_loss_usdt",
            },
            "risk.limits.max_orders_per_minute" => LiveGateError::MissingRiskLimit {
                field: "risk.limits.max_orders_per_minute",
            },
            _ => LiveGateError::StaticValidationFailed,
        },
        _ => LiveGateError::StaticValidationFailed,
    })?;
    let mut strategy = static_strategy(&spec.strategy.key, &spec.strategy.version)
        .map_err(|_| LiveGateError::UnsupportedStrategy)?;
    strategy
        .configure(spec, spec.strategy_parameters.clone())
        .map_err(|_| LiveGateError::UnsupportedStrategy)?;

    let spec_hash = canonical_spec_hash(spec);

    // Gate 2: Control-plane approval gate (exact `(run_id, generation, spec_hash, approval_ref)` + TTL).
    let expected_ref = spec
        .execution
        .live_approval_ref
        .as_ref()
        .ok_or(LiveGateError::ApprovalMissing)?;
    let approval = approval.ok_or(LiveGateError::ApprovalMissing)?;
    if approval.approval_ref.0.trim().is_empty()
        || approval.approved_by.trim().is_empty()
        || approval.reason.trim().is_empty()
        || approval.approval_ref.0.chars().any(char::is_control)
        || approval.approved_by.chars().any(char::is_control)
        || approval.reason.chars().any(char::is_control)
    {
        return Err(LiveGateError::ApprovalMismatch {
            reason: "malformed approval metadata",
        });
    }
    if approval.approval_ref != *expected_ref {
        return Err(LiveGateError::ApprovalMismatch {
            reason: "approval_ref does not match run specification",
        });
    }
    if approval.run_id != spec.run_id {
        return Err(LiveGateError::ApprovalMismatch {
            reason: "run_id does not match approval record",
        });
    }
    if generation == 0 || approval.generation != generation {
        return Err(LiveGateError::ApprovalMismatch {
            reason: "generation does not match approval record",
        });
    }
    if approval.spec_hash != spec_hash {
        return Err(LiveGateError::ApprovalMismatch {
            reason: "spec_hash does not match approval record",
        });
    }
    if approval.expires_at_unix_ms <= approval.approved_at_unix_ms
        || now_unix_ms >= approval.expires_at_unix_ms
    {
        return Err(LiveGateError::ApprovalExpired);
    }

    // Gate 3: Deployment arming & allowlist gate.
    policy.hard_ceiling.validate()?;
    if !policy.armed {
        return Err(LiveGateError::NotArmed);
    }
    if !policy
        .allowed_account_bindings
        .contains(&spec.execution.account_binding)
    {
        return Err(LiveGateError::AccountNotAllowlisted);
    }
    for client in &spec.data_clients {
        if client.instruments.is_empty() {
            return Err(LiveGateError::InstrumentNotAllowlisted);
        }
        if client
            .polymarket_discovery
            .as_ref()
            .is_some_and(|discovery| !discovery.is_empty())
        {
            return Err(LiveGateError::InstrumentNotAllowlisted);
        }
        for instrument in &client.instruments {
            if !policy.allowed_instruments.contains(instrument) {
                return Err(LiveGateError::InstrumentNotAllowlisted);
            }
        }
    }

    // Gate 4: Hard risk ceiling gate (all 4 limits explicitly configured & within hard ceiling).
    let limits = spec
        .risk_limits
        .as_ref()
        .ok_or(LiveGateError::MissingRiskLimit {
            field: "risk.limits",
        })?;
    let max_order = parse_positive_limit(
        limits.max_order_notional_usdt.as_deref(),
        "risk.limits.max_order_notional_usdt",
    )?;
    if max_order > policy.hard_ceiling.max_order_notional_usdt {
        return Err(LiveGateError::RiskLimitExceedsHardCeiling {
            field: "risk.limits.max_order_notional_usdt",
        });
    }
    let max_position = parse_positive_limit(
        limits.max_position_notional_usdt.as_deref(),
        "risk.limits.max_position_notional_usdt",
    )?;
    if max_position > policy.hard_ceiling.max_position_notional_usdt {
        return Err(LiveGateError::RiskLimitExceedsHardCeiling {
            field: "risk.limits.max_position_notional_usdt",
        });
    }
    let max_daily_loss = parse_positive_limit(
        limits.max_daily_loss_usdt.as_deref(),
        "risk.limits.max_daily_loss_usdt",
    )?;
    if max_daily_loss > policy.hard_ceiling.max_daily_loss_usdt {
        return Err(LiveGateError::RiskLimitExceedsHardCeiling {
            field: "risk.limits.max_daily_loss_usdt",
        });
    }
    let max_rate = limits
        .max_orders_per_minute
        .ok_or(LiveGateError::MissingRiskLimit {
            field: "risk.limits.max_orders_per_minute",
        })?;
    if max_rate == 0 {
        return Err(LiveGateError::InvalidRiskLimit {
            field: "risk.limits.max_orders_per_minute",
        });
    }
    if max_rate > policy.hard_ceiling.max_orders_per_minute {
        return Err(LiveGateError::RiskLimitExceedsHardCeiling {
            field: "risk.limits.max_orders_per_minute",
        });
    }

    Ok(spec_hash)
}

fn parse_positive_limit(raw: Option<&str>, field: &'static str) -> Result<Decimal, LiveGateError> {
    let text = raw.ok_or(LiveGateError::MissingRiskLimit { field })?;
    let value =
        Decimal::from_str(text.trim()).map_err(|_| LiveGateError::InvalidRiskLimit { field })?;
    if value <= Decimal::ZERO {
        return Err(LiveGateError::InvalidRiskLimit { field });
    }
    Ok(value)
}

#[must_use]
pub const fn live_execution_compiled() -> bool {
    cfg!(feature = "binance-usdm-live-exec")
}

#[must_use]
pub const fn polymarket_live_execution_compiled() -> bool {
    cfg!(feature = "polymarket-live-exec")
}

#[must_use]
pub const fn any_live_execution_compiled() -> bool {
    live_execution_compiled() || polymarket_live_execution_compiled()
}

#[must_use]
pub const fn live_execution_compiled_for(venue: Venue) -> bool {
    match venue {
        Venue::Binance => live_execution_compiled(),
        Venue::Polymarket => polymarket_live_execution_compiled(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mountainsea_core::{
        ClientId, DataClientSpec, DataSubscription, ExecutionMarginMode, ExecutionOmsMode,
        ExecutionSpec, RiskLimitsSpec, SecretRef, StrategyRef,
    };

    const NOW_MS: u64 = 1_770_000_000_000;

    fn valid_live_spec() -> RunSpec {
        RunSpec {
            schema_version: 1,
            run_id: RunId("live-btc-main".into()),
            kind: RunKind::Trading,
            trading_profile: TradingProfile::Live,
            strategy: StrategyRef {
                key: "smoke.exec-tester".into(),
                version: "1.0.0".into(),
            },
            strategy_parameters: mountainsea_core::empty_strategy_parameters(),
            data_clients: vec![DataClientSpec {
                id: ClientId("binance-md".into()),
                venue: Venue::Binance,
                product: Product::UsdM,
                environment: DataEnvironment::Live,
                market_data_profile: MarketDataProfile::PublicStream,
                instruments: vec![InstrumentId("BTCUSDT-PERP.BINANCE".into())],
                subscriptions: vec![DataSubscription::Quotes, DataSubscription::Trades],
                credential_ref: None,
                polymarket_discovery: None,
            }],
            execution: ExecutionSpec {
                id: ClientId("binance-live-exec".into()),
                mode: ExecutionMode::Venue,
                venue: Venue::Binance,
                product: Product::UsdM,
                account_binding: AccountBinding("live:btc-main".into()),
                environment: Some(ExecutionEnvironment::Live),
                credential_ref: Some(SecretRef("secret:live-btc-main".into())),
                oms_mode: Some(ExecutionOmsMode::Netting),
                margin_mode: Some(ExecutionMarginMode::Isolated),
                default_leverage: Some(2),
                use_ws_trading: Some(true),
                reconciliation: None,
                on_stop_policy: None,
                live_approval_ref: Some(ApprovalRef("apr-live-001".into())),
            },
            risk_profile: "live-strict".into(),
            risk_limits: Some(RiskLimitsSpec {
                max_order_notional_usdt: Some("100.00".into()),
                max_position_notional_usdt: Some("250.00".into()),
                max_daily_loss_usdt: Some("50.00".into()),
                max_orders_per_minute: Some(6),
                allowed_sides: None,
            }),
        }
    }

    fn valid_policy(armed: bool) -> LiveDeploymentPolicy {
        LiveDeploymentPolicy::from_json_or_toml_str(
            r#"{
                "schema_version": 1,
                "allowed_account_bindings": ["live:btc-main"],
                "allowed_instruments": ["BTCUSDT-PERP.BINANCE"],
                "hard_ceiling": {
                    "max_order_notional_usdt": "200.00",
                    "max_position_notional_usdt": "500.00",
                    "max_daily_loss_usdt": "100.00",
                    "max_orders_per_minute": 10
                }
            }"#,
            armed,
        )
        .unwrap()
    }

    fn valid_approval(spec: &RunSpec, generation: u64) -> LiveApprovalSnapshot {
        LiveApprovalSnapshot {
            approval_ref: ApprovalRef("apr-live-001".into()),
            run_id: spec.run_id.clone(),
            generation,
            spec_hash: canonical_spec_hash(spec),
            approved_by: "risk-officer".into(),
            approved_at_unix_ms: NOW_MS - 1_000,
            expires_at_unix_ms: NOW_MS + 60_000,
            reason: "initial mainnet deployment".into(),
        }
    }

    #[test]
    fn deployment_policy_validates_schema_allowlists_and_hard_ceiling() {
        let policy = valid_policy(true);
        assert!(policy.armed);
        assert!(
            policy
                .allowed_account_bindings
                .contains(&AccountBinding("live:btc-main".into()))
        );
        assert!(
            policy
                .allowed_instruments
                .contains(&InstrumentId("BTCUSDT-PERP.BINANCE".into()))
        );

        assert_eq!(
            LiveDeploymentPolicy::from_json_or_toml_str(
                r#"{
                    "schema_version": 2,
                    "allowed_account_bindings": ["live:btc-main"],
                    "allowed_instruments": ["BTCUSDT-PERP.BINANCE"],
                    "hard_ceiling": {
                        "max_order_notional_usdt": "200",
                        "max_position_notional_usdt": "500",
                        "max_daily_loss_usdt": "100",
                        "max_orders_per_minute": 10
                    }
                }"#,
                true
            ),
            Err(LiveGateError::InvalidDeploymentPolicy {
                field: "schema_version"
            })
        );
        assert_eq!(
            LiveDeploymentPolicy::from_json_or_toml_str(
                r#"{
                    "schema_version": 1,
                    "allowed_account_bindings": ["live:btc-main"],
                    "allowed_instruments": ["BTCUSDT-PERP.BINANCE"],
                    "hard_ceiling": {
                        "max_order_notional_usdt": "500",
                        "max_position_notional_usdt": "200",
                        "max_daily_loss_usdt": "100",
                        "max_orders_per_minute": 10
                    }
                }"#,
                true
            ),
            Err(LiveGateError::InvalidDeploymentPolicy {
                field: "hard_ceiling.max_position_notional_usdt"
            })
        );
    }

    #[test]
    fn four_layer_live_gates_enforce_feature_approval_arming_allowlists_and_risk_ceilings() {
        let spec = valid_live_spec();
        let policy = valid_policy(true);
        let approval = valid_approval(&spec, 1);

        let result = evaluate_live_execution_gates(&spec, 1, Some(&approval), NOW_MS, &policy);

        #[cfg(not(feature = "binance-usdm-live-exec"))]
        {
            assert_eq!(
                result,
                Err(LiveGateError::FeatureUnavailable {
                    required_feature: "binance-usdm-live-exec",
                })
            );
        }

        #[cfg(feature = "binance-usdm-live-exec")]
        {
            assert_eq!(result, Ok(canonical_spec_hash(&spec)));

            // Gate 2: missing, expired, mismatched spec_hash / generation / approval_ref.
            assert_eq!(
                evaluate_live_execution_gates(&spec, 1, None, NOW_MS, &policy),
                Err(LiveGateError::ApprovalMissing)
            );
            assert_eq!(
                evaluate_live_execution_gates(
                    &spec,
                    1,
                    Some(&approval),
                    approval.expires_at_unix_ms,
                    &policy
                ),
                Err(LiveGateError::ApprovalExpired)
            );
            let mut tampered = spec.clone();
            tampered.risk_limits.as_mut().unwrap().max_orders_per_minute = Some(5);
            assert!(matches!(
                evaluate_live_execution_gates(&tampered, 1, Some(&approval), NOW_MS, &policy),
                Err(LiveGateError::ApprovalMismatch { .. })
            ));
            assert!(matches!(
                evaluate_live_execution_gates(&spec, 2, Some(&approval), NOW_MS, &policy),
                Err(LiveGateError::ApprovalMismatch { .. })
            ));

            // Gate 3: disarmed, account allowlist, instrument allowlist.
            let disarmed = valid_policy(false);
            assert_eq!(
                evaluate_live_execution_gates(&spec, 1, Some(&approval), NOW_MS, &disarmed),
                Err(LiveGateError::NotArmed)
            );
            let mut bad_account = spec.clone();
            bad_account.execution.account_binding = AccountBinding("live:rogue".into());
            let bad_account_approval = valid_approval(&bad_account, 1);
            assert_eq!(
                evaluate_live_execution_gates(
                    &bad_account,
                    1,
                    Some(&bad_account_approval),
                    NOW_MS,
                    &policy
                ),
                Err(LiveGateError::AccountNotAllowlisted)
            );
            let mut bad_inst = spec.clone();
            bad_inst.data_clients[0].instruments =
                vec![InstrumentId("ETHUSDT-PERP.BINANCE".into())];
            let bad_inst_approval = valid_approval(&bad_inst, 1);
            assert_eq!(
                evaluate_live_execution_gates(
                    &bad_inst,
                    1,
                    Some(&bad_inst_approval),
                    NOW_MS,
                    &policy
                ),
                Err(LiveGateError::InstrumentNotAllowlisted)
            );

            // Gate 4: missing risk limit & exceeding hard ceiling.
            let mut missing_limit = spec.clone();
            missing_limit
                .risk_limits
                .as_mut()
                .unwrap()
                .max_daily_loss_usdt = None;
            let missing_limit_approval = valid_approval(&missing_limit, 1);
            assert_eq!(
                evaluate_live_execution_gates(
                    &missing_limit,
                    1,
                    Some(&missing_limit_approval),
                    NOW_MS,
                    &policy
                ),
                Err(LiveGateError::MissingRiskLimit {
                    field: "risk.limits.max_daily_loss_usdt"
                })
            );
            let mut over_ceiling = spec.clone();
            over_ceiling
                .risk_limits
                .as_mut()
                .unwrap()
                .max_order_notional_usdt = Some("200.01".into());
            let over_ceiling_approval = valid_approval(&over_ceiling, 1);
            assert_eq!(
                evaluate_live_execution_gates(
                    &over_ceiling,
                    1,
                    Some(&over_ceiling_approval),
                    NOW_MS,
                    &policy
                ),
                Err(LiveGateError::RiskLimitExceedsHardCeiling {
                    field: "risk.limits.max_order_notional_usdt"
                })
            );
        }
    }

    const SAMPLE_POLYMARKET_ID: &str = "0x7ad403c3508f8e3912940fd1a913f227591145ca0614074208e0b962d5fcc422-16040015440196279900485035793550429453516625694844857319147506590755961451627.POLYMARKET";
    const ALT_POLYMARKET_ID: &str = "0x1111111111111111111111111111111111111111111111111111111111111111-123456789012345678901234567890.POLYMARKET";

    fn valid_polymarket_live_spec() -> RunSpec {
        RunSpec {
            schema_version: 1,
            run_id: RunId("live-polymarket-main".into()),
            kind: RunKind::Trading,
            trading_profile: TradingProfile::Live,
            strategy: StrategyRef {
                key: "smoke.exec-tester".into(),
                version: "1.0.0".into(),
            },
            strategy_parameters: mountainsea_core::empty_strategy_parameters(),
            data_clients: vec![DataClientSpec {
                id: ClientId("polymarket-md".into()),
                venue: Venue::Polymarket,
                product: Product::Prediction,
                environment: DataEnvironment::Live,
                market_data_profile: MarketDataProfile::PublicStream,
                instruments: vec![InstrumentId(SAMPLE_POLYMARKET_ID.into())],
                subscriptions: vec![
                    DataSubscription::Quotes,
                    DataSubscription::Trades,
                    DataSubscription::BookDeltas,
                ],
                credential_ref: None,
                polymarket_discovery: None,
            }],
            execution: ExecutionSpec {
                id: ClientId("polymarket-live-exec".into()),
                mode: ExecutionMode::Venue,
                venue: Venue::Polymarket,
                product: Product::Prediction,
                account_binding: AccountBinding("live:polymarket-main".into()),
                environment: Some(ExecutionEnvironment::Live),
                credential_ref: Some(SecretRef("secret:polymarket:live:main".into())),
                oms_mode: Some(ExecutionOmsMode::Netting),
                margin_mode: None,
                default_leverage: None,
                use_ws_trading: None,
                reconciliation: None,
                on_stop_policy: None,
                live_approval_ref: Some(ApprovalRef("apr-live-001".into())),
            },
            risk_profile: "live-strict".into(),
            risk_limits: Some(RiskLimitsSpec {
                max_order_notional_usdt: Some("50.00".into()),
                max_position_notional_usdt: Some("150.00".into()),
                max_daily_loss_usdt: Some("25.00".into()),
                max_orders_per_minute: Some(4),
                allowed_sides: None,
            }),
        }
    }

    fn valid_polymarket_policy(armed: bool) -> LiveDeploymentPolicy {
        LiveDeploymentPolicy::from_json_or_toml_str(
            &format!(
                r#"{{
                    "schema_version": 1,
                    "allowed_account_bindings": ["live:polymarket-main"],
                    "allowed_instruments": ["{SAMPLE_POLYMARKET_ID}"],
                    "hard_ceiling": {{
                        "max_order_notional_usdt": "100.00",
                        "max_position_notional_usdt": "250.00",
                        "max_daily_loss_usdt": "50.00",
                        "max_orders_per_minute": 6
                    }}
                }}"#
            ),
            armed,
        )
        .unwrap()
    }

    #[test]
    fn polymarket_four_layer_live_gates_enforce_feature_isolation_allowlists_and_ceilings() {
        let spec = valid_polymarket_live_spec();
        let policy = valid_polymarket_policy(true);
        let approval = valid_approval(&spec, 1);

        let result = evaluate_live_execution_gates(&spec, 1, Some(&approval), NOW_MS, &policy);

        #[cfg(not(feature = "polymarket-live-exec"))]
        {
            assert_eq!(
                result,
                Err(LiveGateError::FeatureUnavailable {
                    required_feature: "polymarket-live-exec",
                })
            );
        }

        #[cfg(feature = "polymarket-live-exec")]
        {
            assert_eq!(result, Ok(canonical_spec_hash(&spec)));

            // Gate 2: missing & expired approval.
            assert_eq!(
                evaluate_live_execution_gates(&spec, 1, None, NOW_MS, &policy),
                Err(LiveGateError::ApprovalMissing)
            );
            assert_eq!(
                evaluate_live_execution_gates(
                    &spec,
                    1,
                    Some(&approval),
                    approval.expires_at_unix_ms,
                    &policy
                ),
                Err(LiveGateError::ApprovalExpired)
            );

            // Gate 3: disarmed, account allowlist, instrument allowlist, and no discovery bypass.
            assert_eq!(
                evaluate_live_execution_gates(
                    &spec,
                    1,
                    Some(&approval),
                    NOW_MS,
                    &valid_polymarket_policy(false)
                ),
                Err(LiveGateError::NotArmed)
            );
            let mut bad_inst = spec.clone();
            bad_inst.data_clients[0].instruments = vec![InstrumentId(ALT_POLYMARKET_ID.into())];
            let bad_inst_approval = valid_approval(&bad_inst, 1);
            assert_eq!(
                evaluate_live_execution_gates(
                    &bad_inst,
                    1,
                    Some(&bad_inst_approval),
                    NOW_MS,
                    &policy
                ),
                Err(LiveGateError::InstrumentNotAllowlisted)
            );
            // Discovery-only Live spec (empty instruments) MUST be rejected by Gate 3.
            let mut discovery_only = spec.clone();
            discovery_only.data_clients[0].instruments.clear();
            discovery_only.data_clients[0].polymarket_discovery =
                Some(mountainsea_core::PolymarketDiscoverySpec {
                    event_slugs: vec!["presidential-election-winner-2028".into()],
                    market_slugs: vec![],
                    series_ids: vec![],
                    updown: None,
                });
            let discovery_approval = valid_approval(&discovery_only, 1);
            assert_eq!(
                evaluate_live_execution_gates(
                    &discovery_only,
                    1,
                    Some(&discovery_approval),
                    NOW_MS,
                    &policy
                ),
                Err(LiveGateError::InstrumentNotAllowlisted)
            );
            // Explicit instrument + dynamic discovery MUST also be rejected in V1 Live policy.
            let mut mixed_discovery = spec.clone();
            mixed_discovery.data_clients[0].polymarket_discovery =
                Some(mountainsea_core::PolymarketDiscoverySpec {
                    event_slugs: vec!["presidential-election-winner-2028".into()],
                    market_slugs: vec![],
                    series_ids: vec![],
                    updown: None,
                });
            let mixed_approval = valid_approval(&mixed_discovery, 1);
            assert_eq!(
                evaluate_live_execution_gates(
                    &mixed_discovery,
                    1,
                    Some(&mixed_approval),
                    NOW_MS,
                    &policy
                ),
                Err(LiveGateError::InstrumentNotAllowlisted)
            );

            // Gate 4: hard risk ceiling enforcement.
            let mut over_ceiling = spec.clone();
            over_ceiling
                .risk_limits
                .as_mut()
                .unwrap()
                .max_order_notional_usdt = Some("100.01".into());
            let over_approval = valid_approval(&over_ceiling, 1);
            assert_eq!(
                evaluate_live_execution_gates(
                    &over_ceiling,
                    1,
                    Some(&over_approval),
                    NOW_MS,
                    &policy
                ),
                Err(LiveGateError::RiskLimitExceedsHardCeiling {
                    field: "risk.limits.max_order_notional_usdt"
                })
            );
        }
    }
}
