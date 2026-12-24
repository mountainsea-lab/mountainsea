//! Versioned wire contracts. These types intentionally do not reuse local TOML DTOs.
//! Convert between these DTOs and domain `RunSpec` through explicit, validated mappings.
use mountainsea_core::{
    AccountBinding, ApprovalRef, ClientId, DataClientSpec, DataEnvironment, DataSubscription,
    ExecutionEnvironment, ExecutionMarginMode, ExecutionMode, ExecutionOmsMode, ExecutionSpec,
    InstrumentId, MarketDataProfile, PolymarketDiscoverySpec, Product, ReconciliationSpec,
    RiskLimitsSpec, RunId, RunKind, RunSpec, SecretRef, SpecHash, StopExecutionPolicy, StrategyRef,
    TradingProfile, Venue,
    config::{ConfigError, canonical_spec_hash, validate_static},
    empty_strategy_parameters,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::StartRunCommand;

pub const API_SCHEMA_VERSION_V1: u32 = 1;
pub const WORKER_PROTOCOL_VERSION_V1: u32 = 1;
pub const WORKER_SPEC_SCHEMA_VERSION_V1: u32 = 1;

/// Errors returned when validating and converting versioned wire DTOs into domain types.
/// Error strings never echo untrusted input values or secret references.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum WireMappingError {
    #[error("unsupported API schema version: {0}")]
    UnsupportedApiSchemaVersion(u32),
    #[error("unsupported worker protocol version: {0}")]
    UnsupportedProtocolVersion(u32),
    #[error("unsupported worker spec schema version: {0}")]
    UnsupportedSpecSchemaVersion(u32),
    #[error("required wire field must not be empty: {path}")]
    EmptyField { path: &'static str },
    #[error("invalid wire field value at {path}")]
    InvalidField { path: &'static str },
    #[error("worker command spec hash does not match run specification")]
    SpecHashMismatch,
    #[error("static validation failed: {0}")]
    StaticValidation(#[from] ConfigError),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
/// Public submission payload. It accepts identifiers/references only, never secret values or URLs.
pub struct ApiSubmitRunRequestV1 {
    pub api_schema_version: u32,
    pub idempotency_key: String,
    #[serde(default)]
    pub generation: u64,
    pub requested_run: ApiRunInputV1,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
/// Run fields accepted by API v1 before authorization and domain validation.
pub struct ApiRunInputV1 {
    pub run_id: String,
    pub trading_profile: TradingProfile,
    pub strategy: ApiStrategyRefV1,
    pub data_clients: Vec<ApiDataClientInputV1>,
    pub execution: ApiPaperExecutionInputV1,
    pub risk_profile: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub risk_limits: Option<RiskLimitsSpec>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiStrategyRefV1 {
    pub key: String,
    pub version: String,
    #[serde(default = "empty_strategy_parameters")]
    pub parameters: Value,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiDataClientInputV1 {
    pub client_id: String,
    pub venue: String,
    pub product: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub environment: Option<String>,
    #[serde(default)]
    pub instruments: Vec<String>,
    pub subscriptions: Vec<String>,
    pub credential_reference_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub polymarket_discovery: Option<PolymarketDiscoverySpec>,
}

/// Type alias clarifying that v1 execution wire inputs support both Sandbox and Venue modes.
pub type ApiExecutionInputV1 = ApiPaperExecutionInputV1;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiPaperExecutionInputV1 {
    pub client_id: String,
    pub mode: String,
    pub venue: String,
    pub product: String,
    pub account_binding_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub environment: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential_reference_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oms_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub margin_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_leverage: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub use_ws_trading: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconciliation: Option<ReconciliationSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_stop_policy: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live_approval_reference_id: Option<String>,
}

/// Versioned, secret-free approval record required before arming/starting a Live execution run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveApprovalRecordV1 {
    pub approval_ref: String,
    pub run_id: String,
    pub generation: u64,
    pub spec_hash: SpecHash,
    pub approved_by: String,
    pub approved_at_unix_ms: u64,
    pub expires_at_unix_ms: u64,
    pub reason: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum LiveApprovalValidationError {
    #[error("approval record metadata is empty or contains control characters")]
    MalformedMetadata,
    #[error("approval reference does not match requested run specification")]
    ApprovalRefMismatch,
    #[error("approval record does not match run_id")]
    RunIdMismatch,
    #[error("approval record does not match generation")]
    GenerationMismatch,
    #[error("approval record does not match canonical spec_hash")]
    SpecHashMismatch,
    #[error("approval record has expired or has an invalid validity window")]
    Expired,
}

impl LiveApprovalRecordV1 {
    /// Verifies that this approval record authorizes the exact `(run_id, generation, spec_hash)`
    /// and `expected_ref` at `now_unix_ms`.
    pub fn validate_for(
        &self,
        run_id: &RunId,
        generation: u64,
        spec_hash: SpecHash,
        expected_ref: &ApprovalRef,
        now_unix_ms: u64,
    ) -> Result<(), LiveApprovalValidationError> {
        if self.approval_ref.trim().is_empty()
            || self.approved_by.trim().is_empty()
            || self.reason.trim().is_empty()
            || self.approval_ref.chars().any(char::is_control)
            || self.approved_by.chars().any(char::is_control)
            || self.reason.chars().any(char::is_control)
        {
            return Err(LiveApprovalValidationError::MalformedMetadata);
        }
        if self.approval_ref != expected_ref.0 {
            return Err(LiveApprovalValidationError::ApprovalRefMismatch);
        }
        if self.run_id != run_id.0 {
            return Err(LiveApprovalValidationError::RunIdMismatch);
        }
        if self.generation != generation {
            return Err(LiveApprovalValidationError::GenerationMismatch);
        }
        if self.spec_hash != spec_hash {
            return Err(LiveApprovalValidationError::SpecHashMismatch);
        }
        if self.expires_at_unix_ms <= self.approved_at_unix_ms
            || now_unix_ms > self.expires_at_unix_ms
        {
            return Err(LiveApprovalValidationError::Expired);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
/// Control-to-worker envelope. Generation fences stale commands; hash binds the command to a spec.
pub struct WorkerCommandEnvelopeV1 {
    pub protocol_version: u32,
    pub command_id: String,
    pub idempotency_key: String,
    pub run_id: String,
    pub generation: u64,
    pub expires_at_unix_ms: u64,
    pub spec_hash: SpecHash,
    pub command: WorkerCommandV1,
}

/// Operator-initiated runtime control action for an active Paper/trading run.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeControlAction {
    PauseStrategy,
    ResumeStrategy,
    CancelOpenOrders,
    FlattenPositions,
    FlattenUnhedged,
}

impl RuntimeControlAction {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PauseStrategy => "pause_strategy",
            Self::ResumeStrategy => "resume_strategy",
            Self::CancelOpenOrders => "cancel_open_orders",
            Self::FlattenPositions => "flatten_positions",
            Self::FlattenUnhedged => "flatten_unhedged",
        }
    }

    #[must_use]
    pub const fn command_prefix(self) -> &'static str {
        match self {
            Self::PauseStrategy => "paper-pause",
            Self::ResumeStrategy => "paper-resume",
            Self::CancelOpenOrders => "paper-cancel-orders",
            Self::FlattenPositions => "paper-flatten",
            Self::FlattenUnhedged => "paper-flatten-unhedged",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
/// Commands available in protocol v1.
///
/// Sandbox Paper (`StartPaperRun`) and exchange-connected Venue runs (`StartVenueRun`) use
/// distinct typed variants so workers can never confuse simulated local matching with exchange
/// execution or bypass approval/scope gates.
pub enum WorkerCommandV1 {
    StartPaperRun {
        run_spec: WorkerRunSpecV1,
        authorization_refs: Vec<String>,
    },
    StartVenueRun {
        run_spec: WorkerRunSpecV1,
        execution_environment: ExecutionEnvironment,
        authorization_refs: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        live_approval_ref: Option<String>,
    },
    StopRun {
        stop_policy: WorkerStopPolicyV1,
    },
    PauseStrategy,
    ResumeStrategy,
    CancelOpenOrders,
    FlattenPositions,
    FlattenUnhedged,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
/// Minimal worker-owned run payload. Authorization references are resolved through worker ports;
/// credentials and Nautilus config are not part of this wire representation.
pub struct WorkerRunSpecV1 {
    pub spec_schema_version: u32,
    pub trading_profile: TradingProfile,
    pub strategy: ApiStrategyRefV1,
    pub data_clients: Vec<ApiDataClientInputV1>,
    pub execution: ApiPaperExecutionInputV1,
    pub risk_profile: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub risk_limits: Option<RiskLimitsSpec>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerStopPolicyV1 {
    Graceful,
    Immediate,
}

/// Validated domain representation produced from [`ApiSubmitRunRequestV1`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ValidatedApiSubmission {
    pub idempotency_key: String,
    pub spec: RunSpec,
    pub spec_hash: SpecHash,
}

impl ValidatedApiSubmission {
    #[must_use]
    pub fn into_start_command(self, generation: u64) -> StartRunCommand {
        StartRunCommand {
            idempotency_key: self.idempotency_key,
            generation,
            spec: self.spec,
        }
    }

    /// Packs this validated trading submission into a fenced v1 worker start command envelope.
    ///
    /// Emits `StartPaperRun` for local Sandbox runs and `StartVenueRun` for Venue runs
    /// (`testnet` / `demo` / `live`).
    pub fn to_worker_start_envelope(
        &self,
        command_id: impl Into<String>,
        generation: u64,
        expires_at_unix_ms: u64,
        authorization_refs: Vec<String>,
    ) -> Result<WorkerCommandEnvelopeV1, WireMappingError> {
        let command_id = require_non_empty(command_id.into(), "command_id")?;
        validate_authorization_refs(&authorization_refs)?;
        let run_spec = WorkerRunSpecV1::from_run_spec(&self.spec)?;
        let command = match self.spec.execution.mode {
            ExecutionMode::Sandbox => WorkerCommandV1::StartPaperRun {
                run_spec,
                authorization_refs,
            },
            ExecutionMode::Venue => {
                let execution_environment =
                    self.spec
                        .execution
                        .environment
                        .ok_or(WireMappingError::InvalidField {
                            path: "execution.environment",
                        })?;
                WorkerCommandV1::StartVenueRun {
                    run_spec,
                    execution_environment,
                    authorization_refs,
                    live_approval_ref: self
                        .spec
                        .execution
                        .live_approval_ref
                        .as_ref()
                        .map(|reference| reference.0.clone()),
                }
            }
        };
        Ok(WorkerCommandEnvelopeV1 {
            protocol_version: WORKER_PROTOCOL_VERSION_V1,
            command_id,
            idempotency_key: self.idempotency_key.clone(),
            run_id: self.spec.run_id.0.clone(),
            generation,
            expires_at_unix_ms,
            spec_hash: self.spec_hash,
            command,
        })
    }
}

/// Validated domain command produced from [`WorkerCommandEnvelopeV1`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ValidatedWorkerCommand {
    pub command_id: String,
    pub idempotency_key: String,
    pub run_id: RunId,
    pub generation: u64,
    pub expires_at_unix_ms: u64,
    pub spec_hash: SpecHash,
    pub action: ValidatedWorkerAction,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ValidatedWorkerAction {
    StartPaperRun {
        spec: Box<RunSpec>,
        authorization_refs: Vec<String>,
    },
    StartVenueRun {
        spec: Box<RunSpec>,
        execution_environment: ExecutionEnvironment,
        authorization_refs: Vec<String>,
        live_approval_ref: Option<ApprovalRef>,
    },
    StopRun {
        stop_policy: WorkerStopPolicyV1,
    },
    RuntimeControl {
        action: RuntimeControlAction,
    },
}

impl ApiSubmitRunRequestV1 {
    /// Converts a statically validated domain [`RunSpec`] into a v1 API submission payload.
    pub fn from_run_spec(
        idempotency_key: String,
        generation: u64,
        spec: &RunSpec,
    ) -> Result<Self, WireMappingError> {
        let worker_spec = WorkerRunSpecV1::from_run_spec(spec)?;
        Ok(Self {
            api_schema_version: API_SCHEMA_VERSION_V1,
            idempotency_key: require_non_empty(idempotency_key, "idempotency_key")?,
            generation,
            requested_run: ApiRunInputV1 {
                run_id: require_non_empty(spec.run_id.0.clone(), "requested_run.run_id")?,
                trading_profile: worker_spec.trading_profile,
                strategy: worker_spec.strategy,
                data_clients: worker_spec.data_clients,
                execution: worker_spec.execution,
                risk_profile: worker_spec.risk_profile,
                risk_limits: worker_spec.risk_limits,
            },
        })
    }

    /// Explicitly validates the v1 API submission payload and maps it into a domain [`RunSpec`].
    pub fn into_validated_submission(self) -> Result<ValidatedApiSubmission, WireMappingError> {
        map_api_submit_request_v1(self)
    }
}

impl TryFrom<ApiSubmitRunRequestV1> for ValidatedApiSubmission {
    type Error = WireMappingError;

    fn try_from(value: ApiSubmitRunRequestV1) -> Result<Self, Self::Error> {
        map_api_submit_request_v1(value)
    }
}

impl WorkerCommandEnvelopeV1 {
    /// Explicitly validates the v1 worker command envelope, including schema versions and spec hash.
    pub fn into_validated_command(self) -> Result<ValidatedWorkerCommand, WireMappingError> {
        map_worker_command_envelope_v1(self)
    }
}

impl TryFrom<WorkerCommandEnvelopeV1> for ValidatedWorkerCommand {
    type Error = WireMappingError;

    fn try_from(value: WorkerCommandEnvelopeV1) -> Result<Self, Self::Error> {
        map_worker_command_envelope_v1(value)
    }
}

impl WorkerRunSpecV1 {
    /// Converts a statically validated domain [`RunSpec`] into a v1 worker wire payload.
    pub fn from_run_spec(spec: &RunSpec) -> Result<Self, WireMappingError> {
        if spec.schema_version != WORKER_SPEC_SCHEMA_VERSION_V1 {
            return Err(WireMappingError::UnsupportedSpecSchemaVersion(
                spec.schema_version,
            ));
        }
        validate_static(spec)?;
        let data_clients = spec
            .data_clients
            .iter()
            .map(|client| {
                let credential_reference_id = match &client.credential_ref {
                    Some(reference) => {
                        let validated = validate_opaque_ref(
                            reference.0.clone(),
                            "data_clients.credential_reference_id",
                        )?;
                        Some(validated)
                    }
                    None => None,
                };
                Ok(ApiDataClientInputV1 {
                    client_id: require_non_empty(client.id.0.clone(), "data_clients.client_id")?,
                    venue: venue_to_wire(client.venue).to_owned(),
                    product: product_to_wire(client.product).to_owned(),
                    environment: match client.environment {
                        DataEnvironment::Live => None,
                        other => Some(other.as_str().to_owned()),
                    },
                    instruments: client
                        .instruments
                        .iter()
                        .map(|instrument| {
                            require_non_empty(instrument.0.clone(), "data_clients.instruments")
                        })
                        .collect::<Result<Vec<_>, _>>()?,
                    subscriptions: client
                        .subscriptions
                        .iter()
                        .map(|subscription| subscription_to_wire(*subscription))
                        .collect(),
                    credential_reference_id,
                    polymarket_discovery: client
                        .polymarket_discovery
                        .clone()
                        .filter(|discovery| !discovery.is_empty()),
                })
            })
            .collect::<Result<Vec<_>, WireMappingError>>()?;
        let execution_credential_ref = match &spec.execution.credential_ref {
            Some(reference) => Some(validate_opaque_ref(
                reference.0.clone(),
                "execution.credential_reference_id",
            )?),
            None => None,
        };
        let execution_approval_ref = match &spec.execution.live_approval_ref {
            Some(reference) => Some(validate_opaque_ref(
                reference.0.clone(),
                "execution.live_approval_reference_id",
            )?),
            None => None,
        };
        Ok(Self {
            spec_schema_version: WORKER_SPEC_SCHEMA_VERSION_V1,
            trading_profile: spec.trading_profile,
            strategy: ApiStrategyRefV1 {
                key: require_non_empty(spec.strategy.key.clone(), "strategy.key")?,
                version: require_non_empty(spec.strategy.version.clone(), "strategy.version")?,
                parameters: spec.strategy_parameters.clone(),
            },
            data_clients,
            execution: ApiPaperExecutionInputV1 {
                client_id: require_non_empty(spec.execution.id.0.clone(), "execution.client_id")?,
                mode: execution_mode_to_wire(spec.execution.mode).to_owned(),
                venue: venue_to_wire(spec.execution.venue).to_owned(),
                product: product_to_wire(spec.execution.product).to_owned(),
                account_binding_id: require_non_empty(
                    spec.execution.account_binding.0.clone(),
                    "execution.account_binding_id",
                )?,
                environment: spec
                    .execution
                    .environment
                    .map(|env| env.as_str().to_owned()),
                credential_reference_id: execution_credential_ref,
                oms_mode: spec.execution.oms_mode.map(|mode| mode.as_str().to_owned()),
                margin_mode: spec
                    .execution
                    .margin_mode
                    .map(|mode| mode.as_str().to_owned()),
                default_leverage: spec.execution.default_leverage,
                use_ws_trading: spec.execution.use_ws_trading,
                reconciliation: spec.execution.reconciliation.clone(),
                on_stop_policy: spec
                    .execution
                    .on_stop_policy
                    .map(|policy| policy.as_str().to_owned()),
                live_approval_reference_id: execution_approval_ref,
            },
            risk_profile: require_non_empty(spec.risk_profile.clone(), "risk_profile")?,
            risk_limits: spec.risk_limits.clone().filter(|limits| !limits.is_empty()),
        })
    }
}

/// Validates and converts an [`ApiSubmitRunRequestV1`] into a domain [`RunSpec`] and [`SpecHash`].
pub fn map_api_submit_request_v1(
    request: ApiSubmitRunRequestV1,
) -> Result<ValidatedApiSubmission, WireMappingError> {
    if request.api_schema_version != API_SCHEMA_VERSION_V1 {
        return Err(WireMappingError::UnsupportedApiSchemaVersion(
            request.api_schema_version,
        ));
    }
    let idempotency_key = require_non_empty(request.idempotency_key, "idempotency_key")?;
    let run = request.requested_run;
    let spec = map_common_run_fields(
        run.run_id,
        run.trading_profile,
        run.strategy,
        run.data_clients,
        run.execution,
        run.risk_profile,
        run.risk_limits,
    )?;
    let spec_hash = canonical_spec_hash(&spec);
    Ok(ValidatedApiSubmission {
        idempotency_key,
        spec,
        spec_hash,
    })
}

/// Validates and converts a [`WorkerCommandEnvelopeV1`] into a domain [`ValidatedWorkerCommand`].
pub fn map_worker_command_envelope_v1(
    envelope: WorkerCommandEnvelopeV1,
) -> Result<ValidatedWorkerCommand, WireMappingError> {
    if envelope.protocol_version != WORKER_PROTOCOL_VERSION_V1 {
        return Err(WireMappingError::UnsupportedProtocolVersion(
            envelope.protocol_version,
        ));
    }
    let command_id = require_non_empty(envelope.command_id, "command_id")?;
    let idempotency_key = require_non_empty(envelope.idempotency_key, "idempotency_key")?;
    let run_id = require_non_empty(envelope.run_id, "run_id")?;

    let action = match envelope.command {
        WorkerCommandV1::StartPaperRun {
            run_spec,
            authorization_refs,
        } => {
            if run_spec.spec_schema_version != WORKER_SPEC_SCHEMA_VERSION_V1 {
                return Err(WireMappingError::UnsupportedSpecSchemaVersion(
                    run_spec.spec_schema_version,
                ));
            }
            validate_authorization_refs(&authorization_refs)?;
            let spec = map_common_run_fields(
                run_id.clone(),
                run_spec.trading_profile,
                run_spec.strategy,
                run_spec.data_clients,
                run_spec.execution,
                run_spec.risk_profile,
                run_spec.risk_limits,
            )?;
            if spec.trading_profile != TradingProfile::Paper
                || spec.execution.mode != ExecutionMode::Sandbox
            {
                return Err(WireMappingError::InvalidField {
                    path: "command.type",
                });
            }
            let computed_hash = canonical_spec_hash(&spec);
            if computed_hash != envelope.spec_hash {
                return Err(WireMappingError::SpecHashMismatch);
            }
            ValidatedWorkerAction::StartPaperRun {
                spec: Box::new(spec),
                authorization_refs,
            }
        }
        WorkerCommandV1::StartVenueRun {
            run_spec,
            execution_environment,
            authorization_refs,
            live_approval_ref,
        } => {
            if run_spec.spec_schema_version != WORKER_SPEC_SCHEMA_VERSION_V1 {
                return Err(WireMappingError::UnsupportedSpecSchemaVersion(
                    run_spec.spec_schema_version,
                ));
            }
            validate_authorization_refs(&authorization_refs)?;
            let validated_approval = match live_approval_ref {
                Some(raw) => Some(ApprovalRef(validate_opaque_ref(
                    raw,
                    "command.live_approval_ref",
                )?)),
                None => None,
            };
            let spec = map_common_run_fields(
                run_id.clone(),
                run_spec.trading_profile,
                run_spec.strategy,
                run_spec.data_clients,
                run_spec.execution,
                run_spec.risk_profile,
                run_spec.risk_limits,
            )?;
            if spec.execution.mode != ExecutionMode::Venue
                || spec.execution.environment != Some(execution_environment)
            {
                return Err(WireMappingError::InvalidField {
                    path: "command.execution_environment",
                });
            }
            if validated_approval != spec.execution.live_approval_ref {
                return Err(WireMappingError::InvalidField {
                    path: "command.live_approval_ref",
                });
            }
            if execution_environment.is_live()
                && (spec.trading_profile != TradingProfile::Live || validated_approval.is_none())
            {
                return Err(WireMappingError::InvalidField {
                    path: "command.live_approval_ref",
                });
            }
            let computed_hash = canonical_spec_hash(&spec);
            if computed_hash != envelope.spec_hash {
                return Err(WireMappingError::SpecHashMismatch);
            }
            ValidatedWorkerAction::StartVenueRun {
                spec: Box::new(spec),
                execution_environment,
                authorization_refs,
                live_approval_ref: validated_approval,
            }
        }
        WorkerCommandV1::StopRun { stop_policy } => ValidatedWorkerAction::StopRun { stop_policy },
        WorkerCommandV1::PauseStrategy => ValidatedWorkerAction::RuntimeControl {
            action: RuntimeControlAction::PauseStrategy,
        },
        WorkerCommandV1::ResumeStrategy => ValidatedWorkerAction::RuntimeControl {
            action: RuntimeControlAction::ResumeStrategy,
        },
        WorkerCommandV1::CancelOpenOrders => ValidatedWorkerAction::RuntimeControl {
            action: RuntimeControlAction::CancelOpenOrders,
        },
        WorkerCommandV1::FlattenPositions => ValidatedWorkerAction::RuntimeControl {
            action: RuntimeControlAction::FlattenPositions,
        },
        WorkerCommandV1::FlattenUnhedged => ValidatedWorkerAction::RuntimeControl {
            action: RuntimeControlAction::FlattenUnhedged,
        },
    };

    Ok(ValidatedWorkerCommand {
        command_id,
        idempotency_key,
        run_id: RunId(run_id),
        generation: envelope.generation,
        expires_at_unix_ms: envelope.expires_at_unix_ms,
        spec_hash: envelope.spec_hash,
        action,
    })
}

fn map_common_run_fields(
    run_id: String,
    trading_profile: TradingProfile,
    strategy: ApiStrategyRefV1,
    data_clients: Vec<ApiDataClientInputV1>,
    execution: ApiPaperExecutionInputV1,
    risk_profile: String,
    risk_limits: Option<RiskLimitsSpec>,
) -> Result<RunSpec, WireMappingError> {
    let run_id = RunId(require_non_empty(run_id, "run_id")?);
    if !strategy.parameters.is_object() {
        return Err(WireMappingError::InvalidField {
            path: "strategy.parameters",
        });
    }
    let strategy_parameters = strategy.parameters;
    let strategy = StrategyRef {
        key: require_non_empty(strategy.key, "strategy.key")?,
        version: require_non_empty(strategy.version, "strategy.version")?,
    };
    let data_clients = data_clients
        .into_iter()
        .map(map_data_client_input)
        .collect::<Result<Vec<_>, _>>()?;
    let execution = map_execution_input(execution)?;
    let risk_profile = require_non_empty(risk_profile, "risk_profile")?;

    let spec = RunSpec {
        schema_version: WORKER_SPEC_SCHEMA_VERSION_V1,
        run_id,
        kind: RunKind::Trading,
        trading_profile,
        strategy,
        strategy_parameters,
        data_clients,
        execution,
        risk_profile,
        risk_limits: risk_limits.filter(|limits| !limits.is_empty()),
    };
    validate_static(&spec)?;
    Ok(spec)
}

fn map_data_client_input(input: ApiDataClientInputV1) -> Result<DataClientSpec, WireMappingError> {
    let id = ClientId(require_non_empty(
        input.client_id,
        "data_clients.client_id",
    )?);
    let venue = parse_venue(&input.venue, "data_clients.venue")?;
    let product = parse_product(&input.product, "data_clients.product")?;
    let environment = match input.environment {
        None => DataEnvironment::Live,
        Some(raw) => {
            DataEnvironment::parse_label(raw.as_str()).ok_or(WireMappingError::InvalidField {
                path: "data_clients.environment",
            })?
        }
    };
    let instruments = input
        .instruments
        .into_iter()
        .map(|instrument| {
            require_non_empty(instrument, "data_clients.instruments").map(InstrumentId)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let subscriptions = input
        .subscriptions
        .into_iter()
        .map(|subscription| parse_subscription(&subscription, "data_clients.subscriptions"))
        .collect::<Result<Vec<_>, _>>()?;
    let (market_data_profile, credential_ref) = match input.credential_reference_id {
        None => (MarketDataProfile::PublicStream, None),
        Some(raw) => {
            let reference = validate_opaque_ref(raw, "data_clients.credential_reference_id")?;
            (
                MarketDataProfile::AuthenticatedStream,
                Some(SecretRef(reference)),
            )
        }
    };
    Ok(DataClientSpec {
        id,
        venue,
        product,
        environment,
        market_data_profile,
        instruments,
        subscriptions,
        credential_ref,
        polymarket_discovery: input
            .polymarket_discovery
            .filter(|discovery| !discovery.is_empty()),
    })
}

fn map_execution_input(input: ApiPaperExecutionInputV1) -> Result<ExecutionSpec, WireMappingError> {
    let id = ClientId(require_non_empty(input.client_id, "execution.client_id")?);
    let mode = parse_execution_mode(&input.mode, "execution.mode")?;
    let venue = parse_venue(&input.venue, "execution.venue")?;
    let product = parse_product(&input.product, "execution.product")?;
    let account_binding = AccountBinding(require_non_empty(
        input.account_binding_id,
        "execution.account_binding_id",
    )?);
    let environment = input
        .environment
        .map(|raw| {
            ExecutionEnvironment::parse_label(raw.as_str()).ok_or(WireMappingError::InvalidField {
                path: "execution.environment",
            })
        })
        .transpose()?;
    let credential_ref = input
        .credential_reference_id
        .map(|raw| validate_opaque_ref(raw, "execution.credential_reference_id").map(SecretRef))
        .transpose()?;
    let oms_mode = input
        .oms_mode
        .map(|raw| {
            ExecutionOmsMode::parse_label(raw.as_str()).ok_or(WireMappingError::InvalidField {
                path: "execution.oms_mode",
            })
        })
        .transpose()?;
    let margin_mode = input
        .margin_mode
        .map(|raw| {
            ExecutionMarginMode::parse_label(raw.as_str()).ok_or(WireMappingError::InvalidField {
                path: "execution.margin_mode",
            })
        })
        .transpose()?;
    let on_stop_policy = input
        .on_stop_policy
        .map(|raw| {
            StopExecutionPolicy::parse_label(raw.as_str()).ok_or(WireMappingError::InvalidField {
                path: "execution.on_stop_policy",
            })
        })
        .transpose()?;
    let live_approval_ref = input
        .live_approval_reference_id
        .map(|raw| {
            validate_opaque_ref(raw, "execution.live_approval_reference_id").map(ApprovalRef)
        })
        .transpose()?;
    Ok(ExecutionSpec {
        id,
        mode,
        venue,
        product,
        account_binding,
        environment,
        credential_ref,
        oms_mode,
        margin_mode,
        default_leverage: input.default_leverage,
        use_ws_trading: input.use_ws_trading,
        reconciliation: input.reconciliation,
        on_stop_policy,
        live_approval_ref,
    })
}

fn require_non_empty(value: String, path: &'static str) -> Result<String, WireMappingError> {
    if value.trim().is_empty() {
        return Err(WireMappingError::EmptyField { path });
    }
    if value.chars().any(char::is_control) {
        return Err(WireMappingError::InvalidField { path });
    }
    Ok(value)
}

fn validate_opaque_ref(value: String, path: &'static str) -> Result<String, WireMappingError> {
    require_non_empty(value, path)
}

fn validate_authorization_refs(refs: &[String]) -> Result<(), WireMappingError> {
    for reference in refs {
        if reference.trim().is_empty() {
            return Err(WireMappingError::EmptyField {
                path: "command.authorization_refs",
            });
        }
        if reference.chars().any(char::is_control) {
            return Err(WireMappingError::InvalidField {
                path: "command.authorization_refs",
            });
        }
    }
    Ok(())
}

fn parse_venue(value: &str, path: &'static str) -> Result<Venue, WireMappingError> {
    match value {
        "binance" => Ok(Venue::Binance),
        "polymarket" => Ok(Venue::Polymarket),
        _ => Err(WireMappingError::InvalidField { path }),
    }
}

fn parse_product(value: &str, path: &'static str) -> Result<Product, WireMappingError> {
    match value {
        "usd_m" => Ok(Product::UsdM),
        "spot" => Ok(Product::Spot),
        "prediction" => Ok(Product::Prediction),
        _ => Err(WireMappingError::InvalidField { path }),
    }
}

fn parse_subscription(
    value: &str,
    path: &'static str,
) -> Result<DataSubscription, WireMappingError> {
    DataSubscription::parse_wire_label(value).ok_or(WireMappingError::InvalidField { path })
}

fn parse_execution_mode(
    value: &str,
    path: &'static str,
) -> Result<ExecutionMode, WireMappingError> {
    ExecutionMode::parse_label(value).ok_or(WireMappingError::InvalidField { path })
}

const fn venue_to_wire(venue: Venue) -> &'static str {
    match venue {
        Venue::Binance => "binance",
        Venue::Polymarket => "polymarket",
    }
}

const fn product_to_wire(product: Product) -> &'static str {
    match product {
        Product::UsdM => "usd_m",
        Product::Spot => "spot",
        Product::Prediction => "prediction",
    }
}

fn subscription_to_wire(subscription: DataSubscription) -> String {
    subscription.to_wire_label()
}

const fn execution_mode_to_wire(mode: ExecutionMode) -> &'static str {
    mode.as_str()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_api_request() -> ApiSubmitRunRequestV1 {
        ApiSubmitRunRequestV1 {
            api_schema_version: API_SCHEMA_VERSION_V1,
            idempotency_key: "idem-paper-btc-1".into(),
            generation: 0,
            requested_run: ApiRunInputV1 {
                run_id: "paper-btc-1".into(),
                trading_profile: TradingProfile::Paper,
                strategy: ApiStrategyRefV1 {
                    key: "smoke.exec-tester".into(),
                    version: "1.0.0".into(),
                    parameters: empty_strategy_parameters(),
                },
                data_clients: vec![ApiDataClientInputV1 {
                    client_id: "binance-md".into(),
                    venue: "binance".into(),
                    product: "usd_m".into(),
                    environment: None,
                    instruments: vec!["BTCUSDT-PERP.BINANCE".into()],
                    subscriptions: vec!["quotes".into(), "trades".into()],
                    credential_reference_id: None,
                    polymarket_discovery: None,
                }],
                execution: ApiPaperExecutionInputV1 {
                    client_id: "binance-paper".into(),
                    mode: "sandbox".into(),
                    venue: "binance".into(),
                    product: "usd_m".into(),
                    account_binding_id: "paper:btc".into(),
                    environment: None,
                    credential_reference_id: None,
                    oms_mode: None,
                    margin_mode: None,
                    default_leverage: None,
                    use_ws_trading: None,
                    reconciliation: None,
                    on_stop_policy: None,
                    live_approval_reference_id: None,
                },
                risk_profile: "paper-conservative".into(),
                risk_limits: None,
            },
        }
    }

    #[test]
    fn api_schema_cannot_represent_secret_material_or_arbitrary_endpoint() {
        let json = r#"{"api_schema_version":1,"idempotency_key":"i1","requested_run":{"run_id":"r1","trading_profile":"paper","strategy":{"key":"s","version":"1"},"data_clients":[],"execution":{"client_id":"e","mode":"sandbox","venue":"binance","product":"usd_m","account_binding_id":"acct"},"risk_profile":"r"}}"#;
        let mut value: serde_json::Value = serde_json::from_str(json).unwrap();
        value["requested_run"]["provider_uri"] = "https://example".into();
        assert!(serde_json::from_value::<ApiSubmitRunRequestV1>(value).is_err());
    }

    #[test]
    fn worker_command_wire_has_fencing_and_never_serializes_credentials() {
        let envelope = WorkerCommandEnvelopeV1 {
            protocol_version: 1,
            command_id: "c1".into(),
            idempotency_key: "i1".into(),
            run_id: "r1".into(),
            generation: 7,
            expires_at_unix_ms: 42,
            spec_hash: SpecHash([9; 32]),
            command: WorkerCommandV1::StartPaperRun {
                run_spec: WorkerRunSpecV1 {
                    spec_schema_version: 1,
                    trading_profile: TradingProfile::Paper,
                    strategy: ApiStrategyRefV1 {
                        key: "s".into(),
                        version: "1".into(),
                        parameters: empty_strategy_parameters(),
                    },
                    data_clients: vec![],
                    execution: ApiPaperExecutionInputV1 {
                        client_id: "e".into(),
                        mode: "sandbox".into(),
                        venue: "binance".into(),
                        product: "usd_m".into(),
                        account_binding_id: "acct".into(),
                        environment: None,
                        credential_reference_id: None,
                        oms_mode: None,
                        margin_mode: None,
                        default_leverage: None,
                        use_ws_trading: None,
                        reconciliation: None,
                        on_stop_policy: None,
                        live_approval_reference_id: None,
                    },
                    risk_profile: "r".into(),
                    risk_limits: None,
                },
                authorization_refs: vec!["auth-ref-1".into()],
            },
        };
        let json = serde_json::to_string(&envelope).unwrap();
        assert!(json.contains("generation"));
        assert!(json.contains("spec_hash"));
        assert!(json.contains("auth-ref-1"));
        for forbidden in [
            "api_key",
            "secret_bytes",
            "provider_uri",
            "credential_value",
        ] {
            assert!(!json.contains(forbidden));
        }
    }

    #[test]
    fn maps_valid_v1_api_submission_and_roundtrips_worker_envelope_with_stable_hash() {
        let submission = valid_api_request().into_validated_submission().unwrap();
        assert_eq!(submission.idempotency_key, "idem-paper-btc-1");
        assert_eq!(submission.spec.run_id, RunId("paper-btc-1".into()));
        assert_eq!(submission.spec.kind, RunKind::Trading);
        assert_eq!(submission.spec.trading_profile, TradingProfile::Paper);
        assert_eq!(
            submission.spec.data_clients[0].market_data_profile,
            MarketDataProfile::PublicStream
        );
        assert_eq!(submission.spec.data_clients[0].credential_ref, None);
        assert_eq!(submission.spec_hash, canonical_spec_hash(&submission.spec));

        let envelope = submission
            .to_worker_start_envelope("cmd-1", 4, 1_900_000_000_000, vec!["auth-ref-1".into()])
            .unwrap();
        let validated = envelope.into_validated_command().unwrap();
        assert_eq!(validated.command_id, "cmd-1");
        assert_eq!(validated.generation, 4);
        assert_eq!(validated.spec_hash, submission.spec_hash);
        match validated.action {
            ValidatedWorkerAction::StartPaperRun {
                spec,
                authorization_refs,
            } => {
                assert_eq!(*spec, submission.spec);
                assert_eq!(authorization_refs, vec!["auth-ref-1".to_owned()]);
            }
            ValidatedWorkerAction::StartVenueRun { .. }
            | ValidatedWorkerAction::StopRun { .. }
            | ValidatedWorkerAction::RuntimeControl { .. } => panic!("expected StartPaperRun"),
        }
    }

    #[test]
    fn maps_authenticated_data_reference_to_authenticated_market_data_profile() {
        let mut request = valid_api_request();
        request.requested_run.data_clients[0].credential_reference_id =
            Some("secret-ref:binance-md-1".into());
        let submission = request.into_validated_submission().unwrap();
        assert_eq!(
            submission.spec.data_clients[0].market_data_profile,
            MarketDataProfile::AuthenticatedStream
        );
        assert_eq!(
            submission.spec.data_clients[0].credential_ref,
            Some(SecretRef("secret-ref:binance-md-1".into()))
        );
    }

    #[test]
    fn rejects_unknown_api_protocol_and_spec_schema_versions() {
        let mut api = valid_api_request();
        api.api_schema_version = 2;
        assert_eq!(
            api.into_validated_submission().unwrap_err(),
            WireMappingError::UnsupportedApiSchemaVersion(2)
        );

        let submission = valid_api_request().into_validated_submission().unwrap();
        let mut bad_proto = submission
            .to_worker_start_envelope("cmd-1", 1, 100, vec![])
            .unwrap();
        bad_proto.protocol_version = 9;
        assert_eq!(
            bad_proto.into_validated_command().unwrap_err(),
            WireMappingError::UnsupportedProtocolVersion(9)
        );

        let mut bad_spec = submission
            .to_worker_start_envelope("cmd-1", 1, 100, vec![])
            .unwrap();
        if let WorkerCommandV1::StartPaperRun {
            ref mut run_spec, ..
        } = bad_spec.command
        {
            run_spec.spec_schema_version = 3;
        }
        assert_eq!(
            bad_spec.into_validated_command().unwrap_err(),
            WireMappingError::UnsupportedSpecSchemaVersion(3)
        );
    }

    #[test]
    fn rejects_worker_command_with_mismatched_spec_hash() {
        let submission = valid_api_request().into_validated_submission().unwrap();
        let mut envelope = submission
            .to_worker_start_envelope("cmd-1", 2, 100, vec![])
            .unwrap();
        envelope.spec_hash = SpecHash([0xAB; 32]);
        assert_eq!(
            envelope.into_validated_command().unwrap_err(),
            WireMappingError::SpecHashMismatch
        );
    }

    #[test]
    fn canonical_hash_accepts_reordered_subscriptions_in_worker_envelope() {
        let submission = valid_api_request().into_validated_submission().unwrap();
        let mut envelope = submission
            .to_worker_start_envelope("cmd-1", 2, 100, vec![])
            .unwrap();
        if let WorkerCommandV1::StartPaperRun {
            ref mut run_spec, ..
        } = envelope.command
        {
            run_spec.data_clients[0].subscriptions.reverse();
        }
        let validated = envelope.into_validated_command().unwrap();
        assert_eq!(validated.spec_hash, submission.spec_hash);
    }

    #[test]
    fn validates_stop_run_envelope_without_requiring_full_run_spec() {
        let envelope = WorkerCommandEnvelopeV1 {
            protocol_version: WORKER_PROTOCOL_VERSION_V1,
            command_id: "cmd-stop-1".into(),
            idempotency_key: "idem-stop-1".into(),
            run_id: "paper-btc-1".into(),
            generation: 5,
            expires_at_unix_ms: 999,
            spec_hash: SpecHash([1; 32]),
            command: WorkerCommandV1::StopRun {
                stop_policy: WorkerStopPolicyV1::Graceful,
            },
        };
        let validated = envelope.into_validated_command().unwrap();
        assert_eq!(
            validated.action,
            ValidatedWorkerAction::StopRun {
                stop_policy: WorkerStopPolicyV1::Graceful,
            }
        );
    }

    #[test]
    fn rejects_live_profile_duplicate_clients_and_never_echoes_sentinel_inputs() {
        let mut live_req = valid_api_request();
        live_req.requested_run.trading_profile = TradingProfile::Live;
        assert!(matches!(
            live_req.into_validated_submission(),
            Err(WireMappingError::StaticValidation(
                ConfigError::UnsupportedProfileCombination { .. }
            ))
        ));

        let mut dup_req = valid_api_request();
        dup_req.requested_run.execution.client_id = "binance-md".into();
        assert!(matches!(
            dup_req.into_validated_submission(),
            Err(WireMappingError::StaticValidation(
                ConfigError::DuplicateClientId(_)
            ))
        ));

        let sentinel = "WIRE_SENTINEL_SECRET_VALUE";
        let mut bad_mode = valid_api_request();
        bad_mode.requested_run.execution.mode = sentinel.into();
        let err = bad_mode.into_validated_submission().unwrap_err();
        assert_eq!(
            err,
            WireMappingError::InvalidField {
                path: "execution.mode"
            }
        );
        assert!(!err.to_string().contains(sentinel));
        assert!(!format!("{err:?}").contains(sentinel));

        let mut bad_cred_ref = valid_api_request();
        bad_cred_ref.requested_run.data_clients[0].credential_reference_id =
            Some(format!("{sentinel}\nnewline"));
        let err = bad_cred_ref.into_validated_submission().unwrap_err();
        assert_eq!(
            err,
            WireMappingError::InvalidField {
                path: "data_clients.credential_reference_id"
            }
        );
        assert!(!err.to_string().contains(sentinel));
        assert!(!format!("{err:?}").contains(sentinel));

        let mut empty_idem = valid_api_request();
        empty_idem.idempotency_key = "   ".into();
        assert_eq!(
            empty_idem.into_validated_submission().unwrap_err(),
            WireMappingError::EmptyField {
                path: "idempotency_key"
            }
        );
    }

    #[test]
    fn wire_roundtrip_supports_multi_instrument_and_bar_subscriptions() {
        let mut req = valid_api_request();
        req.requested_run.data_clients[0].instruments =
            vec!["BTCUSDT-PERP.BINANCE".into(), "ETHUSDT-PERP.BINANCE".into()];
        req.requested_run.data_clients[0].subscriptions =
            vec!["quotes".into(), "bars:1m".into(), "bars:15m".into()];

        let validated = req.into_validated_submission().unwrap();
        assert_eq!(validated.spec.data_clients[0].instruments.len(), 2);
        assert_eq!(
            validated.spec.data_clients[0].subscriptions,
            vec![
                DataSubscription::Quotes,
                DataSubscription::Bars(mountainsea_core::BarInterval::Minute1),
                DataSubscription::Bars(mountainsea_core::BarInterval::Minute15),
            ]
        );

        let envelope = validated
            .to_worker_start_envelope("cmd-multi-1", 1, 9_999_999, vec![])
            .unwrap();
        let command = envelope.into_validated_command().unwrap();
        match command.action {
            ValidatedWorkerAction::StartPaperRun { spec, .. } => {
                assert_eq!(spec.data_clients[0].instruments.len(), 2);
                assert_eq!(
                    spec.data_clients[0].subscriptions,
                    validated.spec.data_clients[0].subscriptions
                );
            }
            ValidatedWorkerAction::StartVenueRun { .. }
            | ValidatedWorkerAction::StopRun { .. }
            | ValidatedWorkerAction::RuntimeControl { .. } => panic!("expected StartPaperRun"),
        }

        // Second-level bars must be rejected on wire boundary.
        let mut bad_bar = valid_api_request();
        bad_bar.requested_run.data_clients[0].subscriptions = vec!["bars:1s".into()];
        assert_eq!(
            bad_bar.into_validated_submission().unwrap_err(),
            WireMappingError::InvalidField {
                path: "data_clients.subscriptions"
            }
        );
    }

    #[test]
    fn wire_roundtrip_emits_start_venue_run_for_testnet_demo_and_live_and_validates_approval() {
        // 1. Paper + Venue (Testnet) -> StartVenueRun { execution_environment: Testnet, live_approval_ref: None }
        let mut testnet_req = valid_api_request();
        testnet_req.requested_run.run_id = "paper-testnet-1".into();
        testnet_req.requested_run.data_clients[0].environment = Some("testnet".into());
        testnet_req.requested_run.execution = ApiExecutionInputV1 {
            client_id: "binance-testnet-exec".into(),
            mode: "venue".into(),
            venue: "binance".into(),
            product: "usd_m".into(),
            account_binding_id: "testnet:btc-sim".into(),
            environment: Some("testnet".into()),
            credential_reference_id: Some("secret:binance:testnet:btc-sim".into()),
            oms_mode: Some("netting".into()),
            margin_mode: Some("cross".into()),
            default_leverage: Some(5),
            use_ws_trading: None,
            reconciliation: Some(ReconciliationSpec::default()),
            on_stop_policy: Some("cancel_open_orders".into()),
            live_approval_reference_id: None,
        };
        let testnet_sub = testnet_req.into_validated_submission().unwrap();
        let testnet_env = testnet_sub
            .to_worker_start_envelope("cmd-venue-1", 1, 9_999_999, vec!["auth-testnet".into()])
            .unwrap();
        assert!(matches!(
            testnet_env.command,
            WorkerCommandV1::StartVenueRun {
                execution_environment: ExecutionEnvironment::Testnet,
                live_approval_ref: None,
                ..
            }
        ));
        let validated_testnet = testnet_env.clone().into_validated_command().unwrap();
        match validated_testnet.action {
            ValidatedWorkerAction::StartVenueRun {
                spec,
                execution_environment,
                live_approval_ref,
                ..
            } => {
                assert_eq!(*spec, testnet_sub.spec);
                assert_eq!(execution_environment, ExecutionEnvironment::Testnet);
                assert_eq!(live_approval_ref, None);
            }
            _ => panic!("expected StartVenueRun"),
        }

        // Cross-environment command tampering must fail before worker execution.
        let mut tampered_env = testnet_env;
        if let WorkerCommandV1::StartVenueRun {
            ref mut execution_environment,
            ..
        } = tampered_env.command
        {
            *execution_environment = ExecutionEnvironment::Demo;
        }
        assert_eq!(
            tampered_env.into_validated_command().unwrap_err(),
            WireMappingError::InvalidField {
                path: "command.execution_environment"
            }
        );

        // 2. Live + Venue -> StartVenueRun with live_approval_ref + LiveApprovalRecordV1 checks
        let mut live_req = valid_api_request();
        live_req.requested_run.run_id = "live-btc-1".into();
        live_req.requested_run.trading_profile = TradingProfile::Live;
        live_req.requested_run.data_clients[0].environment = Some("live".into());
        live_req.requested_run.execution = ApiExecutionInputV1 {
            client_id: "binance-live-exec".into(),
            mode: "venue".into(),
            venue: "binance".into(),
            product: "usd_m".into(),
            account_binding_id: "live:btc-main".into(),
            environment: Some("live".into()),
            credential_reference_id: Some("secret:binance:live:btc-main".into()),
            oms_mode: Some("hedging".into()),
            margin_mode: Some("isolated".into()),
            default_leverage: Some(3),
            use_ws_trading: Some(true),
            reconciliation: Some(ReconciliationSpec::default()),
            on_stop_policy: Some("cancel_open_orders".into()),
            live_approval_reference_id: Some("approval:live-2026-001".into()),
        };
        live_req.requested_run.risk_limits = Some(RiskLimitsSpec {
            max_order_notional_usdt: Some("500.00".into()),
            max_position_notional_usdt: Some("1000.00".into()),
            max_daily_loss_usdt: Some("100.00".into()),
            max_orders_per_minute: Some(10),
            allowed_sides: None,
        });
        let live_sub = live_req.into_validated_submission().unwrap();
        let live_env = live_sub
            .to_worker_start_envelope("cmd-live-1", 3, 9_999_999, vec!["auth-live".into()])
            .unwrap();
        let validated_live = live_env.clone().into_validated_command().unwrap();
        match validated_live.action {
            ValidatedWorkerAction::StartVenueRun {
                execution_environment,
                live_approval_ref,
                ..
            } => {
                assert_eq!(execution_environment, ExecutionEnvironment::Live);
                assert_eq!(
                    live_approval_ref,
                    Some(ApprovalRef("approval:live-2026-001".into()))
                );
            }
            _ => panic!("expected StartVenueRun"),
        }

        // StartPaperRun carrying a Venue spec must be rejected.
        let WorkerCommandV1::StartVenueRun { run_spec, .. } = live_env.command else {
            panic!("expected StartVenueRun");
        };
        let wrong_variant = WorkerCommandEnvelopeV1 {
            protocol_version: WORKER_PROTOCOL_VERSION_V1,
            command_id: "cmd-wrong".into(),
            idempotency_key: "idem-wrong".into(),
            run_id: "live-btc-1".into(),
            generation: 3,
            expires_at_unix_ms: 9_999_999,
            spec_hash: live_sub.spec_hash,
            command: WorkerCommandV1::StartPaperRun {
                run_spec,
                authorization_refs: vec![],
            },
        };
        assert_eq!(
            wrong_variant.into_validated_command().unwrap_err(),
            WireMappingError::InvalidField {
                path: "command.type"
            }
        );

        // LiveApprovalRecordV1 validation checks
        let approval = LiveApprovalRecordV1 {
            approval_ref: "approval:live-2026-001".into(),
            run_id: "live-btc-1".into(),
            generation: 3,
            spec_hash: live_sub.spec_hash,
            approved_by: "ops-lead".into(),
            approved_at_unix_ms: 1_000,
            expires_at_unix_ms: 5_000,
            reason: "initial low-notional live review".into(),
        };
        let expected_ref = ApprovalRef("approval:live-2026-001".into());
        assert_eq!(
            approval.validate_for(
                &live_sub.spec.run_id,
                3,
                live_sub.spec_hash,
                &expected_ref,
                2_000
            ),
            Ok(())
        );
        assert_eq!(
            approval.validate_for(
                &live_sub.spec.run_id,
                4,
                live_sub.spec_hash,
                &expected_ref,
                2_000
            ),
            Err(LiveApprovalValidationError::GenerationMismatch)
        );
        assert_eq!(
            approval.validate_for(
                &live_sub.spec.run_id,
                3,
                SpecHash([0; 32]),
                &expected_ref,
                2_000
            ),
            Err(LiveApprovalValidationError::SpecHashMismatch)
        );
        assert_eq!(
            approval.validate_for(
                &live_sub.spec.run_id,
                3,
                live_sub.spec_hash,
                &expected_ref,
                5_001
            ),
            Err(LiveApprovalValidationError::Expired)
        );
    }

    #[test]
    fn polymarket_paper_wire_roundtrip_preserves_discovery_and_book_deltas() {
        use mountainsea_core::PolymarketUpDownSpec;

        let binance_json = serde_json::to_string(&valid_api_request()).unwrap();
        assert!(!binance_json.contains("polymarket_discovery"));

        let mut req = valid_api_request();
        req.requested_run.run_id = "paper-pm-wire".into();
        req.requested_run.data_clients = vec![ApiDataClientInputV1 {
            client_id: "polymarket-md".into(),
            venue: "polymarket".into(),
            product: "prediction".into(),
            environment: None,
            instruments: vec!["0x7ad403c3508f8e3912940fd1a913f227591145ca0614074208e0b962d5fcc422-16040015440196279900485035793550429453516625694844857319147506590755961451627.POLYMARKET".into()],
            subscriptions: vec!["quotes".into(), "trades".into(), "book_deltas".into()],
            credential_reference_id: None,
            polymarket_discovery: Some(PolymarketDiscoverySpec {
                event_slugs: vec!["presidential-election-winner-2028".into()],
                market_slugs: Vec::new(),
                updown: Some(PolymarketUpDownSpec {
                    assets: vec!["btc".into()],
                    interval_mins: 5,
                    periods: 3,
                    start_offset_periods: 0,
                }),
                series_ids: vec![10192],
            }),
        }];
        req.requested_run.execution.client_id = "polymarket-paper".into();
        req.requested_run.execution.venue = "polymarket".into();
        req.requested_run.execution.product = "prediction".into();
        req.requested_run.execution.account_binding_id = "paper:polymarket".into();

        let submission = req.into_validated_submission().unwrap();
        assert_eq!(submission.spec.data_clients[0].venue, Venue::Polymarket);
        assert_eq!(submission.spec.data_clients[0].product, Product::Prediction);
        assert!(
            submission.spec.data_clients[0]
                .subscriptions
                .contains(&DataSubscription::BookDeltas)
        );
        let envelope = submission
            .to_worker_start_envelope("cmd-pm-1", 1, 9_999, Vec::new())
            .unwrap();
        let validated = envelope.into_validated_command().unwrap();
        match validated.action {
            ValidatedWorkerAction::StartPaperRun { spec, .. } => {
                assert_eq!(spec.data_clients[0].venue, Venue::Polymarket);
                assert_eq!(
                    spec.data_clients[0]
                        .polymarket_discovery
                        .as_ref()
                        .unwrap()
                        .event_slugs,
                    ["presidential-election-winner-2028"]
                );
            }
            other => panic!("expected StartPaperRun, got {other:?}"),
        }
    }
}
