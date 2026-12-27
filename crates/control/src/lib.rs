//! Control-plane application ports, persistent run registry, audit log, and command contracts.

use mountainsea_core::{RunId, RunSpec, RunState, config::ConfigError};
use serde::{Deserialize, Serialize};

pub mod audit;
pub mod http;
pub mod http_client;
pub mod log_file;
pub mod service;
#[cfg(feature = "sqlite")]
pub mod sqlite;
pub mod store;
pub mod telemetry;
pub mod wire;

pub use audit::{
    AUDIT_SCHEMA_VERSION_V1, AuditEventDraft, AuditEventKind, AuditEventV1, AuditLog, AuditQuery,
    InMemoryAuditLog, JsonlAuditLog,
};
pub use http::{
    ApiApproveLiveRunRequestV1, ApiClaimLiveStartRequestV1, ApiClaimLiveStartResponseV1,
    ApiClaimTradingStartRequestV1, ApiClaimTradingStartResponseV1, ApiClaimedTradingStartV1,
    ApiErrorResponseV1, ApiPaperOutcomeRequestV1, ApiRuntimeCommandAckRequestV1,
    ApiRuntimeControlRequestV1, ApiStopRunRequestV1, ApiSubmitBacktestRequestV1,
    ApiWorkerHeartbeatRequestV1, ApiWorkerStateRequestV1, ApiWorkerTelemetryRequestV1,
    ControlHttpConfig, ControlHttpHandle, ControlHttpServer,
};
pub use http_client::{ControlHttpClient, RemoteTelemetryView};
pub use log_file::{
    DEFAULT_CONTROL_LOG_MAX_BACKUPS, DEFAULT_CONTROL_LOG_MAX_SIZE_MB, RotatingFileLog,
};
pub use service::{
    ApproveLiveRunCommand, BacktestOutcomeProjection, ClaimedBacktestJob, ClaimedLiveCommand,
    ClaimedPaperCommand, ClaimedRuntimeCommand, ClaimedStopCommand, ClaimedVenueCommand, Clock,
    DEFAULT_COMMAND_TTL_MS, FixedClock, LocalRunControl, PaperOutcomeProjection,
    PaperTelemetryProjection, RuntimeCommandAck, RuntimeControlAccepted, RuntimeControlCommand,
    StopRunAccepted, StopRunCommand, SubmitBacktestCommand, SubmitRunResult, SystemClock,
    WorkerHeartbeatCommand, WorkerHeartbeatResult, WorkerStateProjection,
};
#[cfg(feature = "sqlite")]
pub use sqlite::{
    SQLITE_MIGRATIONS, SqliteAuditLog, SqliteControlDatabase, SqliteRunStore, SqliteTelemetryStore,
};
pub use store::{
    BACKTEST_PROTOCOL_VERSION_V1, BacktestJobCommandV1, BacktestOutcomeRecord,
    CONTROL_STATE_SCHEMA_VERSION_V1, CommandOutboxEntry, ControlStateSnapshot,
    DEFAULT_WORKER_LEASE_TTL_MS, DesiredRunState, IdempotencyEntry, IdempotencyOperation,
    InMemoryRunStore, JsonFileRunStore, MAX_LIVE_APPROVAL_TTL_MS, MAX_WORKER_LEASE_TTL_MS,
    MIN_LIVE_APPROVAL_TTL_MS, MIN_WORKER_LEASE_TTL_MS, OutboxCommandStatus, OutboxPayload,
    PaperOutcomeRecord, RunRecord, RunStore, StoredRunSpec, WorkerLeaseV1,
};
pub use telemetry::{
    ControlAccountSnapshot, ControlEquitySampleRecord, ControlFillRecord, ControlOrderEventRecord,
    ControlPositionSnapshot, ControlTelemetrySummary, EQUITY_HEARTBEAT_INTERVAL_MS,
    EquitySampleInput, FillEventInput, InMemoryTelemetryStore, JsonlTelemetryStore,
    OrderEventInput, TELEMETRY_SCHEMA_VERSION_V1, TelemetryQuery, TelemetryStore,
};
pub use wire::{
    API_SCHEMA_VERSION_V1, ApiDataClientInputV1, ApiExecutionInputV1, ApiPaperExecutionInputV1,
    ApiRunInputV1, ApiStrategyRefV1, ApiSubmitRunRequestV1, LiveApprovalRecordV1,
    LiveApprovalValidationError, RuntimeControlAction, ValidatedApiSubmission,
    ValidatedWorkerAction, ValidatedWorkerCommand, WORKER_PROTOCOL_VERSION_V1,
    WORKER_SPEC_SCHEMA_VERSION_V1, WireMappingError, WorkerCommandEnvelopeV1, WorkerCommandV1,
    WorkerRunSpecV1, WorkerStopPolicyV1, map_api_submit_request_v1, map_worker_command_envelope_v1,
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StartRunCommand {
    pub idempotency_key: String,
    pub generation: u64,
    pub spec: RunSpec,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StartRunAccepted {
    pub run_id: RunId,
    pub generation: u64,
}

/// Persistence and dispatch are ports. Implementations must make repeated
/// idempotency keys return the original accepted run instead of duplicating it.
pub trait RunControl: Send + Sync {
    fn start(&self, command: StartRunCommand) -> Result<StartRunAccepted, ControlError>;
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ControlError {
    #[error("idempotency key must not be empty")]
    EmptyIdempotencyKey,
    #[error("run command was rejected: {0}")]
    Rejected(String),
    #[error("idempotency key conflict for run {run_id}")]
    IdempotencyConflict { run_id: String },
    #[error("active run already exists: {run_id}")]
    RunAlreadyExists { run_id: String },
    #[error("run not found: {run_id}")]
    RunNotFound { run_id: String },
    #[error("stale generation for run {run_id}: expected {expected}, got {got}")]
    StaleGeneration {
        run_id: String,
        expected: u64,
        got: u64,
    },
    #[error("worker lease conflict for run {run_id}: active holder is {holder}")]
    WorkerLeaseConflict { run_id: String, holder: String },
    #[error("live execution approval is required for run {run_id}")]
    LiveApprovalRequired { run_id: String },
    #[error("live execution approval has expired for run {run_id}")]
    LiveApprovalExpired { run_id: String },
    #[error("live execution approval does not match run/generation/spec_hash for {run_id}")]
    ApprovalSpecMismatch { run_id: String },
    #[error("spec hash mismatch for run {run_id}")]
    SpecHashMismatch { run_id: String },
    #[error("invalid run state transition for {run_id}: {from:?} -> {to:?}")]
    InvalidStateTransition {
        run_id: String,
        from: RunState,
        to: RunState,
    },
    #[error("wire mapping failed: {0}")]
    Wire(#[from] WireMappingError),
    #[error("static validation failed: {0}")]
    Validation(#[from] ConfigError),
    #[error("control persistence error: {0}")]
    Storage(String),
}
