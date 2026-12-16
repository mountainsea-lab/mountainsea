//! Control-plane application ports and command contracts.

use mountainsea_core::{RunId, RunSpec};
use serde::{Deserialize, Serialize};

pub mod wire;
pub use wire::{
    API_SCHEMA_VERSION_V1, ApiDataClientInputV1, ApiPaperExecutionInputV1, ApiRunInputV1,
    ApiStrategyRefV1, ApiSubmitRunRequestV1, ValidatedApiSubmission, ValidatedWorkerAction,
    ValidatedWorkerCommand, WORKER_PROTOCOL_VERSION_V1, WORKER_SPEC_SCHEMA_VERSION_V1,
    WireMappingError, WorkerCommandEnvelopeV1, WorkerCommandV1, WorkerRunSpecV1,
    WorkerStopPolicyV1, map_api_submit_request_v1, map_worker_command_envelope_v1,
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
}
