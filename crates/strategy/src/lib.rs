//! Stable platform strategy contract, independent of a specific runtime.

use mountainsea_core::{RunSpec, StrategyRef};
use serde_json::Value;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StrategyDescriptor {
    pub reference: StrategyRef,
    pub parameter_schema_version: u32,
}

/// Strategy implementations are registered statically by the worker.
/// Nautilus-specific strategy adaptation belongs in the runtime adapter.
pub trait Strategy: Send + Sync {
    fn descriptor(&self) -> StrategyDescriptor;

    fn validate_parameters(&self, parameters: &Value) -> Result<(), StrategyError>;

    fn configure(&mut self, run: &RunSpec, parameters: Value) -> Result<(), StrategyError>;
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum StrategyError {
    #[error("unsupported strategy parameters: {0}")]
    InvalidParameters(String),
    #[error("run specification is incompatible: {0}")]
    IncompatibleRun(String),
}
