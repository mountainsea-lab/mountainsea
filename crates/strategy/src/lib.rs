//! Stable platform strategy contract, independent of a specific runtime.

use mountainsea_core::{RunSpec, StrategyRef};
use serde_json::{Value, json};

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

#[derive(Debug, Default)]
pub struct SmokeExecTester {
    configured_for: Option<mountainsea_core::RunId>,
}

impl Strategy for SmokeExecTester {
    fn descriptor(&self) -> StrategyDescriptor {
        StrategyDescriptor {
            reference: StrategyRef {
                key: "smoke.exec-tester".into(),
                version: "1.0.0".into(),
            },
            parameter_schema_version: 1,
        }
    }

    fn validate_parameters(&self, parameters: &Value) -> Result<(), StrategyError> {
        if parameters == &json!({}) {
            Ok(())
        } else {
            Err(StrategyError::InvalidParameters(
                "schema v1 accepts no parameters".into(),
            ))
        }
    }

    fn configure(&mut self, run: &RunSpec, parameters: Value) -> Result<(), StrategyError> {
        if run.strategy != self.descriptor().reference
            || run.trading_profile != mountainsea_core::TradingProfile::Paper
        {
            return Err(StrategyError::IncompatibleRun(
                "smoke.exec-tester 1.0.0 requires a matching Paper run".into(),
            ));
        }
        self.validate_parameters(&parameters)?;
        self.configured_for = Some(run.run_id.clone());
        Ok(())
    }
}

pub fn static_strategy(key: &str, version: &str) -> Result<Box<dyn Strategy>, StrategyError> {
    if key == "smoke.exec-tester" && version == "1.0.0" {
        Ok(Box::<SmokeExecTester>::default())
    } else {
        Err(StrategyError::IncompatibleRun(
            "strategy key or version is not statically registered".into(),
        ))
    }
}

#[cfg(test)]
mod task6_tests;
