//! Unified native Nautilus strategy `native.ewo-lambo@1.0.0`.
//!
//! Consolidates the core trading logic of both Python reference strategies (`s1.py` / `ls` and
//! `s2.py` / `lsdca`) with dead/duplicate code removed, parameterized via `[strategy.parameters]`
//! presets (`ls_atr` | `ls_dca`) + fine-grained overrides (timeframes, internal higher-TF bar
//! aggregation, entry offset mode, signal exit, trailing/ATR/equity stop-loss, DCA safety orders,
//! and optional short leg).

pub mod engine;
#[cfg(feature = "nautilus")]
pub mod nautilus;
pub mod params;

#[cfg(test)]
mod tests;

use mountainsea_core::{DataSubscription, RunId, RunSpec, StrategyRef, TradingProfile};
use serde_json::Value;

use crate::{Strategy, StrategyDescriptor, StrategyError};

pub use engine::{
    EwoLamboAction, InstrumentEngine, InstrumentPositionSnapshot, InstrumentStatusSnapshot,
    PortfolioContext, TrackedSide,
};
#[cfg(feature = "nautilus")]
pub use nautilus::NativeEwoLamboStrategy;
pub use params::{
    EntryOffsetMode, EwoLamboDcaParams, EwoLamboEntryParams, EwoLamboLongExitParams,
    EwoLamboParameters, EwoLamboPreset, EwoLamboShortParams, EwoLamboSignalExitParams,
    EwoLamboSizingParams, TrailingMode,
};

pub const NATIVE_EWO_LAMBO_KEY: &str = "native.ewo-lambo";
pub const NATIVE_EWO_LAMBO_VERSION: &str = "1.0.0";

/// Zero-Nautilus metadata and static validation facade for `native.ewo-lambo@1.0.0`.
#[derive(Debug, Default)]
pub struct NativeEwoLamboSpec {
    configured_for: Option<RunId>,
}

impl Strategy for NativeEwoLamboSpec {
    fn descriptor(&self) -> StrategyDescriptor {
        StrategyDescriptor {
            reference: StrategyRef {
                key: NATIVE_EWO_LAMBO_KEY.into(),
                version: NATIVE_EWO_LAMBO_VERSION.into(),
            },
            parameter_schema_version: 1,
        }
    }

    fn validate_parameters(&self, parameters: &Value) -> Result<(), StrategyError> {
        let _ = EwoLamboParameters::parse_and_validate(parameters)?;
        Ok(())
    }

    fn configure(&mut self, run: &RunSpec, parameters: Value) -> Result<(), StrategyError> {
        if run.strategy != self.descriptor().reference
            || !matches!(
                run.trading_profile,
                TradingProfile::Backtest | TradingProfile::Paper | TradingProfile::Live
            )
        {
            return Err(StrategyError::IncompatibleRun(
                "native.ewo-lambo 1.0.0 supports Backtest, Paper, and Live runs".into(),
            ));
        }
        let parsed = EwoLamboParameters::parse_and_validate(&parameters)?;
        if !run.data_clients.is_empty() {
            let has_base = run.data_clients.iter().any(|client| {
                client
                    .subscriptions
                    .contains(&DataSubscription::Bars(parsed.base_timeframe))
            });
            if !has_base {
                return Err(StrategyError::IncompatibleRun(format!(
                    "native.ewo-lambo requires data subscription bars:{}",
                    parsed.base_timeframe.as_str()
                )));
            }
            if !parsed.use_internal_bar_aggregation {
                let has_higher = run.data_clients.iter().any(|client| {
                    client
                        .subscriptions
                        .contains(&DataSubscription::Bars(parsed.higher_timeframe))
                });
                if !has_higher {
                    return Err(StrategyError::IncompatibleRun(format!(
                        "native.ewo-lambo with use_internal_bar_aggregation=false requires bars:{}",
                        parsed.higher_timeframe.as_str()
                    )));
                }
            }
        }
        self.configured_for = Some(run.run_id.clone());
        Ok(())
    }
}
