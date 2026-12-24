//! Custom native Nautilus strategy modules and central static registry.
//!
//! To add a new custom strategy:
//! 1. Create `crates/strategy/src/strategies/<my_strategy>.rs` containing:
//!    - Always-compiled parameter schema & validation struct (zero Nautilus dependencies).
//!    - `#[cfg(feature = "nautilus")]` native Nautilus `Strategy` + `DataActor` struct using
//!      `nautilus_strategy!`.
//! 2. Register its metadata entry in [`is_native_strategy`] / [`static_native_strategy`]
//!    and its concrete Nautilus constructor in [`register_native_strategy`].

pub mod native_bar_ema;
pub mod native_ewo_lambo;
pub mod native_polymarket_quote_mm;

pub use native_bar_ema::{
    NATIVE_BAR_EMA_KEY, NATIVE_BAR_EMA_VERSION, NativeBarEmaParameters, NativeBarEmaSpec,
};
pub use native_ewo_lambo::{
    EwoLamboParameters, EwoLamboPreset, NATIVE_EWO_LAMBO_KEY, NATIVE_EWO_LAMBO_VERSION,
    NativeEwoLamboSpec,
};
pub use native_polymarket_quote_mm::{
    NATIVE_POLYMARKET_QUOTE_MM_KEY, NATIVE_POLYMARKET_QUOTE_MM_VERSION,
    NativePolymarketQuoteMmSpec, PolymarketEntryOrderType, PolymarketQuoteDecision,
    PolymarketQuoteMmParameters, ValidatedPolymarketQuoteMmConfig, evaluate_polymarket_quote,
};

#[cfg(feature = "nautilus")]
pub use native_bar_ema::NativeBarEmaStrategy;
#[cfg(feature = "nautilus")]
pub use native_ewo_lambo::NativeEwoLamboStrategy;
#[cfg(feature = "nautilus")]
pub use native_polymarket_quote_mm::NativePolymarketQuoteMmStrategy;

use serde_json::Value;

use crate::{Strategy, StrategyError};

#[cfg(feature = "nautilus")]
use crate::native::{NativeStrategyLaunchContext, NativeStrategyRegistrar};

/// Returns `true` when `(key, version)` identifies a statically registered native Nautilus
/// custom strategy under [`crate::strategies`] or an installed [`crate::ExternalStrategyProvider`].
#[must_use]
pub fn is_native_strategy(key: &str, version: &str) -> bool {
    matches!(
        (key, version),
        (NATIVE_BAR_EMA_KEY, NATIVE_BAR_EMA_VERSION)
            | (NATIVE_EWO_LAMBO_KEY, NATIVE_EWO_LAMBO_VERSION)
            | (
                NATIVE_POLYMARKET_QUOTE_MM_KEY,
                NATIVE_POLYMARKET_QUOTE_MM_VERSION
            )
    ) || crate::external_provider()
        .is_some_and(|provider| provider.is_native_strategy(key, version))
}

/// Resolves the zero-Nautilus metadata/validation wrapper for a native custom strategy.
pub fn static_native_strategy(
    key: &str,
    version: &str,
) -> Result<Box<dyn Strategy>, StrategyError> {
    match (key, version) {
        (NATIVE_BAR_EMA_KEY, NATIVE_BAR_EMA_VERSION) => Ok(Box::<NativeBarEmaSpec>::default()),
        (NATIVE_EWO_LAMBO_KEY, NATIVE_EWO_LAMBO_VERSION) => {
            Ok(Box::<NativeEwoLamboSpec>::default())
        }
        (NATIVE_POLYMARKET_QUOTE_MM_KEY, NATIVE_POLYMARKET_QUOTE_MM_VERSION) => {
            Ok(Box::<NativePolymarketQuoteMmSpec>::default())
        }
        _ => {
            if let Some(provider) = crate::external_provider()
                && provider.is_native_strategy(key, version)
                && let Some(spec) = provider.static_strategy(key, version)?
            {
                return Ok(spec);
            }
            Err(StrategyError::IncompatibleRun(
                "native strategy key or version is not statically registered".into(),
            ))
        }
    }
}

/// Validates parameters for a registered native custom strategy without requiring Nautilus types.
pub fn validate_native_strategy_parameters(
    key: &str,
    version: &str,
    parameters: &Value,
) -> Result<(), StrategyError> {
    let spec = static_native_strategy(key, version)?;
    spec.validate_parameters(parameters)
}

/// Instantiates a concrete native Nautilus strategy and registers it directly into `registrar`
/// (`LiveNode` or `BacktestEngine`).
///
/// Returns `Ok(true)` if a native strategy was matched and registered, or `Ok(false)` if
/// `(key, version)` is not a native strategy.
#[cfg(feature = "nautilus")]
pub fn register_native_strategy<R: NativeStrategyRegistrar>(
    key: &str,
    version: &str,
    ctx: NativeStrategyLaunchContext,
    registrar: &mut R,
) -> Result<bool, StrategyError> {
    match (key, version) {
        (NATIVE_BAR_EMA_KEY, NATIVE_BAR_EMA_VERSION) => {
            let strategy = NativeBarEmaStrategy::from_launch_context(ctx)?;
            registrar
                .register_strategy(strategy)
                .map_err(|err| StrategyError::IncompatibleRun(err.to_string()))?;
            Ok(true)
        }
        (NATIVE_EWO_LAMBO_KEY, NATIVE_EWO_LAMBO_VERSION) => {
            let strategy = NativeEwoLamboStrategy::from_launch_context(ctx)?;
            registrar
                .register_strategy(strategy)
                .map_err(|err| StrategyError::IncompatibleRun(err.to_string()))?;
            Ok(true)
        }
        (NATIVE_POLYMARKET_QUOTE_MM_KEY, NATIVE_POLYMARKET_QUOTE_MM_VERSION) => {
            let strategy = NativePolymarketQuoteMmStrategy::from_launch_context(ctx)?;
            registrar
                .register_strategy(strategy)
                .map_err(|err| StrategyError::IncompatibleRun(err.to_string()))?;
            Ok(true)
        }
        _ => Ok(false),
    }
}
