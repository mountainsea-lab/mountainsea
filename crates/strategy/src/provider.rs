//! Compile-time Open-Core extension point for external strategy registries.
//!
//! External private runtimes (e.g. `mountainsea-alpha`) link `mountainsea-*` crates as normal
//! Cargo dependencies and call [`install_external_provider`] once at process startup—zero dynamic
//! library loading, zero `unsafe`, and full compatibility with zero-Nautilus control/CLI builds.

use std::sync::OnceLock;

use serde_json::Value;

use crate::{SignalStrategy, Strategy, StrategyError, StrategyMetadataV1};

/// External strategy provider registered once at process startup via [`install_external_provider`].
pub trait ExternalStrategyProvider: Send + Sync {
    /// Additional strategy metadata descriptors exposed through `/v1/strategies`.
    fn metadata_catalog(&self) -> Vec<StrategyMetadataV1> {
        Vec::new()
    }

    /// Returns `true` when `(key, version)` identifies an external native Nautilus strategy.
    fn is_native_strategy(&self, _key: &str, _version: &str) -> bool {
        false
    }

    /// Resolves the zero-Nautilus metadata/validation facade for an external strategy.
    ///
    /// Return `Ok(None)` when `(key, version)` is not owned by this provider.
    fn static_strategy(
        &self,
        _key: &str,
        _version: &str,
    ) -> Result<Option<Box<dyn Strategy>>, StrategyError> {
        Ok(None)
    }

    /// Resolves and validates an external shared [`SignalStrategy`].
    ///
    /// Return `Ok(None)` when `(key, version)` is not owned by this provider.
    fn static_signal_strategy(
        &self,
        _key: &str,
        _version: &str,
        _parameters: &Value,
    ) -> Result<Option<Box<dyn SignalStrategy>>, StrategyError> {
        Ok(None)
    }
}

static EXTERNAL_PROVIDER: OnceLock<Box<dyn ExternalStrategyProvider>> = OnceLock::new();

/// Installs the process-wide external strategy provider once at startup.
///
/// Subsequent calls return `Err` without replacing the already installed provider.
pub fn install_external_provider(
    provider: Box<dyn ExternalStrategyProvider>,
) -> Result<(), &'static str> {
    EXTERNAL_PROVIDER
        .set(provider)
        .map_err(|_| "external strategy provider is already installed")
}

/// Returns the installed external strategy provider, if any.
#[must_use]
pub fn external_provider() -> Option<&'static dyn ExternalStrategyProvider> {
    EXTERNAL_PROVIDER.get().map(Box::as_ref)
}
