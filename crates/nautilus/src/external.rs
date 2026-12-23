//! Compile-time Open-Core native Nautilus strategy provider hook.
//!
//! Enables external private runtimes to register concrete native Nautilus `Strategy` types
//! across Backtest, Live/Paper, and dry-run validation hosts with zero `unsafe` and zero DLL ABI.

use std::{fmt::Debug, sync::OnceLock};

use mountainsea_strategy::{
    NativeStrategyLaunchContext, NativeStrategyRegistrar, StrategyError,
};
use nautilus_common::{actor::DataActorNative, component::Component};
use nautilus_trading::strategy::{Strategy as NautilusStrategy, StrategyNative};

/// Finite host enum bridging concrete Nautilus strategy registration into `ExternalNativeStrategyProvider`.
pub enum NativeRegistrarHost<'a> {
    DryRun,
    #[cfg(feature = "backtest-engine")]
    Backtest(&'a mut crate::backtest::BacktestEngineStrategyRegistrar<'a>),
    #[cfg(feature = "paper-live-node")]
    Live(&'a mut crate::runtime::LiveNodeStrategyRegistrar<'a>),
    #[doc(hidden)]
    _Marker(std::marker::PhantomData<&'a ()>),
}

impl NativeRegistrarHost<'_> {
    /// Registers a concrete native Nautilus strategy into the active host.
    pub fn register_strategy<T>(&mut self, strategy: T) -> anyhow::Result<()>
    where
        T: NautilusStrategy + StrategyNative + DataActorNative + Component + Debug + 'static,
    {
        match self {
            Self::DryRun => {
                let _ = strategy;
                Ok(())
            }
            #[cfg(feature = "backtest-engine")]
            Self::Backtest(registrar) => registrar.register_strategy(strategy),
            #[cfg(feature = "paper-live-node")]
            Self::Live(registrar) => registrar.register_strategy(strategy),
            Self::_Marker(_) => Ok(()),
        }
    }
}

/// External native Nautilus strategy provider registered once at process startup.
pub trait ExternalNativeStrategyProvider: Send + Sync {
    /// Instantiates and registers an external native Nautilus strategy into `host`.
    ///
    /// Returns `Ok(true)` if matched and registered, or `Ok(false)` if not owned by this provider.
    fn register_native_strategy(
        &self,
        key: &str,
        version: &str,
        ctx: NativeStrategyLaunchContext,
        host: &mut NativeRegistrarHost<'_>,
    ) -> Result<bool, StrategyError>;
}

static EXTERNAL_NATIVE_PROVIDER: OnceLock<Box<dyn ExternalNativeStrategyProvider>> =
    OnceLock::new();

/// Installs the process-wide external native Nautilus strategy provider once at startup.
pub fn install_external_native_provider(
    provider: Box<dyn ExternalNativeStrategyProvider>,
) -> Result<(), &'static str> {
    EXTERNAL_NATIVE_PROVIDER
        .set(provider)
        .map_err(|_| "external native strategy provider is already installed")
}

/// Delegates native strategy registration to the installed external provider, if any.
pub(crate) fn register_external_native_strategy(
    key: &str,
    version: &str,
    ctx: NativeStrategyLaunchContext,
    host: &mut NativeRegistrarHost<'_>,
) -> Result<bool, StrategyError> {
    let Some(provider) = EXTERNAL_NATIVE_PROVIDER.get() else {
        return Ok(false);
    };
    provider.register_native_strategy(key, version, ctx, host)
}
