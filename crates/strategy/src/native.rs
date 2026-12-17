//! Native Nautilus Rust strategy hosting contracts (opt-in behind feature `nautilus`).
//!
//! Custom strategies in [`crate::strategies`] implement Nautilus's native `Strategy` + `DataActor`
//! traits directly (via `nautilus_strategy!`) and are registered as concrete Rust types into
//! `LiveNode` or `BacktestEngine` through [`NativeStrategyRegistrar`]. This matches Nautilus's
//! concrete-type `ActorRegistry` dispatch without introducing a parallel strategy DSL.

use std::fmt::Debug;

use mountainsea_core::DataSubscription;
use nautilus_common::{actor::DataActorNative, component::Component};
use nautilus_model::{
    data::BarType,
    identifiers::{ClientId, InstrumentId, StrategyId},
};
use nautilus_trading::strategy::{Strategy as NautilusStrategy, StrategyNative};
use serde_json::Value;

/// Immutable runtime launch context supplied by MountainSea when instantiating a native Nautilus
/// custom strategy for either Backtest or Paper/Live execution.
#[derive(Clone, Debug)]
pub struct NativeStrategyLaunchContext {
    pub strategy_id: StrategyId,
    pub client_id: Option<ClientId>,
    pub instruments: Vec<InstrumentId>,
    pub subscriptions: Vec<DataSubscription>,
    pub bar_types: Vec<BarType>,
    pub parameters: Value,
}

/// Concrete-type strategy registration bridge implemented by MountainSea's `LiveNode` and
/// `BacktestEngine` hosts in `mountainsea-nautilus`.
pub trait NativeStrategyRegistrar {
    fn register_strategy<T>(&mut self, strategy: T) -> anyhow::Result<()>
    where
        T: NautilusStrategy + StrategyNative + DataActorNative + Component + Debug + 'static;
}
