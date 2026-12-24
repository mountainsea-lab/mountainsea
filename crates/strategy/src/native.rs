//! Native Nautilus Rust strategy hosting contracts (opt-in behind feature `nautilus`).
//!
//! Custom strategies in [`crate::strategies`] implement Nautilus's native `Strategy` + `DataActor`
//! traits directly (via `nautilus_strategy!`) and are registered as concrete Rust types into
//! `LiveNode` or `BacktestEngine` through [`NativeStrategyRegistrar`]. This matches Nautilus's
//! concrete-type `ActorRegistry` dispatch without introducing a parallel strategy DSL.

use std::{
    fmt::Debug,
    sync::{Arc, Mutex},
};

use mountainsea_core::DataSubscription;
use nautilus_common::{actor::DataActorNative, component::Component};
use nautilus_model::{
    data::BarType,
    identifiers::{ClientId, InstrumentId, StrategyId},
};
use nautilus_trading::strategy::{Strategy as NautilusStrategy, StrategyNative};
use serde_json::Value;

#[derive(Debug, Default)]
struct StrategyMetricsState {
    version: u64,
    latest: Option<Value>,
}

/// Thread-safe, market-agnostic slot allowing native strategies to publish lightweight JSON
/// diagnostic snapshots (`strategy_metrics`) observed by the runtime telemetry loop without
/// blocking the Nautilus event loop.
#[derive(Clone, Debug, Default)]
pub struct StrategyMetricsSink {
    state: Arc<Mutex<StrategyMetricsState>>,
}

impl StrategyMetricsSink {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Publishes the latest strategy diagnostic JSON payload.
    pub fn publish(&self, metrics: Value) {
        if let Ok(mut guard) = self.state.lock() {
            guard.latest = Some(metrics);
            guard.version = guard.version.saturating_add(1);
        }
    }

    /// Returns the most recently published strategy metrics, if any.
    #[must_use]
    pub fn snapshot(&self) -> Option<Value> {
        self.state
            .lock()
            .ok()
            .and_then(|guard| guard.latest.clone())
    }

    /// Returns `Some(latest)` only when a newer publication occurred since `last_seen_version`,
    /// advancing `last_seen_version` in place.
    #[must_use]
    pub fn snapshot_if_changed(&self, last_seen_version: &mut u64) -> Option<Option<Value>> {
        let guard = self.state.lock().ok()?;
        if guard.version == *last_seen_version {
            return None;
        }
        *last_seen_version = guard.version;
        Some(guard.latest.clone())
    }
}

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
    pub metrics_sink: Option<StrategyMetricsSink>,
}

/// Concrete-type strategy registration bridge implemented by MountainSea's `LiveNode` and
/// `BacktestEngine` hosts in `mountainsea-nautilus`.
pub trait NativeStrategyRegistrar {
    fn register_strategy<T>(&mut self, strategy: T) -> anyhow::Result<()>
    where
        T: NautilusStrategy + StrategyNative + DataActorNative + Component + Debug + 'static;
}
