//! Nautilus boundary: feature-gated static builders and typed config mappings.

use mountainsea_core::TradingProfile;

#[cfg(feature = "backtest-engine")]
mod backtest;
mod builders;
mod capabilities;
#[cfg(feature = "parquet-catalog")]
mod catalog;
#[cfg(any(feature = "paper-live-node", feature = "backtest-engine"))]
pub mod external;
#[cfg(feature = "paper-live-node")]
mod logging;
#[cfg(feature = "paper-live-node")]
mod node;
#[cfg(feature = "paper-live-node")]
mod observed_client;
#[cfg(any(feature = "paper-live-node", feature = "backtest-engine"))]
mod observer;
#[cfg(feature = "paper-live-node")]
mod readiness;
#[cfg(any(feature = "paper-live-node", feature = "backtest-engine"))]
mod risk_guard;
#[cfg(feature = "paper-live-node")]
mod runtime;
#[cfg(any(feature = "paper-live-node", feature = "backtest-engine"))]
mod shared_strategy;
#[cfg(feature = "paper-live-node")]
mod smoke;
#[cfg(feature = "paper-live-node")]
mod telemetry;

#[cfg(feature = "backtest-engine")]
pub use backtest::{
    BacktestEngineError, BacktestExecutionOutput, build_backtest_instrument, load_bars_csv,
    load_quote_ticks_csv, parse_bars_csv, parse_quote_ticks_csv, run_backtest_from_spec,
    run_backtest_with_bar_and_funding_snapshots, run_backtest_with_bar_snapshots,
    run_backtest_with_bars, run_backtest_with_multi_instrument_bars,
    run_backtest_with_multi_instrument_order_book_deltas, run_backtest_with_order_book_deltas,
    run_backtest_with_quotes,
};
pub use builders::{
    BuiltDataClient, BuiltSimulatedExecutionClient, BuiltVenueExecutionClient, DataProxyUrl,
    DataTransportOptions, LiveExecutionCredentials, PolymarketExecutionCredentials,
    PolymarketWalletSignatureType, PolymarketWalletSignerType, VenueExecutionCredentials,
    build_binance_live_execution_client, build_binance_venue_execution_client, build_data_client,
    build_data_client_with_transport, build_paper_execution_client,
    build_polymarket_live_execution_client, from_nautilus_bar_specification,
    map_account_binding_to_nautilus_id, map_polymarket_account_binding_to_nautilus_id,
    to_nautilus_bar_specification, to_nautilus_bar_type,
};
pub use capabilities::{Capability, CapabilityInfo, CapabilitySet, compiled_capabilities};
#[cfg(feature = "parquet-catalog")]
pub use catalog::{
    CatalogError, CatalogImportRequest, import_csv_to_parquet_catalog, inspect_parquet_catalog,
    run_backtest_from_parquet_catalog,
};
#[cfg(any(feature = "paper-live-node", feature = "backtest-engine"))]
pub use external::{
    ExternalNativeStrategyProvider, NativeRegistrarHost, install_external_native_provider,
};
#[cfg(feature = "paper-live-node")]
pub use logging::RuntimeLoggingOptions;
#[cfg(feature = "paper-live-node")]
pub use nautilus_common::live::get_runtime as get_nautilus_runtime;
#[cfg(feature = "backtest-engine")]
pub use nautilus_model::data::OrderBookDeltas;
#[cfg(feature = "paper-live-node")]
pub use node::{
    PaperClientBuild, PaperNodeRegistrations, TradingNodeRegistrations, assemble_paper_node,
    build_live_clients_for_venue_with_transport, build_live_clients_with_transport,
    build_paper_clients, build_paper_clients_with_transport,
    build_venue_paper_clients_with_transport,
};
#[cfg(feature = "paper-live-node")]
pub use observed_client::{
    DataConnectionObserver, DataConnectionOutcome, DynamicSymbolConfigSync,
    ExecutionConnectionOutcome, ExecutionLifecycleObserver, ObservedDataClientFactory,
    ObservedExecutionClientFactory, PositionModeMismatchError, PositionModeProbe,
    ReconciliationOutcome, StartupExternalClaimProbe, SymbolConfigApplier,
    extract_binance_usdm_raw_symbol, parse_binance_usdm_claim_instrument_id,
    verify_binance_position_mode_alignment,
};
#[cfg(any(feature = "paper-live-node", feature = "backtest-engine"))]
pub use observer::{MountainSeaRuntimeObserver, NATIVE_STRATEGY_ID, OBSERVER_STRATEGY_ID};
#[cfg(feature = "paper-live-node")]
pub use readiness::{
    PaperObservation, PaperPhase, PaperReadiness, PaperReadinessHandle, ReadinessError,
    ReadinessFailure, ReadinessReport, ReadinessTracker, StrategyReadinessReporter,
};
#[cfg(feature = "paper-live-node")]
pub use risk_guard::{
    CompletedRuntimeCommand, QueuedRuntimeCommand, RuntimeControlCommandKind, RuntimeControlHandle,
    TargetStrategyActions,
};
#[cfg(any(feature = "paper-live-node", feature = "backtest-engine"))]
pub use risk_guard::{
    PlatformRiskGuard, PlatformRiskLimits, PlatformRiskSnapshot, RiskDenial, RiskOrderCheck,
    SharedRiskGuard,
};
#[cfg(feature = "paper-live-node")]
pub use runtime::{
    LiveNodeStrategyRegistrar, PaperControlHooks, PaperNodeCoordinator, PaperRunOutcome,
    PaperShutdownHandle, ReadyCallback, RuntimeControlCallback, ShutdownConfig, StopCallback,
    StopPollCallback, TelemetryCallback, run_paper_node, run_paper_node_with_hooks,
};
#[cfg(any(feature = "paper-live-node", feature = "backtest-engine"))]
pub use shared_strategy::{
    NautilusSharedStrategy, RecordedEquityPoint, RecordedFill, RecordedTradePnl,
    SharedStrategyMetrics,
};
#[cfg(feature = "paper-live-node")]
pub use telemetry::{
    PaperAccountSnapshot, PaperFillEvent, PaperOrderEvent, PaperPositionSnapshot,
    PaperTelemetryDelta, PaperTelemetryHandle, PaperTelemetrySink, PaperTelemetrySnapshot,
};

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum BuilderError {
    #[error("capability {capability} is not compiled; enable feature {required_feature}")]
    FeatureUnavailable {
        capability: &'static str,
        required_feature: &'static str,
    },
    #[error("unsupported client configuration at {path}: {value}")]
    Unsupported {
        path: &'static str,
        value: &'static str,
    },
    #[error("invalid canonical instrument ID for client {client_id}")]
    InvalidInstrument { client_id: String },
    #[error("invalid {adapter} config for client {client_id}")]
    InvalidAdapterConfig {
        client_id: String,
        adapter: &'static str,
    },
    #[error("duplicate client ID in validated run: {0}")]
    DuplicateClientId(String),
    #[error("invalid data proxy URL (only http:// and https:// proxies are supported)")]
    InvalidProxyUrl,
}

#[cfg(test)]
mod tests;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RuntimeSelection {
    pub profile: TradingProfile,
}

impl RuntimeSelection {
    #[must_use]
    pub const fn profile(self) -> TradingProfile {
        self.profile
    }
}
