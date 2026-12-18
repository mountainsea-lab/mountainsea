//! Core domain types shared across MountainSea modules.

mod backtest_spec;
mod catalog_manifest;
pub mod config;
mod run;
mod run_spec;

pub use backtest_spec::{
    BacktestAccountType, BacktestBookType, BacktestDataFormat, BacktestDataSourceSpec,
    BacktestInstrumentSpec, BacktestOmsType, BacktestRunSpec, BacktestVenueSpec, CatalogDataFamily,
};
pub use catalog_manifest::{
    CANONICAL_PARQUET_LAYOUT_V1, CaptureWindowSummaryV1, DATASET_MANIFEST_SCHEMA_VERSION_V1,
    DatasetFileEntryV1, DatasetManifestV1,
};
pub use run::{RunId, RunState, StateTransitionError, StrategyRef, TradingProfile};
pub use run_spec::RunSpec;
pub use run_spec::{
    AccountBinding, AllowedSides, BarInterval, ClientId, DataClientSpec, DataEnvironment,
    DataSubscription, ExecutionMode, ExecutionSpec, InstrumentId, MarketDataProfile, Product,
    RiskLimitsSpec, RunKind, SecretRef, SpecHash, Venue, empty_strategy_parameters,
    is_canonical_binance_usdm_instrument, resolve_risk_limits,
};
