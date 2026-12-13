//! Core domain types shared across MountainSea modules.

pub mod config;
mod run;
mod run_spec;

pub use run::{RunId, RunState, StateTransitionError, StrategyRef, TradingProfile};
pub use run_spec::RunSpec;
pub use run_spec::{
    AccountBinding, ClientId, DataClientSpec, DataEnvironment, DataSubscription, ExecutionMode,
    ExecutionSpec, InstrumentId, MarketDataProfile, Product, RunKind, SecretRef, SpecHash, Venue,
};
