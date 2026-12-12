//! Core domain types shared across MountainSea modules.

mod run;

pub use run::{RunId, RunSpec, RunState, StateTransitionError, StrategyRef, TradingProfile};
