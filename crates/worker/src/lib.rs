//! Worker process role metadata and reusable Open-Core worker CLI entrypoints.
//! Runtime processes remain separate.

pub mod backtest_cli;
#[cfg(feature = "paper-live-node")]
pub mod bootstrap;
pub mod secrets;
#[cfg(feature = "paper-live-node")]
pub mod trading_cli;

pub use backtest_cli::{run_backtest_worker_args, run_backtest_worker_from_env};
#[cfg(any(feature = "binance-usdm-data", feature = "paper-live-node"))]
pub use mountainsea_trading::{Capability, CapabilitySet, compiled_capabilities};
#[cfg(feature = "paper-live-node")]
pub use trading_cli::{run_trading_worker_args, run_trading_worker_from_env};

#[cfg(all(test, feature = "paper-live-node"))]
mod task6_tests;

#[cfg(all(test, feature = "paper-live-node"))]
mod task7_tests;

#[cfg(all(test, feature = "paper-live-node"))]
mod task5_tests;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkerRole {
    Backtest,
    Trading,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backtest_and_trading_are_distinct_process_roles() {
        assert_ne!(WorkerRole::Backtest, WorkerRole::Trading);
    }
}
