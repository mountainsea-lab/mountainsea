//! Worker process role metadata. Runtime processes remain separate.

#[cfg(feature = "paper-live-node")]
pub mod bootstrap;
pub mod secrets;

#[cfg(any(feature = "binance-usdm-data", feature = "paper-live-node"))]
pub use mountainsea_trading::{Capability, CapabilitySet, compiled_capabilities};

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
