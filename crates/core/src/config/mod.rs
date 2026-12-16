mod backtest;
mod input;
mod migration;

pub use backtest::{
    BacktestDataFileV1, BacktestFileV1, BacktestInstrumentFileV1, BacktestRiskFileV1,
    BacktestStrategyFileV1, BacktestVenueFileV1, BacktestWindowFileV1,
    canonical_backtest_spec_hash, parse_backtest_run_file_safe, validate_backtest_static,
};
pub use input::{
    ConfigError, LocalRunFileV1, parse_local_run_file, parse_local_run_file_safe, validate_static,
};
pub use migration::canonical_spec_hash;

#[cfg(test)]
mod tests;
