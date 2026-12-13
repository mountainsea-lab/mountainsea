//! Worker process role metadata. Runtime processes remain separate.

pub mod secrets;

#[cfg(test)]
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
