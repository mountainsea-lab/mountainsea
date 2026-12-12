//! Worker process role metadata. Runtime processes remain separate.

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
