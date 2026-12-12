//! Backtest runtime orchestration boundary.

use mountainsea_core::RunId;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BacktestRequest {
    pub run_id: RunId,
}
