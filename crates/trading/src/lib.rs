//! Paper/live trading runtime orchestration boundary.

use mountainsea_core::{RunId, TradingProfile};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TradingRequest {
    pub run_id: RunId,
    pub profile: TradingProfile,
}
