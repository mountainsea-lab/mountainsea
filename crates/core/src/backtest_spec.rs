use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    BarInterval, InstrumentId, Product, RiskLimitsSpec, RunId, RunKind, StrategyRef,
    TradingProfile, Venue,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BacktestOmsType {
    Netting,
    Hedging,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BacktestAccountType {
    Margin,
    Cash,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BacktestBookType {
    L1Mbp,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BacktestDataFormat {
    QuoteCsv,
    BarCsv,
}

/// Deterministic simulated venue configuration for offline backtests.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BacktestVenueSpec {
    pub venue: Venue,
    pub product: Product,
    pub oms_type: BacktestOmsType,
    pub account_type: BacktestAccountType,
    pub book_type: BacktestBookType,
    /// Explicit starting balance string (e.g. `"10000.00"`).
    pub starting_balance: String,
    /// Explicit settlement/account currency code (e.g. `"USDT"`).
    pub base_currency: String,
    /// Explicit maker fee in basis points (e.g. `"2"` = 0.02%; negative allowed for rebate).
    pub maker_fee_bps: String,
    /// Explicit taker fee in basis points (e.g. `"5"` = 0.05%).
    pub taker_fee_bps: String,
}

/// Explicit instrument definition used to construct deterministic perpetual/instrument contracts
/// for offline backtesting without contacting live venue APIs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BacktestInstrumentSpec {
    pub id: InstrumentId,
    pub raw_symbol: String,
    pub base_currency: String,
    pub quote_currency: String,
    pub settlement_currency: String,
    pub price_precision: u8,
    pub size_precision: u8,
    pub price_increment: String,
    pub size_increment: String,
    pub margin_init: String,
    pub margin_maint: String,
}

/// Historical dataset input reference for offline backtests.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BacktestDataSourceSpec {
    pub format: BacktestDataFormat,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bar_interval: Option<BarInterval>,
}

/// Versioned, serializable offline backtest intent. Never contains credentials or Nautilus types.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BacktestRunSpec {
    pub schema_version: u32,
    pub run_id: RunId,
    pub kind: RunKind,
    pub trading_profile: TradingProfile,
    pub strategy: StrategyRef,
    pub strategy_parameters: Value,
    pub venue: BacktestVenueSpec,
    pub instrument: BacktestInstrumentSpec,
    pub data: BacktestDataSourceSpec,
    pub start_ts_ns: Option<u64>,
    pub end_ts_ns: Option<u64>,
    pub risk_profile: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub risk_limits: Option<RiskLimitsSpec>,
}
