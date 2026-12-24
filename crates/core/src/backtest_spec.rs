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
    L2Mbp,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BacktestDataFormat {
    QuoteCsv,
    BarCsv,
    ParquetCatalog,
}

/// Built-in market-data families queryable from a Nautilus Rust `ParquetDataCatalog`
/// (`rust_canonical_only` layout, directly compatible with `catalog_capture`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CatalogDataFamily {
    QuoteTick,
    TradeTick,
    Bar,
    OrderBookDelta,
    MarkPrice,
    IndexPrice,
    FundingRate,
}

impl CatalogDataFamily {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::QuoteTick => "quote_tick",
            Self::TradeTick => "trade_tick",
            Self::Bar => "bar",
            Self::OrderBookDelta => "order_book_delta",
            Self::MarkPrice => "mark_price",
            Self::IndexPrice => "index_price",
            Self::FundingRate => "funding_rate",
        }
    }

    #[must_use]
    pub fn parse_label(raw: &str) -> Option<Self> {
        match raw.trim() {
            "quote_tick" | "quotes" => Some(Self::QuoteTick),
            "trade_tick" | "trades" => Some(Self::TradeTick),
            "bar" | "bars" => Some(Self::Bar),
            "order_book_delta" | "order_book_deltas" => Some(Self::OrderBookDelta),
            "mark_price" | "mark_prices" => Some(Self::MarkPrice),
            "index_price" | "index_prices" => Some(Self::IndexPrice),
            "funding_rate" | "funding_rates" | "funding_rate_update" => Some(Self::FundingRate),
            _ => None,
        }
    }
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
    /// Optional deterministic adverse slippage in basis points (e.g. `"5"` = 0.05%).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slippage_bps: Option<String>,
    /// Optional deterministic static order latency in milliseconds (e.g. `50`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latency_ms: Option<u64>,
    /// Optional default account leverage (e.g. `"5"` = 5x; defaults to `"1"` when omitted).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_leverage: Option<String>,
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
    /// Optional binary outcome label (e.g. `"Yes"` or `"No"`) for prediction-market contracts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<String>,
    /// Optional contract activation timestamp (Unix nanoseconds) for expiring instruments.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activation_ns: Option<u64>,
    /// Optional contract expiration timestamp (Unix nanoseconds) for expiring instruments.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expiration_ns: Option<u64>,
}

/// Historical dataset input reference for offline backtests.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BacktestDataSourceSpec {
    pub format: BacktestDataFormat,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bar_interval: Option<BarInterval>,
    /// Market-data families to stream from a `parquet_catalog` (empty for CSV formats).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub data_types: Vec<CatalogDataFamily>,
    /// Optional streaming chunk size (`1..=1_000_000`) for `BacktestNode` chunked replay.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chunk_size: Option<usize>,
    /// Optional additional canonical instrument IDs to load from a `parquet_catalog` alongside
    /// `spec.instrument.id`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_instruments: Vec<InstrumentId>,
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
