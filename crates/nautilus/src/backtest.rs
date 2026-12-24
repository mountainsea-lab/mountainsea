//! Offline deterministic Nautilus `BacktestEngine` adapter.
//!
//! Runs shared strategies from `mountainsea-strategy` against historical quote datasets without
//! network access, credentials, or Python dependencies, and captures Nautilus's canonical BLAKE3
//! digest for byte-level reproducibility verification.

use std::{
    collections::BTreeMap,
    fs,
    io::Read,
    path::{Path, PathBuf},
    str::FromStr,
    sync::Arc,
};

use mountainsea_core::{
    BacktestAccountType, BacktestBookType, BacktestDataFormat, BacktestInstrumentSpec,
    BacktestOmsType, BacktestRunSpec, DataSubscription, SpecHash, Venue as DomainVenue,
    config::{canonical_backtest_spec_hash, validate_backtest_static},
};
use mountainsea_strategy::{
    NativeStrategyLaunchContext, NativeStrategyRegistrar, OrderSide as DomainOrderSide,
    is_native_strategy, register_native_strategy, static_signal_strategy,
    validate_native_strategy_parameters,
};
use nautilus_backtest::{
    config::{BacktestEngineConfig, SimulatedVenueConfig},
    engine::BacktestEngine,
};
use nautilus_common::{actor::DataActorNative, component::Component};
use nautilus_core::{DurationNanos, UnixNanos};
use nautilus_execution::models::{
    fee::{FeeModelAny, MakerTakerFeeModel},
    fill::{FillModel, FillModelHandle},
    latency::{LatencyModelAny, StaticLatencyModel},
};
use nautilus_model::{
    data::{Bar, BarType, Data, FundingRateUpdate, OrderBookDeltas, QuoteTick, order::BookOrder},
    enums::{AccountType, AssetClass, BookType, OmsType, OrderSide as NautilusOrderSide},
    identifiers::{InstrumentId, StrategyId, Symbol, TraderId, Venue},
    instruments::{BinaryOption, CryptoPerpetual, Instrument, InstrumentAny},
    orderbook::OrderBook,
    orders::OrderAny,
    types::{Currency, Money, Price, Quantity},
};
use nautilus_trading::strategy::{Strategy as NautilusStrategy, StrategyNative};
use rust_decimal::Decimal;
use serde_json::Value;
use ustr::Ustr;

use crate::{
    builders::to_nautilus_bar_type,
    observer::{MountainSeaRuntimeObserver, NATIVE_STRATEGY_ID},
    risk_guard::{PlatformRiskLimits, SharedRiskGuard},
    shared_strategy::{
        NautilusSharedStrategy, RecordedEquityPoint, RecordedFill, RecordedTradePnl,
        SharedStrategyMetrics,
    },
};

const MAX_DATA_FILE_BYTES: u64 = 64 * 1024 * 1024;
const EXPECTED_QUOTE_CSV_HEADER: &str = "ts_event_ns,bid_price,ask_price,bid_size,ask_size";
const EXPECTED_BAR_CSV_HEADER: &str = "ts_event_ns,open,high,low,close,volume";

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum BacktestEngineError {
    #[error("backtest specification failed static validation: {0}")]
    InvalidSpec(String),
    #[error("strategy resolution failed: {0}")]
    InvalidStrategy(String),
    #[error("invalid instrument configuration at {field}")]
    InvalidInstrument { field: &'static str },
    #[error("invalid venue simulation configuration at {field}")]
    InvalidVenueConfig { field: &'static str },
    #[error("historical data file error: {0}")]
    DataLoad(String),
    #[error("historical CSV row {line} is invalid: {reason}")]
    InvalidCsvRow { line: usize, reason: &'static str },
    #[error("backtest engine execution failed: {0}")]
    EngineExecution(String),
}

/// Owned, deterministic output extracted from a completed [`BacktestEngine`] run.
#[derive(Clone, Debug)]
pub struct BacktestExecutionOutput {
    pub run_id: String,
    pub spec_hash: SpecHash,
    pub strategy_key: String,
    pub strategy_version: String,
    pub instrument_id: String,
    pub canonical_result_digest: String,
    pub canonical_result: Value,
    pub backtest_start_ns: Option<u64>,
    pub backtest_end_ns: Option<u64>,
    pub iterations: usize,
    pub quotes_processed: usize,
    pub bars_processed: usize,
    pub total_events: usize,
    pub total_orders: usize,
    pub total_positions: usize,
    pub fills_observed: usize,
    pub risk_denials: u64,
    pub filled_sides: Vec<DomainOrderSide>,
    pub fills: Vec<RecordedFill>,
    pub equity_points: Vec<RecordedEquityPoint>,
    pub closed_trade_pnls: Vec<RecordedTradePnl>,
    pub summary: BTreeMap<String, String>,
    pub stats_pnls: BTreeMap<String, BTreeMap<String, f64>>,
    pub stats_returns: BTreeMap<String, f64>,
    pub stats_general: BTreeMap<String, f64>,
}

struct EngineDisposeGuard(BacktestEngine);

impl Drop for EngineDisposeGuard {
    fn drop(&mut self) {
        self.0.dispose();
    }
}

pub struct BacktestEngineStrategyRegistrar<'a>(pub(crate) &'a mut BacktestEngine);

impl NativeStrategyRegistrar for BacktestEngineStrategyRegistrar<'_> {
    fn register_strategy<T>(&mut self, strategy: T) -> anyhow::Result<()>
    where
        T: NautilusStrategy
            + StrategyNative
            + DataActorNative
            + Component
            + std::fmt::Debug
            + 'static,
    {
        self.0.add_strategy(strategy)
    }
}

fn resolve_or_register_crypto_currency(
    code: &str,
    field: &'static str,
) -> Result<Currency, BacktestEngineError> {
    if let Ok(currency) = Currency::from_str(code) {
        return Ok(currency);
    }
    let currency = Currency::new_checked(
        code,
        8,
        0,
        code,
        nautilus_model::enums::CurrencyType::Crypto,
    )
    .map_err(|_| BacktestEngineError::InvalidInstrument { field })?;
    let _ = Currency::register(currency, false);
    Ok(currency)
}

/// Constructs a Nautilus [`InstrumentAny`] (`BinaryOption` for `.POLYMARKET` prediction
/// contracts, `CryptoPerpetual` for `.BINANCE` USD-M contracts) from a validated domain
/// [`BacktestInstrumentSpec`].
pub fn build_backtest_instrument(
    spec: &BacktestInstrumentSpec,
) -> Result<InstrumentAny, BacktestEngineError> {
    let instrument_id =
        InstrumentId::from_str(&spec.id.0).map_err(|_| BacktestEngineError::InvalidInstrument {
            field: "instrument.id",
        })?;
    if instrument_id.venue.as_str() == "POLYMARKET" {
        let currency = Currency::from_str(&spec.settlement_currency).map_err(|_| {
            BacktestEngineError::InvalidInstrument {
                field: "instrument.settlement_currency",
            }
        })?;
        let tick_dec = Decimal::from_str(&spec.price_increment).map_err(|_| {
            BacktestEngineError::InvalidInstrument {
                field: "instrument.price_increment",
            }
        })?;
        if tick_dec <= Decimal::ZERO || tick_dec >= Decimal::ONE {
            return Err(BacktestEngineError::InvalidInstrument {
                field: "instrument.price_increment",
            });
        }
        let price_increment =
            Price::from_decimal_dp(tick_dec, spec.price_precision).map_err(|_| {
                BacktestEngineError::InvalidInstrument {
                    field: "instrument.price_increment",
                }
            })?;
        let max_price = Price::from_decimal_dp(Decimal::ONE - tick_dec, spec.price_precision)
            .map_err(|_| BacktestEngineError::InvalidInstrument {
                field: "instrument.price_increment",
            })?;
        let size_dec = Decimal::from_str(&spec.size_increment).map_err(|_| {
            BacktestEngineError::InvalidInstrument {
                field: "instrument.size_increment",
            }
        })?;
        let size_increment =
            Quantity::from_decimal_dp(size_dec, spec.size_precision).map_err(|_| {
                BacktestEngineError::InvalidInstrument {
                    field: "instrument.size_increment",
                }
            })?;
        let margin_init = Decimal::from_str(&spec.margin_init).map_err(|_| {
            BacktestEngineError::InvalidInstrument {
                field: "instrument.margin_init",
            }
        })?;
        let margin_maint = Decimal::from_str(&spec.margin_maint).map_err(|_| {
            BacktestEngineError::InvalidInstrument {
                field: "instrument.margin_maint",
            }
        })?;
        let outcome = spec.outcome.as_deref().map(Ustr::from);
        let binary_option = BinaryOption::builder()
            .instrument_id(instrument_id)
            .raw_symbol(Symbol::from(spec.raw_symbol.as_str()))
            .asset_class(AssetClass::Alternative)
            .currency(currency)
            .activation_ns(UnixNanos::from(spec.activation_ns.unwrap_or(0)))
            .expiration_ns(UnixNanos::from(spec.expiration_ns.unwrap_or(0)))
            .price_precision(spec.price_precision)
            .size_precision(spec.size_precision)
            .price_increment(price_increment)
            .size_increment(size_increment)
            .maybe_outcome(outcome)
            .min_price(price_increment)
            .max_price(max_price)
            .margin_init(margin_init)
            .margin_maint(margin_maint)
            .ts_event(UnixNanos::default())
            .ts_init(UnixNanos::default())
            .build()
            .map_err(|_| BacktestEngineError::InvalidInstrument {
                field: "instrument",
            })?;
        return Ok(InstrumentAny::BinaryOption(binary_option));
    }

    let base_currency =
        resolve_or_register_crypto_currency(&spec.base_currency, "instrument.base_currency")?;
    let quote_currency = Currency::from_str(&spec.quote_currency).map_err(|_| {
        BacktestEngineError::InvalidInstrument {
            field: "instrument.quote_currency",
        }
    })?;
    let settlement_currency = Currency::from_str(&spec.settlement_currency).map_err(|_| {
        BacktestEngineError::InvalidInstrument {
            field: "instrument.settlement_currency",
        }
    })?;
    let price_increment = Price::from_str(&spec.price_increment).map_err(|_| {
        BacktestEngineError::InvalidInstrument {
            field: "instrument.price_increment",
        }
    })?;
    let size_increment = Quantity::from_str(&spec.size_increment).map_err(|_| {
        BacktestEngineError::InvalidInstrument {
            field: "instrument.size_increment",
        }
    })?;
    let margin_init = Decimal::from_str(&spec.margin_init).map_err(|_| {
        BacktestEngineError::InvalidInstrument {
            field: "instrument.margin_init",
        }
    })?;
    let margin_maint = Decimal::from_str(&spec.margin_maint).map_err(|_| {
        BacktestEngineError::InvalidInstrument {
            field: "instrument.margin_maint",
        }
    })?;

    let perpetual = CryptoPerpetual::builder()
        .instrument_id(instrument_id)
        .raw_symbol(Symbol::from(spec.raw_symbol.as_str()))
        .base_currency(base_currency)
        .quote_currency(quote_currency)
        .settlement_currency(settlement_currency)
        .is_inverse(false)
        .price_precision(spec.price_precision)
        .size_precision(spec.size_precision)
        .price_increment(price_increment)
        .size_increment(size_increment)
        .min_quantity(size_increment)
        .margin_init(margin_init)
        .margin_maint(margin_maint)
        .ts_event(UnixNanos::default())
        .ts_init(UnixNanos::default())
        .build()
        .map_err(|_| BacktestEngineError::InvalidInstrument {
            field: "instrument",
        })?;

    Ok(InstrumentAny::CryptoPerpetual(perpetual))
}

/// Loads historical [`QuoteTick`] rows from a local CSV file.
///
/// Expected header: `ts_event_ns,bid_price,ask_price,bid_size,ask_size`.
pub fn load_quote_ticks_csv(
    path: &Path,
    instrument_id: InstrumentId,
) -> Result<Vec<QuoteTick>, BacktestEngineError> {
    let metadata = fs::metadata(path).map_err(|err| {
        BacktestEngineError::DataLoad(format!("cannot stat dataset: {}", err.kind()))
    })?;
    if metadata.len() > MAX_DATA_FILE_BYTES {
        return Err(BacktestEngineError::DataLoad(format!(
            "dataset exceeds maximum size of {MAX_DATA_FILE_BYTES} bytes"
        )));
    }
    let mut file = fs::File::open(path).map_err(|err| {
        BacktestEngineError::DataLoad(format!("cannot open dataset: {}", err.kind()))
    })?;
    let mut bytes = Vec::with_capacity(metadata.len() as usize);
    (&mut file)
        .take(MAX_DATA_FILE_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|err| {
            BacktestEngineError::DataLoad(format!("cannot read dataset: {}", err.kind()))
        })?;
    if bytes.len() as u64 > MAX_DATA_FILE_BYTES {
        return Err(BacktestEngineError::DataLoad(format!(
            "dataset exceeds maximum size of {MAX_DATA_FILE_BYTES} bytes"
        )));
    }
    let text = String::from_utf8(bytes)
        .map_err(|_| BacktestEngineError::DataLoad("dataset is not valid UTF-8".into()))?;
    parse_quote_ticks_csv(&text, instrument_id)
}

/// Parses historical [`QuoteTick`] rows from UTF-8 CSV text.
pub fn parse_quote_ticks_csv(
    text: &str,
    instrument_id: InstrumentId,
) -> Result<Vec<QuoteTick>, BacktestEngineError> {
    let mut lines = text.lines().enumerate();
    let Some((_, header)) = lines.next() else {
        return Err(BacktestEngineError::DataLoad("dataset CSV is empty".into()));
    };
    if header.trim().trim_start_matches('\u{feff}') != EXPECTED_QUOTE_CSV_HEADER {
        return Err(BacktestEngineError::InvalidCsvRow {
            line: 1,
            reason: "unexpected CSV header (expected ts_event_ns,bid_price,ask_price,bid_size,ask_size)",
        });
    }

    let mut quotes = Vec::new();
    let mut last_ts: Option<u64> = None;

    for (idx, raw_line) in lines {
        let line_no = idx + 1;
        let trimmed = raw_line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let cols: Vec<&str> = trimmed.split(',').map(str::trim).collect();
        if cols.len() != 5 {
            return Err(BacktestEngineError::InvalidCsvRow {
                line: line_no,
                reason: "expected exactly 5 columns",
            });
        }
        let ts_ns: u64 = cols[0]
            .parse()
            .map_err(|_| BacktestEngineError::InvalidCsvRow {
                line: line_no,
                reason: "invalid ts_event_ns integer",
            })?;
        if let Some(prev) = last_ts
            && ts_ns < prev
        {
            return Err(BacktestEngineError::InvalidCsvRow {
                line: line_no,
                reason: "timestamps must be non-decreasing",
            });
        }
        last_ts = Some(ts_ns);

        let bid_price =
            Price::from_str(cols[1]).map_err(|_| BacktestEngineError::InvalidCsvRow {
                line: line_no,
                reason: "invalid bid_price",
            })?;
        let ask_price =
            Price::from_str(cols[2]).map_err(|_| BacktestEngineError::InvalidCsvRow {
                line: line_no,
                reason: "invalid ask_price",
            })?;
        if bid_price > ask_price {
            return Err(BacktestEngineError::InvalidCsvRow {
                line: line_no,
                reason: "bid_price must be <= ask_price",
            });
        }
        let bid_size =
            Quantity::from_str(cols[3]).map_err(|_| BacktestEngineError::InvalidCsvRow {
                line: line_no,
                reason: "invalid bid_size",
            })?;
        let ask_size =
            Quantity::from_str(cols[4]).map_err(|_| BacktestEngineError::InvalidCsvRow {
                line: line_no,
                reason: "invalid ask_size",
            })?;
        let ts = UnixNanos::from(ts_ns);
        quotes.push(QuoteTick::new(
            instrument_id,
            bid_price,
            ask_price,
            bid_size,
            ask_size,
            ts,
            ts,
        ));
    }

    if quotes.is_empty() {
        return Err(BacktestEngineError::DataLoad(
            "dataset CSV contains no quote rows".into(),
        ));
    }
    Ok(quotes)
}

/// Loads historical [`Bar`] rows from a local CSV file.
///
/// Expected header: `ts_event_ns,open,high,low,close,volume`.
pub fn load_bars_csv(path: &Path, bar_type: BarType) -> Result<Vec<Bar>, BacktestEngineError> {
    let metadata = fs::metadata(path).map_err(|err| {
        BacktestEngineError::DataLoad(format!("cannot stat dataset: {}", err.kind()))
    })?;
    if metadata.len() > MAX_DATA_FILE_BYTES {
        return Err(BacktestEngineError::DataLoad(format!(
            "dataset exceeds maximum size of {MAX_DATA_FILE_BYTES} bytes"
        )));
    }
    let mut file = fs::File::open(path).map_err(|err| {
        BacktestEngineError::DataLoad(format!("cannot open dataset: {}", err.kind()))
    })?;
    let mut bytes = Vec::with_capacity(metadata.len() as usize);
    (&mut file)
        .take(MAX_DATA_FILE_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|err| {
            BacktestEngineError::DataLoad(format!("cannot read dataset: {}", err.kind()))
        })?;
    if bytes.len() as u64 > MAX_DATA_FILE_BYTES {
        return Err(BacktestEngineError::DataLoad(format!(
            "dataset exceeds maximum size of {MAX_DATA_FILE_BYTES} bytes"
        )));
    }
    let text = String::from_utf8(bytes)
        .map_err(|_| BacktestEngineError::DataLoad("dataset is not valid UTF-8".into()))?;
    parse_bars_csv(&text, bar_type)
}

/// Parses historical [`Bar`] rows from UTF-8 CSV text.
pub fn parse_bars_csv(text: &str, bar_type: BarType) -> Result<Vec<Bar>, BacktestEngineError> {
    let mut lines = text.lines().enumerate();
    let Some((_, header)) = lines.next() else {
        return Err(BacktestEngineError::DataLoad("dataset CSV is empty".into()));
    };
    if header.trim().trim_start_matches('\u{feff}') != EXPECTED_BAR_CSV_HEADER {
        return Err(BacktestEngineError::InvalidCsvRow {
            line: 1,
            reason: "unexpected CSV header (expected ts_event_ns,open,high,low,close,volume)",
        });
    }

    let mut bars = Vec::new();
    let mut last_ts: Option<u64> = None;

    for (idx, raw_line) in lines {
        let line_no = idx + 1;
        let trimmed = raw_line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let cols: Vec<&str> = trimmed.split(',').map(str::trim).collect();
        if cols.len() != 6 {
            return Err(BacktestEngineError::InvalidCsvRow {
                line: line_no,
                reason: "expected exactly 6 columns",
            });
        }
        let ts_ns: u64 = cols[0]
            .parse()
            .map_err(|_| BacktestEngineError::InvalidCsvRow {
                line: line_no,
                reason: "invalid ts_event_ns integer",
            })?;
        if let Some(prev) = last_ts
            && ts_ns < prev
        {
            return Err(BacktestEngineError::InvalidCsvRow {
                line: line_no,
                reason: "timestamps must be non-decreasing",
            });
        }
        last_ts = Some(ts_ns);

        let open = Price::from_str(cols[1]).map_err(|_| BacktestEngineError::InvalidCsvRow {
            line: line_no,
            reason: "invalid open price",
        })?;
        let high = Price::from_str(cols[2]).map_err(|_| BacktestEngineError::InvalidCsvRow {
            line: line_no,
            reason: "invalid high price",
        })?;
        let low = Price::from_str(cols[3]).map_err(|_| BacktestEngineError::InvalidCsvRow {
            line: line_no,
            reason: "invalid low price",
        })?;
        let close = Price::from_str(cols[4]).map_err(|_| BacktestEngineError::InvalidCsvRow {
            line: line_no,
            reason: "invalid close price",
        })?;
        let volume =
            Quantity::from_str(cols[5]).map_err(|_| BacktestEngineError::InvalidCsvRow {
                line: line_no,
                reason: "invalid bar volume",
            })?;
        let ts = UnixNanos::from(ts_ns);
        let bar =
            Bar::new_checked(bar_type, open, high, low, close, volume, ts, ts).map_err(|_| {
                BacktestEngineError::InvalidCsvRow {
                    line: line_no,
                    reason: "invalid OHLC bar prices (require low <= open/close <= high)",
                }
            })?;
        bars.push(bar);
    }

    if bars.is_empty() {
        return Err(BacktestEngineError::DataLoad(
            "dataset CSV contains no bar rows".into(),
        ));
    }
    Ok(bars)
}

/// Executes an offline deterministic backtest from a validated [`BacktestRunSpec`] and its
/// referenced dataset resolved relative to `base_dir`.
pub fn run_backtest_from_spec(
    spec: &BacktestRunSpec,
    base_dir: &Path,
) -> Result<BacktestExecutionOutput, BacktestEngineError> {
    validate_backtest_static(spec)
        .map_err(|err| BacktestEngineError::InvalidSpec(err.to_string()))?;
    let instrument_id = InstrumentId::from_str(&spec.instrument.id.0).map_err(|_| {
        BacktestEngineError::InvalidInstrument {
            field: "instrument.id",
        }
    })?;

    let dataset_path = resolve_dataset_path(&spec.data.path, base_dir);
    match spec.data.format {
        BacktestDataFormat::QuoteCsv => {
            let quotes = load_quote_ticks_csv(&dataset_path, instrument_id)?;
            run_backtest_with_quotes(spec, quotes)
        }
        BacktestDataFormat::BarCsv => {
            let interval = spec.data.bar_interval.ok_or_else(|| {
                BacktestEngineError::InvalidSpec(
                    "bar_interval is required for bar_csv backtests".into(),
                )
            })?;
            let bar_type = to_nautilus_bar_type(instrument_id, interval);
            let bars = load_bars_csv(&dataset_path, bar_type)?;
            run_backtest_with_bars(spec, bars)
        }
        BacktestDataFormat::ParquetCatalog => {
            #[cfg(feature = "parquet-catalog")]
            {
                crate::catalog::run_backtest_from_parquet_catalog(spec, base_dir)
            }
            #[cfg(not(feature = "parquet-catalog"))]
            {
                let _ = dataset_path;
                Err(BacktestEngineError::InvalidSpec(
                    "parquet_catalog requires compiling with the `parquet-catalog` feature".into(),
                ))
            }
        }
    }
}

/// Executes an offline deterministic backtest using in-memory [`QuoteTick`] rows.
pub fn run_backtest_with_quotes(
    spec: &BacktestRunSpec,
    quotes: Vec<QuoteTick>,
) -> Result<BacktestExecutionOutput, BacktestEngineError> {
    validate_backtest_static(spec)
        .map_err(|err| BacktestEngineError::InvalidSpec(err.to_string()))?;
    if quotes.is_empty() {
        return Err(BacktestEngineError::DataLoad(
            "at least one quote tick is required for backtest execution".into(),
        ));
    }
    let data: Vec<Data> = quotes.into_iter().map(Data::Quote).collect();
    run_backtest_engine_data(spec, &[], vec![DataSubscription::Quotes], data)
}

/// Executes an offline deterministic backtest using in-memory L2 [`OrderBookDeltas`] batches.
pub fn run_backtest_with_order_book_deltas(
    spec: &BacktestRunSpec,
    deltas: Vec<OrderBookDeltas>,
) -> Result<BacktestExecutionOutput, BacktestEngineError> {
    run_backtest_with_multi_instrument_order_book_deltas(spec, &[], deltas)
}

/// Executes an offline deterministic backtest across one primary instrument (`spec.instrument`)
/// plus optional additional instruments (e.g. paired Polymarket YES/NO `BinaryOption` outcomes)
/// using in-memory L2 [`OrderBookDeltas`] batches.
pub fn run_backtest_with_multi_instrument_order_book_deltas(
    spec: &BacktestRunSpec,
    extra_instruments: &[BacktestInstrumentSpec],
    deltas: Vec<OrderBookDeltas>,
) -> Result<BacktestExecutionOutput, BacktestEngineError> {
    validate_backtest_static(spec)
        .map_err(|err| BacktestEngineError::InvalidSpec(err.to_string()))?;
    if deltas.is_empty() {
        return Err(BacktestEngineError::DataLoad(
            "at least one OrderBookDeltas batch is required for backtest execution".into(),
        ));
    }
    let data: Vec<Data> = deltas
        .into_iter()
        .map(|batch| Data::BookDeltas(Box::new(batch)))
        .collect();
    run_backtest_engine_data(
        spec,
        extra_instruments,
        vec![DataSubscription::BookDeltas],
        data,
    )
}

/// Executes an offline deterministic backtest using in-memory [`Bar`] rows.
pub fn run_backtest_with_bars(
    spec: &BacktestRunSpec,
    bars: Vec<Bar>,
) -> Result<BacktestExecutionOutput, BacktestEngineError> {
    run_backtest_with_multi_instrument_bars(spec, &[], bars)
}

/// Executes an offline deterministic backtest across one primary instrument (`spec.instrument`)
/// plus optional additional perpetual instruments using in-memory Nautilus [`Bar`] rows.
pub fn run_backtest_with_multi_instrument_bars(
    spec: &BacktestRunSpec,
    extra_instruments: &[BacktestInstrumentSpec],
    bars: Vec<Bar>,
) -> Result<BacktestExecutionOutput, BacktestEngineError> {
    validate_backtest_static(spec)
        .map_err(|err| BacktestEngineError::InvalidSpec(err.to_string()))?;
    if bars.is_empty() {
        return Err(BacktestEngineError::DataLoad(
            "at least one bar is required for backtest execution".into(),
        ));
    }
    let interval = spec.data.bar_interval.ok_or_else(|| {
        BacktestEngineError::InvalidSpec("bar_interval is required for bar_csv backtests".into())
    })?;
    let data: Vec<Data> = bars.into_iter().map(Data::Bar).collect();
    run_backtest_engine_data(
        spec,
        extra_instruments,
        vec![DataSubscription::Bars(interval)],
        data,
    )
}

/// Converts runtime-independent [`mountainsea_strategy::BarSnapshot`] rows into precision-aligned
/// Nautilus [`Bar`]s and executes a deterministic single- or multi-instrument `BacktestEngine` run.
pub fn run_backtest_with_bar_snapshots(
    spec: &BacktestRunSpec,
    extra_instruments: &[BacktestInstrumentSpec],
    snapshots: &[mountainsea_strategy::BarSnapshot],
) -> Result<BacktestExecutionOutput, BacktestEngineError> {
    run_backtest_with_bar_and_funding_snapshots(spec, extra_instruments, snapshots, &[])
}

/// Converts runtime-independent [`mountainsea_strategy::BarSnapshot`] and optional settled
/// [`mountainsea_strategy::FundingRateSnapshot`] rows into Nautilus `Data::Bar` +
/// `Data::FundingRate` events and executes a deterministic single- or multi-instrument
/// `BacktestEngine` run with native perpetual funding settlement.
pub fn run_backtest_with_bar_and_funding_snapshots(
    spec: &BacktestRunSpec,
    extra_instruments: &[BacktestInstrumentSpec],
    snapshots: &[mountainsea_strategy::BarSnapshot],
    funding_snapshots: &[mountainsea_strategy::FundingRateSnapshot],
) -> Result<BacktestExecutionOutput, BacktestEngineError> {
    validate_backtest_static(spec)
        .map_err(|err| BacktestEngineError::InvalidSpec(err.to_string()))?;
    if snapshots.is_empty() {
        return Err(BacktestEngineError::DataLoad(
            "at least one bar is required for backtest execution".into(),
        ));
    }
    let interval = spec.data.bar_interval.ok_or_else(|| {
        BacktestEngineError::InvalidSpec("bar_interval is required for bar_csv backtests".into())
    })?;

    let mut meta_by_id: BTreeMap<&str, (InstrumentId, BarType, u8, u8)> = BTreeMap::new();
    for inst_spec in std::iter::once(&spec.instrument).chain(extra_instruments.iter()) {
        let inst_id = InstrumentId::from_str(&inst_spec.id.0).map_err(|_| {
            BacktestEngineError::InvalidInstrument {
                field: "instrument.id",
            }
        })?;
        let bar_type = to_nautilus_bar_type(inst_id, interval);
        meta_by_id.insert(
            inst_spec.id.0.as_str(),
            (
                inst_id,
                bar_type,
                inst_spec.price_precision,
                inst_spec.size_precision,
            ),
        );
    }

    let mut data: Vec<Data> = Vec::with_capacity(snapshots.len() + funding_snapshots.len());
    let mut min_bar_ts = u64::MAX;
    let mut max_bar_ts = 0_u64;
    for snap in snapshots {
        if snap.interval != interval {
            continue;
        }
        let Some(&(_, bar_type, px_prec, sz_prec)) = meta_by_id.get(snap.instrument_id.0.as_str())
        else {
            return Err(BacktestEngineError::DataLoad(format!(
                "bar instrument {} is not registered in backtest instrument list",
                snap.instrument_id.0
            )));
        };
        if !(snap.open.is_finite()
            && snap.high.is_finite()
            && snap.low.is_finite()
            && snap.close.is_finite()
            && snap.volume.is_finite())
        {
            continue;
        }
        min_bar_ts = min_bar_ts.min(snap.ts_event_ns);
        max_bar_ts = max_bar_ts.max(snap.ts_event_ns);
        let open = Price::new(snap.open, px_prec);
        let close = Price::new(snap.close, px_prec);
        let high = Price::new(snap.high, px_prec).max(open).max(close);
        let low = Price::new(snap.low, px_prec).min(open).min(close);
        let volume = Quantity::new(snap.volume.max(0.0), sz_prec);
        let ts = UnixNanos::from(snap.ts_event_ns);
        let bar =
            Bar::new_checked(bar_type, open, high, low, close, volume, ts, ts).map_err(|err| {
                BacktestEngineError::DataLoad(format!(
                    "invalid OHLC bar for {} at {}: {err}",
                    snap.instrument_id.0, snap.ts_event_ns
                ))
            })?;
        data.push(Data::Bar(bar));
    }

    if data.is_empty() {
        return Err(BacktestEngineError::DataLoad(
            "at least one bar is required for backtest execution".into(),
        ));
    }

    // Append funding updates after bars so bars sharing an exact boundary timestamp execute
    // before settlement, matching Binance's bar-close + 8H funding boundary ordering.
    for funding in funding_snapshots {
        if !funding.funding_rate.is_finite()
            || funding.ts_event_ns < min_bar_ts
            || funding.ts_event_ns > max_bar_ts
        {
            continue;
        }
        let Some(&(inst_id, _, _, _)) = meta_by_id.get(funding.instrument_id.0.as_str()) else {
            continue;
        };
        let Ok(rate_dec) = Decimal::from_str(&format!("{:.10}", funding.funding_rate)) else {
            continue;
        };
        let ts = UnixNanos::from(funding.ts_event_ns);
        let update = FundingRateUpdate::new(inst_id, rate_dec, Some(480), Some(ts), ts, ts);
        data.push(Data::FundingRate(update));
    }

    run_backtest_engine_data(
        spec,
        extra_instruments,
        vec![DataSubscription::Bars(interval)],
        data,
    )
}

fn run_backtest_engine_data(
    spec: &BacktestRunSpec,
    extra_instruments: &[BacktestInstrumentSpec],
    subscriptions: Vec<DataSubscription>,
    data: Vec<Data>,
) -> Result<BacktestExecutionOutput, BacktestEngineError> {
    let spec_hash = canonical_backtest_spec_hash(spec);
    let mut instruments = Vec::with_capacity(1 + extra_instruments.len());
    let mut instrument_ids = Vec::with_capacity(1 + extra_instruments.len());

    let primary_inst = build_backtest_instrument(&spec.instrument)?;
    let primary_id = InstrumentId::from_str(&spec.instrument.id.0).map_err(|_| {
        BacktestEngineError::InvalidInstrument {
            field: "instrument.id",
        }
    })?;
    instruments.push(primary_inst);
    instrument_ids.push(primary_id);

    for extra in extra_instruments {
        let extra_id = InstrumentId::from_str(&extra.id.0).map_err(|_| {
            BacktestEngineError::InvalidInstrument {
                field: "instrument.id",
            }
        })?;
        if instrument_ids.contains(&extra_id) {
            continue;
        }
        instruments.push(build_backtest_instrument(extra)?);
        instrument_ids.push(extra_id);
    }

    let venue_config = build_venue_config(spec)?;

    let engine_config = BacktestEngineConfig::builder()
        .trader_id(TraderId::from("MOUNTAINSEA-BT"))
        .bypass_logging(true)
        .run_analysis(true)
        .build();
    let engine = BacktestEngine::new(engine_config)
        .map_err(|err| BacktestEngineError::EngineExecution(err.to_string()))?;
    let mut guard = EngineDisposeGuard(engine);

    guard
        .0
        .add_venue(venue_config)
        .map_err(|err| BacktestEngineError::EngineExecution(err.to_string()))?;
    for inst in &instruments {
        guard
            .0
            .add_instrument(inst)
            .map_err(|err| BacktestEngineError::EngineExecution(err.to_string()))?;
    }

    let (metrics, risk_guard) =
        attach_backtest_strategy(&mut guard.0, spec, instrument_ids.clone(), subscriptions)?;

    guard
        .0
        .add_data(data, None, true, true)
        .map_err(|err| BacktestEngineError::EngineExecution(err.to_string()))?;

    let start = spec.start_ts_ns.map(UnixNanos::from);
    let end = spec.end_ts_ns.map(UnixNanos::from);
    guard
        .0
        .run(start, end, Some(spec.run_id.0.clone()), false)
        .map_err(|err| BacktestEngineError::EngineExecution(err.to_string()))?;

    let mut output = extract_backtest_output(&guard.0, spec, spec_hash, &metrics, &risk_guard)?;
    if instrument_ids.len() > 1 {
        output.instrument_id = instrument_ids
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("+");
    }
    Ok(output)
}

pub(crate) fn attach_backtest_strategy(
    engine: &mut BacktestEngine,
    spec: &BacktestRunSpec,
    instruments: Vec<InstrumentId>,
    subscriptions: Vec<DataSubscription>,
) -> Result<(Arc<SharedStrategyMetrics>, SharedRiskGuard), BacktestEngineError> {
    let native_mode = is_native_strategy(&spec.strategy.key, &spec.strategy.version);
    let signal_strategy = if native_mode {
        validate_native_strategy_parameters(
            &spec.strategy.key,
            &spec.strategy.version,
            &spec.strategy_parameters,
        )
        .map_err(|err| BacktestEngineError::InvalidStrategy(err.to_string()))?;
        None
    } else {
        Some(
            static_signal_strategy(
                &spec.strategy.key,
                &spec.strategy.version,
                &spec.strategy_parameters,
            )
            .map_err(|err| BacktestEngineError::InvalidStrategy(err.to_string()))?,
        )
    };

    let metrics = Arc::new(SharedStrategyMetrics::default());
    let starting_balance_f64 = spec.venue.starting_balance.parse::<f64>().unwrap_or(0.0);
    let base_currency_code = spec.venue.base_currency.clone();
    let risk_limits =
        PlatformRiskLimits::from_profile(&spec.risk_profile, spec.risk_limits.as_ref())
            .map_err(BacktestEngineError::InvalidSpec)?;
    let risk_guard = SharedRiskGuard::new(risk_limits);

    if native_mode {
        let mut bar_types = Vec::new();
        for &instrument_id in &instruments {
            for subscription in &subscriptions {
                if let DataSubscription::Bars(interval) = subscription {
                    bar_types.push(to_nautilus_bar_type(instrument_id, *interval));
                }
            }
        }
        let native_strategy_id = StrategyId::from(NATIVE_STRATEGY_ID);

        // Register observer BEFORE native strategy so order/position MessageBus handlers
        // and the hard Risk Guard interceptor are armed before the native strategy starts.
        let observer = MountainSeaRuntimeObserver::new(
            native_strategy_id,
            instruments.clone(),
            subscriptions.clone(),
            None,
            Arc::clone(&metrics),
        )
        .with_risk_guard(risk_guard.clone())
        .with_equity_tracking(starting_balance_f64, base_currency_code);
        engine
            .add_strategy(observer)
            .map_err(|err| BacktestEngineError::EngineExecution(err.to_string()))?;

        let ctx = NativeStrategyLaunchContext {
            strategy_id: native_strategy_id,
            client_id: None,
            instruments,
            subscriptions,
            bar_types,
            parameters: spec.strategy_parameters.clone(),
            metrics_sink: None,
        };
        let mut registrar = BacktestEngineStrategyRegistrar(engine);
        let registered = register_native_strategy(
            &spec.strategy.key,
            &spec.strategy.version,
            ctx.clone(),
            &mut registrar,
        )
        .map_err(|err| BacktestEngineError::InvalidStrategy(err.to_string()))?;
        let registered = if registered {
            true
        } else {
            let mut host = crate::external::NativeRegistrarHost::Backtest(&mut registrar);
            crate::external::register_external_native_strategy(
                &spec.strategy.key,
                &spec.strategy.version,
                ctx,
                &mut host,
            )
            .map_err(|err| BacktestEngineError::InvalidStrategy(err.to_string()))?
        };
        if !registered {
            return Err(BacktestEngineError::InvalidStrategy(
                "native strategy key or version is not registered".into(),
            ));
        }
    } else if let Some(signal_strategy) = signal_strategy {
        let strategy = NautilusSharedStrategy::new_multi(
            StrategyId::from("BACKTEST-001"),
            instruments,
            subscriptions,
            None,
            signal_strategy,
            Arc::clone(&metrics),
        )
        .with_risk_guard(risk_guard.clone())
        .with_equity_tracking(starting_balance_f64, base_currency_code);
        engine
            .add_strategy(strategy)
            .map_err(|err| BacktestEngineError::EngineExecution(err.to_string()))?;
    }

    Ok((metrics, risk_guard))
}

pub(crate) fn extract_backtest_output(
    engine: &BacktestEngine,
    spec: &BacktestRunSpec,
    spec_hash: SpecHash,
    metrics: &SharedStrategyMetrics,
    risk_guard: &SharedRiskGuard,
) -> Result<BacktestExecutionOutput, BacktestEngineError> {
    let result = engine
        .try_get_result()
        .map_err(|err| BacktestEngineError::EngineExecution(err.to_string()))?;
    let canonical = engine
        .get_canonical_result()
        .map_err(|err| BacktestEngineError::EngineExecution(err.to_string()))?;
    let canonical_result_digest = canonical
        .digest()
        .map_err(|err| BacktestEngineError::EngineExecution(err.to_string()))?;
    let canonical_result = canonical.as_value().clone();

    let mut summary: BTreeMap<String, String> = result.summary.into_iter().collect();
    if metrics.orders_denied() > 0 {
        summary.insert("orders_denied".into(), metrics.orders_denied().to_string());
    }
    if metrics.orders_rejected() > 0 {
        summary.insert(
            "orders_rejected".into(),
            metrics.orders_rejected().to_string(),
        );
    }
    if let Some(reason) = metrics.last_rejection_reason() {
        summary.insert("last_order_rejection".into(), reason);
    }
    if metrics.funding_settlements() > 0 {
        summary.insert(
            "funding_settlements".into(),
            metrics.funding_settlements().to_string(),
        );
        summary.insert(
            "net_funding_pnl_usdt".into(),
            format!("{:.4}", metrics.net_funding_pnl_usdt()),
        );
    }
    let stats_pnls: BTreeMap<String, BTreeMap<String, f64>> = result
        .stats_pnls
        .into_iter()
        .map(|(currency, map)| (currency, map.into_iter().collect()))
        .collect();
    let stats_returns: BTreeMap<String, f64> = result.stats_returns.into_iter().collect();
    let stats_general: BTreeMap<String, f64> = result.stats_general.into_iter().collect();

    let base_currency = Currency::from_str(&spec.venue.base_currency).ok();
    let closed_trade_pnls: Vec<RecordedTradePnl> = engine
        .kernel()
        .portfolio
        .borrow()
        .try_analyzer()
        .ok()
        .and_then(|analyzer| analyzer.trade_pnl_records(base_currency.as_ref()))
        .unwrap_or_default()
        .into_iter()
        .map(|(pos_id, ts_event, pnl)| RecordedTradePnl {
            position_id: pos_id.to_string(),
            ts_event_ns: ts_event.as_u64(),
            realized_pnl: pnl,
        })
        .collect();

    let mut equity_points = metrics.equity_points();
    let starting_balance_f64 = spec.venue.starting_balance.parse::<f64>().unwrap_or(0.0);
    let venue_id = match spec.venue.venue {
        DomainVenue::Binance => Venue::from("BINANCE"),
        DomainVenue::Polymarket => Venue::from("POLYMARKET"),
    };
    let final_total_pnl = engine
        .kernel()
        .portfolio
        .try_borrow_mut()
        .ok()
        .and_then(|mut pf| pf.total_pnls(&venue_id, None, None))
        .and_then(|pnls| {
            pnls.into_iter()
                .find(|(c, _)| c.code.as_str() == spec.venue.base_currency)
                .map(|(_, money)| money.as_f64())
        })
        .unwrap_or(0.0);
    let final_equity = starting_balance_f64 + final_total_pnl;
    if let Some(end_ts) = result
        .backtest_end
        .map(|ts| ts.as_u64())
        .or_else(|| equity_points.last().map(|p| p.ts_ns))
        && final_equity.is_finite()
    {
        if let Some(last) = equity_points.last_mut()
            && last.ts_ns == end_ts
        {
            last.equity = final_equity;
        } else {
            equity_points.push(RecordedEquityPoint {
                ts_ns: end_ts,
                equity: final_equity,
            });
        }
    }

    Ok(BacktestExecutionOutput {
        run_id: spec.run_id.0.clone(),
        spec_hash,
        strategy_key: spec.strategy.key.clone(),
        strategy_version: spec.strategy.version.clone(),
        instrument_id: spec.instrument.id.0.clone(),
        canonical_result_digest,
        canonical_result,
        backtest_start_ns: result.backtest_start.map(|ts| ts.as_u64()),
        backtest_end_ns: result.backtest_end.map(|ts| ts.as_u64()),
        iterations: result.iterations,
        quotes_processed: metrics.quotes_received(),
        bars_processed: metrics.bars_received(),
        total_events: result.total_events,
        total_orders: result.total_orders,
        total_positions: result.total_positions,
        fills_observed: metrics.fills_observed(),
        risk_denials: risk_guard.snapshot().denials_count,
        filled_sides: metrics.filled_sides(),
        fills: metrics.fills(),
        equity_points,
        closed_trade_pnls,
        summary,
        stats_pnls,
        stats_returns,
        stats_general,
    })
}

fn build_venue_config(spec: &BacktestRunSpec) -> Result<SimulatedVenueConfig, BacktestEngineError> {
    let venue = match spec.venue.venue {
        DomainVenue::Binance => Venue::from("BINANCE"),
        DomainVenue::Polymarket => Venue::from("POLYMARKET"),
    };
    let oms_type = match spec.venue.oms_type {
        BacktestOmsType::Netting => OmsType::Netting,
        BacktestOmsType::Hedging => OmsType::Hedging,
    };
    let account_type = match spec.venue.account_type {
        BacktestAccountType::Margin => AccountType::Margin,
        BacktestAccountType::Cash => AccountType::Cash,
    };
    let book_type = match spec.venue.book_type {
        BacktestBookType::L1Mbp => BookType::L1_MBP,
        BacktestBookType::L2Mbp => BookType::L2_MBP,
    };
    let currency = Currency::from_str(&spec.venue.base_currency).map_err(|_| {
        BacktestEngineError::InvalidVenueConfig {
            field: "venue.base_currency",
        }
    })?;
    let starting_balance_dec = Decimal::from_str(&spec.venue.starting_balance).map_err(|_| {
        BacktestEngineError::InvalidVenueConfig {
            field: "venue.starting_balance",
        }
    })?;
    let starting_balance = Money::from_decimal(starting_balance_dec, currency).map_err(|_| {
        BacktestEngineError::InvalidVenueConfig {
            field: "venue.starting_balance",
        }
    })?;
    let ten_thousand = Decimal::from(10_000_u32);
    let maker_rate = Decimal::from_str(&spec.venue.maker_fee_bps).map_err(|_| {
        BacktestEngineError::InvalidVenueConfig {
            field: "venue.maker_fee_bps",
        }
    })? / ten_thousand;
    let taker_rate = Decimal::from_str(&spec.venue.taker_fee_bps).map_err(|_| {
        BacktestEngineError::InvalidVenueConfig {
            field: "venue.taker_fee_bps",
        }
    })? / ten_thousand;

    let default_leverage = match spec.venue.default_leverage.as_deref() {
        Some(raw) => {
            Decimal::from_str(raw).map_err(|_| BacktestEngineError::InvalidVenueConfig {
                field: "venue.default_leverage",
            })?
        }
        None => Decimal::ONE,
    };
    let slippage_bps = match spec.venue.slippage_bps.as_deref() {
        Some(raw) => {
            let parsed =
                raw.trim()
                    .parse::<f64>()
                    .map_err(|_| BacktestEngineError::InvalidVenueConfig {
                        field: "venue.slippage_bps",
                    })?;
            if parsed < 0.0 || !parsed.is_finite() {
                return Err(BacktestEngineError::InvalidVenueConfig {
                    field: "venue.slippage_bps",
                });
            }
            parsed
        }
        None => 0.0,
    };
    let fill_model = if slippage_bps > 0.0 {
        FillModelHandle::new(BpsSlippageFillModel::new(slippage_bps))
    } else {
        FillModelHandle::default()
    };
    let latency_model = spec.venue.latency_ms.filter(|&ms| ms > 0).map(|ms| {
        let base_ns = DurationNanos::new(ms.saturating_mul(1_000_000));
        LatencyModelAny::Static(StaticLatencyModel::new(
            base_ns,
            DurationNanos::default(),
            DurationNanos::default(),
            DurationNanos::default(),
        ))
        .into()
    });

    let is_polymarket = spec.venue.venue == DomainVenue::Polymarket;
    SimulatedVenueConfig::builder()
        .venue(venue)
        .oms_type(oms_type)
        .account_type(account_type)
        .book_type(book_type)
        .starting_balances(vec![starting_balance])
        .base_currency(currency)
        .default_leverage(default_leverage)
        .use_reduce_only(!is_polymarket)
        .bar_execution(!is_polymarket)
        .support_contingent_orders(!is_polymarket)
        .allow_cash_borrowing(false)
        .fill_model(fill_model)
        .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::new(maker_rate, taker_rate)).into())
        .maybe_latency_model(latency_model)
        .build()
        .map_err(|_| BacktestEngineError::InvalidVenueConfig { field: "venue" })
}

/// Deterministic adverse basis-point slippage fill model (zero RNG, tick-aligned).
#[derive(Clone, Copy, Debug)]
struct BpsSlippageFillModel {
    slippage_bps: f64,
}

impl BpsSlippageFillModel {
    const fn new(slippage_bps: f64) -> Self {
        Self { slippage_bps }
    }
}

impl FillModel for BpsSlippageFillModel {
    fn is_limit_filled(&mut self) -> anyhow::Result<bool> {
        Ok(true)
    }

    fn is_slipped(&mut self) -> anyhow::Result<bool> {
        Ok(false)
    }

    fn get_orderbook_for_fill_simulation(
        &mut self,
        instrument: &InstrumentAny,
        _order: &OrderAny,
        best_bid: Option<Price>,
        best_ask: Option<Price>,
    ) -> anyhow::Result<Option<OrderBook>> {
        let (Some(best_bid), Some(best_ask)) = (best_bid, best_ask) else {
            return Ok(None);
        };
        let tick = instrument.price_increment().as_f64();
        if tick <= 0.0 || !tick.is_finite() {
            return Ok(None);
        }
        let prec = instrument.price_precision();
        let size_prec = instrument.size_precision();
        let unlimited = Quantity::from_mantissa_exponent(10_000_000_000, 0, size_prec);

        let bid_shift_ticks = ((best_bid.as_f64() * self.slippage_bps / 10_000.0).max(tick) / tick)
            .ceil()
            .max(1.0);
        let ask_shift_ticks = ((best_ask.as_f64() * self.slippage_bps / 10_000.0).max(tick) / tick)
            .ceil()
            .max(1.0);

        let slipped_bid_val = (best_bid.as_f64() - bid_shift_ticks * tick).max(tick);
        let raw_slipped_ask = best_ask.as_f64() + ask_shift_ticks * tick;
        let slipped_ask_val = instrument.max_price().map_or(raw_slipped_ask, |max_px| {
            raw_slipped_ask.min(max_px.as_f64())
        });
        let slipped_bid = Price::new(slipped_bid_val, prec);
        let slipped_ask = Price::new(slipped_ask_val, prec);

        let mut book = OrderBook::new(instrument.id(), BookType::L2_MBP);
        book.add(
            BookOrder::new(NautilusOrderSide::Buy, slipped_bid, unlimited, 1),
            0,
            0,
            UnixNanos::default(),
        );
        book.add(
            BookOrder::new(NautilusOrderSide::Sell, slipped_ask, unlimited, 2),
            0,
            0,
            UnixNanos::default(),
        );
        Ok(Some(book))
    }
}

fn resolve_dataset_path(spec_path: &str, base_dir: &Path) -> PathBuf {
    let raw = Path::new(spec_path);
    if raw.is_absolute() {
        raw.to_path_buf()
    } else {
        base_dir.join(raw)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mountainsea_core::{
        BacktestDataSourceSpec, BacktestVenueSpec, Product, RunId, RunKind, StrategyRef,
        TradingProfile,
    };
    use serde_json::json;

    fn sample_spec() -> BacktestRunSpec {
        BacktestRunSpec {
            schema_version: 1,
            run_id: RunId("unit-bt-btc".into()),
            kind: RunKind::Backtest,
            trading_profile: TradingProfile::Backtest,
            strategy: StrategyRef {
                key: "trend.ema-cross".into(),
                version: "1.0.0".into(),
            },
            strategy_parameters: json!({
                "fast_period": 3,
                "slow_period": 6,
                "trade_size": "0.010"
            }),
            venue: BacktestVenueSpec {
                venue: DomainVenue::Binance,
                product: Product::UsdM,
                oms_type: BacktestOmsType::Netting,
                account_type: BacktestAccountType::Margin,
                book_type: BacktestBookType::L1Mbp,
                starting_balance: "10000.00".into(),
                base_currency: "USDT".into(),
                maker_fee_bps: "2".into(),
                taker_fee_bps: "5".into(),
                slippage_bps: None,
                latency_ms: None,
                default_leverage: None,
            },
            instrument: BacktestInstrumentSpec {
                id: mountainsea_core::InstrumentId("BTCUSDT-PERP.BINANCE".into()),
                raw_symbol: "BTCUSDT".into(),
                base_currency: "BTC".into(),
                quote_currency: "USDT".into(),
                settlement_currency: "USDT".into(),
                price_precision: 2,
                size_precision: 3,
                price_increment: "0.10".into(),
                size_increment: "0.001".into(),
                margin_init: "0.05".into(),
                margin_maint: "0.025".into(),
                outcome: None,
                activation_ns: None,
                expiration_ns: None,
            },
            data: BacktestDataSourceSpec {
                format: BacktestDataFormat::QuoteCsv,
                path: "synthetic.csv".into(),
                bar_interval: None,
                data_types: Vec::new(),
                chunk_size: None,
                extra_instruments: Vec::new(),
            },
            start_ts_ns: None,
            end_ts_ns: None,
            risk_profile: "backtest-default".into(),
            risk_limits: None,
        }
    }

    fn synthetic_quotes(instrument_id: InstrumentId) -> Vec<QuoteTick> {
        let base_ts: u64 = 1_735_689_600_000_000_000;
        let step_ns: u64 = 1_000_000_000;
        let mut mids = vec![50_000.0; 8];
        for i in 1..=14 {
            mids.push(50_000.0 + f64::from(i) * 80.0);
        }
        for i in 1..=18 {
            mids.push(51_120.0 - f64::from(i) * 80.0);
        }
        mids.into_iter()
            .enumerate()
            .map(|(idx, mid)| {
                let ts = UnixNanos::from(base_ts + (idx as u64) * step_ns);
                QuoteTick::new(
                    instrument_id,
                    Price::from(format!("{:.2}", mid - 0.50).as_str()),
                    Price::from(format!("{:.2}", mid + 0.50).as_str()),
                    Quantity::from("1.000"),
                    Quantity::from("1.000"),
                    ts,
                    ts,
                )
            })
            .collect()
    }

    #[test]
    fn csv_parser_validates_header_monotonicity_and_spread() {
        let id = InstrumentId::from("BTCUSDT-PERP.BINANCE");
        let valid = "ts_event_ns,bid_price,ask_price,bid_size,ask_size\n\
                     1000000000,50000.00,50000.50,1.000,1.000\n\
                     2000000000,50010.00,50010.50,1.000,1.000\n";
        let rows = parse_quote_ticks_csv(valid, id).unwrap();
        assert_eq!(rows.len(), 2);

        let reversed = "ts_event_ns,bid_price,ask_price,bid_size,ask_size\n\
                        2000000000,50000.00,50000.50,1.000,1.000\n\
                        1000000000,50010.00,50010.50,1.000,1.000\n";
        assert!(matches!(
            parse_quote_ticks_csv(reversed, id),
            Err(BacktestEngineError::InvalidCsvRow { line: 3, .. })
        ));

        let crossed = "ts_event_ns,bid_price,ask_price,bid_size,ask_size\n\
                       1000000000,50001.00,50000.50,1.000,1.000\n";
        assert!(matches!(
            parse_quote_ticks_csv(crossed, id),
            Err(BacktestEngineError::InvalidCsvRow { line: 2, .. })
        ));
    }

    #[test]
    fn deterministic_backtest_produces_identical_blake3_canonical_digest_across_runs() {
        let spec = sample_spec();
        let id = InstrumentId::from("BTCUSDT-PERP.BINANCE");
        let first = run_backtest_with_quotes(&spec, synthetic_quotes(id)).unwrap();
        let second = run_backtest_with_quotes(&spec, synthetic_quotes(id)).unwrap();

        assert_eq!(first.quotes_processed, 40);
        assert_eq!(first.total_orders, 2);
        assert_eq!(first.fills_observed, 2);
        assert_eq!(
            first.filled_sides,
            vec![DomainOrderSide::Buy, DomainOrderSide::Sell]
        );
        assert_eq!(first.fills.len(), 2);
        assert_eq!(first.fills, second.fills);
        assert_eq!(first.fills[0].instrument_id, "BTCUSDT-PERP.BINANCE");
        assert_eq!(first.fills[0].quantity, "0.010");
        assert!(first.canonical_result_digest.starts_with("blake3:"));
        assert_eq!(
            first.canonical_result_digest,
            second.canonical_result_digest
        );
    }

    #[test]
    fn backtest_respects_time_window_filtering_deterministically() {
        let id = InstrumentId::from("BTCUSDT-PERP.BINANCE");
        let quotes = synthetic_quotes(id);
        let mut windowed = sample_spec();
        windowed.start_ts_ns = Some(quotes[0].ts_event.as_u64());
        windowed.end_ts_ns = Some(quotes[21].ts_event.as_u64());

        let first = run_backtest_with_quotes(&windowed, quotes.clone()).unwrap();
        let second = run_backtest_with_quotes(&windowed, quotes).unwrap();
        assert_eq!(first.quotes_processed, 22);
        assert_eq!(first.filled_sides, vec![DomainOrderSide::Buy]);
        assert_eq!(first.fills.len(), 1);
        assert_eq!(
            first.canonical_result_digest,
            second.canonical_result_digest
        );
    }

    #[test]
    fn smoke_strategy_backtest_processes_all_quotes_with_zero_orders() {
        let mut spec = sample_spec();
        spec.strategy = StrategyRef {
            key: "smoke.exec-tester".into(),
            version: "1.0.0".into(),
        };
        spec.strategy_parameters = json!({});
        let id = InstrumentId::from("BTCUSDT-PERP.BINANCE");
        let output = run_backtest_with_quotes(&spec, synthetic_quotes(id)).unwrap();
        assert_eq!(output.quotes_processed, 40);
        assert_eq!(output.bars_processed, 0);
        assert_eq!(output.total_orders, 0);
        assert_eq!(output.fills_observed, 0);
        assert!(output.fills.is_empty());
        assert!(output.canonical_result_digest.starts_with("blake3:"));
    }

    #[test]
    fn bar_csv_parser_and_bar_driven_backtest_produce_deterministic_fills() {
        let id = InstrumentId::from("BTCUSDT-PERP.BINANCE");
        let bar_type = to_nautilus_bar_type(id, mountainsea_core::BarInterval::Minute1);
        let valid_csv = "ts_event_ns,open,high,low,close,volume\n\
                         60000000000,50000.00,50050.00,49950.00,50020.00,12.500\n\
                         120000000000,50020.00,50100.00,50000.00,50080.00,15.000\n";
        let parsed = parse_bars_csv(valid_csv, bar_type).unwrap();
        assert_eq!(parsed.len(), 2);

        // High below close must be rejected.
        let invalid_ohlc = "ts_event_ns,open,high,low,close,volume\n\
                            60000000000,50000.00,49900.00,49800.00,50020.00,12.500\n";
        assert!(matches!(
            parse_bars_csv(invalid_ohlc, bar_type),
            Err(BacktestEngineError::InvalidCsvRow { line: 2, .. })
        ));

        let mut bar_spec = sample_spec();
        bar_spec.run_id = RunId("unit-bt-btc-bars".into());
        bar_spec.strategy_parameters = json!({
            "fast_period": 3,
            "slow_period": 6,
            "trade_size": "0.010",
            "price_source": "bar_close"
        });
        bar_spec.data = BacktestDataSourceSpec {
            format: BacktestDataFormat::BarCsv,
            path: "synthetic-bars.csv".into(),
            bar_interval: Some(mountainsea_core::BarInterval::Minute1),
            data_types: Vec::new(),
            chunk_size: None,
            extra_instruments: Vec::new(),
        };

        let base_ts: u64 = 1_735_689_600_000_000_000;
        let step_ns: u64 = 60_000_000_000;
        let mut closes = vec![50_000.0; 8];
        for i in 1..=14 {
            closes.push(50_000.0 + f64::from(i) * 80.0);
        }
        for i in 1..=18 {
            closes.push(51_120.0 - f64::from(i) * 80.0);
        }
        let bars: Vec<Bar> = closes
            .into_iter()
            .enumerate()
            .map(|(idx, close)| {
                let ts = UnixNanos::from(base_ts + (idx as u64) * step_ns);
                Bar::new(
                    bar_type,
                    Price::from(format!("{close:.2}").as_str()),
                    Price::from(format!("{:.2}", close + 15.0).as_str()),
                    Price::from(format!("{:.2}", close - 15.0).as_str()),
                    Price::from(format!("{close:.2}").as_str()),
                    Quantity::from("10.000"),
                    ts,
                    ts,
                )
            })
            .collect();

        let first = run_backtest_with_bars(&bar_spec, bars.clone()).unwrap();
        let second = run_backtest_with_bars(&bar_spec, bars).unwrap();
        assert_eq!(first.quotes_processed, 0);
        assert_eq!(first.bars_processed, 40);
        assert_eq!(first.total_orders, 2);
        assert_eq!(first.fills_observed, 2);
        assert_eq!(
            first.filled_sides,
            vec![DomainOrderSide::Buy, DomainOrderSide::Sell]
        );
        assert_eq!(first.fills, second.fills);
        assert_eq!(
            first.canonical_result_digest,
            second.canonical_result_digest
        );
    }

    #[test]
    fn native_bar_ema_strategy_backtest_is_deterministic_and_supports_reduce_only_exit() {
        let id = InstrumentId::from("BTCUSDT-PERP.BINANCE");
        let bar_type = to_nautilus_bar_type(id, mountainsea_core::BarInterval::Minute1);
        let base_ts: u64 = 1_735_689_600_000_000_000;
        let step_ns: u64 = 60_000_000_000;
        let mut closes = vec![50_000.0; 8];
        for i in 1..=14 {
            closes.push(50_000.0 + f64::from(i) * 80.0);
        }
        for i in 1..=18 {
            closes.push(51_120.0 - f64::from(i) * 80.0);
        }
        let bars: Vec<Bar> = closes
            .into_iter()
            .enumerate()
            .map(|(idx, close)| {
                let ts = UnixNanos::from(base_ts + (idx as u64) * step_ns);
                Bar::new(
                    bar_type,
                    Price::from(format!("{close:.2}").as_str()),
                    Price::from(format!("{:.2}", close + 15.0).as_str()),
                    Price::from(format!("{:.2}", close - 15.0).as_str()),
                    Price::from(format!("{close:.2}").as_str()),
                    Quantity::from("10.000"),
                    ts,
                    ts,
                )
            })
            .collect();

        // Standard flip without reduce_only_exit: Buy 0.010 then Sell 0.010 (2 fills).
        let mut standard_spec = sample_spec();
        standard_spec.run_id = RunId("unit-bt-native-bar-std".into());
        standard_spec.strategy = StrategyRef {
            key: mountainsea_strategy::NATIVE_BAR_EMA_KEY.into(),
            version: mountainsea_strategy::NATIVE_BAR_EMA_VERSION.into(),
        };
        standard_spec.strategy_parameters = json!({
            "fast_period": 3,
            "slow_period": 6,
            "trade_size": "0.010",
            "reduce_only_exit": false,
            "close_on_stop": false
        });
        standard_spec.data = BacktestDataSourceSpec {
            format: BacktestDataFormat::BarCsv,
            path: "synthetic-bars.csv".into(),
            bar_interval: Some(mountainsea_core::BarInterval::Minute1),
            data_types: Vec::new(),
            chunk_size: None,
            extra_instruments: Vec::new(),
        };

        let first = run_backtest_with_bars(&standard_spec, bars.clone()).unwrap();
        let second = run_backtest_with_bars(&standard_spec, bars.clone()).unwrap();
        assert_eq!(first.bars_processed, 40);
        assert_eq!(first.quotes_processed, 0);
        assert_eq!(first.total_orders, 2);
        assert_eq!(first.fills_observed, 2);
        assert_eq!(
            first.filled_sides,
            vec![DomainOrderSide::Buy, DomainOrderSide::Sell]
        );
        assert_eq!(first.fills, second.fills);
        assert!(first.canonical_result_digest.starts_with("blake3:"));
        assert_eq!(
            first.canonical_result_digest,
            second.canonical_result_digest
        );

        // With reduce_only_exit = true: Buy 0.010 opens long; Sell signal emits reduce_only Sell
        // 0.010 (flat) + new short Sell 0.010 (3 fills total).
        let mut reduce_spec = standard_spec.clone();
        reduce_spec.run_id = RunId("unit-bt-native-bar-reduce".into());
        reduce_spec.strategy_parameters = json!({
            "fast_period": 3,
            "slow_period": 6,
            "trade_size": "0.010",
            "reduce_only_exit": true,
            "close_on_stop": false
        });
        let reduce_first = run_backtest_with_bars(&reduce_spec, bars.clone()).unwrap();
        let reduce_second = run_backtest_with_bars(&reduce_spec, bars).unwrap();
        assert_eq!(reduce_first.bars_processed, 40);
        assert_eq!(reduce_first.total_orders, 3);
        assert_eq!(reduce_first.fills_observed, 3);
        assert_eq!(
            reduce_first.filled_sides,
            vec![
                DomainOrderSide::Buy,
                DomainOrderSide::Sell,
                DomainOrderSide::Sell
            ]
        );
        assert_eq!(reduce_first.fills, reduce_second.fills);
        assert_eq!(
            reduce_first.canonical_result_digest,
            reduce_second.canonical_result_digest
        );

        // Native bar strategy must fail-closed when invoked on quote_csv without bar subscriptions.
        let mut quote_spec = standard_spec;
        quote_spec.data = BacktestDataSourceSpec {
            format: BacktestDataFormat::QuoteCsv,
            path: "synthetic-quotes.csv".into(),
            bar_interval: None,
            data_types: Vec::new(),
            chunk_size: None,
            extra_instruments: Vec::new(),
        };
        assert!(matches!(
            run_backtest_with_quotes(&quote_spec, synthetic_quotes(id)),
            Err(BacktestEngineError::InvalidStrategy(_))
        ));
    }

    #[test]
    fn native_ewo_lambo_strategy_backtest_runs_ls_atr_and_ls_dca_deterministically() {
        let id = InstrumentId::from("BTCUSDT-PERP.BINANCE");
        let bar_type = to_nautilus_bar_type(id, mountainsea_core::BarInterval::Minute5);
        let base_ts: u64 = 1_735_689_600_000_000_000;
        let step_ns: u64 = 5 * 60_000_000_000;

        let make_bar = |idx: u64, o: f64, h: f64, l: f64, c: f64| -> Bar {
            let ts = UnixNanos::from(base_ts + idx * step_ns);
            Bar::new(
                bar_type,
                Price::from(format!("{o:.2}").as_str()),
                Price::from(format!("{h:.2}").as_str()),
                Price::from(format!("{l:.2}").as_str()),
                Price::from(format!("{c:.2}").as_str()),
                Quantity::from("15.000"),
                ts,
                ts,
            )
        };

        // 1) LsAtr (s1) scenario: stable warmup -> bearish dip -> bullish confirm -> rally -> pullback
        let mut s1_bars = Vec::new();
        for i in 0..14_u64 {
            let mid = 50_000.0 + if i % 2 == 0 { 200.0 } else { -200.0 };
            s1_bars.push(make_bar(i, mid - 100.0, mid + 300.0, mid - 300.0, mid));
        }
        s1_bars.push(make_bar(14, 50_000.0, 50_000.0, 47_500.0, 47_750.0));
        s1_bars.push(make_bar(15, 47_750.0, 47_900.0, 46_000.0, 46_250.0));
        s1_bars.push(make_bar(16, 47_000.0, 49_750.0, 46_900.0, 49_500.0)); // bullish confirm -> EnterLong
        for (idx, close) in [
            (17_u64, 51_000.0),
            (18, 52_500.0),
            (19, 54_250.0),
            (20, 56_000.0),
            (21, 58_000.0),
        ] {
            s1_bars.push(make_bar(
                idx,
                close - 1_000.0,
                close + 250.0,
                close - 1_100.0,
                close,
            ));
        }
        s1_bars.push(make_bar(22, 57_800.0, 57_800.0, 51_000.0, 51_500.0)); // trailing stop hit -> ExitLong
        s1_bars.push(make_bar(23, 51_500.0, 51_700.0, 51_300.0, 51_600.0));

        let mut s1_spec = sample_spec();
        s1_spec.run_id = RunId("unit-bt-native-ewo-lambo-s1".into());
        s1_spec.strategy = StrategyRef {
            key: mountainsea_strategy::NATIVE_EWO_LAMBO_KEY.into(),
            version: mountainsea_strategy::NATIVE_EWO_LAMBO_VERSION.into(),
        };
        s1_spec.strategy_parameters = json!({
            "preset": "ls_atr",
            "base_timeframe": "5m",
            "higher_timeframe": "15m",
            "use_internal_bar_aggregation": true,
            "startup_bars": 12,
            "entry": {
                "fast_ewo": 3,
                "slow_ewo": 6,
                "atr_period": 4,
                "atr_mean_period": 4,
                "ema_lambo_period": 5,
                "ma_buy_period": 4,
                "ma_sell_period": 6,
                "confirm_sma_period": 4,
                "rsi_fast_period": 3,
                "rsi_mid_period": 4,
                "rsi_slow_period": 5,
                "signal_window_bars": 6,
                "lambo2_ema_factor": 0.5,
                "atr_mean_min": 0.001,
                "atr_mean_max": 0.50
            },
            "sizing": {
                "fixed_order_notional_usdt": "1000.00"
            }
        });
        s1_spec.data = BacktestDataSourceSpec {
            format: BacktestDataFormat::BarCsv,
            path: "synthetic-5m-s1.csv".into(),
            bar_interval: Some(mountainsea_core::BarInterval::Minute5),
            data_types: Vec::new(),
            chunk_size: None,
            extra_instruments: Vec::new(),
        };

        let s1_first = run_backtest_with_bars(&s1_spec, s1_bars.clone()).unwrap();
        let s1_second = run_backtest_with_bars(&s1_spec, s1_bars).unwrap();
        assert_eq!(s1_first.bars_processed, 24);
        assert_eq!(s1_first.risk_denials, 0);
        assert_eq!(s1_first.fills_observed, 2);
        assert_eq!(
            s1_first.filled_sides,
            vec![DomainOrderSide::Buy, DomainOrderSide::Sell]
        );
        assert_eq!(s1_first.fills, s1_second.fills);
        assert_eq!(
            s1_first.canonical_result_digest,
            s1_second.canonical_result_digest
        );
        assert!(!s1_first.equity_points.is_empty());

        // 2) LsDca (s2) scenario: warmup -> dip entry -> deeper dip + rebound DCA #1 -> rally exit
        let mut s2_bars = Vec::new();
        for i in 0..14_u64 {
            let mid = 50_000.0 + if i % 2 == 0 { 150.0 } else { -150.0 };
            s2_bars.push(make_bar(i, mid, mid + 250.0, mid - 250.0, mid));
        }
        s2_bars.push(make_bar(14, 50_000.0, 50_000.0, 48_250.0, 48_400.0)); // immediate EnterLong (~48,400)
        s2_bars.push(make_bar(15, 48_400.0, 48_400.0, 47_100.0, 47_200.0)); // fall (-2.48%, no rebound)
        s2_bars.push(make_bar(16, 47_200.0, 47_500.0, 47_150.0, 47_450.0)); // rebound close (-1.96% <= -1.8%) -> DCA #1 Buy
        s2_bars.push(make_bar(17, 47_450.0, 49_200.0, 47_400.0, 49_100.0)); // rally (+2.8% > +1.2% fixed trail)
        s2_bars.push(make_bar(18, 49_100.0, 49_100.0, 48_800.0, 48_900.0)); // pullback hits 0.1% fixed trail -> ExitLong
        s2_bars.push(make_bar(19, 48_900.0, 49_000.0, 48_850.0, 48_950.0));

        let mut s2_spec = s1_spec.clone();
        s2_spec.run_id = RunId("unit-bt-native-ewo-lambo-s2".into());
        s2_spec.strategy_parameters = json!({
            "preset": "ls_dca",
            "base_timeframe": "5m",
            "higher_timeframe": "15m",
            "use_internal_bar_aggregation": true,
            "startup_bars": 12,
            "entry": {
                "fast_ewo": 3,
                "slow_ewo": 6,
                "atr_period": 4,
                "atr_mean_period": 4,
                "ema_lambo_period": 5,
                "ma_buy_period": 4,
                "ma_sell_period": 6,
                "confirm_sma_period": 4,
                "rsi_fast_period": 3,
                "rsi_mid_period": 4,
                "rsi_slow_period": 5
            },
            "signal_exit": {
                "enabled": true,
                "hma_period": 6
            },
            "sizing": {
                "fixed_order_notional_usdt": "500.00"
            }
        });

        let s2_first = run_backtest_with_bars(&s2_spec, s2_bars.clone()).unwrap();
        let s2_second = run_backtest_with_bars(&s2_spec, s2_bars.clone()).unwrap();
        assert_eq!(s2_first.bars_processed, 20);
        assert_eq!(s2_first.risk_denials, 0);
        assert_eq!(
            s2_first.filled_sides,
            vec![
                DomainOrderSide::Buy,
                DomainOrderSide::Buy,
                DomainOrderSide::Sell
            ]
        );
        assert_eq!(s2_first.fills, s2_second.fills);
        assert_eq!(
            s2_first.canonical_result_digest,
            s2_second.canonical_result_digest
        );
        // Combined position exit quantity must equal initial entry + DCA #1 quantity.
        let q0: f64 = s2_first.fills[0].quantity.parse().unwrap();
        let q1: f64 = s2_first.fills[1].quantity.parse().unwrap();
        let q_exit: f64 = s2_first.fills[2].quantity.parse().unwrap();
        assert!((q0 + q1 - q_exit).abs() < 1e-6);

        // 3) Fail-closed when backtest bar_interval mismatches base_timeframe.
        let mut wrong_tf_spec = s1_spec;
        wrong_tf_spec.data.bar_interval = Some(mountainsea_core::BarInterval::Minute1);
        assert!(matches!(
            run_backtest_with_bars(&wrong_tf_spec, s2_bars),
            Err(BacktestEngineError::InvalidStrategy(_))
        ));
    }

    #[test]
    fn simulation_slippage_latency_leverage_and_equity_extraction_work_deterministically() {
        let id = InstrumentId::from("BTCUSDT-PERP.BINANCE");
        let quotes = synthetic_quotes(id);

        let base_spec = sample_spec();
        let base_out = run_backtest_with_quotes(&base_spec, quotes.clone()).unwrap();
        assert!(!base_out.equity_points.is_empty());
        assert_eq!(base_out.fills_observed, 2);

        // 1. Adverse slippage worsens Buy fill price (higher) and Sell fill price (lower).
        let mut slipped_spec = sample_spec();
        slipped_spec.venue.slippage_bps = Some("10".into());
        let slipped_out = run_backtest_with_quotes(&slipped_spec, quotes.clone()).unwrap();
        assert_eq!(slipped_out.fills_observed, 2);
        let base_buy: f64 = base_out.fills[0].price.parse().unwrap();
        let slipped_buy: f64 = slipped_out.fills[0].price.parse().unwrap();
        let base_sell: f64 = base_out.fills[1].price.parse().unwrap();
        let slipped_sell: f64 = slipped_out.fills[1].price.parse().unwrap();
        assert!(
            slipped_buy > base_buy,
            "expected slipped buy {slipped_buy} > base buy {base_buy}"
        );
        assert!(
            slipped_sell < base_sell,
            "expected slipped sell {slipped_sell} < base sell {base_sell}"
        );

        // 2. Static latency delays fill timestamps deterministically.
        let mut delayed_spec = sample_spec();
        delayed_spec.venue.latency_ms = Some(500);
        delayed_spec.venue.default_leverage = Some("5".into());
        let delayed_out = run_backtest_with_quotes(&delayed_spec, quotes).unwrap();
        assert_eq!(delayed_out.fills_observed, 2);
        assert!(
            delayed_out.fills[0].ts_event_ns >= base_out.fills[0].ts_event_ns + 500_000_000,
            "expected delayed fill timestamp >= base + 500ms"
        );
        assert!(!delayed_out.equity_points.is_empty());
    }

    #[test]
    fn polymarket_binary_option_quote_l2_and_expiry_backtest_is_deterministic() {
        use nautilus_model::data::{OrderBookDelta, OrderBookDeltas, order::BookOrder};
        use nautilus_model::enums::{BookAction, RecordFlag};

        const SAMPLE_PM_ID: &str = "0x7ad403c3508f8e3912940fd1a913f227591145ca0614074208e0b962d5fcc422-16040015440196279900485035793550429453516625694844857319147506590755961451627.POLYMARKET";
        let base_ts: u64 = 1_735_689_600_000_000_000;
        let step_ns: u64 = 60_000_000_000; // 1 minute per tick
        let expiration_ns = base_ts + 20 * step_ns;

        let pm_spec = BacktestRunSpec {
            schema_version: 1,
            run_id: RunId("unit-bt-polymarket-quote-mm".into()),
            kind: RunKind::Backtest,
            trading_profile: TradingProfile::Backtest,
            strategy: StrategyRef {
                key: mountainsea_strategy::NATIVE_POLYMARKET_QUOTE_MM_KEY.into(),
                version: mountainsea_strategy::NATIVE_POLYMARKET_QUOTE_MM_VERSION.into(),
            },
            strategy_parameters: json!({
                "entry_min_probability": "0.25",
                "entry_max_probability": "0.45",
                "take_profit_probability": "0.60",
                "stop_loss_probability": "0.15",
                "max_spread": "0.05",
                "order_shares": "10",
                "min_order_shares": "5",
                "max_position_shares": "10",
                "entry_order_type": "limit_gtc",
                "expiry_guard_secs": 300,
                "close_on_stop": true
            }),
            venue: BacktestVenueSpec {
                venue: DomainVenue::Polymarket,
                product: Product::Prediction,
                oms_type: BacktestOmsType::Netting,
                account_type: BacktestAccountType::Cash,
                book_type: BacktestBookType::L1Mbp,
                starting_balance: "1000.00".into(),
                base_currency: "pUSD".into(),
                maker_fee_bps: "0".into(),
                taker_fee_bps: "0".into(),
                slippage_bps: None,
                latency_ms: None,
                default_leverage: None,
            },
            instrument: BacktestInstrumentSpec {
                id: mountainsea_core::InstrumentId(SAMPLE_PM_ID.into()),
                raw_symbol:
                    "16040015440196279900485035793550429453516625694844857319147506590755961451627"
                        .into(),
                base_currency: "pUSD".into(),
                quote_currency: "pUSD".into(),
                settlement_currency: "pUSD".into(),
                price_precision: 4,
                size_precision: 6,
                price_increment: "0.0010".into(),
                size_increment: "0.000001".into(),
                margin_init: "0".into(),
                margin_maint: "0".into(),
                outcome: Some("Yes".into()),
                activation_ns: Some(base_ts),
                expiration_ns: Some(expiration_ns),
            },
            data: BacktestDataSourceSpec {
                format: BacktestDataFormat::QuoteCsv,
                path: "synthetic-polymarket.csv".into(),
                bar_interval: None,
                data_types: Vec::new(),
                chunk_size: None,
                extra_instruments: Vec::new(),
            },
            start_ts_ns: None,
            end_ts_ns: None,
            risk_profile: "backtest-default".into(),
            risk_limits: None,
        };

        // 1. Instrument builder produces BinaryOption with pUSD currency and expiration_ns.
        let built_inst = build_backtest_instrument(&pm_spec.instrument).unwrap();
        assert!(matches!(built_inst, InstrumentAny::BinaryOption(_)));
        assert_eq!(built_inst.quote_currency(), Currency::pUSD());
        assert_eq!(
            built_inst.expiration_ns(),
            Some(UnixNanos::from(expiration_ns))
        );

        let id = InstrumentId::from(SAMPLE_PM_ID);
        let quote_rows = [
            // Wide spread -> Hold
            (0_u64, "0.3000", "0.4200"),
            // Enter Buy 10 @ 0.4000
            (1, "0.3800", "0.4000"),
            (2, "0.4500", "0.4700"),
            // Take Profit -> Sell 10 @ 0.6200
            (3, "0.6200", "0.6400"),
            (4, "0.5200", "0.5400"),
            // Re-enter Buy 10 @ 0.3600
            (5, "0.3400", "0.3600"),
            (6, "0.4400", "0.4600"),
            // Within 300s of expiration_ns (t=16m, 4m remaining) -> Expiry guard flattens @ 0.4800
            (16, "0.4800", "0.5000"),
            // Even in entry band near expiry, refuses new entry
            (17, "0.3400", "0.3600"),
        ];
        let quotes: Vec<QuoteTick> = quote_rows
            .iter()
            .map(|(min, bid, ask)| {
                let ts = UnixNanos::from(base_ts + min * step_ns);
                QuoteTick::new(
                    id,
                    Price::from(*bid),
                    Price::from(*ask),
                    Quantity::from("100.000000"),
                    Quantity::from("100.000000"),
                    ts,
                    ts,
                )
            })
            .collect();

        let first = run_backtest_with_quotes(&pm_spec, quotes.clone()).unwrap();
        let second = run_backtest_with_quotes(&pm_spec, quotes).unwrap();
        assert_eq!(first.quotes_processed, quote_rows.len());
        assert_eq!(first.risk_denials, 0);
        assert_eq!(
            first.filled_sides,
            vec![
                DomainOrderSide::Buy,
                DomainOrderSide::Sell,
                DomainOrderSide::Buy,
                DomainOrderSide::Sell,
            ]
        );
        assert_eq!(first.fills, second.fills);
        assert_eq!(
            first.canonical_result_digest,
            second.canonical_result_digest
        );
        assert!(
            first.equity_points.last().unwrap().equity > 1000.0,
            "profitable Polymarket round-trips should increase pUSD equity"
        );

        // 2. L2_MBP OrderBookDeltas replay on the same BinaryOption strategy.
        let mut l2_spec = pm_spec;
        l2_spec.run_id = RunId("unit-bt-polymarket-l2".into());
        l2_spec.venue.book_type = BacktestBookType::L2Mbp;
        l2_spec.data.format = BacktestDataFormat::ParquetCatalog;
        l2_spec.data.data_types = vec![mountainsea_core::CatalogDataFamily::OrderBookDelta];

        let make_l2_snapshot = |min: u64, seq: u64, bid: &str, ask: &str| {
            let ts = UnixNanos::from(base_ts + min * step_ns);
            let clear = OrderBookDelta::clear(id, seq, ts, ts);
            let add_bid = OrderBookDelta::new(
                id,
                BookAction::Add,
                BookOrder::new(
                    NautilusOrderSide::Buy,
                    Price::from(bid),
                    Quantity::from("100.000000"),
                    1,
                ),
                0,
                seq + 1,
                ts,
                ts,
            );
            let add_ask = OrderBookDelta::new(
                id,
                BookAction::Add,
                BookOrder::new(
                    NautilusOrderSide::Sell,
                    Price::from(ask),
                    Quantity::from("100.000000"),
                    2,
                ),
                RecordFlag::F_LAST as u8,
                seq + 2,
                ts,
                ts,
            );
            OrderBookDeltas::new(id, vec![clear, add_bid, add_ask])
        };

        let batches = vec![
            make_l2_snapshot(1, 1, "0.3800", "0.4000"),
            make_l2_snapshot(2, 10, "0.4600", "0.4800"),
            make_l2_snapshot(3, 20, "0.6200", "0.6400"),
            make_l2_snapshot(4, 30, "0.5500", "0.5700"),
        ];
        let l2_out = run_backtest_with_order_book_deltas(&l2_spec, batches).unwrap();
        assert_eq!(l2_out.risk_denials, 0);
        assert_eq!(
            l2_out.filled_sides,
            vec![DomainOrderSide::Buy, DomainOrderSide::Sell]
        );
        assert!(!l2_out.equity_points.is_empty());

        // 3. Multi-instrument paired YES/NO BinaryOption L2_MBP OrderBookDeltas replay.
        const PAIRED_NO_PM_ID: &str = "0x7ad403c3508f8e3912940fd1a913f227591145ca0614074208e0b962d5fcc422-99999999999999999999999999999999999999999999999999999999999999999999999999999.POLYMARKET";
        let no_spec = BacktestInstrumentSpec {
            id: mountainsea_core::InstrumentId(PAIRED_NO_PM_ID.into()),
            raw_symbol:
                "99999999999999999999999999999999999999999999999999999999999999999999999999999"
                    .into(),
            outcome: Some("No".into()),
            ..l2_spec.instrument.clone()
        };
        let no_id = InstrumentId::from(PAIRED_NO_PM_ID);
        let make_l2_for = |inst: InstrumentId, min: u64, seq: u64, bid: &str, ask: &str| {
            let ts = UnixNanos::from(base_ts + min * step_ns);
            let clear = OrderBookDelta::clear(inst, seq, ts, ts);
            let add_bid = OrderBookDelta::new(
                inst,
                BookAction::Add,
                BookOrder::new(
                    NautilusOrderSide::Buy,
                    Price::from(bid),
                    Quantity::from("100.000000"),
                    1,
                ),
                0,
                seq + 1,
                ts,
                ts,
            );
            let add_ask = OrderBookDelta::new(
                inst,
                BookAction::Add,
                BookOrder::new(
                    NautilusOrderSide::Sell,
                    Price::from(ask),
                    Quantity::from("100.000000"),
                    2,
                ),
                RecordFlag::F_LAST as u8,
                seq + 2,
                ts,
                ts,
            );
            OrderBookDeltas::new(inst, vec![clear, add_bid, add_ask])
        };

        let paired_batches = vec![
            make_l2_for(id, 1, 1, "0.3800", "0.4000"),
            make_l2_for(no_id, 2, 10, "0.3600", "0.3800"),
            make_l2_for(id, 3, 20, "0.6200", "0.6400"),
            make_l2_for(no_id, 4, 30, "0.6100", "0.6300"),
        ];
        let mut paired_spec = l2_spec;
        paired_spec.run_id = RunId("unit-bt-polymarket-l2-paired".into());
        let paired_first = run_backtest_with_multi_instrument_order_book_deltas(
            &paired_spec,
            std::slice::from_ref(&no_spec),
            paired_batches.clone(),
        )
        .unwrap();
        let paired_second = run_backtest_with_multi_instrument_order_book_deltas(
            &paired_spec,
            std::slice::from_ref(&no_spec),
            paired_batches,
        )
        .unwrap();
        assert_eq!(paired_first.risk_denials, 0);
        assert_eq!(
            paired_first.instrument_id,
            format!("{SAMPLE_PM_ID}+{PAIRED_NO_PM_ID}")
        );
        assert_eq!(paired_first.fills_observed, 4);
        assert!(
            paired_first
                .fills
                .iter()
                .any(|f| f.instrument_id == SAMPLE_PM_ID)
        );
        assert!(
            paired_first
                .fills
                .iter()
                .any(|f| f.instrument_id == PAIRED_NO_PM_ID)
        );
        assert_eq!(paired_first.fills, paired_second.fills);
        assert_eq!(
            paired_first.canonical_result_digest,
            paired_second.canonical_result_digest
        );
    }
}
