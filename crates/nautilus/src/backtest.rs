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
    BacktestOmsType, BacktestRunSpec, SpecHash, Venue as DomainVenue,
    config::{canonical_backtest_spec_hash, validate_backtest_static},
};
use mountainsea_strategy::{OrderSide as DomainOrderSide, static_signal_strategy};
use nautilus_backtest::{
    config::{BacktestEngineConfig, SimulatedVenueConfig},
    engine::BacktestEngine,
};
use nautilus_core::UnixNanos;
use nautilus_execution::models::fee::{FeeModelAny, MakerTakerFeeModel};
use nautilus_model::{
    data::{Data, QuoteTick},
    enums::{AccountType, BookType, OmsType},
    identifiers::{InstrumentId, StrategyId, Symbol, TraderId, Venue},
    instruments::{CryptoPerpetual, InstrumentAny},
    types::{Currency, Money, Price, Quantity},
};
use rust_decimal::Decimal;
use serde_json::Value;

use crate::shared_strategy::{NautilusSharedStrategy, RecordedFill, SharedStrategyMetrics};

const MAX_DATA_FILE_BYTES: u64 = 64 * 1024 * 1024;
const EXPECTED_QUOTE_CSV_HEADER: &str = "ts_event_ns,bid_price,ask_price,bid_size,ask_size";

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
    pub total_events: usize,
    pub total_orders: usize,
    pub total_positions: usize,
    pub fills_observed: usize,
    pub filled_sides: Vec<DomainOrderSide>,
    pub fills: Vec<RecordedFill>,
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

/// Constructs a Nautilus [`InstrumentAny::CryptoPerpetual`] from a validated domain
/// [`BacktestInstrumentSpec`].
pub fn build_backtest_instrument(
    spec: &BacktestInstrumentSpec,
) -> Result<InstrumentAny, BacktestEngineError> {
    let instrument_id =
        InstrumentId::from_str(&spec.id.0).map_err(|_| BacktestEngineError::InvalidInstrument {
            field: "instrument.id",
        })?;
    let base_currency = Currency::from_str(&spec.base_currency).map_err(|_| {
        BacktestEngineError::InvalidInstrument {
            field: "instrument.base_currency",
        }
    })?;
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
    let quotes = match spec.data.format {
        BacktestDataFormat::QuoteCsv => load_quote_ticks_csv(&dataset_path, instrument_id)?,
    };
    run_backtest_with_quotes(spec, quotes)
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

    let spec_hash = canonical_backtest_spec_hash(spec);
    let signal_strategy = static_signal_strategy(
        &spec.strategy.key,
        &spec.strategy.version,
        &spec.strategy_parameters,
    )
    .map_err(|err| BacktestEngineError::InvalidStrategy(err.to_string()))?;

    let instrument = build_backtest_instrument(&spec.instrument)?;
    let instrument_id = InstrumentId::from_str(&spec.instrument.id.0).map_err(|_| {
        BacktestEngineError::InvalidInstrument {
            field: "instrument.id",
        }
    })?;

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
    guard
        .0
        .add_instrument(&instrument)
        .map_err(|err| BacktestEngineError::EngineExecution(err.to_string()))?;

    let metrics = Arc::new(SharedStrategyMetrics::default());
    let strategy = NautilusSharedStrategy::new(
        StrategyId::from("BACKTEST-001"),
        instrument_id,
        None,
        signal_strategy,
        Arc::clone(&metrics),
    );
    guard
        .0
        .add_strategy(strategy)
        .map_err(|err| BacktestEngineError::EngineExecution(err.to_string()))?;

    let data: Vec<Data> = quotes.into_iter().map(Data::Quote).collect();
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

    let result = guard
        .0
        .try_get_result()
        .map_err(|err| BacktestEngineError::EngineExecution(err.to_string()))?;
    let canonical = guard
        .0
        .get_canonical_result()
        .map_err(|err| BacktestEngineError::EngineExecution(err.to_string()))?;
    let canonical_result_digest = canonical
        .digest()
        .map_err(|err| BacktestEngineError::EngineExecution(err.to_string()))?;
    let canonical_result = canonical.as_value().clone();

    let summary: BTreeMap<String, String> = result.summary.into_iter().collect();
    let stats_pnls: BTreeMap<String, BTreeMap<String, f64>> = result
        .stats_pnls
        .into_iter()
        .map(|(currency, map)| (currency, map.into_iter().collect()))
        .collect();
    let stats_returns: BTreeMap<String, f64> = result.stats_returns.into_iter().collect();
    let stats_general: BTreeMap<String, f64> = result.stats_general.into_iter().collect();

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
        total_events: result.total_events,
        total_orders: result.total_orders,
        total_positions: result.total_positions,
        fills_observed: metrics.fills_observed(),
        filled_sides: metrics.filled_sides(),
        fills: metrics.fills(),
        summary,
        stats_pnls,
        stats_returns,
        stats_general,
    })
}

fn build_venue_config(spec: &BacktestRunSpec) -> Result<SimulatedVenueConfig, BacktestEngineError> {
    let venue = match spec.venue.venue {
        DomainVenue::Binance => Venue::from("BINANCE"),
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

    SimulatedVenueConfig::builder()
        .venue(venue)
        .oms_type(oms_type)
        .account_type(account_type)
        .book_type(book_type)
        .starting_balances(vec![starting_balance])
        .base_currency(currency)
        .default_leverage(Decimal::ONE)
        .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::new(maker_rate, taker_rate)).into())
        .build()
        .map_err(|_| BacktestEngineError::InvalidVenueConfig { field: "venue" })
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
            },
            data: BacktestDataSourceSpec {
                format: BacktestDataFormat::QuoteCsv,
                path: "synthetic.csv".into(),
            },
            start_ts_ns: None,
            end_ts_ns: None,
            risk_profile: "backtest-default".into(),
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
        assert_eq!(output.total_orders, 0);
        assert_eq!(output.fills_observed, 0);
        assert!(output.fills.is_empty());
        assert!(output.canonical_result_digest.starts_with("blake3:"));
    }
}
