//! Offline Nautilus `ParquetDataCatalog` + streaming `BacktestNode` adapter.
//!
//! Natively consumes standard Nautilus Rust `ParquetDataCatalog` layouts (`rust_canonical_only`),
//! including read-only catalogs captured by external `catalog_capture` processes (concurrent
//! unsealed `*.parquet.part` segment files and optional `native_frames_v1` continuity metadata).
//! Zero Python / `pyo3` dependencies; gated behind the opt-in `parquet-catalog` feature.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::Read,
    path::{Path, PathBuf},
    str::FromStr,
};

use mountainsea_core::{
    BacktestAccountType, BacktestBookType, BacktestDataFormat, BacktestInstrumentSpec,
    BacktestOmsType, BacktestRunSpec, BarInterval, CANONICAL_PARQUET_LAYOUT_V1,
    CaptureWindowSummaryV1, CatalogDataFamily, DATASET_MANIFEST_SCHEMA_VERSION_V1,
    DataSubscription, DatasetFileEntryV1, DatasetManifestV1, Venue as DomainVenue,
    config::{canonical_backtest_spec_hash, validate_backtest_static},
};
use nautilus_backtest::{
    config::{BacktestDataConfig, BacktestEngineConfig, BacktestRunConfig, BacktestVenueConfig},
    node::BacktestNode,
};
use nautilus_core::{DurationNanos, UnixNanos, datetime::iso8601_to_unix_nanos};
use nautilus_execution::models::{
    fee::{FeeModelAny, MakerTakerFeeModel},
    fill::{FillModelAny, OneTickSlippageFillModel},
    latency::{LatencyModelAny, StaticLatencyModel},
};
use nautilus_model::{
    data::NautilusDataType,
    enums::{AccountType, BookType, OmsType},
    identifiers::{InstrumentId, TraderId},
    types::Currency,
};
use nautilus_persistence::{
    backend::parquet::catalog::ParquetDataCatalog, config::DataCatalogConfig,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use rust_decimal::Decimal;
use ustr::Ustr;

use crate::{
    backtest::{
        BacktestEngineError, BacktestExecutionOutput, attach_backtest_strategy,
        build_backtest_instrument, extract_backtest_output, load_bars_csv, load_quote_ticks_csv,
    },
    builders::to_nautilus_bar_type,
};

const CAPTURE_CONTRACT_KEY: &str = "capture_contract";
const CAPTURE_WINDOW_ID_KEY: &str = "capture_window_id";
const CAPTURE_SEGMENT_INDEX_KEY: &str = "capture_segment_index";
const CAPTURE_INITIALIZATION_ROWS_KEY: &str = "capture_initialization_rows";

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CatalogError {
    #[error("invalid catalog path or URI: {0}")]
    InvalidPath(String),
    #[error("catalog I/O error: {0}")]
    Io(String),
    #[error("catalog import validation error: {0}")]
    InvalidImport(String),
    #[error("parquet catalog error: {0}")]
    Parquet(String),
}

/// Request to import a local CSV dataset (`quote_csv` or `bar_csv`) plus its instrument definition
/// into a canonical Nautilus Rust `ParquetDataCatalog` (`rust_canonical_only`).
#[derive(Clone, Debug)]
pub struct CatalogImportRequest {
    pub source_csv: PathBuf,
    pub catalog_dir: PathBuf,
    pub format: BacktestDataFormat,
    pub instrument: BacktestInstrumentSpec,
    pub bar_interval: Option<BarInterval>,
    pub dataset_id: Option<String>,
}

struct NodeDisposeGuard(BacktestNode);

impl Drop for NodeDisposeGuard {
    fn drop(&mut self) {
        self.0.dispose();
    }
}

/// Resolves a local path or `file://...` URI relative to `base_dir` without introducing Windows
/// `\\?\` extended prefixes that interfere with URI-based object stores.
pub fn resolve_catalog_dir(spec_path: &str, base_dir: &Path) -> Result<PathBuf, CatalogError> {
    let trimmed = spec_path.trim();
    if trimmed.is_empty() || trimmed.chars().any(char::is_control) {
        return Err(CatalogError::InvalidPath(
            "catalog path must be non-empty without control characters".into(),
        ));
    }

    let raw_path = if let Some((scheme, rest)) = trimmed.split_once("://") {
        if !scheme.eq_ignore_ascii_case("file") {
            return Err(CatalogError::InvalidPath(
                "offline catalog supports local paths or file:// URIs only".into(),
            ));
        }
        if rest.trim().is_empty() {
            return Err(CatalogError::InvalidPath(
                "file:// catalog URI must include a non-empty path".into(),
            ));
        }
        strip_file_uri_windows_slash(rest)
    } else {
        trimmed
    };

    let candidate = Path::new(raw_path);
    let resolved = if candidate.is_absolute() {
        candidate.to_path_buf()
    } else {
        base_dir.join(candidate)
    };
    Ok(normalize_dot_segments(&resolved))
}

fn strip_file_uri_windows_slash(rest: &str) -> &str {
    // Handles `file:///C:/path/to/catalog` -> `C:/path/to/catalog` on Windows while preserving
    // Unix absolute paths (`file:///tmp/catalog` -> `/tmp/catalog`) and `catalog_capture`
    // relative URIs (`file://./data/binance-perp-bars` -> `./data/binance-perp-bars`).
    let bytes = rest.as_bytes();
    if bytes.len() >= 3 && bytes[0] == b'/' && bytes[1].is_ascii_alphabetic() && bytes[2] == b':' {
        &rest[1..]
    } else {
        rest
    }
}

fn normalize_dot_segments(path: &Path) -> PathBuf {
    use std::path::Component;
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                if !out.pop() {
                    out.push(comp);
                }
            }
            other => out.push(other),
        }
    }
    if out.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        out
    }
}

/// Imports a local CSV dataset (`quote_csv` or `bar_csv`) and its `CryptoPerpetual` instrument
/// definition into a canonical Nautilus Rust `ParquetDataCatalog` (`rust_canonical_only`) and
/// returns a deterministic [`DatasetManifestV1`].
pub fn import_csv_to_parquet_catalog(
    req: &CatalogImportRequest,
) -> Result<DatasetManifestV1, CatalogError> {
    let instrument = build_backtest_instrument(&req.instrument)
        .map_err(|err| CatalogError::InvalidImport(err.to_string()))?;
    let instrument_id = InstrumentId::from_str(&req.instrument.id.0)
        .map_err(|_| CatalogError::InvalidImport("invalid canonical instrument ID".into()))?;

    fs::create_dir_all(&req.catalog_dir)
        .map_err(|err| CatalogError::Io(format!("failed to create catalog dir: {}", err.kind())))?;

    let catalog = ParquetDataCatalog::builder()
        .uri(&req.catalog_dir)
        .build()
        .map_err(|err| CatalogError::Parquet(err.to_string()))?;

    catalog
        .write_instruments(vec![instrument])
        .map_err(|err| CatalogError::Parquet(err.to_string()))?;

    match req.format {
        BacktestDataFormat::QuoteCsv => {
            let quotes = load_quote_ticks_csv(&req.source_csv, instrument_id)
                .map_err(|err| CatalogError::InvalidImport(err.to_string()))?;
            catalog
                .write_to_parquet(&quotes, None, None, None)
                .map_err(|err| CatalogError::Parquet(err.to_string()))?;
        }
        BacktestDataFormat::BarCsv => {
            let interval = req.bar_interval.ok_or_else(|| {
                CatalogError::InvalidImport(
                    "bar_interval is required when importing bar_csv datasets".into(),
                )
            })?;
            let bar_type = to_nautilus_bar_type(instrument_id, interval);
            let bars = load_bars_csv(&req.source_csv, bar_type)
                .map_err(|err| CatalogError::InvalidImport(err.to_string()))?;
            catalog
                .write_to_parquet(&bars, None, None, None)
                .map_err(|err| CatalogError::Parquet(err.to_string()))?;
        }
        BacktestDataFormat::ParquetCatalog => {
            return Err(CatalogError::InvalidImport(
                "import source format must be quote_csv or bar_csv".into(),
            ));
        }
    }

    let catalog_path_str = req.catalog_dir.to_string_lossy();
    inspect_parquet_catalog(&catalog_path_str, Path::new("."), req.dataset_id.as_deref())
}

/// Inspects a Nautilus Rust `ParquetDataCatalog` (`rust_canonical_only`) strictly read-only.
///
/// Scans `{catalog_root}/data/` (ignoring optional `{catalog_root}/metadata/` operator directories),
/// reports active unsealed `*.parquet.part` segment files separately without failing, computes
/// per-file and manifest-level BLAKE3 digests, reads exact row counts from Parquet footers, and
/// summarizes `catalog_capture` `native_frames_v1` continuity windows with gap detection.
pub fn inspect_parquet_catalog(
    catalog_spec: &str,
    base_dir: &Path,
    dataset_id: Option<&str>,
) -> Result<DatasetManifestV1, CatalogError> {
    let catalog_dir = resolve_catalog_dir(catalog_spec, base_dir)?;
    if !catalog_dir.is_dir() {
        return Err(CatalogError::InvalidPath(
            "catalog directory does not exist".into(),
        ));
    }

    let data_dir = catalog_dir.join("data");
    if !data_dir.is_dir() {
        return Err(CatalogError::InvalidPath(
            "catalog root is missing canonical data/ directory".into(),
        ));
    }

    let mut discovered_paths = Vec::new();
    collect_files_recursive(&data_dir, &mut discovered_paths)?;
    discovered_paths.sort();

    let mut files = Vec::new();
    let mut active_part_files = Vec::new();
    let mut instruments = BTreeSet::new();
    let mut data_families = BTreeSet::new();
    let mut total_rows: u64 = 0;
    let mut total_bytes: u64 = 0;
    let mut global_start_ts: Option<u64> = None;
    let mut global_end_ts: Option<u64> = None;

    for abs_path in discovered_paths {
        let rel = abs_path
            .strip_prefix(&catalog_dir)
            .map_err(|err| CatalogError::Io(err.to_string()))?;
        let rel_posix = path_to_posix(rel);
        let file_name = abs_path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or_default();

        if file_name.ends_with(".parquet.part") {
            active_part_files.push(rel_posix);
            continue;
        }
        if !file_name.ends_with(".parquet") {
            continue;
        }

        let rel_under_data = abs_path
            .strip_prefix(&data_dir)
            .map_err(|err| CatalogError::Io(err.to_string()))?;
        let (family, identifier) = classify_catalog_rel_path(rel_under_data);

        data_families.insert(family.clone());
        if let Some(inst) = extract_canonical_instrument_id(&family, &identifier) {
            instruments.insert(inst);
        }

        let (size_bytes, blake3_hex) = hash_file_blake3(&abs_path)?;
        let parquet_meta = inspect_parquet_file_metadata(&abs_path)?;
        let (start_ts_ns, end_ts_ns) = parse_nautilus_filename_timestamps(file_name);

        total_bytes = total_bytes.saturating_add(size_bytes);
        if let Some(rows) = parquet_meta.row_count {
            total_rows = total_rows.saturating_add(rows);
        }
        if let Some(ts) = start_ts_ns {
            global_start_ts = Some(global_start_ts.map_or(ts, |cur| cur.min(ts)));
        }
        if let Some(ts) = end_ts_ns {
            global_end_ts = Some(global_end_ts.map_or(ts, |cur| cur.max(ts)));
        }

        files.push(DatasetFileEntryV1 {
            family,
            identifier,
            relative_path: rel_posix,
            size_bytes,
            row_count: parquet_meta.row_count,
            start_ts_ns,
            end_ts_ns,
            blake3_hex,
            capture_contract: parquet_meta.capture_contract,
            capture_window_id: parquet_meta.capture_window_id,
            capture_segment_index: parquet_meta.capture_segment_index,
            capture_initialization_rows: parquet_meta.capture_initialization_rows,
        });
    }

    files.sort_by(|a, b| a.relative_path.cmp(&b.relative_path));
    active_part_files.sort();

    let capture_windows = summarize_capture_windows(&files);
    let manifest_blake3_hex = compute_manifest_digest(&files);
    let resolved_dataset_id = dataset_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .or_else(|| {
            catalog_dir
                .file_name()
                .and_then(|s| s.to_str())
                .map(ToOwned::to_owned)
        })
        .unwrap_or_else(|| "parquet-catalog".to_owned());

    Ok(DatasetManifestV1 {
        schema_version: DATASET_MANIFEST_SCHEMA_VERSION_V1,
        dataset_id: resolved_dataset_id,
        catalog_path: path_to_posix(&catalog_dir),
        layout: CANONICAL_PARQUET_LAYOUT_V1.to_owned(),
        instruments: instruments.into_iter().collect(),
        data_families: data_families.into_iter().collect(),
        total_files: files.len(),
        total_rows,
        total_bytes,
        start_ts_ns: global_start_ts,
        end_ts_ns: global_end_ts,
        active_part_files,
        capture_windows,
        files,
        manifest_blake3_hex,
    })
}

/// Runs an offline deterministic backtest from a Nautilus Rust `ParquetDataCatalog` using
/// [`BacktestNode`] (oneshot when `chunk_size` is `None`, or timestamp-aligned chunked streaming
/// when `chunk_size` is `Some(n)`).
///
/// Directly loads real `InstrumentAny` definitions from the catalog (compatible with
/// `catalog_capture`) and mounts the unified native/shared strategy, `MountainSeaRuntimeObserver`,
/// and `PlatformRiskGuard` on the built engine.
pub fn run_backtest_from_parquet_catalog(
    spec: &BacktestRunSpec,
    base_dir: &Path,
) -> Result<BacktestExecutionOutput, BacktestEngineError> {
    validate_backtest_static(spec)
        .map_err(|err| BacktestEngineError::InvalidSpec(err.to_string()))?;
    if spec.data.format != BacktestDataFormat::ParquetCatalog {
        return Err(BacktestEngineError::InvalidSpec(
            "expected data.format = parquet_catalog".into(),
        ));
    }

    let catalog_dir = resolve_catalog_dir(&spec.data.path, base_dir)
        .map_err(|err| BacktestEngineError::DataLoad(err.to_string()))?;
    if !catalog_dir.is_dir() {
        return Err(BacktestEngineError::DataLoad(
            "parquet catalog directory does not exist".into(),
        ));
    }
    let catalog_path_str = catalog_dir.to_string_lossy().into_owned();

    let mut instruments = Vec::with_capacity(1 + spec.data.extra_instruments.len());
    instruments.push(InstrumentId::from_str(&spec.instrument.id.0).map_err(|_| {
        BacktestEngineError::InvalidInstrument {
            field: "instrument.id",
        }
    })?);
    for extra in &spec.data.extra_instruments {
        instruments.push(InstrumentId::from_str(&extra.0).map_err(|_| {
            BacktestEngineError::InvalidInstrument {
                field: "data.extra_instruments",
            }
        })?);
    }

    let venue_config = build_node_venue_config(spec)?;
    let start = spec.start_ts_ns.map(UnixNanos::from);
    let end = spec.end_ts_ns.map(UnixNanos::from);

    let mut data_configs = Vec::with_capacity(spec.data.data_types.len());
    let mut subscriptions = Vec::new();
    for family in &spec.data.data_types {
        let catalog_cfg = DataCatalogConfig::builder()
            .path(catalog_path_str.clone())
            .read_only(true)
            .build()
            .map_err(|err| BacktestEngineError::DataLoad(err.to_string()))?;

        let data_cfg = match family {
            CatalogDataFamily::QuoteTick => {
                subscriptions.push(DataSubscription::Quotes);
                BacktestDataConfig::builder()
                    .data_type(NautilusDataType::QuoteTick)
                    .catalog(catalog_cfg)
                    .instrument_ids(instruments.clone())
                    .maybe_start_time(start)
                    .maybe_end_time(end)
                    .build()
            }
            CatalogDataFamily::TradeTick => {
                subscriptions.push(DataSubscription::Trades);
                BacktestDataConfig::builder()
                    .data_type(NautilusDataType::TradeTick)
                    .catalog(catalog_cfg)
                    .instrument_ids(instruments.clone())
                    .maybe_start_time(start)
                    .maybe_end_time(end)
                    .build()
            }
            CatalogDataFamily::Bar => {
                let interval = spec.data.bar_interval.ok_or_else(|| {
                    BacktestEngineError::InvalidSpec(
                        "bar_interval is required when parquet_catalog includes bar data".into(),
                    )
                })?;
                subscriptions.push(DataSubscription::Bars(interval));
                let bar_types: Vec<String> = instruments
                    .iter()
                    .map(|id| to_nautilus_bar_type(*id, interval).to_string())
                    .collect();
                BacktestDataConfig::builder()
                    .data_type(NautilusDataType::Bar)
                    .catalog(catalog_cfg)
                    .bar_types(bar_types)
                    .maybe_start_time(start)
                    .maybe_end_time(end)
                    .build()
            }
            CatalogDataFamily::OrderBookDelta => {
                subscriptions.push(DataSubscription::BookDeltas);
                BacktestDataConfig::builder()
                    .data_type(NautilusDataType::OrderBookDelta)
                    .catalog(catalog_cfg)
                    .instrument_ids(instruments.clone())
                    .batch_deltas(true)
                    .maybe_start_time(start)
                    .maybe_end_time(end)
                    .build()
            }
            CatalogDataFamily::MarkPrice => BacktestDataConfig::builder()
                .data_type(NautilusDataType::MarkPriceUpdate)
                .catalog(catalog_cfg)
                .instrument_ids(instruments.clone())
                .maybe_start_time(start)
                .maybe_end_time(end)
                .build(),
            CatalogDataFamily::IndexPrice => BacktestDataConfig::builder()
                .data_type(NautilusDataType::IndexPriceUpdate)
                .catalog(catalog_cfg)
                .instrument_ids(instruments.clone())
                .maybe_start_time(start)
                .maybe_end_time(end)
                .build(),
            CatalogDataFamily::FundingRate => BacktestDataConfig::builder()
                .data_type(NautilusDataType::FundingRateUpdate)
                .catalog(catalog_cfg)
                .instrument_ids(instruments.clone())
                .maybe_start_time(start)
                .maybe_end_time(end)
                .build(),
        }
        .map_err(|err| BacktestEngineError::DataLoad(err.to_string()))?;

        data_configs.push(data_cfg);
    }

    let engine_config = BacktestEngineConfig::builder()
        .trader_id(TraderId::from("MOUNTAINSEA-BT"))
        .bypass_logging(true)
        .run_analysis(true)
        .build();

    let run_config = BacktestRunConfig::builder()
        .id(spec.run_id.0.clone())
        .venues(vec![venue_config])
        .data(data_configs)
        .engine(engine_config)
        .maybe_chunk_size(spec.data.chunk_size)
        .raise_exception(true)
        .dispose_on_completion(false)
        .maybe_start(start)
        .maybe_end(end)
        .build()
        .map_err(|err| BacktestEngineError::InvalidSpec(err.to_string()))?;

    let node = BacktestNode::new(vec![run_config])
        .map_err(|err| BacktestEngineError::EngineExecution(err.to_string()))?;
    let mut guard = NodeDisposeGuard(node);

    guard
        .0
        .build()
        .map_err(|err| BacktestEngineError::EngineExecution(err.to_string()))?;

    let (metrics, risk_guard) = {
        let engine = guard.0.get_engine_mut(&spec.run_id.0).ok_or_else(|| {
            BacktestEngineError::EngineExecution(
                "BacktestNode did not build expected engine".into(),
            )
        })?;
        attach_backtest_strategy(engine, spec, instruments, subscriptions)?
    };

    let _results = guard
        .0
        .run()
        .map_err(|err| BacktestEngineError::EngineExecution(err.to_string()))?;

    let engine = guard.0.get_engine(&spec.run_id.0).ok_or_else(|| {
        BacktestEngineError::EngineExecution("BacktestNode engine missing after run".into())
    })?;
    let spec_hash = canonical_backtest_spec_hash(spec);
    extract_backtest_output(engine, spec, spec_hash, &metrics, &risk_guard)
}

fn build_node_venue_config(
    spec: &BacktestRunSpec,
) -> Result<BacktestVenueConfig, BacktestEngineError> {
    let venue_name = match spec.venue.venue {
        DomainVenue::Binance => Ustr::from("BINANCE"),
        DomainVenue::Polymarket => Ustr::from("POLYMARKET"),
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
            raw.trim()
                .parse::<f64>()
                .map_err(|_| BacktestEngineError::InvalidVenueConfig {
                    field: "venue.slippage_bps",
                })?
        }
        None => 0.0,
    };
    let fill_model = if slippage_bps > 0.0 {
        let model = OneTickSlippageFillModel::new(1.0, 1.0, Some(0)).map_err(|_| {
            BacktestEngineError::InvalidVenueConfig {
                field: "venue.slippage_bps",
            }
        })?;
        Some(FillModelAny::OneTickSlippage(model))
    } else {
        None
    };
    let latency_model = spec.venue.latency_ms.filter(|&ms| ms > 0).map(|ms| {
        let base_ns = DurationNanos::new(ms.saturating_mul(1_000_000));
        LatencyModelAny::Static(StaticLatencyModel::new(
            base_ns,
            DurationNanos::default(),
            DurationNanos::default(),
            DurationNanos::default(),
        ))
    });

    let is_polymarket = spec.venue.venue == DomainVenue::Polymarket;
    BacktestVenueConfig::builder()
        .name(venue_name)
        .oms_type(oms_type)
        .account_type(account_type)
        .book_type(book_type)
        .starting_balances(vec![format!(
            "{} {}",
            spec.venue.starting_balance, spec.venue.base_currency
        )])
        .base_currency(currency)
        .default_leverage(default_leverage)
        .use_reduce_only(!is_polymarket)
        .bar_execution(!is_polymarket)
        .support_contingent_orders(!is_polymarket)
        .allow_cash_borrowing(false)
        .maybe_fill_model(fill_model)
        .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::new(
            maker_rate, taker_rate,
        )))
        .maybe_latency_model(latency_model)
        .build()
        .map_err(|_| BacktestEngineError::InvalidVenueConfig { field: "venue" })
}

struct ParquetFileMetadata {
    row_count: Option<u64>,
    capture_contract: Option<String>,
    capture_window_id: Option<String>,
    capture_segment_index: Option<u64>,
    capture_initialization_rows: Option<u64>,
}

fn inspect_parquet_file_metadata(path: &Path) -> Result<ParquetFileMetadata, CatalogError> {
    let file = fs::File::open(path)
        .map_err(|err| CatalogError::Io(format!("cannot open parquet file: {}", err.kind())))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|err| CatalogError::Parquet(format!("invalid parquet file: {err}")))?;

    let num_rows = builder.metadata().file_metadata().num_rows();
    let row_count = u64::try_from(num_rows).ok();
    let schema_meta = builder.schema().metadata();

    let capture_contract = schema_meta.get(CAPTURE_CONTRACT_KEY).cloned();
    let capture_window_id = schema_meta.get(CAPTURE_WINDOW_ID_KEY).cloned();
    let capture_segment_index = schema_meta
        .get(CAPTURE_SEGMENT_INDEX_KEY)
        .and_then(|raw| raw.parse::<u64>().ok());
    let capture_initialization_rows = schema_meta
        .get(CAPTURE_INITIALIZATION_ROWS_KEY)
        .and_then(|raw| raw.parse::<u64>().ok());

    Ok(ParquetFileMetadata {
        row_count,
        capture_contract,
        capture_window_id,
        capture_segment_index,
        capture_initialization_rows,
    })
}

fn hash_file_blake3(path: &Path) -> Result<(u64, String), CatalogError> {
    let mut file = fs::File::open(path)
        .map_err(|err| CatalogError::Io(format!("cannot open file for hashing: {}", err.kind())))?;
    let mut hasher = blake3::Hasher::new();
    let mut buf = [0_u8; 64 * 1024];
    let mut total_bytes: u64 = 0;
    loop {
        let n = file
            .read(&mut buf)
            .map_err(|err| CatalogError::Io(format!("failed reading file: {}", err.kind())))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total_bytes = total_bytes.saturating_add(n as u64);
    }
    Ok((total_bytes, hasher.finalize().to_hex().to_string()))
}

fn collect_files_recursive(dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), CatalogError> {
    let entries = fs::read_dir(dir)
        .map_err(|err| CatalogError::Io(format!("failed to read directory: {}", err.kind())))?;
    for entry in entries {
        let entry = entry
            .map_err(|err| CatalogError::Io(format!("directory entry error: {}", err.kind())))?;
        let path = entry.path();
        if path.is_dir() {
            collect_files_recursive(&path, out)?;
        } else if path.is_file() {
            out.push(path);
        }
    }
    Ok(())
}

fn path_to_posix(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

fn classify_catalog_rel_path(rel_under_data: &Path) -> (String, String) {
    let parts: Vec<String> = rel_under_data
        .components()
        .map(|c| c.as_os_str().to_string_lossy().into_owned())
        .collect();
    if parts.len() >= 3 && parts[0] == "custom" {
        let family = format!("custom/{}", parts[1]);
        let identifier = if parts.len() >= 4 {
            parts[2..parts.len() - 1].join("/")
        } else {
            String::new()
        };
        (family, identifier)
    } else if parts.len() >= 3 {
        (parts[0].clone(), parts[1..parts.len() - 1].join("/"))
    } else if parts.len() == 2 {
        (parts[0].clone(), String::new())
    } else {
        ("unknown".to_owned(), String::new())
    }
}

fn extract_canonical_instrument_id(family: &str, identifier: &str) -> Option<String> {
    if identifier.is_empty() || family.starts_with("custom/") {
        return None;
    }
    if family == "bars" {
        let standard = identifier.split('@').next().unwrap_or(identifier);
        let pieces: Vec<&str> = standard.rsplitn(5, '-').collect();
        if pieces.len() == 5 && pieces[3].chars().all(|c| c.is_ascii_digit()) {
            return Some(pieces[4].to_owned());
        }
    }
    if identifier.contains('.') {
        Some(identifier.to_owned())
    } else {
        None
    }
}

fn parse_nautilus_filename_timestamps(file_name: &str) -> (Option<u64>, Option<u64>) {
    let Some(stem) = file_name.strip_suffix(".parquet") else {
        return (None, None);
    };
    let parts: Vec<&str> = stem.split('_').collect();
    if parts.len() < 2 {
        return (None, None);
    }
    let start = parse_file_timestamp_ns(parts[0]);
    let end = parse_file_timestamp_ns(parts[1]);
    (start, end)
}

fn parse_file_timestamp_ns(file_ts: &str) -> Option<u64> {
    let (date_part, time_part) = file_ts.split_once('T')?;
    let time_part = time_part.strip_suffix('Z')?;
    let iso = match time_part.rsplit_once('-') {
        Some((hms, nanos)) => format!("{date_part}T{}.{nanos}Z", hms.replace('-', ":")),
        None => format!("{date_part}T{}Z", time_part.replace('-', ":")),
    };
    iso8601_to_unix_nanos(&iso).ok().map(|ts| ts.as_u64())
}

fn summarize_capture_windows(files: &[DatasetFileEntryV1]) -> Vec<CaptureWindowSummaryV1> {
    type WindowKey = (String, String, String);
    let mut grouped: BTreeMap<WindowKey, Vec<&DatasetFileEntryV1>> = BTreeMap::new();
    for entry in files {
        if let Some(ref window_id) = entry.capture_window_id {
            grouped
                .entry((
                    entry.family.clone(),
                    entry.identifier.clone(),
                    window_id.clone(),
                ))
                .or_default()
                .push(entry);
        }
    }

    let mut summaries = Vec::with_capacity(grouped.len());
    for ((family, identifier, window_id), entries) in grouped {
        let mut ordinals = BTreeSet::new();
        let mut total_rows: u64 = 0;
        let mut initialization_rows: u64 = 0;

        for entry in &entries {
            if let Some(ord) = entry.capture_segment_index {
                ordinals.insert(ord);
            }
            total_rows = total_rows.saturating_add(entry.row_count.unwrap_or(0));
            initialization_rows =
                initialization_rows.saturating_add(entry.capture_initialization_rows.unwrap_or(0));
        }

        let (min_segment_index, max_segment_index, missing_segment_indices) =
            if let (Some(&min_ord), Some(&max_ord)) =
                (ordinals.iter().next(), ordinals.iter().next_back())
            {
                let mut missing = Vec::new();
                // Cap gap enumeration defensively against corrupted extreme ordinals.
                if max_ord.saturating_sub(min_ord) <= 10_000 {
                    for ord in min_ord..=max_ord {
                        if !ordinals.contains(&ord) {
                            missing.push(ord);
                        }
                    }
                }
                (min_ord, max_ord, missing)
            } else {
                (0, 0, Vec::new())
            };

        summaries.push(CaptureWindowSummaryV1 {
            family,
            identifier,
            window_id,
            segment_count: entries.len(),
            min_segment_index,
            max_segment_index,
            has_segment_gaps: !missing_segment_indices.is_empty(),
            missing_segment_indices,
            total_rows,
            initialization_rows,
        });
    }
    summaries
}

fn compute_manifest_digest(files: &[DatasetFileEntryV1]) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(CANONICAL_PARQUET_LAYOUT_V1.as_bytes());
    hasher.update(b"\n");
    for file in files {
        hasher.update(file.relative_path.as_bytes());
        hasher.update(b":");
        hasher.update(file.size_bytes.to_string().as_bytes());
        hasher.update(b":");
        hasher.update(file.blake3_hex.as_bytes());
        hasher.update(b"\n");
    }
    hasher.finalize().to_hex().to_string()
}

/// Helper used by tests and diagnostics to stamp Arrow schema metadata onto a Parquet file without
/// modifying any row payloads.
#[cfg(test)]
fn rewrite_parquet_with_metadata(
    path: &Path,
    extra_metadata: Vec<(&str, &str)>,
) -> Result<(), CatalogError> {
    use std::sync::Arc;

    use parquet::arrow::ArrowWriter;

    let file = fs::File::open(path).map_err(|err| CatalogError::Io(err.to_string()))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|err| CatalogError::Parquet(err.to_string()))?;
    let mut metadata = builder.schema().metadata().clone();
    for (k, v) in extra_metadata {
        metadata.insert(k.to_owned(), v.to_owned());
    }
    let updated_schema = Arc::new(builder.schema().as_ref().clone().with_metadata(metadata));
    let reader = builder
        .build()
        .map_err(|err| CatalogError::Parquet(err.to_string()))?;
    let mut batches = Vec::new();
    for batch in reader {
        batches.push(batch.map_err(|err| CatalogError::Parquet(err.to_string()))?);
    }

    let tmp_path = path.with_extension("parquet.tmp");
    {
        let out_file =
            fs::File::create(&tmp_path).map_err(|err| CatalogError::Io(err.to_string()))?;
        let mut writer = ArrowWriter::try_new(out_file, updated_schema, None)
            .map_err(|err| CatalogError::Parquet(err.to_string()))?;
        for batch in &batches {
            writer
                .write(batch)
                .map_err(|err| CatalogError::Parquet(err.to_string()))?;
        }
        writer
            .close()
            .map_err(|err| CatalogError::Parquet(err.to_string()))?;
    }
    fs::rename(&tmp_path, path).map_err(|err| CatalogError::Io(err.to_string()))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use mountainsea_core::{
        AllowedSides, BacktestDataSourceSpec, BacktestVenueSpec, Product, RiskLimitsSpec, RunId,
        RunKind, StrategyRef, TradingProfile,
    };
    use nautilus_model::{
        data::{Bar, QuoteTick},
        types::{Price, Quantity},
    };
    use serde_json::json;

    fn btc_instrument_spec() -> BacktestInstrumentSpec {
        BacktestInstrumentSpec {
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
        }
    }

    fn eth_instrument_spec() -> BacktestInstrumentSpec {
        BacktestInstrumentSpec {
            id: mountainsea_core::InstrumentId("ETHUSDT-PERP.BINANCE".into()),
            raw_symbol: "ETHUSDT".into(),
            base_currency: "ETH".into(),
            quote_currency: "USDT".into(),
            settlement_currency: "USDT".into(),
            price_precision: 2,
            size_precision: 3,
            price_increment: "0.01".into(),
            size_increment: "0.001".into(),
            margin_init: "0.05".into(),
            margin_maint: "0.025".into(),
            outcome: None,
            activation_ns: None,
            expiration_ns: None,
        }
    }

    fn base_spec(run_id: &str) -> BacktestRunSpec {
        BacktestRunSpec {
            schema_version: 1,
            run_id: RunId(run_id.into()),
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
            instrument: btc_instrument_spec(),
            data: BacktestDataSourceSpec {
                format: BacktestDataFormat::QuoteCsv,
                path: "quotes.csv".into(),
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

    fn write_sample_quotes_csv(path: &Path) {
        let base_ts: u64 = 1_735_689_600_000_000_000;
        let step_ns: u64 = 1_000_000_000;
        let mut mids = vec![50_000.0; 10];
        for i in 1..=25 {
            mids.push(50_000.0 + f64::from(i) * 60.0);
        }
        for i in 1..=35 {
            mids.push(51_500.0 - f64::from(i) * 60.0);
        }
        for i in 1..=20 {
            mids.push(49_400.0 + f64::from(i) * 90.0);
        }

        let mut csv = String::from("ts_event_ns,bid_price,ask_price,bid_size,ask_size\n");
        for (idx, mid) in mids.into_iter().enumerate() {
            let ts = base_ts + (idx as u64) * step_ns;
            csv.push_str(&format!(
                "{ts},{:.2},{:.2},1.000,1.000\n",
                mid - 0.50,
                mid + 0.50
            ));
        }
        fs::write(path, csv).unwrap();
    }

    fn write_sample_bars_csv(path: &Path, base_price: f64, step_price: f64) {
        let base_ts: u64 = 1_735_689_600_000_000_000;
        let step_ns: u64 = 60_000_000_000;
        let mut closes = vec![base_price; 8];
        for i in 1..=16 {
            closes.push(base_price + f64::from(i) * step_price);
        }
        for i in 1..=20 {
            closes.push(base_price + 16.0 * step_price - f64::from(i) * step_price);
        }
        for i in 1..=16 {
            closes.push(base_price - 4.0 * step_price + f64::from(i) * step_price);
        }

        let mut csv = String::from("ts_event_ns,open,high,low,close,volume\n");
        for (idx, close) in closes.into_iter().enumerate() {
            let ts = base_ts + (idx as u64) * step_ns;
            csv.push_str(&format!(
                "{ts},{close:.2},{:.2},{:.2},{close:.2},10.000\n",
                close + step_price * 0.2,
                close - step_price * 0.2
            ));
        }
        fs::write(path, csv).unwrap();
    }

    #[test]
    fn quote_csv_vs_parquet_streaming_backtest_node_parity_and_risk_guard() {
        let dir = tempfile::tempdir().unwrap();
        let csv_path = dir.path().join("btc-quotes.csv");
        let catalog_dir = dir.path().join("catalog");
        write_sample_quotes_csv(&csv_path);

        let manifest = import_csv_to_parquet_catalog(&CatalogImportRequest {
            source_csv: csv_path.clone(),
            catalog_dir: catalog_dir.clone(),
            format: BacktestDataFormat::QuoteCsv,
            instrument: btc_instrument_spec(),
            bar_interval: None,
            dataset_id: Some("btc-quotes-parity".into()),
        })
        .unwrap();
        assert_eq!(manifest.layout, CANONICAL_PARQUET_LAYOUT_V1);
        assert_eq!(manifest.dataset_id, "btc-quotes-parity");
        assert!(
            manifest
                .instruments
                .contains(&"BTCUSDT-PERP.BINANCE".to_owned())
        );
        assert!(manifest.data_families.contains(&"quotes".to_owned()));
        assert!(manifest.total_rows >= 90);
        assert!(manifest.active_part_files.is_empty());

        let csv_spec = {
            let mut s = base_spec("parity-quote-run");
            s.data.path = csv_path.to_string_lossy().into_owned();
            s
        };
        let parquet_spec = {
            let mut s = base_spec("parity-quote-run");
            s.data = BacktestDataSourceSpec {
                format: BacktestDataFormat::ParquetCatalog,
                path: catalog_dir.to_string_lossy().into_owned(),
                bar_interval: None,
                data_types: vec![CatalogDataFamily::QuoteTick],
                chunk_size: Some(50),
                extra_instruments: Vec::new(),
            };
            s
        };

        let csv_out = crate::backtest::run_backtest_from_spec(&csv_spec, dir.path()).unwrap();
        let pq_out = crate::backtest::run_backtest_from_spec(&parquet_spec, dir.path()).unwrap();

        assert_eq!(csv_out.quotes_processed, 90);
        assert_eq!(pq_out.quotes_processed, csv_out.quotes_processed);
        assert_eq!(pq_out.total_orders, csv_out.total_orders);
        assert_eq!(pq_out.total_positions, csv_out.total_positions);
        assert_eq!(pq_out.fills_observed, csv_out.fills_observed);
        assert_eq!(pq_out.filled_sides, csv_out.filled_sides);
        assert_eq!(pq_out.fills, csv_out.fills);
        assert_eq!(
            pq_out.canonical_result_digest,
            csv_out.canonical_result_digest
        );

        // PlatformRiskGuard behaves identically in BacktestNode streaming mode.
        let mut capped_csv = csv_spec;
        capped_csv.risk_limits = Some(RiskLimitsSpec {
            max_order_notional_usdt: Some("100.00".into()),
            ..Default::default()
        });
        let mut capped_pq = parquet_spec;
        capped_pq.risk_limits = capped_csv.risk_limits.clone();

        let capped_csv_out =
            crate::backtest::run_backtest_from_spec(&capped_csv, dir.path()).unwrap();
        let capped_pq_out =
            crate::backtest::run_backtest_from_spec(&capped_pq, dir.path()).unwrap();
        assert_eq!(capped_csv_out.fills_observed, 0);
        assert_eq!(capped_pq_out.fills_observed, 0);
        assert!(capped_pq_out.risk_denials > 0);
        assert_eq!(capped_pq_out.risk_denials, capped_csv_out.risk_denials);
    }

    #[test]
    fn native_bar_csv_vs_parquet_streaming_backtest_node_parity_and_long_only_risk() {
        let dir = tempfile::tempdir().unwrap();
        let csv_path = dir.path().join("btc-bars-1m.csv");
        let catalog_dir = dir.path().join("bar-catalog");
        write_sample_bars_csv(&csv_path, 50_000.0, 80.0);

        let manifest = import_csv_to_parquet_catalog(&CatalogImportRequest {
            source_csv: csv_path.clone(),
            catalog_dir: catalog_dir.clone(),
            format: BacktestDataFormat::BarCsv,
            instrument: btc_instrument_spec(),
            bar_interval: Some(BarInterval::Minute1),
            dataset_id: None,
        })
        .unwrap();
        assert!(manifest.data_families.contains(&"bars".to_owned()));
        assert!(
            manifest
                .instruments
                .contains(&"BTCUSDT-PERP.BINANCE".to_owned())
        );

        let make_native_spec =
            |data: BacktestDataSourceSpec, risk_limits: Option<RiskLimitsSpec>| {
                let mut s = base_spec("parity-native-bar-run");
                s.strategy = StrategyRef {
                    key: mountainsea_strategy::NATIVE_BAR_EMA_KEY.into(),
                    version: mountainsea_strategy::NATIVE_BAR_EMA_VERSION.into(),
                };
                s.strategy_parameters = json!({
                    "fast_period": 3,
                    "slow_period": 6,
                    "trade_size": "0.010",
                    "reduce_only_exit": true,
                    "close_on_stop": false
                });
                s.data = data;
                s.risk_limits = risk_limits;
                s
            };

        let csv_spec = make_native_spec(
            BacktestDataSourceSpec {
                format: BacktestDataFormat::BarCsv,
                path: csv_path.to_string_lossy().into_owned(),
                bar_interval: Some(BarInterval::Minute1),
                data_types: Vec::new(),
                chunk_size: None,
                extra_instruments: Vec::new(),
            },
            None,
        );
        let pq_spec = make_native_spec(
            BacktestDataSourceSpec {
                format: BacktestDataFormat::ParquetCatalog,
                path: catalog_dir.to_string_lossy().into_owned(),
                bar_interval: Some(BarInterval::Minute1),
                data_types: vec![CatalogDataFamily::Bar],
                chunk_size: Some(20),
                extra_instruments: Vec::new(),
            },
            None,
        );

        let csv_out = crate::backtest::run_backtest_from_spec(&csv_spec, dir.path()).unwrap();
        let pq_out = crate::backtest::run_backtest_from_spec(&pq_spec, dir.path()).unwrap();
        assert_eq!(csv_out.bars_processed, 60);
        assert_eq!(pq_out.bars_processed, csv_out.bars_processed);
        assert!(pq_out.fills_observed >= 3);
        assert_eq!(pq_out.fills, csv_out.fills);
        assert_eq!(pq_out.filled_sides, csv_out.filled_sides);
        assert_eq!(
            pq_out.canonical_result_digest,
            csv_out.canonical_result_digest
        );

        // LongOnly risk limit blocks short opens identically in BacktestNode streaming mode.
        let long_only = Some(RiskLimitsSpec {
            allowed_sides: Some(AllowedSides::LongOnly),
            ..Default::default()
        });
        let csv_lo = crate::backtest::run_backtest_from_spec(
            &make_native_spec(csv_spec.data, long_only.clone()),
            dir.path(),
        )
        .unwrap();
        let pq_lo = crate::backtest::run_backtest_from_spec(
            &make_native_spec(pq_spec.data, long_only),
            dir.path(),
        )
        .unwrap();
        assert!(pq_lo.risk_denials >= 1);
        assert_eq!(pq_lo.risk_denials, csv_lo.risk_denials);
        assert_eq!(pq_lo.fills, csv_lo.fills);
        assert_eq!(
            pq_lo.canonical_result_digest,
            csv_lo.canonical_result_digest
        );
    }

    #[test]
    fn catalog_capture_layout_file_uri_multi_instrument_part_files_and_window_gaps() {
        let dir = tempfile::tempdir().unwrap();
        let catalog_dir = dir.path().join("captured-mainnet");
        fs::create_dir_all(&catalog_dir).unwrap();

        let catalog = ParquetDataCatalog::builder()
            .uri(&catalog_dir)
            .build()
            .unwrap();
        let btc_inst = build_backtest_instrument(&btc_instrument_spec()).unwrap();
        let eth_inst = build_backtest_instrument(&eth_instrument_spec()).unwrap();
        catalog.write_instruments(vec![btc_inst, eth_inst]).unwrap();

        let btc_id = InstrumentId::from("BTCUSDT-PERP.BINANCE");
        let eth_id = InstrumentId::from("ETHUSDT-PERP.BINANCE");
        let btc_bar_type = to_nautilus_bar_type(btc_id, BarInterval::Minute1);
        let eth_bar_type = to_nautilus_bar_type(eth_id, BarInterval::Minute1);

        // Write two disjoint quote segments for BTC (will stamp segment indices 0 and 2 -> gap at 1).
        let base_ts: u64 = 1_735_689_600_000_000_000;
        let seg0_quotes: Vec<QuoteTick> = (0..5)
            .map(|i| {
                let ts = UnixNanos::from(base_ts + i * 1_000_000_000);
                QuoteTick::new(
                    btc_id,
                    Price::from("50000.00"),
                    Price::from("50001.00"),
                    Quantity::from("1.000"),
                    Quantity::from("1.000"),
                    ts,
                    ts,
                )
            })
            .collect();
        let seg2_quotes: Vec<QuoteTick> = (20..25)
            .map(|i| {
                let ts = UnixNanos::from(base_ts + i * 1_000_000_000);
                QuoteTick::new(
                    btc_id,
                    Price::from("50100.00"),
                    Price::from("50101.00"),
                    Quantity::from("1.000"),
                    Quantity::from("1.000"),
                    ts,
                    ts,
                )
            })
            .collect();
        catalog
            .write_to_parquet(&seg0_quotes, None, None, None)
            .unwrap();
        catalog
            .write_to_parquet(&seg2_quotes, None, None, None)
            .unwrap();

        // Write ETH quotes + BTC & ETH 1m bars.
        let eth_quotes: Vec<QuoteTick> = (0..5)
            .map(|i| {
                let ts = UnixNanos::from(base_ts + i * 1_000_000_000);
                QuoteTick::new(
                    eth_id,
                    Price::from("3000.00"),
                    Price::from("3000.50"),
                    Quantity::from("2.000"),
                    Quantity::from("2.000"),
                    ts,
                    ts,
                )
            })
            .collect();
        catalog
            .write_to_parquet(&eth_quotes, None, None, None)
            .unwrap();

        let make_bars = |bar_type, start_px: f64, step_px: f64| -> Vec<Bar> {
            let mut closes = vec![start_px; 6];
            for i in 1..=10 {
                closes.push(start_px + f64::from(i) * step_px);
            }
            for i in 1..=10 {
                closes.push(start_px + 10.0 * step_px - f64::from(i) * step_px);
            }
            closes
                .into_iter()
                .enumerate()
                .map(|(idx, close)| {
                    let ts = UnixNanos::from(base_ts + (idx as u64) * 60_000_000_000);
                    Bar::new(
                        bar_type,
                        Price::from(format!("{close:.2}").as_str()),
                        Price::from(format!("{:.2}", close + step_px * 0.2).as_str()),
                        Price::from(format!("{:.2}", close - step_px * 0.2).as_str()),
                        Price::from(format!("{close:.2}").as_str()),
                        Quantity::from("5.000"),
                        ts,
                        ts,
                    )
                })
                .collect()
        };
        catalog
            .write_to_parquet(&make_bars(btc_bar_type, 50_000.0, 75.0), None, None, None)
            .unwrap();
        catalog
            .write_to_parquet(&make_bars(eth_bar_type, 3_000.0, 15.0), None, None, None)
            .unwrap();

        // Stamp catalog_capture `native_frames_v1` continuity metadata onto the two BTC quote
        // segments (indices 0 and 2 -> intentional gap at index 1).
        let btc_quotes_dir = catalog_dir
            .join("data")
            .join("quotes")
            .join("BTCUSDT-PERP.BINANCE");
        let mut btc_quote_files: Vec<PathBuf> = fs::read_dir(&btc_quotes_dir)
            .unwrap()
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("parquet"))
            .collect();
        btc_quote_files.sort();
        assert_eq!(btc_quote_files.len(), 2);
        rewrite_parquet_with_metadata(
            &btc_quote_files[0],
            vec![
                (CAPTURE_CONTRACT_KEY, "native_frames_v1"),
                (CAPTURE_WINDOW_ID_KEY, "win-btc-001"),
                (CAPTURE_SEGMENT_INDEX_KEY, "0"),
                (CAPTURE_INITIALIZATION_ROWS_KEY, "1"),
            ],
        )
        .unwrap();
        rewrite_parquet_with_metadata(
            &btc_quote_files[1],
            vec![
                (CAPTURE_CONTRACT_KEY, "native_frames_v1"),
                (CAPTURE_WINDOW_ID_KEY, "win-btc-001"),
                (CAPTURE_SEGMENT_INDEX_KEY, "2"),
                (CAPTURE_INITIALIZATION_ROWS_KEY, "0"),
            ],
        )
        .unwrap();

        // Simulate catalog_capture concurrent active segment file + operator metadata/ dir.
        fs::write(
            btc_quotes_dir.join("2025-01-01T01-00-00-000000000Z.parquet.part"),
            b"in-progress-unsealed-segment-bytes",
        )
        .unwrap();
        fs::create_dir_all(catalog_dir.join("metadata")).unwrap();
        fs::write(
            catalog_dir.join("metadata").join("capture-run.json"),
            br#"{"node":"CATALOG-CAPTURE-BINANCE-PERP-BARS"}"#,
        )
        .unwrap();

        // Inspect using a `file://` relative URI matching catalog_capture configs.
        let file_uri = "file://./captured-mainnet";
        let manifest_a = inspect_parquet_catalog(file_uri, dir.path(), None).unwrap();
        let manifest_b = inspect_parquet_catalog(file_uri, dir.path(), None).unwrap();
        assert_eq!(manifest_a, manifest_b);
        assert_eq!(manifest_a.layout, CANONICAL_PARQUET_LAYOUT_V1);
        assert_eq!(
            manifest_a.instruments,
            vec![
                "BTCUSDT-PERP.BINANCE".to_owned(),
                "ETHUSDT-PERP.BINANCE".to_owned()
            ]
        );
        assert_eq!(manifest_a.active_part_files.len(), 1);
        assert!(manifest_a.active_part_files[0].ends_with(
            "data/quotes/BTCUSDT-PERP.BINANCE/2025-01-01T01-00-00-000000000Z.parquet.part"
        ));
        assert_eq!(manifest_a.capture_windows.len(), 1);
        let win = &manifest_a.capture_windows[0];
        assert_eq!(win.window_id, "win-btc-001");
        assert_eq!(win.segment_count, 2);
        assert!(win.has_segment_gaps);
        assert_eq!(win.missing_segment_indices, vec![1]);
        assert_eq!(win.initialization_rows, 1);

        // Execute multi-instrument + multi-family streaming BacktestNode directly over the file:// URI
        // while the active `.parquet.part` and `metadata/` files are present.
        let mut multi_spec = base_spec("catalog-capture-multi-stream");
        multi_spec.strategy = StrategyRef {
            key: mountainsea_strategy::NATIVE_BAR_EMA_KEY.into(),
            version: mountainsea_strategy::NATIVE_BAR_EMA_VERSION.into(),
        };
        multi_spec.strategy_parameters = json!({
            "fast_period": 3,
            "slow_period": 6,
            "trade_size": "0.010",
            "reduce_only_exit": true,
            "close_on_stop": false
        });
        multi_spec.data = BacktestDataSourceSpec {
            format: BacktestDataFormat::ParquetCatalog,
            path: file_uri.into(),
            bar_interval: Some(BarInterval::Minute1),
            data_types: vec![CatalogDataFamily::QuoteTick, CatalogDataFamily::Bar],
            chunk_size: Some(15),
            extra_instruments: vec![mountainsea_core::InstrumentId(
                "ETHUSDT-PERP.BINANCE".into(),
            )],
        };

        let out = run_backtest_from_parquet_catalog(&multi_spec, dir.path()).unwrap();
        assert_eq!(out.quotes_processed, 15);
        assert_eq!(out.bars_processed, 52);
        assert!(out.fills_observed >= 4);
        assert!(
            out.fills
                .iter()
                .any(|f| f.instrument_id == "BTCUSDT-PERP.BINANCE")
        );
        assert!(
            out.fills
                .iter()
                .any(|f| f.instrument_id == "ETHUSDT-PERP.BINANCE")
        );
        assert!(out.canonical_result_digest.starts_with("blake3:"));
    }

    #[test]
    fn polymarket_parquet_catalog_l2_mbp_binary_option_backtest() {
        use mountainsea_core::{
            BacktestAccountType, BacktestBookType, BacktestDataSourceSpec, BacktestOmsType,
            BacktestVenueSpec, Product,
        };
        use nautilus_model::{
            data::{OrderBookDelta, order::BookOrder},
            enums::{BookAction, OrderSide as NautilusOrderSide, RecordFlag},
        };

        const SAMPLE_PM_ID: &str = "0x7ad403c3508f8e3912940fd1a913f227591145ca0614074208e0b962d5fcc422-16040015440196279900485035793550429453516625694844857319147506590755961451627.POLYMARKET";
        let dir = tempfile::tempdir().unwrap();
        let catalog_dir = dir.path().join("polymarket-l2-catalog");
        fs::create_dir_all(&catalog_dir).unwrap();

        let base_ts: u64 = 1_735_689_600_000_000_000;
        let step_ns: u64 = 60_000_000_000;
        let expiration_ns = base_ts + 60 * step_ns;

        let pm_inst_spec = BacktestInstrumentSpec {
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
        };
        let pm_inst = build_backtest_instrument(&pm_inst_spec).unwrap();
        let id = InstrumentId::from(SAMPLE_PM_ID);

        let catalog = ParquetDataCatalog::builder()
            .uri(&catalog_dir)
            .build()
            .unwrap();
        catalog.write_instruments(vec![pm_inst]).unwrap();

        let mut deltas = Vec::new();
        for (idx, (bid, ask)) in [
            ("0.3800", "0.4000"),
            ("0.4800", "0.5000"),
            ("0.6300", "0.6500"),
            ("0.5500", "0.5700"),
        ]
        .iter()
        .enumerate()
        {
            let ts = UnixNanos::from(base_ts + ((idx as u64) + 1) * step_ns);
            let seq = (idx as u64) * 10 + 1;
            deltas.push(OrderBookDelta::clear(id, seq, ts, ts));
            deltas.push(OrderBookDelta::new(
                id,
                BookAction::Add,
                BookOrder::new(
                    NautilusOrderSide::Buy,
                    Price::from(*bid),
                    Quantity::from("100.000000"),
                    1,
                ),
                0,
                seq + 1,
                ts,
                ts,
            ));
            deltas.push(OrderBookDelta::new(
                id,
                BookAction::Add,
                BookOrder::new(
                    NautilusOrderSide::Sell,
                    Price::from(*ask),
                    Quantity::from("100.000000"),
                    2,
                ),
                RecordFlag::F_LAST as u8,
                seq + 2,
                ts,
                ts,
            ));
        }
        catalog.write_to_parquet(&deltas, None, None, None).unwrap();

        let manifest =
            inspect_parquet_catalog("file://./polymarket-l2-catalog", dir.path(), None).unwrap();
        assert_eq!(manifest.instruments, vec![SAMPLE_PM_ID.to_owned()]);
        assert!(
            manifest
                .data_families
                .iter()
                .any(|f| f.contains("order_book_delta")),
            "expected order_book_delta family in {:?}",
            manifest.data_families
        );

        let spec = BacktestRunSpec {
            schema_version: 1,
            run_id: RunId("pm-parquet-l2-mbp".into()),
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
                "max_position_shares": "10",
                "expiry_guard_secs": 300
            }),
            venue: BacktestVenueSpec {
                venue: DomainVenue::Polymarket,
                product: Product::Prediction,
                oms_type: BacktestOmsType::Netting,
                account_type: BacktestAccountType::Cash,
                book_type: BacktestBookType::L2Mbp,
                starting_balance: "1000.00".into(),
                base_currency: "pUSD".into(),
                maker_fee_bps: "0".into(),
                taker_fee_bps: "0".into(),
                slippage_bps: None,
                latency_ms: None,
                default_leverage: None,
            },
            instrument: pm_inst_spec,
            data: BacktestDataSourceSpec {
                format: BacktestDataFormat::ParquetCatalog,
                path: "file://./polymarket-l2-catalog".into(),
                bar_interval: None,
                data_types: vec![CatalogDataFamily::OrderBookDelta],
                chunk_size: None,
                extra_instruments: Vec::new(),
            },
            start_ts_ns: None,
            end_ts_ns: None,
            risk_profile: "backtest-default".into(),
            risk_limits: None,
        };

        let first = run_backtest_from_parquet_catalog(&spec, dir.path()).unwrap();
        let second = run_backtest_from_parquet_catalog(&spec, dir.path()).unwrap();
        assert_eq!(
            first.filled_sides,
            vec![
                mountainsea_strategy::OrderSide::Buy,
                mountainsea_strategy::OrderSide::Sell,
            ]
        );
        assert_eq!(first.fills, second.fills);
        assert_eq!(
            first.canonical_result_digest,
            second.canonical_result_digest
        );
    }
}
