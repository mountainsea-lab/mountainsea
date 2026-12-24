//! Offline Parquet Catalog import and read-only inspection facade for `mountainsea-cli`.
//!
//! Gated cleanly behind the opt-in `parquet-catalog` feature so default CLI builds remain free
//! of DataFusion / Arrow / Parquet dependencies while reporting clear feature-unavailable errors.

use std::fmt::Write as _;

use mountainsea_core::DatasetManifestV1;

#[cfg(feature = "parquet-catalog")]
mod impl_parquet {
    use std::{fs, path::Path};

    use mountainsea_core::{
        BacktestDataFormat, BacktestInstrumentSpec, BarInterval, DatasetManifestV1, InstrumentId,
        config::parse_backtest_run_file_safe,
    };
    use mountainsea_nautilus::{
        CatalogImportRequest, import_csv_to_parquet_catalog, inspect_parquet_catalog,
    };

    use crate::{CliError, MAX_CONFIG_BYTES, find_toml_syntax_location, read_bounded_utf8_file};

    /// Imports CSV historical data into a canonical Nautilus Rust `ParquetDataCatalog` using the
    /// dataset/instrument metadata from an existing CSV backtest TOML specification.
    pub fn import_catalog_from_spec_file(
        spec_path: &Path,
        catalog_dir: &Path,
        dataset_id: Option<&str>,
        manifest_out: Option<&Path>,
    ) -> Result<DatasetManifestV1, CliError> {
        let text = read_bounded_utf8_file(spec_path, MAX_CONFIG_BYTES)?;
        let spec = parse_backtest_run_file_safe(&text).map_err(|error| match error {
            mountainsea_core::config::ConfigError::Toml(_) => {
                let (line, column) = find_toml_syntax_location(&text);
                CliError::TomlSyntax { line, column }
            }
            other => CliError::from(other),
        })?;
        if !matches!(
            spec.data.format,
            BacktestDataFormat::QuoteCsv | BacktestDataFormat::BarCsv
        ) {
            return Err(CliError::Catalog(
                "spec passed to --from-spec must use format quote_csv or bar_csv".into(),
            ));
        }
        let base_dir = spec_path.parent().unwrap_or_else(|| Path::new("."));
        let raw_csv = Path::new(&spec.data.path);
        let source_csv = if raw_csv.is_absolute() {
            raw_csv.to_path_buf()
        } else {
            base_dir.join(raw_csv)
        };
        let manifest = import_csv_to_parquet_catalog(&CatalogImportRequest {
            source_csv,
            catalog_dir: catalog_dir.to_path_buf(),
            format: spec.data.format,
            instrument: spec.instrument,
            bar_interval: spec.data.bar_interval,
            dataset_id: dataset_id.map(ToOwned::to_owned),
        })
        .map_err(|err| CliError::Catalog(err.to_string()))?;

        write_manifest_if_requested(&manifest, manifest_out)?;
        Ok(manifest)
    }

    /// Imports a local CSV file (`quote_csv` or `bar_csv`) into a canonical Nautilus Rust
    /// `ParquetDataCatalog` using explicit CLI parameters.
    #[allow(clippy::too_many_arguments)]
    pub fn import_catalog_from_csv(
        source_csv: &Path,
        catalog_dir: &Path,
        format: BacktestDataFormat,
        instrument_id: &str,
        bar_interval: Option<BarInterval>,
        price_precision: u8,
        size_precision: u8,
        price_increment: &str,
        size_increment: &str,
        dataset_id: Option<&str>,
        manifest_out: Option<&Path>,
    ) -> Result<DatasetManifestV1, CliError> {
        let instrument = if mountainsea_core::is_canonical_polymarket_instrument(instrument_id) {
            let symbol = instrument_id
                .strip_suffix(".POLYMARKET")
                .unwrap_or(instrument_id);
            let token_id = symbol.rsplit_once('-').map_or(symbol, |(_, token)| token);
            BacktestInstrumentSpec {
                id: InstrumentId(instrument_id.to_owned()),
                raw_symbol: token_id.to_owned(),
                base_currency: "pUSD".to_owned(),
                quote_currency: "pUSD".to_owned(),
                settlement_currency: "pUSD".to_owned(),
                price_precision,
                size_precision,
                price_increment: price_increment.to_owned(),
                size_increment: size_increment.to_owned(),
                margin_init: "0".to_owned(),
                margin_maint: "0".to_owned(),
                outcome: Some("Yes".to_owned()),
                activation_ns: None,
                expiration_ns: None,
            }
        } else {
            let base_symbol = instrument_id.strip_suffix("-PERP.BINANCE").ok_or_else(|| {
                CliError::Catalog(
                    "instrument must use canonical <BASE>USDT-PERP.BINANCE or <condition_id>-<token_id>.POLYMARKET format".into(),
                )
            })?;
            let base_currency = base_symbol.strip_suffix("USDT").ok_or_else(|| {
                CliError::Catalog(
                    "instrument must use canonical <BASE>USDT-PERP.BINANCE format".into(),
                )
            })?;
            if base_currency.is_empty() {
                return Err(CliError::Catalog(
                    "instrument base currency must be non-empty".into(),
                ));
            }

            BacktestInstrumentSpec {
                id: InstrumentId(instrument_id.to_owned()),
                raw_symbol: base_symbol.to_owned(),
                base_currency: base_currency.to_owned(),
                quote_currency: "USDT".to_owned(),
                settlement_currency: "USDT".to_owned(),
                price_precision,
                size_precision,
                price_increment: price_increment.to_owned(),
                size_increment: size_increment.to_owned(),
                margin_init: "0.05".to_owned(),
                margin_maint: "0.025".to_owned(),
                outcome: None,
                activation_ns: None,
                expiration_ns: None,
            }
        };

        let manifest = import_csv_to_parquet_catalog(&CatalogImportRequest {
            source_csv: source_csv.to_path_buf(),
            catalog_dir: catalog_dir.to_path_buf(),
            format,
            instrument,
            bar_interval,
            dataset_id: dataset_id.map(ToOwned::to_owned),
        })
        .map_err(|err| CliError::Catalog(err.to_string()))?;

        write_manifest_if_requested(&manifest, manifest_out)?;
        Ok(manifest)
    }

    /// Inspects an existing Nautilus Rust `ParquetDataCatalog` (`rust_canonical_only`, including
    /// read-only `catalog_capture` output directories and `file://` URIs).
    pub fn inspect_catalog_path(
        catalog_spec: &str,
        dataset_id: Option<&str>,
        manifest_out: Option<&Path>,
    ) -> Result<DatasetManifestV1, CliError> {
        let manifest = inspect_parquet_catalog(catalog_spec, Path::new("."), dataset_id)
            .map_err(|err| CliError::Catalog(err.to_string()))?;
        write_manifest_if_requested(&manifest, manifest_out)?;
        Ok(manifest)
    }

    fn write_manifest_if_requested(
        manifest: &DatasetManifestV1,
        manifest_out: Option<&Path>,
    ) -> Result<(), CliError> {
        if let Some(path) = manifest_out {
            if let Some(parent) = path.parent()
                && !parent.as_os_str().is_empty()
            {
                fs::create_dir_all(parent).map_err(|err| {
                    CliError::Catalog(format!(
                        "failed to create manifest output directory: {}",
                        err.kind()
                    ))
                })?;
            }
            let json = serde_json::to_string_pretty(manifest).map_err(|_| {
                CliError::Catalog("failed to serialize DatasetManifestV1 JSON".into())
            })?;
            fs::write(path, json).map_err(|err| {
                CliError::Catalog(format!("failed to write manifest file: {}", err.kind()))
            })?;
        }
        Ok(())
    }
}

#[cfg(not(feature = "parquet-catalog"))]
mod impl_parquet {
    use std::path::Path;

    use mountainsea_core::{BacktestDataFormat, BarInterval, DatasetManifestV1};

    use crate::CliError;

    fn unavailable() -> CliError {
        CliError::FeatureUnavailable {
            capability: "Parquet Catalog",
            required_feature: "parquet-catalog",
        }
    }

    pub fn import_catalog_from_spec_file(
        _spec_path: &Path,
        _catalog_dir: &Path,
        _dataset_id: Option<&str>,
        _manifest_out: Option<&Path>,
    ) -> Result<DatasetManifestV1, CliError> {
        Err(unavailable())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn import_catalog_from_csv(
        _source_csv: &Path,
        _catalog_dir: &Path,
        _format: BacktestDataFormat,
        _instrument_id: &str,
        _bar_interval: Option<BarInterval>,
        _price_precision: u8,
        _size_precision: u8,
        _price_increment: &str,
        _size_increment: &str,
        _dataset_id: Option<&str>,
        _manifest_out: Option<&Path>,
    ) -> Result<DatasetManifestV1, CliError> {
        Err(unavailable())
    }

    pub fn inspect_catalog_path(
        _catalog_spec: &str,
        _dataset_id: Option<&str>,
        _manifest_out: Option<&Path>,
    ) -> Result<DatasetManifestV1, CliError> {
        Err(unavailable())
    }
}

pub use impl_parquet::{
    import_catalog_from_csv, import_catalog_from_spec_file, inspect_catalog_path,
};

#[must_use]
pub fn format_dataset_manifest_text(manifest: &DatasetManifestV1) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "dataset_id: {}", manifest.dataset_id);
    let _ = writeln!(out, "layout: {}", manifest.layout);
    let _ = writeln!(out, "catalog_path: {}", manifest.catalog_path);
    let _ = writeln!(out, "instruments: {:?}", manifest.instruments);
    let _ = writeln!(out, "data_families: {:?}", manifest.data_families);
    let _ = writeln!(
        out,
        "totals: files={} rows={} bytes={}",
        manifest.total_files, manifest.total_rows, manifest.total_bytes
    );
    let _ = writeln!(
        out,
        "time_range_ns: start={:?} end={:?}",
        manifest.start_ts_ns, manifest.end_ts_ns
    );
    let _ = writeln!(out, "manifest_blake3: {}", manifest.manifest_blake3_hex);
    if !manifest.active_part_files.is_empty() {
        let _ = writeln!(
            out,
            "active_part_files ({} unsealed; ignored by backtest queries): {:?}",
            manifest.active_part_files.len(),
            manifest.active_part_files
        );
    }
    for win in &manifest.capture_windows {
        let _ = writeln!(
            out,
            "capture_window: family={} id={} window_id={} segments={} range={}..={} gaps={} missing={:?} rows={} init_rows={}",
            win.family,
            win.identifier,
            win.window_id,
            win.segment_count,
            win.min_segment_index,
            win.max_segment_index,
            win.has_segment_gaps,
            win.missing_segment_indices,
            win.total_rows,
            win.initialization_rows
        );
    }
    out.trim_end().to_owned()
}
