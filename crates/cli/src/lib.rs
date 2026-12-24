//! CLI command parsing and client entry points.

use std::{fs, io::Read, path::Path};

use mountainsea_backtest::{
    BacktestOrchestrationError, BacktestReportDiff, BacktestReportV1, diff_backtest_reports,
    format_spec_hash_hex, validate_backtest_spec,
};
use mountainsea_control::ControlError;
use mountainsea_core::{
    BacktestDataFormat, DataEnvironment, ExecutionEnvironment, ExecutionMode, MarketDataProfile,
    Product, RunSpec, TradingProfile, Venue,
    config::{
        ConfigError, canonical_backtest_spec_hash, parse_backtest_run_file_safe,
        parse_local_run_file_safe, validate_static,
    },
};
use mountainsea_nautilus::{Capability, CapabilitySet, compiled_capabilities};
use thiserror::Error;

pub mod catalog;
pub mod control;
pub use catalog::{
    format_dataset_manifest_text, import_catalog_from_csv, import_catalog_from_spec_file,
    inspect_catalog_path,
};
pub use control::{
    ControlTarget, DEFAULT_CONTROL_STATE_DIR, approve_live_run_file_with_target, format_audit_text,
    format_fills_text, format_live_approval_text, format_live_approvals_text, format_orders_text,
    format_outbox_text, format_run_list_text, format_run_record_text,
    format_runtime_control_result_text, format_stop_result_text, format_submit_result_text,
    format_telemetry_text, get_run_status, get_run_status_with_target, list_control_audit,
    list_control_audit_with_target, list_control_fills, list_control_fills_with_target,
    list_control_orders, list_control_orders_with_target, list_control_outbox,
    list_control_outbox_with_target, list_control_runs, list_control_runs_with_target,
    list_live_approvals_with_target, record_backtest_report_file, record_worker_state_transition,
    record_worker_state_with_target, request_runtime_control, request_runtime_control_with_target,
    request_stop_run, request_stop_run_with_target, submit_backtest_run_file,
    submit_backtest_run_with_target, submit_live_run_with_target, submit_paper_run_file,
    submit_paper_run_with_target,
};

pub(crate) const MAX_CONFIG_BYTES: u64 = 1024 * 1024;
pub(crate) const MAX_REPORT_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ValidationReport {
    pub run_id: String,
    pub profile: &'static str,
    pub data_client_ids: Vec<String>,
    pub execution_client_id: String,
    pub capabilities: Vec<&'static str>,
    pub static_only: bool,
    pub notice: &'static str,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BacktestValidationReport {
    pub run_id: String,
    pub profile: &'static str,
    pub strategy_key: String,
    pub strategy_version: String,
    pub instrument_id: String,
    pub spec_hash_hex: String,
    pub capabilities: Vec<&'static str>,
    pub static_only: bool,
    pub notice: &'static str,
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum CliError {
    #[error("configuration file could not be read ({kind})")]
    ConfigRead { kind: &'static str },
    #[error("configuration file exceeds the {limit} byte limit")]
    ConfigTooLarge { limit: u64 },
    #[error("invalid TOML syntax at line {line}, column {column}")]
    TomlSyntax { line: usize, column: usize },
    #[error("invalid configuration at {path}: {reason}")]
    DomainValidation { path: String, reason: String },
    #[error(
        "required capability {capability} is unavailable; required feature: {required_feature}"
    )]
    FeatureUnavailable {
        capability: &'static str,
        required_feature: &'static str,
    },
    #[error("unsupported run configuration")]
    UnsupportedConfiguration,
    #[error("invalid backtest report artifact: {reason}")]
    InvalidReport { reason: String },
    #[error("catalog error: {0}")]
    Catalog(String),
    #[error("control plane error: {0}")]
    Control(#[from] ControlError),
    #[error(
        "invalid command; usage: mountainsea-cli <validate|validate-backtest|report-summary|report-html|diff-reports|catalog|control> ..."
    )]
    InvalidArguments,
}

impl From<ConfigError> for CliError {
    fn from(error: ConfigError) -> Self {
        match error {
            ConfigError::UnsupportedSchemaVersion(_) => Self::DomainValidation {
                path: "schema_version".into(),
                reason: "unsupported schema version".into(),
            },
            ConfigError::Toml(_) => Self::TomlSyntax { line: 0, column: 0 },
            ConfigError::DuplicateClientId(_) => Self::DomainValidation {
                path: "clients".into(),
                reason: "duplicate client ID".into(),
            },
            ConfigError::UnsupportedProfileCombination { path, reason } => {
                Self::DomainValidation { path, reason }
            }
            ConfigError::InvalidValue { path, .. } => Self::DomainValidation {
                path,
                reason: "invalid value".into(),
            },
        }
    }
}

pub fn validate_file(path: &Path) -> Result<ValidationReport, CliError> {
    let text = read_bounded_utf8_file(path, MAX_CONFIG_BYTES)?;
    validate_text(&text)
}

/// Validates an offline backtest TOML specification purely statically (no dataset I/O, no
/// credentials, no network, no engine initialization).
pub fn validate_backtest_file(path: &Path) -> Result<BacktestValidationReport, CliError> {
    let text = read_bounded_utf8_file(path, MAX_CONFIG_BYTES)?;
    validate_backtest_text(&text)
}

pub fn validate_backtest_text(text: &str) -> Result<BacktestValidationReport, CliError> {
    let capabilities = compiled_capabilities();
    let spec = parse_backtest_run_file_safe(text).map_err(|error| match error {
        ConfigError::Toml(_) => {
            let (line, column) = find_toml_syntax_location(text);
            CliError::TomlSyntax { line, column }
        }
        other => CliError::from(other),
    })?;
    validate_backtest_spec(&spec).map_err(|error| match error {
        BacktestOrchestrationError::InvalidSpec(reason) => CliError::DomainValidation {
            path: "backtest".into(),
            reason,
        },
        BacktestOrchestrationError::UnsupportedStrategy(reason) => CliError::DomainValidation {
            path: "strategy".into(),
            reason,
        },
        BacktestOrchestrationError::Execution(reason) | BacktestOrchestrationError::Io(reason) => {
            CliError::DomainValidation {
                path: "backtest".into(),
                reason,
            }
        }
    })?;
    if !capabilities.contains(Capability::BacktestEngine) {
        return Err(CliError::FeatureUnavailable {
            capability: "Offline Backtest engine",
            required_feature: "backtest-engine",
        });
    }
    if spec.data.format == BacktestDataFormat::ParquetCatalog
        && !capabilities.contains(Capability::ParquetCatalog)
    {
        return Err(CliError::FeatureUnavailable {
            capability: "Parquet Catalog streaming backtest",
            required_feature: "parquet-catalog",
        });
    }
    let capability_names = capability_labels(&capabilities);
    Ok(BacktestValidationReport {
        run_id: spec.run_id.0.clone(),
        profile: "backtest",
        strategy_key: spec.strategy.key.clone(),
        strategy_version: spec.strategy.version.clone(),
        instrument_id: spec.instrument.id.0.clone(),
        spec_hash_hex: format_spec_hash_hex(canonical_backtest_spec_hash(&spec)),
        capabilities: capability_names,
        static_only: true,
        notice: "static validation only; dataset files, fills, and engine execution were not run",
    })
}

/// Reads a versioned [`BacktestReportV1`] JSON artifact and renders a human-readable Markdown
/// summary.
pub fn render_report_summary_file(path: &Path) -> Result<String, CliError> {
    let text = read_bounded_utf8_file(path, MAX_REPORT_BYTES)?;
    let report = BacktestReportV1::from_json(&text).map_err(|_| CliError::InvalidReport {
        reason: "failed to parse BacktestReportV1 JSON".into(),
    })?;
    Ok(report.render_markdown_summary())
}

/// Reads a versioned [`BacktestReportV1`] JSON artifact and writes a standalone, zero-CDN UTF-8
/// HTML5 report with inline SVG equity & drawdown charts to `out_path`.
pub fn render_report_html_file(report_path: &Path, out_path: &Path) -> Result<usize, CliError> {
    let text = read_bounded_utf8_file(report_path, MAX_REPORT_BYTES)?;
    let report = BacktestReportV1::from_json(&text).map_err(|_| CliError::InvalidReport {
        reason: "failed to parse BacktestReportV1 JSON".into(),
    })?;
    let html = report.render_html();
    if let Some(parent) = out_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent).map_err(|error| CliError::ConfigRead {
            kind: classify_io_error(&error),
        })?;
    }
    fs::write(out_path, &html).map_err(|error| CliError::ConfigRead {
        kind: classify_io_error(&error),
    })?;
    Ok(html.len())
}

/// Compares two versioned [`BacktestReportV1`] JSON artifacts offline and returns both the
/// structured diff and its Markdown rendering.
pub fn diff_report_files(
    baseline_path: &Path,
    candidate_path: &Path,
) -> Result<(BacktestReportDiff, String), CliError> {
    let baseline_text = read_bounded_utf8_file(baseline_path, MAX_REPORT_BYTES)?;
    let candidate_text = read_bounded_utf8_file(candidate_path, MAX_REPORT_BYTES)?;
    let baseline =
        BacktestReportV1::from_json(&baseline_text).map_err(|_| CliError::InvalidReport {
            reason: "failed to parse baseline BacktestReportV1 JSON".into(),
        })?;
    let candidate =
        BacktestReportV1::from_json(&candidate_text).map_err(|_| CliError::InvalidReport {
            reason: "failed to parse candidate BacktestReportV1 JSON".into(),
        })?;
    let diff = diff_backtest_reports(&baseline, &candidate);
    let markdown = diff.render_markdown();
    Ok((diff, markdown))
}

pub(crate) fn read_bounded_utf8_file(path: &Path, max_bytes: u64) -> Result<String, CliError> {
    let metadata = fs::metadata(path).map_err(|error| CliError::ConfigRead {
        kind: classify_io_error(&error),
    })?;
    if metadata.len() > max_bytes {
        return Err(CliError::ConfigTooLarge { limit: max_bytes });
    }
    let mut file = fs::File::open(path).map_err(|error| CliError::ConfigRead {
        kind: classify_io_error(&error),
    })?;
    let mut bytes = Vec::with_capacity(metadata.len().min(max_bytes) as usize);
    (&mut file)
        .take(max_bytes + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| CliError::ConfigRead {
            kind: classify_io_error(&error),
        })?;
    if bytes.len() as u64 > max_bytes {
        return Err(CliError::ConfigTooLarge { limit: max_bytes });
    }
    String::from_utf8(bytes).map_err(|_| CliError::ConfigRead {
        kind: "invalid text encoding",
    })
}

pub fn validate_text(text: &str) -> Result<ValidationReport, CliError> {
    let capabilities = compiled_capabilities();
    let spec = parse_local_run_file_safe(text).map_err(|error| match error {
        ConfigError::Toml(_) => {
            let (line, column) = find_toml_syntax_location(text);
            CliError::TomlSyntax { line, column }
        }
        other => CliError::from(other),
    })?;
    validate_static(&spec).map_err(CliError::from)?;
    validate_capabilities(&spec, &capabilities)?;
    Ok(report_for(&spec, &capabilities))
}

fn validate_capabilities(spec: &RunSpec, capabilities: &CapabilitySet) -> Result<(), CliError> {
    for data in &spec.data_clients {
        if data.market_data_profile == MarketDataProfile::AuthenticatedStream {
            return Err(CliError::DomainValidation {
                path: "clients.data.market_data_profile".into(),
                reason: "authenticated stream is not supported by the current data builders".into(),
            });
        }
        if data.venue == Venue::Binance
            && data.product == Product::UsdM
            && matches!(
                data.environment,
                DataEnvironment::Live | DataEnvironment::Testnet | DataEnvironment::Demo
            )
            && data.market_data_profile == MarketDataProfile::PublicStream
            && !capabilities.contains(Capability::BinanceUsdmPublicData)
        {
            return Err(CliError::FeatureUnavailable {
                capability: "Binance USD-M public data",
                required_feature: "binance-usdm-data",
            });
        }
        if data.venue == Venue::Polymarket
            && data.product == Product::Prediction
            && data.environment == DataEnvironment::Live
            && data.market_data_profile == MarketDataProfile::PublicStream
            && !capabilities.contains(Capability::PolymarketPublicData)
        {
            return Err(CliError::FeatureUnavailable {
                capability: "Polymarket public data",
                required_feature: "polymarket-data",
            });
        }
    }
    match spec.execution.mode {
        ExecutionMode::Sandbox => {
            if !capabilities.contains(Capability::SandboxExecution) {
                return Err(CliError::FeatureUnavailable {
                    capability: "Sandbox execution",
                    required_feature: "paper sandbox builder",
                });
            }
        }
        ExecutionMode::Venue => match (spec.execution.venue, spec.execution.environment) {
            (Venue::Binance, Some(ExecutionEnvironment::Testnet | ExecutionEnvironment::Demo)) => {
                if !capabilities.contains(Capability::BinanceUsdmTestnetDemoExecution) {
                    return Err(CliError::FeatureUnavailable {
                        capability: "Binance USD-M Testnet/Demo execution",
                        required_feature: "binance-usdm-exec",
                    });
                }
            }
            (Venue::Binance, Some(ExecutionEnvironment::Live)) => {
                if !capabilities.contains(Capability::BinanceUsdmLiveExecution) {
                    return Err(CliError::FeatureUnavailable {
                        capability: "Binance USD-M Live execution",
                        required_feature: "binance-usdm-live-exec",
                    });
                }
            }
            (Venue::Polymarket, Some(ExecutionEnvironment::Live)) => {
                if !capabilities.contains(Capability::PolymarketLiveExecution) {
                    return Err(CliError::FeatureUnavailable {
                        capability: "Polymarket Live execution",
                        required_feature: "polymarket-live-exec",
                    });
                }
            }
            _ => return Err(CliError::UnsupportedConfiguration),
        },
    }
    Ok(())
}

fn capability_labels(capabilities: &CapabilitySet) -> Vec<&'static str> {
    capabilities
        .entries()
        .iter()
        .map(|entry| match entry.capability {
            Capability::BinanceUsdmPublicData => "binance-usdm-public-data",
            Capability::PolymarketPublicData => "polymarket-public-data",
            Capability::SandboxExecution => "sandbox-execution",
            Capability::BacktestEngine => "backtest-engine",
            Capability::ParquetCatalog => "parquet-catalog",
            Capability::BinanceUsdmTestnetDemoExecution => "binance-usdm-testnet-demo-execution",
            Capability::BinanceUsdmLiveExecution => "binance-usdm-live-execution",
            Capability::PolymarketLiveExecution => "polymarket-live-execution",
            Capability::BinanceVenueExecution => "binance-venue-execution",
        })
        .collect()
}

fn report_for(spec: &RunSpec, capabilities: &CapabilitySet) -> ValidationReport {
    let capability_names = capability_labels(capabilities);
    let profile = match spec.trading_profile {
        TradingProfile::Paper => "paper",
        TradingProfile::Live => "live",
        TradingProfile::Backtest => "backtest",
    };
    ValidationReport {
        run_id: spec.run_id.0.clone(),
        profile,
        data_client_ids: spec
            .data_clients
            .iter()
            .map(|client| client.id.0.clone())
            .collect(),
        execution_client_id: spec.execution.id.0.clone(),
        capabilities: capability_names,
        static_only: true,
        notice: "static validation only; credentials, network, accounts and readiness were not checked",
    }
}

pub(crate) fn find_toml_syntax_location(text: &str) -> (usize, usize) {
    let offset = toml::from_str::<toml::Value>(text)
        .err()
        .and_then(|error| error.span())
        .map_or(0, |span| span.start.min(text.len()));
    let prefix = &text[..offset];
    let line = prefix.bytes().filter(|byte| *byte == b'\n').count() + 1;
    let column = prefix
        .rsplit_once('\n')
        .map_or(prefix, |(_, current_line)| current_line)
        .chars()
        .count()
        + 1;
    (line, column)
}

fn classify_io_error(error: &std::io::Error) -> &'static str {
    match error.kind() {
        std::io::ErrorKind::NotFound => "not found",
        std::io::ErrorKind::PermissionDenied => "permission denied",
        _ => "I/O error",
    }
}

#[cfg(test)]
mod task5_tests;
