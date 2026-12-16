//! CLI command parsing and client entry points.

use std::{fs, io::Read, path::Path};

use mountainsea_core::{
    DataEnvironment, ExecutionMode, MarketDataProfile, Product, RunSpec, Venue,
    config::ConfigError,
    config::{parse_local_run_file_safe, validate_static},
};
use mountainsea_nautilus::{Capability, CapabilitySet, compiled_capabilities};
use thiserror::Error;

const MAX_CONFIG_BYTES: u64 = 1024 * 1024;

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
    #[error("invalid command; usage: mountainsea-cli validate <path>")]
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
    let metadata = fs::metadata(path).map_err(|error| CliError::ConfigRead {
        kind: classify_io_error(&error),
    })?;
    if metadata.len() > MAX_CONFIG_BYTES {
        return Err(CliError::ConfigTooLarge {
            limit: MAX_CONFIG_BYTES,
        });
    }
    let mut file = fs::File::open(path).map_err(|error| CliError::ConfigRead {
        kind: classify_io_error(&error),
    })?;
    let mut bytes = Vec::with_capacity(MAX_CONFIG_BYTES as usize);
    (&mut file)
        .take(MAX_CONFIG_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| CliError::ConfigRead {
            kind: classify_io_error(&error),
        })?;
    if bytes.len() as u64 > MAX_CONFIG_BYTES {
        return Err(CliError::ConfigTooLarge {
            limit: MAX_CONFIG_BYTES,
        });
    }
    let text = String::from_utf8(bytes).map_err(|_| CliError::ConfigRead {
        kind: "invalid text encoding",
    })?;
    validate_text(&text)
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
    if !capabilities.contains(Capability::SandboxExecution) {
        return Err(CliError::FeatureUnavailable {
            capability: "Sandbox execution",
            required_feature: "paper sandbox builder",
        });
    }
    for data in &spec.data_clients {
        if data.market_data_profile == MarketDataProfile::AuthenticatedStream {
            return Err(CliError::DomainValidation {
                path: "clients.data.market_data_profile".into(),
                reason: "authenticated stream is not supported by the current Binance builder"
                    .into(),
            });
        }
        if data.venue == Venue::Binance
            && data.product == Product::UsdM
            && data.environment == DataEnvironment::Live
            && data.market_data_profile == MarketDataProfile::PublicStream
            && !capabilities.contains(Capability::BinanceUsdmPublicData)
        {
            return Err(CliError::FeatureUnavailable {
                capability: "Binance USD-M public data",
                required_feature: "binance-usdm-data",
            });
        }
    }
    if spec.execution.mode != ExecutionMode::Sandbox {
        return Err(CliError::UnsupportedConfiguration);
    }
    Ok(())
}

fn report_for(spec: &RunSpec, capabilities: &CapabilitySet) -> ValidationReport {
    let capability_names = capabilities
        .entries()
        .iter()
        .map(|entry| match entry.capability {
            Capability::BinanceUsdmPublicData => "binance-usdm-public-data",
            Capability::SandboxExecution => "sandbox-execution",
            Capability::BacktestEngine => "backtest-engine",
            Capability::BinanceVenueExecution => "binance-venue-execution",
        })
        .collect();
    ValidationReport {
        run_id: spec.run_id.0.clone(),
        profile: "paper",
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

fn find_toml_syntax_location(text: &str) -> (usize, usize) {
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
