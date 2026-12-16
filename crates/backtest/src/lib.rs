//! Backtest runtime orchestration and versioned report boundary.

use std::collections::BTreeMap;

use mountainsea_core::{
    BacktestRunSpec, Product, RunId, SpecHash, Venue, config::validate_backtest_static,
};
pub use mountainsea_strategy::OrderSide;
use mountainsea_strategy::static_signal_strategy;
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const BACKTEST_REPORT_SCHEMA_VERSION_V1: u32 = 1;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BacktestRequest {
    pub run_id: RunId,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum BacktestOrchestrationError {
    #[error("backtest spec failed static validation: {0}")]
    InvalidSpec(String),
    #[error("backtest strategy is not registered or parameters are invalid: {0}")]
    UnsupportedStrategy(String),
    #[error("backtest execution failed: {0}")]
    Execution(String),
    #[error("backtest file or report I/O error: {0}")]
    Io(String),
}

/// Versioned, self-contained offline backtest report suitable for JSON artifact export and
/// reproducibility comparison.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BacktestReportV1 {
    pub report_schema_version: u32,
    pub run_id: String,
    pub spec_hash_hex: String,
    pub canonical_result_digest: String,
    pub strategy_key: String,
    pub strategy_version: String,
    pub strategy_parameters: Value,
    pub venue: String,
    pub product: String,
    pub instrument_id: String,
    pub starting_balance: String,
    pub base_currency: String,
    pub maker_fee_bps: String,
    pub taker_fee_bps: String,
    pub backtest_start_ns: Option<u64>,
    pub backtest_end_ns: Option<u64>,
    pub iterations: usize,
    pub quotes_processed: usize,
    pub total_events: usize,
    pub total_orders: usize,
    pub total_positions: usize,
    pub fills_observed: usize,
    pub filled_sides: Vec<OrderSide>,
    pub summary: BTreeMap<String, String>,
    pub stats_pnls: BTreeMap<String, BTreeMap<String, Option<f64>>>,
    pub stats_returns: BTreeMap<String, Option<f64>>,
    pub stats_general: BTreeMap<String, Option<f64>>,
    pub simulation_notice: String,
}

impl BacktestReportV1 {
    pub fn to_pretty_json(&self) -> Result<String, BacktestOrchestrationError> {
        serde_json::to_string_pretty(self)
            .map_err(|err| BacktestOrchestrationError::Io(err.to_string()))
    }

    pub fn from_json(text: &str) -> Result<Self, BacktestOrchestrationError> {
        serde_json::from_str(text).map_err(|err| BacktestOrchestrationError::Io(err.to_string()))
    }

    #[must_use]
    pub fn render_markdown_summary(&self) -> String {
        let mut out = String::new();
        out.push_str(&format!("# Backtest Report: {}\n\n", self.run_id));
        out.push_str(&format!(
            "- Schema Version: `v{}`\n",
            self.report_schema_version
        ));
        out.push_str(&format!(
            "- Strategy: `{}@{}`\n",
            self.strategy_key, self.strategy_version
        ));
        out.push_str(&format!(
            "- Instrument: `{}` (`{}` / `{}`)\n",
            self.instrument_id, self.venue, self.product
        ));
        out.push_str(&format!("- Spec SHA-256: `{}`\n", self.spec_hash_hex));
        out.push_str(&format!(
            "- Canonical Result Digest: `{}`\n",
            self.canonical_result_digest
        ));
        out.push_str(&format!(
            "- Simulation Account: `{} {}` (maker={} bps, taker={} bps)\n",
            self.starting_balance, self.base_currency, self.maker_fee_bps, self.taker_fee_bps
        ));
        out.push_str(&format!(
            "- Counts: quotes={}, iterations={}, events={}, orders={}, fills={}, positions={}\n",
            self.quotes_processed,
            self.iterations,
            self.total_events,
            self.total_orders,
            self.fills_observed,
            self.total_positions
        ));
        out.push_str(&format!("\n> {}\n", self.simulation_notice));
        out
    }
}

/// Validates a [`BacktestRunSpec`] statically (domain rules + shared strategy registry + parameter
/// schema) without touching datasets, credentials, or Nautilus engine state.
pub fn validate_backtest_spec(spec: &BacktestRunSpec) -> Result<(), BacktestOrchestrationError> {
    validate_backtest_static(spec)
        .map_err(|err| BacktestOrchestrationError::InvalidSpec(err.to_string()))?;
    let _ = static_signal_strategy(
        &spec.strategy.key,
        &spec.strategy.version,
        &spec.strategy_parameters,
    )
    .map_err(|err| BacktestOrchestrationError::UnsupportedStrategy(err.to_string()))?;
    Ok(())
}

/// Formats a 32-byte [`SpecHash`] as lowercase 64-char hex.
#[must_use]
pub fn format_spec_hash_hex(hash: SpecHash) -> String {
    let mut out = String::with_capacity(64);
    for byte in hash.0 {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

#[cfg(feature = "backtest-engine")]
mod engine_runner {
    use std::{fs, path::Path};

    use mountainsea_core::{BacktestRunSpec, config::parse_backtest_run_file_safe};
    use mountainsea_nautilus::{BacktestExecutionOutput, run_backtest_from_spec};

    use crate::{
        BACKTEST_REPORT_SCHEMA_VERSION_V1, BacktestOrchestrationError, BacktestReportV1,
        format_spec_hash_hex, product_label, validate_backtest_spec, venue_label,
    };

    const SIMULATION_NOTICE: &str = "Offline simulated backtest using Nautilus BacktestEngine. \
        Historical fills, latency, liquidity, and fee models do not guarantee live execution results.";

    /// Executes an offline deterministic backtest for `spec` with dataset paths resolved relative
    /// to `base_dir`, returning a versioned [`BacktestReportV1`].
    pub fn execute_backtest_spec(
        spec: &BacktestRunSpec,
        base_dir: &Path,
    ) -> Result<BacktestReportV1, BacktestOrchestrationError> {
        validate_backtest_spec(spec)?;
        let output = run_backtest_from_spec(spec, base_dir)
            .map_err(|err| BacktestOrchestrationError::Execution(err.to_string()))?;
        Ok(report_from_output(spec, output))
    }

    /// Parses a local backtest TOML file, validates it statically, executes the offline
    /// deterministic backtest relative to the file's directory, and returns a versioned report.
    pub fn execute_backtest_file(
        spec_path: &Path,
    ) -> Result<BacktestReportV1, BacktestOrchestrationError> {
        let text = fs::read_to_string(spec_path).map_err(|err| {
            BacktestOrchestrationError::Io(format!("failed to read backtest spec: {}", err.kind()))
        })?;
        let spec = parse_backtest_run_file_safe(&text)
            .map_err(|err| BacktestOrchestrationError::InvalidSpec(err.to_string()))?;
        let base_dir = spec_path.parent().unwrap_or_else(|| Path::new("."));
        execute_backtest_spec(&spec, base_dir)
    }

    fn report_from_output(
        spec: &BacktestRunSpec,
        output: BacktestExecutionOutput,
    ) -> BacktestReportV1 {
        BacktestReportV1 {
            report_schema_version: BACKTEST_REPORT_SCHEMA_VERSION_V1,
            run_id: output.run_id,
            spec_hash_hex: format_spec_hash_hex(output.spec_hash),
            canonical_result_digest: output.canonical_result_digest,
            strategy_key: output.strategy_key,
            strategy_version: output.strategy_version,
            strategy_parameters: spec.strategy_parameters.clone(),
            venue: venue_label(spec.venue.venue).to_owned(),
            product: product_label(spec.venue.product).to_owned(),
            instrument_id: output.instrument_id,
            starting_balance: spec.venue.starting_balance.clone(),
            base_currency: spec.venue.base_currency.clone(),
            maker_fee_bps: spec.venue.maker_fee_bps.clone(),
            taker_fee_bps: spec.venue.taker_fee_bps.clone(),
            backtest_start_ns: output.backtest_start_ns,
            backtest_end_ns: output.backtest_end_ns,
            iterations: output.iterations,
            quotes_processed: output.quotes_processed,
            total_events: output.total_events,
            total_orders: output.total_orders,
            total_positions: output.total_positions,
            fills_observed: output.fills_observed,
            filled_sides: output.filled_sides,
            summary: output.summary,
            stats_pnls: output
                .stats_pnls
                .into_iter()
                .map(|(currency, map)| (currency, sanitize_stats_map(map)))
                .collect(),
            stats_returns: sanitize_stats_map(output.stats_returns),
            stats_general: sanitize_stats_map(output.stats_general),
            simulation_notice: SIMULATION_NOTICE.to_owned(),
        }
    }

    fn sanitize_stats_map(
        map: std::collections::BTreeMap<String, f64>,
    ) -> std::collections::BTreeMap<String, Option<f64>> {
        map.into_iter()
            .map(|(key, value)| (key, value.is_finite().then_some(value)))
            .collect()
    }
}

#[cfg(feature = "backtest-engine")]
pub use engine_runner::{execute_backtest_file, execute_backtest_spec};

#[cfg(feature = "backtest-engine")]
const fn venue_label(venue: Venue) -> &'static str {
    match venue {
        Venue::Binance => "binance",
    }
}

#[cfg(feature = "backtest-engine")]
const fn product_label(product: Product) -> &'static str {
    match product {
        Product::UsdM => "usd_m",
        Product::Spot => "spot",
    }
}

#[cfg(not(feature = "backtest-engine"))]
const _: fn(Venue, Product) = |_, _| {};

#[cfg(test)]
mod tests {
    use super::*;
    use mountainsea_core::config::parse_backtest_run_file_safe;

    const SAMPLE_TOML: &str = r#"
schema_version = 1
run_id = "unit-backtest-validation"
trading_profile = "backtest"

[strategy]
key = "trend.ema-cross"
version = "1.0.0"

[strategy.parameters]
fast_period = 5
slow_period = 15
trade_size = "0.010"

[venue]
venue = "binance"
product = "usd_m"
starting_balance = "10000.00"
base_currency = "USDT"
maker_fee_bps = "2"
taker_fee_bps = "5"

[instrument]
id = "BTCUSDT-PERP.BINANCE"
raw_symbol = "BTCUSDT"
base_currency = "BTC"
quote_currency = "USDT"
settlement_currency = "USDT"
price_precision = 2
size_precision = 3
price_increment = "0.10"
size_increment = "0.001"

[data]
format = "quote_csv"
path = "data/sample.csv"

[risk]
profile = "backtest-default"
"#;

    #[test]
    fn validates_backtest_spec_and_rejects_unregistered_or_bad_strategy_params() {
        let valid = parse_backtest_run_file_safe(SAMPLE_TOML).unwrap();
        assert_eq!(validate_backtest_spec(&valid), Ok(()));

        let bad_params = parse_backtest_run_file_safe(
            &SAMPLE_TOML.replace("fast_period = 5", "fast_period = 20"),
        )
        .unwrap();
        assert!(matches!(
            validate_backtest_spec(&bad_params),
            Err(BacktestOrchestrationError::UnsupportedStrategy(_))
        ));

        let unknown_strat =
            parse_backtest_run_file_safe(&SAMPLE_TOML.replace("trend.ema-cross", "unknown.strat"))
                .unwrap();
        assert!(matches!(
            validate_backtest_spec(&unknown_strat),
            Err(BacktestOrchestrationError::UnsupportedStrategy(_))
        ));
    }

    #[test]
    fn formats_spec_hash_as_64_lowercase_hex() {
        let hex = format_spec_hash_hex(SpecHash([0x0a; 32]));
        assert_eq!(hex.len(), 64);
        assert!(hex.chars().all(|c| c == '0' || c == 'a'));
    }
}
