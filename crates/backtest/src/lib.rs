//! Backtest runtime orchestration and versioned report boundary.

use std::collections::BTreeMap;

use mountainsea_core::{
    BacktestRunSpec, Product, RunId, SpecHash, Venue, config::validate_backtest_static,
};
pub mod html_report;
pub mod metrics;

pub use html_report::render_backtest_report_html;
pub use metrics::{
    ClosedTradePnlInput, DailyStatSliceV1, EquityCurvePointV1, PERFORMANCE_METRICS_VERSION_V1,
    PerformanceMetricsV1, RawEquityPoint, compute_performance_metrics, unix_ns_to_utc_date,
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

/// Deterministic execution fill record embedded in [`BacktestReportV1`] and CSV exports.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BacktestFillRecord {
    pub instrument_id: String,
    pub side: OrderSide,
    pub quantity: String,
    pub price: String,
    pub commission: String,
    pub liquidity_side: String,
    pub ts_event_ns: u64,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slippage_bps: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latency_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_leverage: Option<String>,
    pub backtest_start_ns: Option<u64>,
    pub backtest_end_ns: Option<u64>,
    pub iterations: usize,
    pub quotes_processed: usize,
    #[serde(default)]
    pub bars_processed: usize,
    pub total_events: usize,
    pub total_orders: usize,
    pub total_positions: usize,
    pub fills_observed: usize,
    #[serde(default)]
    pub risk_denials: u64,
    pub filled_sides: Vec<OrderSide>,
    #[serde(default)]
    pub fills: Vec<BacktestFillRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub performance: Option<PerformanceMetricsV1>,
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
        if self.bars_processed > 0 {
            out.push_str(&format!(
                "- Counts: quotes={}, bars={}, iterations={}, events={}, orders={}, fills={}, positions={}\n",
                self.quotes_processed,
                self.bars_processed,
                self.iterations,
                self.total_events,
                self.total_orders,
                self.fills_observed,
                self.total_positions
            ));
        } else {
            out.push_str(&format!(
                "- Counts: quotes={}, iterations={}, events={}, orders={}, fills={}, positions={}\n",
                self.quotes_processed,
                self.iterations,
                self.total_events,
                self.total_orders,
                self.fills_observed,
                self.total_positions
            ));
        }
        if let Some(ref perf) = self.performance {
            out.push_str("\n## Performance\n\n");
            out.push_str(&format!(
                "- Net PnL: `{:+.2} {}` (Total Return: `{:+.2}%`, Annualized: `{}`)\n",
                perf.net_pnl,
                self.base_currency,
                perf.total_return_pct,
                perf.annualized_return_pct
                    .map_or_else(|| "N/A".to_owned(), |v| format!("{v:+.2}%"))
            ));
            out.push_str(&format!(
                "- Max Drawdown: `-{:.2}%` (`-{:.2} {}`), Sharpe: `{}`, Sortino: `{}`\n",
                perf.max_drawdown_pct,
                perf.max_drawdown_amount,
                self.base_currency,
                perf.sharpe_ratio
                    .map_or_else(|| "N/A".to_owned(), |v| format!("{v:.3}")),
                perf.sortino_ratio
                    .map_or_else(|| "N/A".to_owned(), |v| format!("{v:.3}"))
            ));
            out.push_str(&format!(
                "- Trades: `{} round-trips` (Win Rate: `{}`, Profit Factor: `{}`, Avg Trade: `{}`), Total Commission: `{:.4} {}`\n",
                perf.round_trip_trades,
                perf.win_rate_pct
                    .map_or_else(|| "N/A".to_owned(), |v| format!("{v:.2}%")),
                perf.profit_factor
                    .map_or_else(|| "N/A".to_owned(), |v| format!("{v:.3}")),
                perf.avg_trade_pnl
                    .map_or_else(|| "N/A".to_owned(), |v| format!("{v:+.2}")),
                perf.total_commission,
                self.base_currency
            ));
        }
        if !self.fills.is_empty() {
            out.push_str("\n## Fills\n\n");
            out.push_str(
                "| # | ts_event_ns | instrument | side | qty | price | commission | liquidity |\n",
            );
            out.push_str("|---|---|---|---|---|---|---|---|\n");
            for (idx, fill) in self.fills.iter().enumerate() {
                let side = match fill.side {
                    OrderSide::Buy => "buy",
                    OrderSide::Sell => "sell",
                };
                out.push_str(&format!(
                    "| {} | {} | {} | {} | {} | {} | {} | {} |\n",
                    idx + 1,
                    fill.ts_event_ns,
                    fill.instrument_id,
                    side,
                    fill.quantity,
                    fill.price,
                    fill.commission,
                    fill.liquidity_side
                ));
            }
        }
        out.push_str(&format!("\n> {}\n", self.simulation_notice));
        out
    }

    /// Exports deterministic per-fill records as RFC-4180-compatible UTF-8 CSV.
    #[must_use]
    pub fn render_fills_csv(&self) -> String {
        let mut out = String::from(
            "ts_event_ns,instrument_id,side,quantity,price,commission,liquidity_side\n",
        );
        for fill in &self.fills {
            let side = match fill.side {
                OrderSide::Buy => "buy",
                OrderSide::Sell => "sell",
            };
            out.push_str(&format!(
                "{},{},{},{},{},{},{}\n",
                fill.ts_event_ns,
                fill.instrument_id,
                side,
                fill.quantity,
                fill.price,
                fill.commission,
                fill.liquidity_side
            ));
        }
        out
    }

    /// Renders a self-contained, zero-CDN UTF-8 HTML5 report with inline SVG equity & drawdown
    /// curves.
    #[must_use]
    pub fn render_html(&self) -> String {
        render_backtest_report_html(self)
    }
}

/// Structured metric delta between two [`BacktestReportV1`] artifacts.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MetricDelta {
    pub baseline: Option<f64>,
    pub candidate: Option<f64>,
    pub delta: Option<f64>,
}

/// Structured comparison between a baseline and candidate [`BacktestReportV1`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BacktestReportDiff {
    pub baseline_run_id: String,
    pub candidate_run_id: String,
    pub spec_hash_match: bool,
    pub canonical_digest_match: bool,
    pub fills_sequence_match: bool,
    pub quotes_delta: isize,
    #[serde(default)]
    pub bars_delta: isize,
    pub orders_delta: isize,
    pub fills_delta: isize,
    pub positions_delta: isize,
    #[serde(default)]
    pub performance_deltas: BTreeMap<String, MetricDelta>,
    pub general_stat_deltas: BTreeMap<String, MetricDelta>,
    pub return_stat_deltas: BTreeMap<String, MetricDelta>,
}

impl BacktestReportDiff {
    /// Returns `true` when both runs share the same spec hash, canonical BLAKE3 digest, and fill
    /// records.
    #[must_use]
    pub const fn is_identical(&self) -> bool {
        self.spec_hash_match && self.canonical_digest_match && self.fills_sequence_match
    }

    #[must_use]
    pub fn render_markdown(&self) -> String {
        let mut out = String::new();
        out.push_str(&format!(
            "# Backtest Report Diff: `{}` vs `{}`\n\n",
            self.baseline_run_id, self.candidate_run_id
        ));
        out.push_str(&format!(
            "- Identical Reproducibility: `{}`\n",
            self.is_identical()
        ));
        out.push_str(&format!("- Spec Hash Match: `{}`\n", self.spec_hash_match));
        out.push_str(&format!(
            "- Canonical Digest Match: `{}`\n",
            self.canonical_digest_match
        ));
        out.push_str(&format!(
            "- Fills Sequence Match: `{}`\n",
            self.fills_sequence_match
        ));
        out.push_str(&format!(
            "- Count Deltas (candidate - baseline): quotes={:+}, orders={:+}, fills={:+}, positions={:+}\n",
            self.quotes_delta, self.orders_delta, self.fills_delta, self.positions_delta
        ));
        if !self.performance_deltas.is_empty() {
            out.push_str("\n## Performance Metric Differences\n\n");
            out.push_str("| Metric | Baseline | Candidate | Delta |\n");
            out.push_str("|---|---:|---:|---:|\n");
            for (name, delta) in &self.performance_deltas {
                let fmt =
                    |opt: Option<f64>| opt.map_or_else(|| "N/A".to_owned(), |v| format!("{v:.4}"));
                let fmt_delta =
                    |opt: Option<f64>| opt.map_or_else(|| "N/A".to_owned(), |v| format!("{v:+.4}"));
                out.push_str(&format!(
                    "| `{name}` | {} | {} | {} |\n",
                    fmt(delta.baseline),
                    fmt(delta.candidate),
                    fmt_delta(delta.delta)
                ));
            }
        }
        if !self.return_stat_deltas.is_empty() {
            out.push_str("\n## Return Stat Differences\n\n");
            for (name, delta) in &self.return_stat_deltas {
                out.push_str(&format!(
                    "- `{name}`: baseline={:?}, candidate={:?}, delta={:?}\n",
                    delta.baseline, delta.candidate, delta.delta
                ));
            }
        }
        if !self.general_stat_deltas.is_empty() {
            out.push_str("\n## General Stat Differences\n\n");
            for (name, delta) in &self.general_stat_deltas {
                out.push_str(&format!(
                    "- `{name}`: baseline={:?}, candidate={:?}, delta={:?}\n",
                    delta.baseline, delta.candidate, delta.delta
                ));
            }
        }
        out
    }
}

/// Computes a deterministic structured diff between two [`BacktestReportV1`] artifacts.
#[must_use]
pub fn diff_backtest_reports(
    baseline: &BacktestReportV1,
    candidate: &BacktestReportV1,
) -> BacktestReportDiff {
    BacktestReportDiff {
        baseline_run_id: baseline.run_id.clone(),
        candidate_run_id: candidate.run_id.clone(),
        spec_hash_match: baseline.spec_hash_hex == candidate.spec_hash_hex,
        canonical_digest_match: baseline.canonical_result_digest
            == candidate.canonical_result_digest,
        fills_sequence_match: baseline.fills == candidate.fills,
        quotes_delta: candidate.quotes_processed as isize - baseline.quotes_processed as isize,
        bars_delta: candidate.bars_processed as isize - baseline.bars_processed as isize,
        orders_delta: candidate.total_orders as isize - baseline.total_orders as isize,
        fills_delta: candidate.fills_observed as isize - baseline.fills_observed as isize,
        positions_delta: candidate.total_positions as isize - baseline.total_positions as isize,
        performance_deltas: diff_performance_metrics(
            baseline.performance.as_ref(),
            candidate.performance.as_ref(),
        ),
        general_stat_deltas: diff_stat_maps(&baseline.stats_general, &candidate.stats_general),
        return_stat_deltas: diff_stat_maps(&baseline.stats_returns, &candidate.stats_returns),
    }
}

fn diff_performance_metrics(
    baseline: Option<&PerformanceMetricsV1>,
    candidate: Option<&PerformanceMetricsV1>,
) -> BTreeMap<String, MetricDelta> {
    let mut diffs = BTreeMap::new();
    let pairs: &[(&str, Option<f64>, Option<f64>)] = &[
        (
            "net_pnl",
            baseline.map(|m| m.net_pnl),
            candidate.map(|m| m.net_pnl),
        ),
        (
            "total_return_pct",
            baseline.map(|m| m.total_return_pct),
            candidate.map(|m| m.total_return_pct),
        ),
        (
            "max_drawdown_pct",
            baseline.map(|m| m.max_drawdown_pct),
            candidate.map(|m| m.max_drawdown_pct),
        ),
        (
            "sharpe_ratio",
            baseline.and_then(|m| m.sharpe_ratio),
            candidate.and_then(|m| m.sharpe_ratio),
        ),
        (
            "sortino_ratio",
            baseline.and_then(|m| m.sortino_ratio),
            candidate.and_then(|m| m.sortino_ratio),
        ),
        (
            "win_rate_pct",
            baseline.and_then(|m| m.win_rate_pct),
            candidate.and_then(|m| m.win_rate_pct),
        ),
        (
            "profit_factor",
            baseline.and_then(|m| m.profit_factor),
            candidate.and_then(|m| m.profit_factor),
        ),
        (
            "total_commission",
            baseline.map(|m| m.total_commission),
            candidate.map(|m| m.total_commission),
        ),
    ];
    for &(name, base, cand) in pairs {
        let differs = match (base, cand) {
            (None, None) => false,
            (Some(a), Some(b)) => (a - b).abs() > 1e-12,
            _ => true,
        };
        if differs {
            let delta = match (base, cand) {
                (Some(a), Some(b)) => Some(b - a),
                _ => None,
            };
            diffs.insert(
                name.to_owned(),
                MetricDelta {
                    baseline: base,
                    candidate: cand,
                    delta,
                },
            );
        }
    }
    diffs
}

fn diff_stat_maps(
    baseline: &BTreeMap<String, Option<f64>>,
    candidate: &BTreeMap<String, Option<f64>>,
) -> BTreeMap<String, MetricDelta> {
    let mut keys = std::collections::BTreeSet::new();
    keys.extend(baseline.keys().cloned());
    keys.extend(candidate.keys().cloned());
    let mut diffs = BTreeMap::new();
    for key in keys {
        let base = baseline.get(&key).copied().flatten();
        let cand = candidate.get(&key).copied().flatten();
        let differs = match (base, cand) {
            (None, None) => false,
            (Some(a), Some(b)) => (a - b).abs() > 1e-12,
            _ => true,
        };
        if differs {
            let delta = match (base, cand) {
                (Some(a), Some(b)) => Some(b - a),
                _ => None,
            };
            diffs.insert(
                key,
                MetricDelta {
                    baseline: base,
                    candidate: cand,
                    delta,
                },
            );
        }
    }
    diffs
}

/// Validates a [`BacktestRunSpec`] statically (domain rules + shared strategy registry + parameter
/// schema) without touching datasets, credentials, or Nautilus engine state.
pub fn validate_backtest_spec(spec: &BacktestRunSpec) -> Result<(), BacktestOrchestrationError> {
    validate_backtest_static(spec)
        .map_err(|err| BacktestOrchestrationError::InvalidSpec(err.to_string()))?;
    if mountainsea_strategy::is_native_strategy(&spec.strategy.key, &spec.strategy.version) {
        mountainsea_strategy::validate_native_strategy_parameters(
            &spec.strategy.key,
            &spec.strategy.version,
            &spec.strategy_parameters,
        )
        .map_err(|err| BacktestOrchestrationError::UnsupportedStrategy(err.to_string()))?;
    } else {
        let _ = static_signal_strategy(
            &spec.strategy.key,
            &spec.strategy.version,
            &spec.strategy_parameters,
        )
        .map_err(|err| BacktestOrchestrationError::UnsupportedStrategy(err.to_string()))?;
    }
    Ok(())
}

/// Formats a 32-byte [`SpecHash`] as lowercase 64-char hex.
#[must_use]
pub fn format_spec_hash_hex(hash: SpecHash) -> String {
    hash.to_hex()
}

#[cfg(feature = "backtest-engine")]
mod engine_runner {
    use std::{fs, path::Path};

    use mountainsea_core::{
        BacktestInstrumentSpec, BacktestRunSpec, config::parse_backtest_run_file_safe,
    };
    use mountainsea_nautilus::{
        BacktestExecutionOutput, OrderBookDeltas, run_backtest_from_spec,
        run_backtest_with_bar_and_funding_snapshots, run_backtest_with_bar_snapshots,
        run_backtest_with_multi_instrument_order_book_deltas,
    };
    use mountainsea_strategy::{BarSnapshot, FundingRateSnapshot};

    use crate::{
        BACKTEST_REPORT_SCHEMA_VERSION_V1, BacktestFillRecord, BacktestOrchestrationError,
        BacktestReportV1, format_spec_hash_hex, product_label, validate_backtest_spec, venue_label,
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

    /// Executes an offline deterministic single- or multi-instrument `BacktestEngine` run using
    /// in-memory [`BarSnapshot`] rows, returning a versioned [`BacktestReportV1`].
    pub fn execute_backtest_with_bar_snapshots(
        spec: &BacktestRunSpec,
        extra_instruments: &[BacktestInstrumentSpec],
        bars: &[BarSnapshot],
    ) -> Result<BacktestReportV1, BacktestOrchestrationError> {
        validate_backtest_spec(spec)?;
        let output = run_backtest_with_bar_snapshots(spec, extra_instruments, bars)
            .map_err(|err| BacktestOrchestrationError::Execution(err.to_string()))?;
        Ok(report_from_output(spec, output))
    }

    /// Executes an offline deterministic single- or multi-instrument `BacktestEngine` run using
    /// in-memory [`BarSnapshot`] and settled [`FundingRateSnapshot`] rows (native 8H perpetual
    /// funding cashflow settlement), returning a versioned [`BacktestReportV1`].
    pub fn execute_backtest_with_bar_and_funding_snapshots(
        spec: &BacktestRunSpec,
        extra_instruments: &[BacktestInstrumentSpec],
        bars: &[BarSnapshot],
        funding: &[FundingRateSnapshot],
    ) -> Result<BacktestReportV1, BacktestOrchestrationError> {
        validate_backtest_spec(spec)?;
        let output =
            run_backtest_with_bar_and_funding_snapshots(spec, extra_instruments, bars, funding)
                .map_err(|err| BacktestOrchestrationError::Execution(err.to_string()))?;
        Ok(report_from_output(spec, output))
    }

    /// Executes an offline deterministic single- or multi-instrument `BacktestEngine` run using
    /// in-memory L2 [`OrderBookDeltas`] batches (e.g. paired Polymarket `BinaryOption` outcomes),
    /// returning a versioned [`BacktestReportV1`].
    pub fn execute_backtest_with_order_book_deltas(
        spec: &BacktestRunSpec,
        extra_instruments: &[BacktestInstrumentSpec],
        deltas: Vec<OrderBookDeltas>,
    ) -> Result<BacktestReportV1, BacktestOrchestrationError> {
        validate_backtest_spec(spec)?;
        let output =
            run_backtest_with_multi_instrument_order_book_deltas(spec, extra_instruments, deltas)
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
        let fills: Vec<BacktestFillRecord> = output
            .fills
            .into_iter()
            .map(|fill| BacktestFillRecord {
                instrument_id: fill.instrument_id,
                side: fill.side,
                quantity: fill.quantity,
                price: fill.price,
                commission: fill.commission,
                liquidity_side: fill.liquidity_side,
                ts_event_ns: fill.ts_event_ns,
            })
            .collect();
        let raw_equity: Vec<crate::RawEquityPoint> = output
            .equity_points
            .into_iter()
            .map(|pt| crate::RawEquityPoint {
                ts_ns: pt.ts_ns,
                equity: pt.equity,
            })
            .collect();
        let closed_trades: Vec<crate::ClosedTradePnlInput> = output
            .closed_trade_pnls
            .into_iter()
            .map(|t| crate::ClosedTradePnlInput {
                position_id: t.position_id,
                ts_event_ns: t.ts_event_ns,
                realized_pnl: t.realized_pnl,
            })
            .collect();
        let starting_balance_f64 = spec.venue.starting_balance.parse::<f64>().unwrap_or(0.0);
        let performance = crate::compute_performance_metrics(
            starting_balance_f64,
            output.backtest_start_ns,
            output.backtest_end_ns,
            &raw_equity,
            &closed_trades,
            &fills,
        );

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
            slippage_bps: spec.venue.slippage_bps.clone(),
            latency_ms: spec.venue.latency_ms,
            default_leverage: spec.venue.default_leverage.clone(),
            backtest_start_ns: output.backtest_start_ns,
            backtest_end_ns: output.backtest_end_ns,
            iterations: output.iterations,
            quotes_processed: output.quotes_processed,
            bars_processed: output.bars_processed,
            total_events: output.total_events,
            total_orders: output.total_orders,
            total_positions: output.total_positions,
            fills_observed: output.fills_observed,
            risk_denials: output.risk_denials,
            filled_sides: output.filled_sides,
            fills,
            performance: Some(performance),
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
pub use engine_runner::{
    execute_backtest_file, execute_backtest_spec, execute_backtest_with_bar_and_funding_snapshots,
    execute_backtest_with_bar_snapshots, execute_backtest_with_order_book_deltas,
};
#[cfg(feature = "backtest-engine")]
pub use mountainsea_nautilus::OrderBookDeltas;
#[cfg(feature = "parquet-catalog")]
pub use mountainsea_nautilus::{
    CatalogError, CatalogImportRequest, import_csv_to_parquet_catalog, inspect_parquet_catalog,
};

#[cfg(feature = "backtest-engine")]
const fn venue_label(venue: Venue) -> &'static str {
    match venue {
        Venue::Binance => "binance",
        Venue::Polymarket => "polymarket",
    }
}

#[cfg(feature = "backtest-engine")]
const fn product_label(product: Product) -> &'static str {
    match product {
        Product::UsdM => "usd_m",
        Product::Spot => "spot",
        Product::Prediction => "prediction",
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

        let native_toml = SAMPLE_TOML
            .replace("trend.ema-cross", "native.bar-ema")
            .replace(
                "trade_size = \"0.010\"",
                "trade_size = \"0.010\"\nreduce_only_exit = true",
            );
        let valid_native = parse_backtest_run_file_safe(&native_toml).unwrap();
        assert_eq!(validate_backtest_spec(&valid_native), Ok(()));

        let bad_native = parse_backtest_run_file_safe(
            &native_toml.replace("fast_period = 5", "fast_period = 20"),
        )
        .unwrap();
        assert!(matches!(
            validate_backtest_spec(&bad_native),
            Err(BacktestOrchestrationError::UnsupportedStrategy(_))
        ));
    }

    #[test]
    fn formats_spec_hash_as_64_lowercase_hex() {
        let hex = format_spec_hash_hex(SpecHash([0x0a; 32]));
        assert_eq!(hex.len(), 64);
        assert!(hex.chars().all(|c| c == '0' || c == 'a'));
    }

    #[test]
    fn renders_fills_csv_and_computes_deterministic_report_diff() {
        let base = BacktestReportV1 {
            report_schema_version: BACKTEST_REPORT_SCHEMA_VERSION_V1,
            run_id: "bt-1".into(),
            spec_hash_hex: "aa".repeat(32),
            canonical_result_digest: "blake3:1111".into(),
            strategy_key: "trend.ema-cross".into(),
            strategy_version: "1.0.0".into(),
            strategy_parameters: serde_json::json!({"fast_period": 5, "slow_period": 15, "trade_size": "0.010"}),
            venue: "binance".into(),
            product: "usd_m".into(),
            instrument_id: "BTCUSDT-PERP.BINANCE".into(),
            starting_balance: "10000.00".into(),
            base_currency: "USDT".into(),
            maker_fee_bps: "2".into(),
            taker_fee_bps: "5".into(),
            slippage_bps: Some("2".into()),
            latency_ms: Some(25),
            default_leverage: Some("2".into()),
            backtest_start_ns: Some(1_735_689_600_000_000_000),
            backtest_end_ns: Some(1_735_862_400_000_000_000),
            iterations: 40,
            quotes_processed: 40,
            bars_processed: 0,
            total_events: 4,
            total_orders: 2,
            total_positions: 1,
            fills_observed: 2,
            risk_denials: 0,
            filled_sides: vec![OrderSide::Buy, OrderSide::Sell],
            fills: vec![BacktestFillRecord {
                instrument_id: "BTCUSDT-PERP.BINANCE".into(),
                side: OrderSide::Buy,
                quantity: "0.010".into(),
                price: "50100.50".into(),
                commission: "0.25050250 USDT".into(),
                liquidity_side: "TAKER".into(),
                ts_event_ns: 1_735_689_600_000_000_000,
            }],
            performance: Some(compute_performance_metrics(
                10_000.0,
                Some(1_735_689_600_000_000_000),
                Some(1_735_862_400_000_000_000),
                &[
                    RawEquityPoint {
                        ts_ns: 1_735_689_600_000_000_000,
                        equity: 10_000.0,
                    },
                    RawEquityPoint {
                        ts_ns: 1_735_776_000_000_000_000,
                        equity: 9_800.0,
                    },
                    RawEquityPoint {
                        ts_ns: 1_735_862_400_000_000_000,
                        equity: 10_300.0,
                    },
                ],
                &[
                    ClosedTradePnlInput {
                        position_id: "P-1".into(),
                        ts_event_ns: 1_735_776_000_000_000_000,
                        realized_pnl: -200.0,
                    },
                    ClosedTradePnlInput {
                        position_id: "P-2".into(),
                        ts_event_ns: 1_735_862_400_000_000_000,
                        realized_pnl: 500.0,
                    },
                ],
                &[BacktestFillRecord {
                    instrument_id: "BTCUSDT-PERP.BINANCE".into(),
                    side: OrderSide::Buy,
                    quantity: "0.010".into(),
                    price: "50100.50".into(),
                    commission: "0.25050250 USDT".into(),
                    liquidity_side: "TAKER".into(),
                    ts_event_ns: 1_735_689_600_000_000_000,
                }],
            )),
            summary: BTreeMap::new(),
            stats_pnls: BTreeMap::new(),
            stats_returns: BTreeMap::from([("Sharpe Ratio".into(), Some(1.25))]),
            stats_general: BTreeMap::from([("Win Rate".into(), Some(0.5))]),
            simulation_notice: "offline simulation".into(),
        };

        let csv = base.render_fills_csv();
        assert!(csv.contains(
            "1735689600000000000,BTCUSDT-PERP.BINANCE,buy,0.010,50100.50,0.25050250 USDT,TAKER"
        ));
        let md = base.render_markdown_summary();
        assert!(md.contains("## Fills"));
        assert!(md.contains("## Performance"));

        // Verify standalone HTML report contains inline SVGs, key KPIs, XSS escaping, and ZERO external URLs.
        let mut xss_report = base.clone();
        xss_report.run_id = "bt-<script>alert(1)</script>".into();
        let html = xss_report.render_html();
        assert!(html.starts_with("<!DOCTYPE html>"));
        assert!(html.contains("<svg class=\"chart-svg\""));
        assert!(html.contains("Equity Curve"));
        assert!(html.contains("Underwater Drawdown"));
        assert!(html.contains("Net PnL"));
        assert!(html.contains("Max Drawdown"));
        assert!(html.contains("Sharpe / Sortino"));
        assert!(html.contains("Profit Factor"));
        assert!(html.contains("bt-&lt;script&gt;alert(1)&lt;/script&gt;"));
        assert!(!html.contains("<script>"));
        assert!(!html.contains("http://"));
        assert!(!html.contains("https://"));

        let same_diff = diff_backtest_reports(&base, &base);
        assert!(same_diff.is_identical());
        assert!(same_diff.return_stat_deltas.is_empty());
        assert!(same_diff.performance_deltas.is_empty());

        let mut candidate = base.clone();
        candidate.run_id = "bt-2".into();
        candidate.canonical_result_digest = "blake3:2222".into();
        candidate.total_orders = 4;
        candidate
            .stats_returns
            .insert("Sharpe Ratio".into(), Some(1.75));
        if let Some(ref mut perf) = candidate.performance {
            perf.total_return_pct = 5.50;
            perf.max_drawdown_pct = 1.25;
            perf.total_commission = 0.50;
        }
        let changed = diff_backtest_reports(&base, &candidate);
        assert!(!changed.is_identical());
        assert_eq!(changed.orders_delta, 2);
        assert!(changed.performance_deltas.contains_key("total_return_pct"));
        assert!(changed.performance_deltas.contains_key("max_drawdown_pct"));
        assert!(changed.performance_deltas.contains_key("total_commission"));
        let diff_md = changed.render_markdown();
        assert!(diff_md.contains("## Performance Metric Differences"));
        assert!(diff_md.contains("total_return_pct"));
        assert_eq!(changed.return_stat_deltas["Sharpe Ratio"].delta, Some(0.5));
        assert!(changed.render_markdown().contains("Sharpe Ratio"));
    }
}
