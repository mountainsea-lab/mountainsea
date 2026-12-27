//! Append-only Paper runtime order/fill telemetry store and account/position snapshot DTOs.

use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
    sync::Mutex,
};

use serde::{Deserialize, Serialize};

use crate::{ControlError, store::classify_io_error};

pub const TELEMETRY_SCHEMA_VERSION_V1: u32 = 1;

/// Point-in-time position and instrument PnL projection for a Paper/trading run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlPositionSnapshot {
    pub instrument_id: String,
    pub net_position: String,
    pub net_exposure: Option<String>,
    pub unrealized_pnl: Option<String>,
    pub realized_pnl: Option<String>,
    pub total_pnl: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub condition_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expiration_ns: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub best_bid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub best_ask: Option<String>,
}

/// Point-in-time venue account equity, locked balance, and PnL projection.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlAccountSnapshot {
    pub venue: String,
    pub equity: BTreeMap<String, String>,
    pub balances_locked: BTreeMap<String, String>,
    pub unrealized_pnls: BTreeMap<String, String>,
    pub realized_pnls: BTreeMap<String, String>,
    pub total_pnls: BTreeMap<String, String>,
}

/// Latest persisted runtime telemetry summary attached to a [`crate::RunRecord`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlTelemetrySummary {
    pub quotes_received: u64,
    pub trades_received: u64,
    #[serde(default)]
    pub bars_received: u64,
    pub orders_submitted: u64,
    pub orders_accepted: u64,
    pub orders_rejected: u64,
    pub orders_canceled: u64,
    pub fills_observed: u64,
    pub last_quote_bid: Option<String>,
    pub last_quote_ask: Option<String>,
    pub last_trade_price: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_bar_close: Option<String>,
    pub last_market_data_ts_ns: Option<u64>,
    pub account: Option<ControlAccountSnapshot>,
    pub positions: Vec<ControlPositionSnapshot>,
    #[serde(default)]
    pub strategy_paused: bool,
    #[serde(default)]
    pub risk_kill_switch_tripped: bool,
    #[serde(default)]
    pub risk_denials: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub strategy_metrics: Option<serde_json::Value>,
    pub updated_at_unix_ms: u64,
}

/// Unsequenced order lifecycle event input passed from a worker into the control plane.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrderEventInput {
    pub client_order_id: String,
    pub venue_order_id: Option<String>,
    pub instrument_id: String,
    pub status: String,
    pub side: Option<String>,
    pub quantity: Option<String>,
    pub price: Option<String>,
    pub reason: Option<String>,
    pub ts_event_ns: u64,
}

/// Unsequenced execution fill event input passed from a worker into the control plane.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FillEventInput {
    pub client_order_id: String,
    pub venue_order_id: Option<String>,
    pub trade_id: Option<String>,
    pub instrument_id: String,
    pub side: String,
    pub quantity: String,
    pub price: String,
    pub commission: String,
    pub liquidity_side: String,
    pub ts_event_ns: u64,
}

/// Sequenced, versioned, append-only order lifecycle audit record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlOrderEventRecord {
    pub schema_version: u32,
    pub seq: u64,
    pub recorded_at_unix_ms: u64,
    pub run_id: String,
    pub generation: u64,
    pub spec_hash_hex: String,
    pub client_order_id: String,
    pub venue_order_id: Option<String>,
    pub instrument_id: String,
    pub status: String,
    pub side: Option<String>,
    pub quantity: Option<String>,
    pub price: Option<String>,
    pub reason: Option<String>,
    pub ts_event_ns: u64,
}

/// Sequenced, versioned, append-only execution fill record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlFillRecord {
    pub schema_version: u32,
    pub seq: u64,
    pub recorded_at_unix_ms: u64,
    pub run_id: String,
    pub generation: u64,
    pub spec_hash_hex: String,
    pub client_order_id: String,
    pub venue_order_id: Option<String>,
    pub trade_id: Option<String>,
    pub instrument_id: String,
    pub side: String,
    pub quantity: String,
    pub price: String,
    pub commission: String,
    pub liquidity_side: String,
    pub ts_event_ns: u64,
}

/// Unsequenced point-in-time account equity sample input derived from Paper/Live telemetry.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EquitySampleInput {
    pub currency: String,
    pub equity: f64,
    pub locked_balance: f64,
    pub unrealized_pnl: f64,
    pub realized_pnl: f64,
    pub total_pnl: f64,
}

/// Sequenced, versioned, append-only mark-to-market equity sample record.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlEquitySampleRecord {
    pub schema_version: u32,
    pub seq: u64,
    pub recorded_at_unix_ms: u64,
    pub run_id: String,
    pub generation: u64,
    pub currency: String,
    pub equity: f64,
    pub locked_balance: f64,
    pub unrealized_pnl: f64,
    pub realized_pnl: f64,
    pub total_pnl: f64,
}

/// Minimum interval (5 minutes) between identical flat equity heartbeats for active runs.
pub const EQUITY_HEARTBEAT_INTERVAL_MS: u64 = 300_000;

/// Returns `true` when `input` should be persisted relative to the latest stored sample `prev`.
#[must_use]
pub fn should_persist_equity_sample(
    prev: Option<&ControlEquitySampleRecord>,
    recorded_at_unix_ms: u64,
    input: &EquitySampleInput,
) -> bool {
    let Some(last) = prev else {
        return true;
    };
    let changed = last.currency != input.currency
        || (last.equity - input.equity).abs() > 1e-6
        || (last.locked_balance - input.locked_balance).abs() > 1e-6
        || (last.unrealized_pnl - input.unrealized_pnl).abs() > 1e-6
        || (last.realized_pnl - input.realized_pnl).abs() > 1e-6
        || (last.total_pnl - input.total_pnl).abs() > 1e-6;
    let aged = recorded_at_unix_ms.saturating_sub(last.recorded_at_unix_ms)
        >= EQUITY_HEARTBEAT_INTERVAL_MS;
    changed || aged
}

/// Computes the historical equity peak baseline from a run's full sample slice up to `before_seq`.
#[must_use]
pub fn compute_equity_peak_baseline<'a>(
    samples: impl Iterator<Item = &'a ControlEquitySampleRecord>,
    before_seq: u64,
) -> f64 {
    let mut peak = 0.0_f64;
    let mut earliest: Option<&ControlEquitySampleRecord> = None;
    for s in samples {
        if earliest.is_none_or(|e| s.seq < e.seq) {
            earliest = Some(s);
        }
        if s.seq < before_seq && s.equity.is_finite() && s.equity > peak {
            peak = s.equity;
        }
    }
    if let Some(first) = earliest
        && first.equity.is_finite()
        && first.total_pnl.is_finite()
    {
        let implied_start = first.equity - first.total_pnl;
        if implied_start.is_finite() && implied_start > peak {
            peak = implied_start;
        }
        if first.equity > peak {
            peak = first.equity;
        }
    }
    peak
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TelemetryQuery {
    pub run_id: Option<String>,
    pub generation: Option<u64>,
    pub limit: Option<usize>,
}

/// Append-only persistence port for Paper/trading order and fill telemetry streams.
pub trait TelemetryStore: Send + Sync {
    fn append_order(
        &self,
        recorded_at_unix_ms: u64,
        run_id: &str,
        generation: u64,
        spec_hash_hex: &str,
        input: OrderEventInput,
    ) -> Result<ControlOrderEventRecord, ControlError>;

    fn append_fill(
        &self,
        recorded_at_unix_ms: u64,
        run_id: &str,
        generation: u64,
        spec_hash_hex: &str,
        input: FillEventInput,
    ) -> Result<ControlFillRecord, ControlError>;

    fn list_orders(
        &self,
        query: &TelemetryQuery,
    ) -> Result<Vec<ControlOrderEventRecord>, ControlError>;

    fn list_fills(&self, query: &TelemetryQuery) -> Result<Vec<ControlFillRecord>, ControlError>;

    /// Persists a mark-to-market equity sample if values changed or the heartbeat interval elapsed.
    fn record_equity_sample(
        &self,
        recorded_at_unix_ms: u64,
        run_id: &str,
        generation: u64,
        input: EquitySampleInput,
    ) -> Result<Option<ControlEquitySampleRecord>, ControlError> {
        let _ = (recorded_at_unix_ms, run_id, generation, input);
        Ok(None)
    }

    fn list_equity_samples(
        &self,
        query: &TelemetryQuery,
    ) -> Result<Vec<ControlEquitySampleRecord>, ControlError> {
        let _ = query;
        Ok(Vec::new())
    }

    /// Returns the historical peak baseline prior to `before_seq` (including implied start capital).
    fn equity_peak_baseline(
        &self,
        run_id: &str,
        generation: Option<u64>,
        before_seq: u64,
    ) -> Result<f64, ControlError> {
        let all = self.list_equity_samples(&TelemetryQuery {
            run_id: Some(run_id.to_owned()),
            generation,
            limit: None,
        })?;
        Ok(compute_equity_peak_baseline(all.iter(), before_seq))
    }
}

/// Thread-safe in-memory [`TelemetryStore`] for tests and ephemeral control instances.
#[derive(Debug, Default)]
pub struct InMemoryTelemetryStore {
    orders: Mutex<Vec<ControlOrderEventRecord>>,
    fills: Mutex<Vec<ControlFillRecord>>,
    equity_samples: Mutex<Vec<ControlEquitySampleRecord>>,
}

impl InMemoryTelemetryStore {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

impl TelemetryStore for InMemoryTelemetryStore {
    fn append_order(
        &self,
        recorded_at_unix_ms: u64,
        run_id: &str,
        generation: u64,
        spec_hash_hex: &str,
        input: OrderEventInput,
    ) -> Result<ControlOrderEventRecord, ControlError> {
        let mut guard = self
            .orders
            .lock()
            .map_err(|_| ControlError::Storage("in-memory order telemetry lock poisoned".into()))?;
        let seq = guard.last().map_or(1, |record| record.seq + 1);
        let record = materialize_order(
            seq,
            recorded_at_unix_ms,
            run_id,
            generation,
            spec_hash_hex,
            input,
        );
        guard.push(record.clone());
        Ok(record)
    }

    fn append_fill(
        &self,
        recorded_at_unix_ms: u64,
        run_id: &str,
        generation: u64,
        spec_hash_hex: &str,
        input: FillEventInput,
    ) -> Result<ControlFillRecord, ControlError> {
        let mut guard = self
            .fills
            .lock()
            .map_err(|_| ControlError::Storage("in-memory fill telemetry lock poisoned".into()))?;
        let seq = guard.last().map_or(1, |record| record.seq + 1);
        let record = materialize_fill(
            seq,
            recorded_at_unix_ms,
            run_id,
            generation,
            spec_hash_hex,
            input,
        );
        guard.push(record.clone());
        Ok(record)
    }

    fn list_orders(
        &self,
        query: &TelemetryQuery,
    ) -> Result<Vec<ControlOrderEventRecord>, ControlError> {
        let guard = self
            .orders
            .lock()
            .map_err(|_| ControlError::Storage("in-memory order telemetry lock poisoned".into()))?;
        Ok(filter_records(guard.iter().cloned(), query, |r| {
            (&r.run_id, r.generation)
        }))
    }

    fn list_fills(&self, query: &TelemetryQuery) -> Result<Vec<ControlFillRecord>, ControlError> {
        let guard = self
            .fills
            .lock()
            .map_err(|_| ControlError::Storage("in-memory fill telemetry lock poisoned".into()))?;
        Ok(filter_records(guard.iter().cloned(), query, |r| {
            (&r.run_id, r.generation)
        }))
    }

    fn record_equity_sample(
        &self,
        recorded_at_unix_ms: u64,
        run_id: &str,
        generation: u64,
        input: EquitySampleInput,
    ) -> Result<Option<ControlEquitySampleRecord>, ControlError> {
        let mut guard = self
            .equity_samples
            .lock()
            .map_err(|_| ControlError::Storage("in-memory equity telemetry lock poisoned".into()))?;
        let prev = guard
            .iter()
            .rev()
            .find(|r| r.run_id == run_id && r.generation == generation);
        if !should_persist_equity_sample(prev, recorded_at_unix_ms, &input) {
            return Ok(None);
        }
        let seq = guard.last().map_or(1, |record| record.seq + 1);
        let record = materialize_equity_sample(seq, recorded_at_unix_ms, run_id, generation, input);
        guard.push(record.clone());
        Ok(Some(record))
    }

    fn list_equity_samples(
        &self,
        query: &TelemetryQuery,
    ) -> Result<Vec<ControlEquitySampleRecord>, ControlError> {
        let guard = self
            .equity_samples
            .lock()
            .map_err(|_| ControlError::Storage("in-memory equity telemetry lock poisoned".into()))?;
        Ok(filter_records(guard.iter().cloned(), query, |r| {
            (&r.run_id, r.generation)
        }))
    }
}

/// Append-only JSONL file-backed [`TelemetryStore`] storing `orders.jsonl`, `fills.jsonl`, and `equity.jsonl`.
#[derive(Debug)]
pub struct JsonlTelemetryStore {
    orders_path: PathBuf,
    fills_path: PathBuf,
    equity_path: PathBuf,
    io_lock: Mutex<()>,
}

impl JsonlTelemetryStore {
    #[must_use]
    pub fn in_state_dir(state_dir: impl AsRef<Path>) -> Self {
        let dir = state_dir.as_ref();
        Self {
            orders_path: dir.join("orders.jsonl"),
            fills_path: dir.join("fills.jsonl"),
            equity_path: dir.join("equity.jsonl"),
            io_lock: Mutex::new(()),
        }
    }

    #[must_use]
    pub fn orders_path(&self) -> &Path {
        &self.orders_path
    }

    #[must_use]
    pub fn fills_path(&self) -> &Path {
        &self.fills_path
    }
}

impl TelemetryStore for JsonlTelemetryStore {
    fn append_order(
        &self,
        recorded_at_unix_ms: u64,
        run_id: &str,
        generation: u64,
        spec_hash_hex: &str,
        input: OrderEventInput,
    ) -> Result<ControlOrderEventRecord, ControlError> {
        let _guard = self
            .io_lock
            .lock()
            .map_err(|_| ControlError::Storage("telemetry store lock poisoned".into()))?;
        let existing: Vec<ControlOrderEventRecord> = read_jsonl_records(
            &self.orders_path,
            "order telemetry",
            |r: &ControlOrderEventRecord| (r.schema_version, r.seq),
        )?;
        let next_seq = existing.last().map_or(1, |record| record.seq + 1);
        let record = materialize_order(
            next_seq,
            recorded_at_unix_ms,
            run_id,
            generation,
            spec_hash_hex,
            input,
        );
        append_jsonl_record(&self.orders_path, "order telemetry", &record)?;
        Ok(record)
    }

    fn append_fill(
        &self,
        recorded_at_unix_ms: u64,
        run_id: &str,
        generation: u64,
        spec_hash_hex: &str,
        input: FillEventInput,
    ) -> Result<ControlFillRecord, ControlError> {
        let _guard = self
            .io_lock
            .lock()
            .map_err(|_| ControlError::Storage("telemetry store lock poisoned".into()))?;
        let existing: Vec<ControlFillRecord> = read_jsonl_records(
            &self.fills_path,
            "fill telemetry",
            |r: &ControlFillRecord| (r.schema_version, r.seq),
        )?;
        let next_seq = existing.last().map_or(1, |record| record.seq + 1);
        let record = materialize_fill(
            next_seq,
            recorded_at_unix_ms,
            run_id,
            generation,
            spec_hash_hex,
            input,
        );
        append_jsonl_record(&self.fills_path, "fill telemetry", &record)?;
        Ok(record)
    }

    fn list_orders(
        &self,
        query: &TelemetryQuery,
    ) -> Result<Vec<ControlOrderEventRecord>, ControlError> {
        let _guard = self
            .io_lock
            .lock()
            .map_err(|_| ControlError::Storage("telemetry store lock poisoned".into()))?;
        let records: Vec<ControlOrderEventRecord> = read_jsonl_records(
            &self.orders_path,
            "order telemetry",
            |r: &ControlOrderEventRecord| (r.schema_version, r.seq),
        )?;
        Ok(filter_records(records.into_iter(), query, |r| {
            (&r.run_id, r.generation)
        }))
    }

    fn list_fills(&self, query: &TelemetryQuery) -> Result<Vec<ControlFillRecord>, ControlError> {
        let _guard = self
            .io_lock
            .lock()
            .map_err(|_| ControlError::Storage("telemetry store lock poisoned".into()))?;
        let records: Vec<ControlFillRecord> = read_jsonl_records(
            &self.fills_path,
            "fill telemetry",
            |r: &ControlFillRecord| (r.schema_version, r.seq),
        )?;
        Ok(filter_records(records.into_iter(), query, |r| {
            (&r.run_id, r.generation)
        }))
    }

    fn record_equity_sample(
        &self,
        recorded_at_unix_ms: u64,
        run_id: &str,
        generation: u64,
        input: EquitySampleInput,
    ) -> Result<Option<ControlEquitySampleRecord>, ControlError> {
        let _guard = self
            .io_lock
            .lock()
            .map_err(|_| ControlError::Storage("telemetry store lock poisoned".into()))?;
        let existing: Vec<ControlEquitySampleRecord> = read_jsonl_records(
            &self.equity_path,
            "equity telemetry",
            |r: &ControlEquitySampleRecord| (r.schema_version, r.seq),
        )?;
        let prev = existing
            .iter()
            .rev()
            .find(|r| r.run_id == run_id && r.generation == generation);
        if !should_persist_equity_sample(prev, recorded_at_unix_ms, &input) {
            return Ok(None);
        }
        let next_seq = existing.last().map_or(1, |record| record.seq + 1);
        let record =
            materialize_equity_sample(next_seq, recorded_at_unix_ms, run_id, generation, input);
        append_jsonl_record(&self.equity_path, "equity telemetry", &record)?;
        Ok(Some(record))
    }

    fn list_equity_samples(
        &self,
        query: &TelemetryQuery,
    ) -> Result<Vec<ControlEquitySampleRecord>, ControlError> {
        let _guard = self
            .io_lock
            .lock()
            .map_err(|_| ControlError::Storage("telemetry store lock poisoned".into()))?;
        let records: Vec<ControlEquitySampleRecord> = read_jsonl_records(
            &self.equity_path,
            "equity telemetry",
            |r: &ControlEquitySampleRecord| (r.schema_version, r.seq),
        )?;
        Ok(filter_records(records.into_iter(), query, |r| {
            (&r.run_id, r.generation)
        }))
    }
}

fn materialize_equity_sample(
    seq: u64,
    recorded_at_unix_ms: u64,
    run_id: &str,
    generation: u64,
    input: EquitySampleInput,
) -> ControlEquitySampleRecord {
    ControlEquitySampleRecord {
        schema_version: TELEMETRY_SCHEMA_VERSION_V1,
        seq,
        recorded_at_unix_ms,
        run_id: run_id.to_owned(),
        generation,
        currency: input.currency,
        equity: input.equity,
        locked_balance: input.locked_balance,
        unrealized_pnl: input.unrealized_pnl,
        realized_pnl: input.realized_pnl,
        total_pnl: input.total_pnl,
    }
}

fn materialize_order(
    seq: u64,
    recorded_at_unix_ms: u64,
    run_id: &str,
    generation: u64,
    spec_hash_hex: &str,
    input: OrderEventInput,
) -> ControlOrderEventRecord {
    ControlOrderEventRecord {
        schema_version: TELEMETRY_SCHEMA_VERSION_V1,
        seq,
        recorded_at_unix_ms,
        run_id: run_id.to_owned(),
        generation,
        spec_hash_hex: spec_hash_hex.to_owned(),
        client_order_id: input.client_order_id,
        venue_order_id: input.venue_order_id,
        instrument_id: input.instrument_id,
        status: input.status,
        side: input.side,
        quantity: input.quantity,
        price: input.price,
        reason: input.reason,
        ts_event_ns: input.ts_event_ns,
    }
}

fn materialize_fill(
    seq: u64,
    recorded_at_unix_ms: u64,
    run_id: &str,
    generation: u64,
    spec_hash_hex: &str,
    input: FillEventInput,
) -> ControlFillRecord {
    ControlFillRecord {
        schema_version: TELEMETRY_SCHEMA_VERSION_V1,
        seq,
        recorded_at_unix_ms,
        run_id: run_id.to_owned(),
        generation,
        spec_hash_hex: spec_hash_hex.to_owned(),
        client_order_id: input.client_order_id,
        venue_order_id: input.venue_order_id,
        trade_id: input.trade_id,
        instrument_id: input.instrument_id,
        side: input.side,
        quantity: input.quantity,
        price: input.price,
        commission: input.commission,
        liquidity_side: input.liquidity_side,
        ts_event_ns: input.ts_event_ns,
    }
}

fn read_jsonl_records<T, F>(
    path: &Path,
    label: &'static str,
    meta: F,
) -> Result<Vec<T>, ControlError>
where
    T: for<'de> Deserialize<'de>,
    F: Fn(&T) -> (u32, u64),
{
    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => {
            return Err(ControlError::Storage(format!(
                "failed to open {label} log ({})",
                classify_io_error(&error)
            )));
        }
    };
    let reader = BufReader::new(file);
    let mut records = Vec::new();
    let mut last_seq = 0u64;
    for (index, line_result) in reader.lines().enumerate() {
        let line = line_result.map_err(|error| {
            ControlError::Storage(format!(
                "failed to read {label} line {} ({})",
                index + 1,
                classify_io_error(&error)
            ))
        })?;
        if line.trim().is_empty() {
            continue;
        }
        let record: T = serde_json::from_str(&line).map_err(|_| {
            ControlError::Storage(format!("corrupt {label} entry at line {}", index + 1))
        })?;
        let (schema_version, seq) = meta(&record);
        if schema_version != TELEMETRY_SCHEMA_VERSION_V1 {
            return Err(ControlError::Storage(format!(
                "unsupported {label} schema version at line {}: {schema_version}",
                index + 1
            )));
        }
        if seq <= last_seq {
            return Err(ControlError::Storage(format!(
                "non-monotonic {label} sequence at line {}",
                index + 1
            )));
        }
        last_seq = seq;
        records.push(record);
    }
    Ok(records)
}

fn append_jsonl_record<T: Serialize>(
    path: &Path,
    label: &'static str,
    record: &T,
) -> Result<(), ControlError> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent).map_err(|error| {
            ControlError::Storage(format!(
                "failed to create {label} directory ({})",
                classify_io_error(&error)
            ))
        })?;
    }
    let line = serde_json::to_string(record)
        .map_err(|_| ControlError::Storage(format!("failed to serialize {label} record")))?;
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|error| {
            ControlError::Storage(format!(
                "failed to open {label} for append ({})",
                classify_io_error(&error)
            ))
        })?;
    writeln!(file, "{line}").map_err(|error| {
        ControlError::Storage(format!(
            "failed to append {label} record ({})",
            classify_io_error(&error)
        ))
    })?;
    file.sync_data().map_err(|error| {
        ControlError::Storage(format!(
            "failed to sync {label} log ({})",
            classify_io_error(&error)
        ))
    })?;
    Ok(())
}

fn filter_records<T, F>(iter: impl Iterator<Item = T>, query: &TelemetryQuery, key_fn: F) -> Vec<T>
where
    F: Fn(&T) -> (&str, u64),
{
    let mut matched: Vec<T> = iter
        .filter(|record| {
            let (run_id, generation) = key_fn(record);
            query
                .run_id
                .as_deref()
                .is_none_or(|target| run_id == target)
                && query
                    .generation
                    .is_none_or(|target_gen| generation == target_gen)
        })
        .collect();
    if let Some(limit) = query.limit
        && matched.len() > limit
    {
        let start = matched.len() - limit;
        matched.drain(..start);
    }
    matched
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jsonl_telemetry_store_persists_orders_and_fills_across_restarts_and_filters() {
        let dir = tempfile::tempdir().unwrap();
        let store = JsonlTelemetryStore::in_state_dir(dir.path());
        let hash = "a".repeat(64);

        let o1 = store
            .append_order(
                1000,
                "paper-1",
                1,
                &hash,
                OrderEventInput {
                    client_order_id: "O-1".into(),
                    venue_order_id: None,
                    instrument_id: "BTCUSDT-PERP.BINANCE".into(),
                    status: "submitted".into(),
                    side: Some("buy".into()),
                    quantity: Some("0.010".into()),
                    price: None,
                    reason: None,
                    ts_event_ns: 100,
                },
            )
            .unwrap();
        let f1 = store
            .append_fill(
                1005,
                "paper-1",
                1,
                &hash,
                FillEventInput {
                    client_order_id: "O-1".into(),
                    venue_order_id: Some("V-1".into()),
                    trade_id: Some("T-1".into()),
                    instrument_id: "BTCUSDT-PERP.BINANCE".into(),
                    side: "buy".into(),
                    quantity: "0.010".into(),
                    price: "50000.00".into(),
                    commission: "0.25 USDT".into(),
                    liquidity_side: "TAKER".into(),
                    ts_event_ns: 105,
                },
            )
            .unwrap();
        assert_eq!(o1.seq, 1);
        assert_eq!(f1.seq, 1);

        let reopened = JsonlTelemetryStore::in_state_dir(dir.path());
        let o2 = reopened
            .append_order(
                1010,
                "paper-2",
                2,
                &hash,
                OrderEventInput {
                    client_order_id: "O-2".into(),
                    venue_order_id: Some("V-2".into()),
                    instrument_id: "BTCUSDT-PERP.BINANCE".into(),
                    status: "accepted".into(),
                    side: Some("sell".into()),
                    quantity: Some("0.010".into()),
                    price: None,
                    reason: None,
                    ts_event_ns: 110,
                },
            )
            .unwrap();
        assert_eq!(o2.seq, 2);

        let orders_p1 = reopened
            .list_orders(&TelemetryQuery {
                run_id: Some("paper-1".into()),
                generation: Some(1),
                limit: None,
            })
            .unwrap();
        assert_eq!(orders_p1.len(), 1);
        assert_eq!(orders_p1[0].client_order_id, "O-1");

        let fills = reopened.list_fills(&TelemetryQuery::default()).unwrap();
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].price, "50000.00");
    }

    #[test]
    fn jsonl_telemetry_store_rejects_corrupt_line_without_echoing_secret() {
        let dir = tempfile::tempdir().unwrap();
        let store = JsonlTelemetryStore::in_state_dir(dir.path());
        fs::write(store.fills_path(), "{\"bad\":\"TELEM_SECRET_SENTINEL\"\n").unwrap();
        let err = store.list_fills(&TelemetryQuery::default()).unwrap_err();
        assert!(!err.to_string().contains("TELEM_SECRET_SENTINEL"));
        assert!(err.to_string().contains("line 1"));
    }

    #[test]
    fn telemetry_summary_and_position_metadata_remain_backward_compatible() {
        let legacy_json = serde_json::json!({
            "quotes_received": 3,
            "trades_received": 1,
            "bars_received": 0,
            "orders_submitted": 1,
            "orders_accepted": 1,
            "orders_rejected": 0,
            "orders_canceled": 0,
            "fills_observed": 1,
            "last_quote_bid": "0.49",
            "last_quote_ask": "0.51",
            "last_trade_price": null,
            "last_market_data_ts_ns": 123,
            "account": null,
            "positions": [{
                "instrument_id": "BTCUSDT-PERP.BINANCE",
                "net_position": "0.01",
                "net_exposure": null,
                "unrealized_pnl": null,
                "realized_pnl": null,
                "total_pnl": null
            }],
            "updated_at_unix_ms": 999
        });
        let decoded: ControlTelemetrySummary = serde_json::from_value(legacy_json).unwrap();
        assert_eq!(decoded.strategy_metrics, None);
        assert_eq!(decoded.positions[0].condition_id, None);
        assert_eq!(decoded.positions[0].best_bid, None);

        let mut enriched = decoded;
        enriched.strategy_metrics = Some(serde_json::json!({
            "kind": "pair_arb",
            "pairs_locked": 2
        }));
        enriched.positions[0].condition_id = Some("0xabc".into());
        enriched.positions[0].outcome = Some("Yes".into());
        enriched.positions[0].expiration_ns = Some(1_800_000_000_000_000_000);
        enriched.positions[0].best_bid = Some("0.48".into());
        enriched.positions[0].best_ask = Some("0.50".into());

        let roundtrip: ControlTelemetrySummary =
            serde_json::from_str(&serde_json::to_string(&enriched).unwrap()).unwrap();
        assert_eq!(roundtrip, enriched);
    }
}
