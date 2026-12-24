//! Persistent control-plane run registry, idempotency index, and command outbox ports.

use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use mountainsea_core::{
    BacktestRunSpec, RunId, RunKind, RunSpec, RunState, SpecHash, TradingProfile,
};
use serde::{Deserialize, Serialize};

use crate::{
    ControlError,
    telemetry::ControlTelemetrySummary,
    wire::{LiveApprovalRecordV1, WorkerCommandEnvelopeV1, WorkerStopPolicyV1},
};

pub const CONTROL_STATE_SCHEMA_VERSION_V1: u32 = 1;
pub const BACKTEST_PROTOCOL_VERSION_V1: u32 = 1;
pub const DEFAULT_WORKER_LEASE_TTL_MS: u64 = 15_000;
pub const MIN_WORKER_LEASE_TTL_MS: u64 = 1_000;
pub const MAX_WORKER_LEASE_TTL_MS: u64 = 300_000;
pub const MIN_LIVE_APPROVAL_TTL_MS: u64 = 1_000;
pub const MAX_LIVE_APPROVAL_TTL_MS: u64 = 86_400_000;

const MAX_STATE_FILE_BYTES: u64 = 32 * 1024 * 1024;
static TEMP_FILE_COUNTER: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DesiredRunState {
    Running,
    Stopped,
}

impl DesiredRunState {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Stopped => "stopped",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "spec_kind", rename_all = "snake_case")]
pub enum StoredRunSpec {
    Paper(Box<RunSpec>),
    Backtest(Box<BacktestRunSpec>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IdempotencyOperation {
    StartPaperRun,
    StartLiveRun,
    StartBacktestRun,
    StopRun,
    PauseStrategy,
    ResumeStrategy,
    CancelOpenOrders,
    FlattenPositions,
    FlattenUnhedged,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IdempotencyEntry {
    pub idempotency_key: String,
    pub operation: IdempotencyOperation,
    pub run_id: RunId,
    pub generation: u64,
    pub spec_hash: SpecHash,
    pub command_id: Option<String>,
    pub recorded_at_unix_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutboxCommandStatus {
    Pending,
    Acknowledged,
    Expired,
    Rejected,
}

impl OutboxCommandStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Acknowledged => "acknowledged",
            Self::Expired => "expired",
            Self::Rejected => "rejected",
        }
    }
}

/// Fenced control-to-worker command descriptor for offline backtest jobs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BacktestJobCommandV1 {
    pub protocol_version: u32,
    pub command_id: String,
    pub idempotency_key: String,
    pub run_id: String,
    pub generation: u64,
    pub expires_at_unix_ms: u64,
    pub spec_hash: SpecHash,
    pub strategy_key: String,
    pub strategy_version: String,
    pub instrument_id: String,
    pub data_path: String,
    #[serde(default)]
    pub data_base_dir: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "target", rename_all = "snake_case")]
pub enum OutboxPayload {
    PaperWorker(Box<WorkerCommandEnvelopeV1>),
    BacktestJob(Box<BacktestJobCommandV1>),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommandOutboxEntry {
    pub command_id: String,
    pub run_id: RunId,
    pub generation: u64,
    pub idempotency_key: String,
    pub created_at_unix_ms: u64,
    pub updated_at_unix_ms: u64,
    pub status: OutboxCommandStatus,
    pub payload: OutboxPayload,
}

/// Compact, version-independent backtest execution outcome projected into the control plane.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BacktestOutcomeRecord {
    pub canonical_result_digest: String,
    pub report_path: Option<String>,
    pub fills_csv_path: Option<String>,
    pub quotes_processed: usize,
    #[serde(default)]
    pub bars_processed: usize,
    pub total_orders: usize,
    pub fills_observed: usize,
    pub recorded_at_unix_ms: u64,
}

/// Compact Paper worker outcome projected into the control plane.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PaperOutcomeRecord {
    pub final_state: RunState,
    pub connected_data_clients: Vec<String>,
    pub ready_instruments: Vec<String>,
    pub first_market_data_observed: bool,
    pub finalization_completed: Option<bool>,
    pub failure_reason: Option<String>,
    pub recorded_at_unix_ms: u64,
}

/// Exclusive worker heartbeat lease fencing a single active worker instance per run generation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerLeaseV1 {
    pub run_id: RunId,
    pub generation: u64,
    pub worker_instance_id: String,
    pub acquired_at_unix_ms: u64,
    pub heartbeat_at_unix_ms: u64,
    pub lease_ttl_ms: u64,
}

impl WorkerLeaseV1 {
    #[must_use]
    pub const fn expires_at_unix_ms(&self) -> u64 {
        self.heartbeat_at_unix_ms.saturating_add(self.lease_ttl_ms)
    }

    #[must_use]
    pub const fn is_expired_at(&self, now_unix_ms: u64) -> bool {
        now_unix_ms > self.expires_at_unix_ms()
    }
}

/// Durable control-plane projection of a single run across its current generation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunRecord {
    pub run_id: RunId,
    pub kind: RunKind,
    pub trading_profile: TradingProfile,
    pub generation: u64,
    pub spec_hash: SpecHash,
    pub spec_hash_hex: String,
    pub strategy_key: String,
    pub strategy_version: String,
    pub desired_state: DesiredRunState,
    pub observed_state: RunState,
    pub spec: StoredRunSpec,
    pub created_at_unix_ms: u64,
    pub updated_at_unix_ms: u64,
    pub last_command_id: Option<String>,
    pub stop_policy: Option<WorkerStopPolicyV1>,
    pub failure_reason: Option<String>,
    pub backtest_outcome: Option<BacktestOutcomeRecord>,
    pub paper_outcome: Option<PaperOutcomeRecord>,
    #[serde(default)]
    pub telemetry: Option<ControlTelemetrySummary>,
    #[serde(default)]
    pub worker_lease: Option<WorkerLeaseV1>,
    #[serde(default)]
    pub worker_lease_expired: bool,
}

/// Root durable snapshot for local control-plane state.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlStateSnapshot {
    pub schema_version: u32,
    pub next_command_seq: u64,
    pub runs: BTreeMap<String, RunRecord>,
    pub idempotency_index: BTreeMap<String, IdempotencyEntry>,
    pub outbox: Vec<CommandOutboxEntry>,
    #[serde(default)]
    pub approvals: BTreeMap<String, LiveApprovalRecordV1>,
}

impl Default for ControlStateSnapshot {
    fn default() -> Self {
        Self {
            schema_version: CONTROL_STATE_SCHEMA_VERSION_V1,
            next_command_seq: 1,
            runs: BTreeMap::new(),
            idempotency_index: BTreeMap::new(),
            outbox: Vec::new(),
            approvals: BTreeMap::new(),
        }
    }
}

/// Persistence port for structured control-plane state.
pub trait RunStore: Send + Sync {
    fn load_snapshot(&self) -> Result<ControlStateSnapshot, ControlError>;
    fn save_snapshot(&self, snapshot: &ControlStateSnapshot) -> Result<(), ControlError>;
}

/// Thread-safe in-memory [`RunStore`] for unit tests and ephemeral control-plane runs.
#[derive(Debug, Default)]
pub struct InMemoryRunStore {
    snapshot: Mutex<ControlStateSnapshot>,
}

impl InMemoryRunStore {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

impl RunStore for InMemoryRunStore {
    fn load_snapshot(&self) -> Result<ControlStateSnapshot, ControlError> {
        let guard = self
            .snapshot
            .lock()
            .map_err(|_| ControlError::Storage("in-memory run store lock poisoned".into()))?;
        Ok(guard.clone())
    }

    fn save_snapshot(&self, snapshot: &ControlStateSnapshot) -> Result<(), ControlError> {
        if snapshot.schema_version != CONTROL_STATE_SCHEMA_VERSION_V1 {
            return Err(ControlError::Storage(format!(
                "unsupported control state schema version: {}",
                snapshot.schema_version
            )));
        }
        let mut guard = self
            .snapshot
            .lock()
            .map_err(|_| ControlError::Storage("in-memory run store lock poisoned".into()))?;
        *guard = snapshot.clone();
        Ok(())
    }
}

/// Local JSON file-backed [`RunStore`] with atomic temp-file replacement.
#[derive(Debug)]
pub struct JsonFileRunStore {
    path: PathBuf,
    io_lock: Mutex<()>,
}

impl JsonFileRunStore {
    #[must_use]
    pub fn in_state_dir(state_dir: impl AsRef<Path>) -> Self {
        Self::new(state_dir.as_ref().join("control-state.json"))
    }

    #[must_use]
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            io_lock: Mutex::new(()),
        }
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl RunStore for JsonFileRunStore {
    fn load_snapshot(&self) -> Result<ControlStateSnapshot, ControlError> {
        let _guard = self
            .io_lock
            .lock()
            .map_err(|_| ControlError::Storage("file run store lock poisoned".into()))?;
        let metadata = match fs::metadata(&self.path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(ControlStateSnapshot::default());
            }
            Err(error) => {
                return Err(ControlError::Storage(format!(
                    "failed to stat control state file ({})",
                    classify_io_error(&error)
                )));
            }
        };
        if metadata.len() > MAX_STATE_FILE_BYTES {
            return Err(ControlError::Storage(format!(
                "control state file exceeds {MAX_STATE_FILE_BYTES} byte limit"
            )));
        }
        let mut file = File::open(&self.path).map_err(|error| {
            ControlError::Storage(format!(
                "failed to open control state file ({})",
                classify_io_error(&error)
            ))
        })?;
        let mut bytes = Vec::with_capacity(metadata.len().min(MAX_STATE_FILE_BYTES) as usize);
        (&mut file)
            .take(MAX_STATE_FILE_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|error| {
                ControlError::Storage(format!(
                    "failed to read control state file ({})",
                    classify_io_error(&error)
                ))
            })?;
        if bytes.len() as u64 > MAX_STATE_FILE_BYTES {
            return Err(ControlError::Storage(format!(
                "control state file exceeds {MAX_STATE_FILE_BYTES} byte limit"
            )));
        }
        let snapshot: ControlStateSnapshot = serde_json::from_slice(&bytes).map_err(|_| {
            ControlError::Storage("failed to parse control state snapshot JSON".into())
        })?;
        if snapshot.schema_version != CONTROL_STATE_SCHEMA_VERSION_V1 {
            return Err(ControlError::Storage(format!(
                "unsupported control state schema version: {}",
                snapshot.schema_version
            )));
        }
        Ok(snapshot)
    }

    fn save_snapshot(&self, snapshot: &ControlStateSnapshot) -> Result<(), ControlError> {
        if snapshot.schema_version != CONTROL_STATE_SCHEMA_VERSION_V1 {
            return Err(ControlError::Storage(format!(
                "unsupported control state schema version: {}",
                snapshot.schema_version
            )));
        }
        let _guard = self
            .io_lock
            .lock()
            .map_err(|_| ControlError::Storage("file run store lock poisoned".into()))?;
        if let Some(parent) = self.path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent).map_err(|error| {
                ControlError::Storage(format!(
                    "failed to create control state directory ({})",
                    classify_io_error(&error)
                ))
            })?;
        }
        let encoded = serde_json::to_vec_pretty(snapshot).map_err(|_| {
            ControlError::Storage("failed to serialize control state snapshot".into())
        })?;

        let seq = TEMP_FILE_COUNTER.fetch_add(1, Ordering::Relaxed);
        let file_name = self
            .path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("control-state.json");
        let temp_path = self
            .path
            .with_file_name(format!(".{file_name}.{}.{seq}.tmp", std::process::id()));

        let write_result = (|| -> Result<(), ControlError> {
            let mut temp_file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&temp_path)
                .map_err(|error| {
                    ControlError::Storage(format!(
                        "failed to create temporary control state file ({})",
                        classify_io_error(&error)
                    ))
                })?;
            temp_file.write_all(&encoded).map_err(|error| {
                ControlError::Storage(format!(
                    "failed to write temporary control state file ({})",
                    classify_io_error(&error)
                ))
            })?;
            temp_file.write_all(b"\n").map_err(|error| {
                ControlError::Storage(format!(
                    "failed to finalize temporary control state file ({})",
                    classify_io_error(&error)
                ))
            })?;
            temp_file.sync_all().map_err(|error| {
                ControlError::Storage(format!(
                    "failed to sync temporary control state file ({})",
                    classify_io_error(&error)
                ))
            })?;
            drop(temp_file);
            fs::rename(&temp_path, &self.path).map_err(|error| {
                ControlError::Storage(format!(
                    "failed to replace control state file ({})",
                    classify_io_error(&error)
                ))
            })?;
            Ok(())
        })();

        if write_result.is_err() {
            let _ = fs::remove_file(&temp_path);
        }
        write_result
    }
}

pub(crate) fn classify_io_error(error: &std::io::Error) -> &'static str {
    match error.kind() {
        std::io::ErrorKind::NotFound => "not found",
        std::io::ErrorKind::PermissionDenied => "permission denied",
        std::io::ErrorKind::AlreadyExists => "already exists",
        _ => "I/O error",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_file_run_store_persists_atomically_across_restarts_and_overwrites() {
        let dir = tempfile::tempdir().unwrap();
        let store = JsonFileRunStore::in_state_dir(dir.path());
        assert_eq!(
            store.load_snapshot().unwrap(),
            ControlStateSnapshot::default()
        );

        let mut snapshot = ControlStateSnapshot {
            next_command_seq: 5,
            ..ControlStateSnapshot::default()
        };
        store.save_snapshot(&snapshot).unwrap();

        snapshot.next_command_seq = 9;
        store.save_snapshot(&snapshot).unwrap();

        let reopened = JsonFileRunStore::in_state_dir(dir.path());
        let loaded = reopened.load_snapshot().unwrap();
        assert_eq!(loaded.next_command_seq, 9);
        assert_eq!(loaded.schema_version, CONTROL_STATE_SCHEMA_VERSION_V1);

        // No leftover .tmp files in the state directory.
        let entries: Vec<String> = fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(entries, vec!["control-state.json".to_owned()]);
    }

    #[test]
    fn json_file_run_store_rejects_corrupt_or_unknown_version_without_echoing_secret() {
        let dir = tempfile::tempdir().unwrap();
        let store = JsonFileRunStore::in_state_dir(dir.path());
        fs::write(store.path(), "{ \"corrupt\": \"CONTROL_SECRET_SENTINEL\" ").unwrap();
        let err = store.load_snapshot().unwrap_err();
        let rendered = err.to_string();
        assert!(matches!(err, ControlError::Storage(_)));
        assert!(!rendered.contains("CONTROL_SECRET_SENTINEL"));

        let wrong_version = serde_json::json!({
            "schema_version": 99,
            "next_command_seq": 1,
            "runs": {},
            "idempotency_index": {},
            "outbox": []
        });
        fs::write(store.path(), serde_json::to_vec(&wrong_version).unwrap()).unwrap();
        let err = store.load_snapshot().unwrap_err();
        assert!(err.to_string().contains("99"));
    }
}
