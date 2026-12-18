//! Append-only control-plane audit log port and JSONL file adapter.

use std::{
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
    sync::Mutex,
};

use mountainsea_core::RunState;
use serde::{Deserialize, Serialize};

use crate::{ControlError, store::classify_io_error};

pub const AUDIT_SCHEMA_VERSION_V1: u32 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuditEventKind {
    RunSubmitted,
    RunSubmissionReplayed,
    WorkerCommandIssued,
    WorkerCommandAcknowledged,
    WorkerCommandExpired,
    RunStateTransitioned,
    StopRequested,
    StopRequestReplayed,
    BacktestOutcomeRecorded,
    PaperOutcomeRecorded,
    PaperFillsRecorded,
    RuntimeControlRequested,
    RuntimeControlReplayed,
    RuntimeControlExecuted,
    RuntimeControlFailed,
    WorkerLeaseAcquired,
    WorkerLeaseExpired,
    LiveRunApproved,
    LiveRunApprovalRejected,
    CommandRejected,
}

impl AuditEventKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::RunSubmitted => "run_submitted",
            Self::RunSubmissionReplayed => "run_submission_replayed",
            Self::WorkerCommandIssued => "worker_command_issued",
            Self::WorkerCommandAcknowledged => "worker_command_acknowledged",
            Self::WorkerCommandExpired => "worker_command_expired",
            Self::RunStateTransitioned => "run_state_transitioned",
            Self::StopRequested => "stop_requested",
            Self::StopRequestReplayed => "stop_request_replayed",
            Self::BacktestOutcomeRecorded => "backtest_outcome_recorded",
            Self::PaperOutcomeRecorded => "paper_outcome_recorded",
            Self::PaperFillsRecorded => "paper_fills_recorded",
            Self::RuntimeControlRequested => "runtime_control_requested",
            Self::RuntimeControlReplayed => "runtime_control_replayed",
            Self::RuntimeControlExecuted => "runtime_control_executed",
            Self::RuntimeControlFailed => "runtime_control_failed",
            Self::WorkerLeaseAcquired => "worker_lease_acquired",
            Self::WorkerLeaseExpired => "worker_lease_expired",
            Self::LiveRunApproved => "live_run_approved",
            Self::LiveRunApprovalRejected => "live_run_approval_rejected",
            Self::CommandRejected => "command_rejected",
        }
    }
}

/// Unsequenced audit event passed into an [`AuditLog`] implementation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuditEventDraft {
    pub timestamp_unix_ms: u64,
    pub kind: AuditEventKind,
    pub run_id: String,
    pub generation: u64,
    pub spec_hash_hex: Option<String>,
    pub command_id: Option<String>,
    pub from_state: Option<RunState>,
    pub to_state: Option<RunState>,
    pub detail: String,
}

/// Versioned, secret-free, append-only audit event record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuditEventV1 {
    pub schema_version: u32,
    pub seq: u64,
    pub timestamp_unix_ms: u64,
    pub kind: AuditEventKind,
    pub run_id: String,
    pub generation: u64,
    pub spec_hash_hex: Option<String>,
    pub command_id: Option<String>,
    pub from_state: Option<RunState>,
    pub to_state: Option<RunState>,
    pub detail: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AuditQuery {
    pub run_id: Option<String>,
    pub limit: Option<usize>,
}

/// Append-only audit log port. Implementations must never mutate or drop prior records.
pub trait AuditLog: Send + Sync {
    fn append(&self, draft: AuditEventDraft) -> Result<AuditEventV1, ControlError>;
    fn list(&self, query: &AuditQuery) -> Result<Vec<AuditEventV1>, ControlError>;
}

/// Thread-safe in-memory [`AuditLog`] for tests and ephemeral instances.
#[derive(Debug, Default)]
pub struct InMemoryAuditLog {
    events: Mutex<Vec<AuditEventV1>>,
}

impl InMemoryAuditLog {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

impl AuditLog for InMemoryAuditLog {
    fn append(&self, draft: AuditEventDraft) -> Result<AuditEventV1, ControlError> {
        let mut guard = self
            .events
            .lock()
            .map_err(|_| ControlError::Storage("in-memory audit log lock poisoned".into()))?;
        let seq = guard.last().map_or(1, |event| event.seq + 1);
        let event = materialize_event(seq, draft);
        guard.push(event.clone());
        Ok(event)
    }

    fn list(&self, query: &AuditQuery) -> Result<Vec<AuditEventV1>, ControlError> {
        let guard = self
            .events
            .lock()
            .map_err(|_| ControlError::Storage("in-memory audit log lock poisoned".into()))?;
        Ok(filter_events(guard.iter().cloned(), query))
    }
}

/// Local append-only JSONL file adapter for [`AuditLog`].
#[derive(Debug)]
pub struct JsonlAuditLog {
    path: PathBuf,
    io_lock: Mutex<()>,
}

impl JsonlAuditLog {
    #[must_use]
    pub fn in_state_dir(state_dir: impl AsRef<Path>) -> Self {
        Self::new(state_dir.as_ref().join("audit.jsonl"))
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

    fn read_all_locked(&self) -> Result<Vec<AuditEventV1>, ControlError> {
        let file = match File::open(&self.path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => {
                return Err(ControlError::Storage(format!(
                    "failed to open audit log ({})",
                    classify_io_error(&error)
                )));
            }
        };
        let reader = BufReader::new(file);
        let mut events = Vec::new();
        let mut last_seq = 0u64;
        for (index, line_result) in reader.lines().enumerate() {
            let line = line_result.map_err(|error| {
                ControlError::Storage(format!(
                    "failed to read audit log line {} ({})",
                    index + 1,
                    classify_io_error(&error)
                ))
            })?;
            if line.trim().is_empty() {
                continue;
            }
            let event: AuditEventV1 = serde_json::from_str(&line).map_err(|_| {
                ControlError::Storage(format!("corrupt audit log entry at line {}", index + 1))
            })?;
            if event.schema_version != AUDIT_SCHEMA_VERSION_V1 {
                return Err(ControlError::Storage(format!(
                    "unsupported audit event schema version at line {}: {}",
                    index + 1,
                    event.schema_version
                )));
            }
            if event.seq <= last_seq {
                return Err(ControlError::Storage(format!(
                    "non-monotonic audit sequence at line {}",
                    index + 1
                )));
            }
            last_seq = event.seq;
            events.push(event);
        }
        Ok(events)
    }
}

impl AuditLog for JsonlAuditLog {
    fn append(&self, draft: AuditEventDraft) -> Result<AuditEventV1, ControlError> {
        let _guard = self
            .io_lock
            .lock()
            .map_err(|_| ControlError::Storage("audit log lock poisoned".into()))?;
        if let Some(parent) = self.path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent).map_err(|error| {
                ControlError::Storage(format!(
                    "failed to create audit log directory ({})",
                    classify_io_error(&error)
                ))
            })?;
        }
        let existing = self.read_all_locked()?;
        let next_seq = existing.last().map_or(1, |event| event.seq + 1);
        let event = materialize_event(next_seq, draft);
        let line = serde_json::to_string(&event)
            .map_err(|_| ControlError::Storage("failed to serialize audit event".into()))?;
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
            .map_err(|error| {
                ControlError::Storage(format!(
                    "failed to open audit log for append ({})",
                    classify_io_error(&error)
                ))
            })?;
        writeln!(file, "{line}").map_err(|error| {
            ControlError::Storage(format!(
                "failed to append audit event ({})",
                classify_io_error(&error)
            ))
        })?;
        file.sync_data().map_err(|error| {
            ControlError::Storage(format!(
                "failed to sync audit log ({})",
                classify_io_error(&error)
            ))
        })?;
        Ok(event)
    }

    fn list(&self, query: &AuditQuery) -> Result<Vec<AuditEventV1>, ControlError> {
        let _guard = self
            .io_lock
            .lock()
            .map_err(|_| ControlError::Storage("audit log lock poisoned".into()))?;
        let events = self.read_all_locked()?;
        Ok(filter_events(events.into_iter(), query))
    }
}

fn materialize_event(seq: u64, draft: AuditEventDraft) -> AuditEventV1 {
    AuditEventV1 {
        schema_version: AUDIT_SCHEMA_VERSION_V1,
        seq,
        timestamp_unix_ms: draft.timestamp_unix_ms,
        kind: draft.kind,
        run_id: draft.run_id,
        generation: draft.generation,
        spec_hash_hex: draft.spec_hash_hex,
        command_id: draft.command_id,
        from_state: draft.from_state,
        to_state: draft.to_state,
        detail: draft.detail,
    }
}

fn filter_events(
    events: impl Iterator<Item = AuditEventV1>,
    query: &AuditQuery,
) -> Vec<AuditEventV1> {
    let mut matched: Vec<AuditEventV1> = events
        .filter(|event| {
            query
                .run_id
                .as_deref()
                .is_none_or(|target| event.run_id == target)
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

    fn draft(run_id: &str, kind: AuditEventKind, detail: &str) -> AuditEventDraft {
        AuditEventDraft {
            timestamp_unix_ms: 1_700_000_000_000,
            kind,
            run_id: run_id.into(),
            generation: 1,
            spec_hash_hex: None,
            command_id: Some("cmd-1".into()),
            from_state: None,
            to_state: Some(RunState::Queued),
            detail: detail.into(),
        }
    }

    #[test]
    fn jsonl_audit_log_is_append_only_monotonic_across_restarts_and_filters() {
        let dir = tempfile::tempdir().unwrap();
        let log = JsonlAuditLog::in_state_dir(dir.path());
        let first = log
            .append(draft("run-a", AuditEventKind::RunSubmitted, "submitted"))
            .unwrap();
        let second = log
            .append(draft("run-b", AuditEventKind::RunSubmitted, "submitted"))
            .unwrap();
        assert_eq!(first.seq, 1);
        assert_eq!(second.seq, 2);

        let raw_before = fs::read_to_string(log.path()).unwrap();

        let reopened = JsonlAuditLog::in_state_dir(dir.path());
        let third = reopened
            .append(draft(
                "run-a",
                AuditEventKind::StopRequested,
                "stop requested",
            ))
            .unwrap();
        assert_eq!(third.seq, 3);

        let raw_after = fs::read_to_string(reopened.path()).unwrap();
        assert!(raw_after.starts_with(&raw_before));

        let run_a = reopened
            .list(&AuditQuery {
                run_id: Some("run-a".into()),
                limit: None,
            })
            .unwrap();
        assert_eq!(run_a.len(), 2);
        assert_eq!(run_a[0].seq, 1);
        assert_eq!(run_a[1].seq, 3);

        let tail = reopened
            .list(&AuditQuery {
                run_id: None,
                limit: Some(1),
            })
            .unwrap();
        assert_eq!(tail.len(), 1);
        assert_eq!(tail[0].seq, 3);
    }

    #[test]
    fn jsonl_audit_log_rejects_corrupt_entry_without_echoing_secret() {
        let dir = tempfile::tempdir().unwrap();
        let log = JsonlAuditLog::in_state_dir(dir.path());
        fs::write(log.path(), "{\"broken\":\"AUDIT_SECRET_SENTINEL\"\n").unwrap();
        let err = log.list(&AuditQuery::default()).unwrap_err();
        let rendered = err.to_string();
        assert!(matches!(err, ControlError::Storage(_)));
        assert!(!rendered.contains("AUDIT_SECRET_SENTINEL"));
        assert!(rendered.contains("line 1"));
    }
}
