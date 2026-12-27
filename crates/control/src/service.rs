//! Local control-plane orchestrator implementing idempotent submission,
//! generation fencing, worker command outbox dispatch, state projection, and audit logging.

use std::{
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

use mountainsea_core::{
    ApprovalRef, BacktestRunSpec, ExecutionEnvironment, RunId, RunKind, RunSpec, RunState,
    SpecHash, TradingProfile,
    config::{
        canonical_backtest_spec_hash, canonical_spec_hash, validate_backtest_static,
        validate_static,
    },
};
use serde::{Deserialize, Serialize};

use crate::{
    ControlError, RunControl, StartRunAccepted, StartRunCommand,
    audit::{
        AuditEventDraft, AuditEventKind, AuditEventV1, AuditLog, AuditQuery, InMemoryAuditLog,
        JsonlAuditLog,
    },
    store::{
        BACKTEST_PROTOCOL_VERSION_V1, BacktestJobCommandV1, BacktestOutcomeRecord,
        CommandOutboxEntry, ControlStateSnapshot, DEFAULT_WORKER_LEASE_TTL_MS, DesiredRunState,
        IdempotencyEntry, IdempotencyOperation, InMemoryRunStore, JsonFileRunStore,
        MAX_LIVE_APPROVAL_TTL_MS, MAX_WORKER_LEASE_TTL_MS, MIN_LIVE_APPROVAL_TTL_MS,
        MIN_WORKER_LEASE_TTL_MS, OutboxCommandStatus, OutboxPayload, PaperOutcomeRecord, RunRecord,
        RunStore, StoredRunSpec, WorkerLeaseV1,
    },
    telemetry::{
        ControlAccountSnapshot, ControlEquitySampleRecord, ControlFillRecord,
        ControlOrderEventRecord, ControlPositionSnapshot, ControlTelemetrySummary,
        EquitySampleInput, FillEventInput, InMemoryTelemetryStore, JsonlTelemetryStore,
        OrderEventInput, TelemetryQuery, TelemetryStore,
    },
    wire::{
        ApiSubmitRunRequestV1, LiveApprovalRecordV1, LiveApprovalValidationError,
        RuntimeControlAction, ValidatedWorkerAction, WORKER_PROTOCOL_VERSION_V1,
        WorkerCommandEnvelopeV1, WorkerCommandV1, WorkerRunSpecV1, WorkerStopPolicyV1,
        map_api_submit_request_v1, map_worker_command_envelope_v1,
    },
};

pub const DEFAULT_COMMAND_TTL_MS: u64 = 300_000;
const MAX_DETAIL_CHARS: usize = 256;

/// Monotonic wall-clock port for control-plane timestamps and command deadlines.
pub trait Clock: Send + Sync {
    fn now_unix_ms(&self) -> u64;
}

/// System wall-clock implementation backed by [`SystemTime::now`].
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_unix_ms(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |duration| {
                u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
            })
    }
}

/// Deterministic clock for tests.
#[derive(Debug)]
pub struct FixedClock {
    now_ms: AtomicU64,
}

impl FixedClock {
    #[must_use]
    pub const fn new(now_ms: u64) -> Self {
        Self {
            now_ms: AtomicU64::new(now_ms),
        }
    }

    pub fn advance_ms(&self, delta_ms: u64) -> u64 {
        self.now_ms.fetch_add(delta_ms, Ordering::SeqCst) + delta_ms
    }
}

impl Clock for FixedClock {
    fn now_unix_ms(&self) -> u64 {
        self.now_ms.load(Ordering::SeqCst)
    }
}

impl<C: Clock> Clock for Arc<C> {
    fn now_unix_ms(&self) -> u64 {
        self.as_ref().now_unix_ms()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubmitBacktestCommand {
    pub idempotency_key: String,
    pub generation: u64,
    pub spec: BacktestRunSpec,
    pub data_base_dir: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimedPaperCommand {
    pub command_id: String,
    pub idempotency_key: String,
    pub run_id: RunId,
    pub generation: u64,
    pub expires_at_unix_ms: u64,
    pub spec_hash: SpecHash,
    pub spec: Box<RunSpec>,
    pub authorization_refs: Vec<String>,
    pub record: RunRecord,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimedBacktestJob {
    pub command_id: String,
    pub idempotency_key: String,
    pub run_id: RunId,
    pub generation: u64,
    pub expires_at_unix_ms: u64,
    pub spec_hash: SpecHash,
    pub data_base_dir: Option<String>,
    pub spec: Box<BacktestRunSpec>,
    pub record: RunRecord,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimedStopCommand {
    pub command_id: Option<String>,
    pub run_id: RunId,
    pub generation: u64,
    pub stop_policy: WorkerStopPolicyV1,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubmitRunResult {
    pub accepted: StartRunAccepted,
    pub replayed: bool,
    pub spec_hash: SpecHash,
    pub spec_hash_hex: String,
    pub command_id: String,
    pub record: RunRecord,
    pub outbox_entry: CommandOutboxEntry,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StopRunCommand {
    pub idempotency_key: String,
    pub run_id: RunId,
    pub expected_generation: u64,
    pub stop_policy: WorkerStopPolicyV1,
    pub reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StopRunAccepted {
    pub run_id: RunId,
    pub generation: u64,
    pub replayed: bool,
    pub command_id: Option<String>,
    pub record: RunRecord,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeControlCommand {
    pub idempotency_key: String,
    pub run_id: RunId,
    pub expected_generation: u64,
    pub action: RuntimeControlAction,
    pub reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeControlAccepted {
    pub run_id: RunId,
    pub generation: u64,
    pub action: RuntimeControlAction,
    pub replayed: bool,
    pub command_id: String,
    pub record: RunRecord,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimedRuntimeCommand {
    pub command_id: String,
    pub run_id: RunId,
    pub generation: u64,
    pub spec_hash: SpecHash,
    pub action: RuntimeControlAction,
}

/// Fenced venue-execution start command claimed by a trading worker from the outbox.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimedVenueCommand {
    pub command_id: String,
    pub run_id: RunId,
    pub generation: u64,
    pub spec_hash: SpecHash,
    pub spec: Box<RunSpec>,
    pub execution_environment: ExecutionEnvironment,
    pub authorization_refs: Vec<String>,
    pub live_approval_ref: Option<ApprovalRef>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeCommandAck {
    pub command_id: String,
    pub run_id: RunId,
    pub generation: u64,
    pub spec_hash: SpecHash,
    pub action: RuntimeControlAction,
    pub succeeded: bool,
    pub detail: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerStateProjection {
    pub run_id: RunId,
    pub generation: u64,
    pub spec_hash: SpecHash,
    pub next_state: RunState,
    pub detail: Option<String>,
    pub failure_reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BacktestOutcomeProjection {
    pub run_id: RunId,
    pub generation: u64,
    pub spec_hash: SpecHash,
    pub canonical_result_digest: String,
    pub report_path: Option<String>,
    pub fills_csv_path: Option<String>,
    pub quotes_processed: usize,
    pub bars_processed: usize,
    pub total_orders: usize,
    pub fills_observed: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaperOutcomeProjection {
    pub run_id: RunId,
    pub generation: u64,
    pub spec_hash: SpecHash,
    pub final_state: RunState,
    pub connected_data_clients: Vec<String>,
    pub ready_instruments: Vec<String>,
    pub first_market_data_observed: bool,
    pub finalization_completed: Option<bool>,
    pub failure_reason: Option<String>,
}

/// Fenced worker runtime telemetry delta (latest counters/account/positions + new order/fill events).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaperTelemetryProjection {
    pub run_id: RunId,
    pub generation: u64,
    pub spec_hash: SpecHash,
    pub quotes_received: u64,
    pub trades_received: u64,
    pub bars_received: u64,
    pub orders_submitted: u64,
    pub orders_accepted: u64,
    pub orders_rejected: u64,
    pub orders_canceled: u64,
    pub fills_observed: u64,
    pub last_quote_bid: Option<String>,
    pub last_quote_ask: Option<String>,
    pub last_trade_price: Option<String>,
    pub last_bar_close: Option<String>,
    pub last_market_data_ts_ns: Option<u64>,
    pub account: Option<ControlAccountSnapshot>,
    pub positions: Vec<ControlPositionSnapshot>,
    pub strategy_paused: bool,
    pub risk_kill_switch_tripped: bool,
    pub risk_denials: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub strategy_metrics: Option<serde_json::Value>,
    pub new_orders: Vec<OrderEventInput>,
    pub new_fills: Vec<FillEventInput>,
}

/// Fenced worker lease acquisition / heartbeat renewal request (optionally bundling telemetry).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerHeartbeatCommand {
    pub run_id: RunId,
    pub generation: u64,
    pub spec_hash: SpecHash,
    pub worker_instance_id: String,
    #[serde(default)]
    pub lease_ttl_ms: Option<u64>,
    #[serde(default)]
    pub telemetry: Option<PaperTelemetryProjection>,
}

/// Command recording an operator approval for an exact Live `(run_id, generation, spec_hash)`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApproveLiveRunCommand {
    pub approval_ref: String,
    pub run_id: RunId,
    pub generation: u64,
    pub spec_hash: SpecHash,
    pub approved_by: String,
    pub ttl_ms: u64,
    pub reason: String,
}

/// Fenced Live execution start command paired with its re-verified approval record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimedLiveCommand {
    pub command: ClaimedVenueCommand,
    pub approval: LiveApprovalRecordV1,
}

/// Control-plane acknowledgement returned after a fenced worker heartbeat / lease renewal.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerHeartbeatResult {
    pub run_id: RunId,
    pub generation: u64,
    pub lease: WorkerLeaseV1,
    pub observed_state: RunState,
    pub stop_requested: bool,
    pub pending_runtime_commands: usize,
}

/// Local control-plane orchestrator coordinating durable run records, idempotency,
/// generation fencing, worker command outbox dispatch, runtime telemetry, and append-only auditing.
pub struct LocalRunControl<S, A, C = SystemClock> {
    store: S,
    audit: A,
    telemetry: Arc<dyn TelemetryStore>,
    clock: C,
    command_ttl_ms: u64,
    coordination_lock: Mutex<()>,
}

impl LocalRunControl<InMemoryRunStore, InMemoryAuditLog, SystemClock> {
    #[must_use]
    pub fn in_memory() -> Self {
        Self::new(
            InMemoryRunStore::new(),
            InMemoryAuditLog::new(),
            SystemClock,
        )
    }
}

impl LocalRunControl<JsonFileRunStore, JsonlAuditLog, SystemClock> {
    #[must_use]
    pub fn in_state_dir(state_dir: impl AsRef<Path>) -> Self {
        let dir = state_dir.as_ref();
        Self::new(
            JsonFileRunStore::in_state_dir(dir),
            JsonlAuditLog::in_state_dir(dir),
            SystemClock,
        )
        .with_telemetry_store(Arc::new(JsonlTelemetryStore::in_state_dir(dir)))
    }
}

#[cfg(feature = "sqlite")]
impl LocalRunControl<crate::SqliteRunStore, crate::SqliteAuditLog, SystemClock> {
    /// Opens or initializes `<state_dir>/control.sqlite3` in WAL mode with embedded SQL migrations.
    pub fn in_sqlite_dir(state_dir: impl AsRef<Path>) -> Result<Self, ControlError> {
        let db = crate::SqliteControlDatabase::in_state_dir(state_dir)?;
        Ok(Self::new(db.run_store(), db.audit_log(), SystemClock)
            .with_telemetry_store(Arc::new(db.telemetry_store())))
    }
}

impl<S: RunStore, A: AuditLog, C: Clock> LocalRunControl<S, A, C> {
    #[must_use]
    pub fn new(store: S, audit: A, clock: C) -> Self {
        Self {
            store,
            audit,
            telemetry: Arc::new(InMemoryTelemetryStore::new()),
            clock,
            command_ttl_ms: DEFAULT_COMMAND_TTL_MS,
            coordination_lock: Mutex::new(()),
        }
    }

    #[must_use]
    pub fn with_telemetry_store(mut self, telemetry: Arc<dyn TelemetryStore>) -> Self {
        self.telemetry = telemetry;
        self
    }

    #[must_use]
    pub const fn with_command_ttl_ms(mut self, command_ttl_ms: u64) -> Self {
        self.command_ttl_ms = command_ttl_ms;
        self
    }

    #[must_use]
    pub fn store(&self) -> &S {
        &self.store
    }

    #[must_use]
    pub fn audit_log(&self) -> &A {
        &self.audit
    }

    #[must_use]
    pub fn clock(&self) -> &C {
        &self.clock
    }

    /// Validates an API v1 submission request and persists/dispatches it idempotently.
    /// Live runs are strictly routed through [`Self::submit_live_run`] requiring a valid approval.
    pub fn submit_api_request_v1(
        &self,
        request: ApiSubmitRunRequestV1,
        authorization_refs: Vec<String>,
    ) -> Result<SubmitRunResult, ControlError> {
        let generation = request.generation;
        let validated = map_api_submit_request_v1(request)?;
        if validated.spec.trading_profile == TradingProfile::Live {
            self.submit_live_run(validated.into_start_command(generation), authorization_refs)
        } else {
            self.submit_paper_run(validated.into_start_command(generation), authorization_refs)
        }
    }

    /// Persists an audited operator approval bound to an exact Live `(run_id, generation, spec_hash)`.
    pub fn approve_live_run(
        &self,
        command: ApproveLiveRunCommand,
    ) -> Result<LiveApprovalRecordV1, ControlError> {
        let approval_ref = command.approval_ref.trim().to_owned();
        let approved_by = command.approved_by.trim().to_owned();
        let reason = sanitize_free_text(&command.reason, MAX_DETAIL_CHARS);
        if approval_ref.is_empty()
            || approval_ref.len() > 128
            || approval_ref
                .chars()
                .any(|ch| ch.is_control() || ch.is_whitespace())
        {
            return Err(ControlError::Rejected(
                "approval_ref must be 1..=128 non-whitespace printable characters".into(),
            ));
        }
        if approved_by.is_empty()
            || approved_by.len() > 128
            || approved_by.chars().any(char::is_control)
        {
            return Err(ControlError::Rejected(
                "approved_by must be 1..=128 printable characters".into(),
            ));
        }
        if reason.is_empty() {
            return Err(ControlError::Rejected(
                "approval reason must not be empty".into(),
            ));
        }
        if command.run_id.0.trim().is_empty() {
            return Err(ControlError::Rejected(
                "approval run_id must not be empty".into(),
            ));
        }
        if command.generation == 0 {
            return Err(ControlError::Rejected(
                "live approval requires an explicit generation >= 1".into(),
            ));
        }
        if !(MIN_LIVE_APPROVAL_TTL_MS..=MAX_LIVE_APPROVAL_TTL_MS).contains(&command.ttl_ms) {
            return Err(ControlError::Rejected(format!(
                "approval ttl_ms must be within {MIN_LIVE_APPROVAL_TTL_MS}..={MAX_LIVE_APPROVAL_TTL_MS}"
            )));
        }

        let _guard = self.lock()?;
        let mut snapshot = self.store.load_snapshot()?;
        let now_ms = self.clock.now_unix_ms();

        if let Some(existing) = snapshot.approvals.get(&approval_ref).cloned() {
            let expected_ref = ApprovalRef(approval_ref.clone());
            if existing.approved_by == approved_by
                && existing
                    .validate_for(
                        &command.run_id,
                        command.generation,
                        command.spec_hash,
                        &expected_ref,
                        now_ms,
                    )
                    .is_ok()
            {
                return Ok(existing);
            }
            self.audit.append(AuditEventDraft {
                timestamp_unix_ms: now_ms,
                kind: AuditEventKind::LiveRunApprovalRejected,
                run_id: command.run_id.0.clone(),
                generation: command.generation,
                spec_hash_hex: Some(command.spec_hash.to_hex()),
                command_id: None,
                from_state: None,
                to_state: None,
                detail: "conflicting reuse of existing live approval reference rejected".into(),
            })?;
            return Err(ControlError::ApprovalSpecMismatch {
                run_id: command.run_id.0,
            });
        }

        let record = LiveApprovalRecordV1 {
            approval_ref: approval_ref.clone(),
            run_id: command.run_id.0.clone(),
            generation: command.generation,
            spec_hash: command.spec_hash,
            approved_by: approved_by.clone(),
            approved_at_unix_ms: now_ms,
            expires_at_unix_ms: now_ms.saturating_add(command.ttl_ms),
            reason: reason.clone(),
        };
        snapshot.approvals.insert(approval_ref, record.clone());
        self.store.save_snapshot(&snapshot)?;

        self.audit.append(AuditEventDraft {
            timestamp_unix_ms: now_ms,
            kind: AuditEventKind::LiveRunApproved,
            run_id: record.run_id.clone(),
            generation: record.generation,
            spec_hash_hex: Some(record.spec_hash.to_hex()),
            command_id: None,
            from_state: None,
            to_state: None,
            detail: format!(
                "live execution approved by {approved_by} (ttl_ms={}): {reason}",
                command.ttl_ms
            ),
        })?;
        Ok(record)
    }

    pub fn get_live_approval(
        &self,
        approval_ref: &ApprovalRef,
    ) -> Result<Option<LiveApprovalRecordV1>, ControlError> {
        let _guard = self.lock()?;
        let snapshot = self.store.load_snapshot()?;
        Ok(snapshot.approvals.get(&approval_ref.0).cloned())
    }

    pub fn list_live_approvals(
        &self,
        run_id: Option<&RunId>,
    ) -> Result<Vec<LiveApprovalRecordV1>, ControlError> {
        let _guard = self.lock()?;
        let snapshot = self.store.load_snapshot()?;
        Ok(snapshot
            .approvals
            .into_values()
            .filter(|rec| run_id.is_none_or(|target| rec.run_id == target.0))
            .collect())
    }

    /// Persists and dispatches a Mainnet Live trading run ONLY after verifying a persisted,
    /// unexpired [`LiveApprovalRecordV1`] matching the exact `(run_id, generation, spec_hash)`.
    pub fn submit_live_run(
        &self,
        command: StartRunCommand,
        authorization_refs: Vec<String>,
    ) -> Result<SubmitRunResult, ControlError> {
        let idempotency_key = validate_idempotency_key(command.idempotency_key)?;
        validate_static(&command.spec)?;
        if command.spec.trading_profile != TradingProfile::Live
            || command.spec.kind != RunKind::Trading
            || command.spec.execution.mode != mountainsea_core::ExecutionMode::Venue
            || command.spec.execution.environment != Some(ExecutionEnvironment::Live)
        {
            return Err(ControlError::Rejected(
                "submit_live_run requires TradingProfile::Live + Venue + ExecutionEnvironment::Live"
                    .into(),
            ));
        }
        let Some(approval_ref) = command.spec.execution.live_approval_ref.clone() else {
            return Err(ControlError::LiveApprovalRequired {
                run_id: command.spec.run_id.0,
            });
        };
        let spec_hash = canonical_spec_hash(&command.spec);
        let spec_hash_hex = spec_hash.to_hex();

        let _guard = self.lock()?;
        let mut snapshot = self.store.load_snapshot()?;
        let now_ms = self.clock.now_unix_ms();

        if let Some(existing_idem) = snapshot.idempotency_index.get(&idempotency_key).cloned() {
            let matches = existing_idem.operation == IdempotencyOperation::StartLiveRun
                && existing_idem.run_id == command.spec.run_id
                && existing_idem.spec_hash == spec_hash
                && (command.generation == 0 || command.generation == existing_idem.generation);
            if !matches {
                self.append_rejection(
                    now_ms,
                    &command.spec.run_id.0,
                    command.generation,
                    Some(&spec_hash_hex),
                    None,
                    "idempotency key conflict on live run submission",
                )?;
                return Err(ControlError::IdempotencyConflict {
                    run_id: command.spec.run_id.0,
                });
            }
            let Some(record) = snapshot.runs.get(&existing_idem.run_id.0).cloned() else {
                return Err(ControlError::RunNotFound {
                    run_id: existing_idem.run_id.0,
                });
            };
            let command_id = existing_idem.command_id.unwrap_or_default();
            let outbox_entry = snapshot
                .outbox
                .iter()
                .find(|entry| entry.command_id == command_id)
                .cloned()
                .ok_or_else(|| {
                    ControlError::Storage(
                        "missing outbox entry for replayed live submission".into(),
                    )
                })?;
            self.audit.append(AuditEventDraft {
                timestamp_unix_ms: now_ms,
                kind: AuditEventKind::RunSubmissionReplayed,
                run_id: record.run_id.0.clone(),
                generation: record.generation,
                spec_hash_hex: Some(record.spec_hash_hex.clone()),
                command_id: Some(command_id.clone()),
                from_state: Some(record.observed_state),
                to_state: Some(record.observed_state),
                detail: "idempotent replay of Live run submission".into(),
            })?;
            return Ok(SubmitRunResult {
                accepted: StartRunAccepted {
                    run_id: record.run_id.clone(),
                    generation: record.generation,
                },
                replayed: true,
                spec_hash: record.spec_hash,
                spec_hash_hex: record.spec_hash_hex.clone(),
                command_id,
                record,
                outbox_entry,
            });
        }

        let generation = resolve_new_generation(
            snapshot.runs.get(&command.spec.run_id.0),
            command.generation,
            &command.spec.run_id.0,
        )?;

        let Some(approval) = snapshot.approvals.get(&approval_ref.0) else {
            self.audit.append(AuditEventDraft {
                timestamp_unix_ms: now_ms,
                kind: AuditEventKind::LiveRunApprovalRejected,
                run_id: command.spec.run_id.0.clone(),
                generation,
                spec_hash_hex: Some(spec_hash_hex),
                command_id: None,
                from_state: None,
                to_state: None,
                detail: "live run rejected: approval record not found".into(),
            })?;
            return Err(ControlError::LiveApprovalRequired {
                run_id: command.spec.run_id.0,
            });
        };
        if let Err(err) = approval.validate_for(
            &command.spec.run_id,
            generation,
            spec_hash,
            &approval_ref,
            now_ms,
        ) {
            self.audit.append(AuditEventDraft {
                timestamp_unix_ms: now_ms,
                kind: AuditEventKind::LiveRunApprovalRejected,
                run_id: command.spec.run_id.0.clone(),
                generation,
                spec_hash_hex: Some(spec_hash_hex),
                command_id: None,
                from_state: None,
                to_state: None,
                detail: format!("live run rejected: {err}"),
            })?;
            return Err(match err {
                LiveApprovalValidationError::Expired => ControlError::LiveApprovalExpired {
                    run_id: command.spec.run_id.0,
                },
                _ => ControlError::ApprovalSpecMismatch {
                    run_id: command.spec.run_id.0,
                },
            });
        }

        let command_id = allocate_command_id(&mut snapshot, "live-start");
        let run_spec_wire = WorkerRunSpecV1::from_run_spec(&command.spec)?;
        let envelope = WorkerCommandEnvelopeV1 {
            protocol_version: WORKER_PROTOCOL_VERSION_V1,
            command_id: command_id.clone(),
            idempotency_key: idempotency_key.clone(),
            run_id: command.spec.run_id.0.clone(),
            generation,
            expires_at_unix_ms: now_ms.saturating_add(self.command_ttl_ms),
            spec_hash,
            command: WorkerCommandV1::StartVenueRun {
                run_spec: run_spec_wire,
                execution_environment: ExecutionEnvironment::Live,
                authorization_refs,
                live_approval_ref: Some(approval_ref.0),
            },
        };
        map_worker_command_envelope_v1(envelope.clone())?;

        let outbox_entry = CommandOutboxEntry {
            command_id: command_id.clone(),
            run_id: command.spec.run_id.clone(),
            generation,
            idempotency_key: idempotency_key.clone(),
            created_at_unix_ms: now_ms,
            updated_at_unix_ms: now_ms,
            status: OutboxCommandStatus::Pending,
            payload: OutboxPayload::PaperWorker(Box::new(envelope)),
        };

        let record = RunRecord {
            run_id: command.spec.run_id.clone(),
            kind: command.spec.kind,
            trading_profile: TradingProfile::Live,
            generation,
            spec_hash,
            spec_hash_hex: spec_hash_hex.clone(),
            strategy_key: command.spec.strategy.key.clone(),
            strategy_version: command.spec.strategy.version.clone(),
            desired_state: DesiredRunState::Running,
            observed_state: RunState::Queued,
            spec: StoredRunSpec::Paper(Box::new(command.spec)),
            created_at_unix_ms: now_ms,
            updated_at_unix_ms: now_ms,
            last_command_id: Some(command_id.clone()),
            stop_policy: None,
            failure_reason: None,
            backtest_outcome: None,
            paper_outcome: None,
            telemetry: None,
            worker_lease: None,
            worker_lease_expired: false,
        };

        snapshot
            .runs
            .insert(record.run_id.0.clone(), record.clone());
        snapshot.idempotency_index.insert(
            idempotency_key.clone(),
            IdempotencyEntry {
                idempotency_key,
                operation: IdempotencyOperation::StartLiveRun,
                run_id: record.run_id.clone(),
                generation,
                spec_hash,
                command_id: Some(command_id.clone()),
                recorded_at_unix_ms: now_ms,
            },
        );
        snapshot.outbox.push(outbox_entry.clone());
        self.store.save_snapshot(&snapshot)?;

        self.audit.append(AuditEventDraft {
            timestamp_unix_ms: now_ms,
            kind: AuditEventKind::RunSubmitted,
            run_id: record.run_id.0.clone(),
            generation,
            spec_hash_hex: Some(spec_hash_hex.clone()),
            command_id: Some(command_id.clone()),
            from_state: None,
            to_state: Some(RunState::Queued),
            detail: format!(
                "approved Live run submitted for strategy {}@{}",
                record.strategy_key, record.strategy_version
            ),
        })?;
        self.audit.append(AuditEventDraft {
            timestamp_unix_ms: now_ms,
            kind: AuditEventKind::WorkerCommandIssued,
            run_id: record.run_id.0.clone(),
            generation,
            spec_hash_hex: Some(spec_hash_hex.clone()),
            command_id: Some(command_id.clone()),
            from_state: Some(RunState::Queued),
            to_state: Some(RunState::Queued),
            detail: "issued StartVenueRun (live) command to outbox".into(),
        })?;

        Ok(SubmitRunResult {
            accepted: StartRunAccepted {
                run_id: record.run_id.clone(),
                generation,
            },
            replayed: false,
            spec_hash,
            spec_hash_hex,
            command_id,
            record,
            outbox_entry,
        })
    }

    /// Persists a Paper run submission, assigns or checks generation fencing,
    /// enqueues a validated [`WorkerCommandEnvelopeV1`], and appends audit events.
    pub fn submit_paper_run(
        &self,
        command: StartRunCommand,
        authorization_refs: Vec<String>,
    ) -> Result<SubmitRunResult, ControlError> {
        let idempotency_key = validate_idempotency_key(command.idempotency_key)?;
        validate_static(&command.spec)?;
        if command.spec.trading_profile != TradingProfile::Paper
            || command.spec.kind != RunKind::Trading
        {
            return Err(ControlError::Rejected(
                "only Paper trading runs are permitted by submit_paper_run; Live execution requires explicit approval workflow".into(),
            ));
        }
        let spec_hash = canonical_spec_hash(&command.spec);
        let spec_hash_hex = spec_hash.to_hex();

        let _guard = self.lock()?;
        let mut snapshot = self.store.load_snapshot()?;
        let now_ms = self.clock.now_unix_ms();

        if let Some(existing_idem) = snapshot.idempotency_index.get(&idempotency_key).cloned() {
            let matches = existing_idem.operation == IdempotencyOperation::StartPaperRun
                && existing_idem.run_id == command.spec.run_id
                && existing_idem.spec_hash == spec_hash
                && (command.generation == 0 || command.generation == existing_idem.generation);
            if !matches {
                self.append_rejection(
                    now_ms,
                    &command.spec.run_id.0,
                    command.generation,
                    Some(&spec_hash_hex),
                    None,
                    "idempotency key conflict on paper run submission",
                )?;
                return Err(ControlError::IdempotencyConflict {
                    run_id: command.spec.run_id.0,
                });
            }
            let record = snapshot
                .runs
                .get(&existing_idem.run_id.0)
                .cloned()
                .ok_or_else(|| {
                    ControlError::Storage("idempotency index references missing run record".into())
                })?;
            let command_id = existing_idem.command_id.ok_or_else(|| {
                ControlError::Storage("start idempotency entry missing command_id".into())
            })?;
            let outbox_entry = snapshot
                .outbox
                .iter()
                .find(|entry| entry.command_id == command_id)
                .cloned()
                .ok_or_else(|| {
                    ControlError::Storage("start idempotency entry missing outbox command".into())
                })?;
            self.audit.append(AuditEventDraft {
                timestamp_unix_ms: now_ms,
                kind: AuditEventKind::RunSubmissionReplayed,
                run_id: record.run_id.0.clone(),
                generation: existing_idem.generation,
                spec_hash_hex: Some(spec_hash_hex.clone()),
                command_id: Some(command_id.clone()),
                from_state: Some(record.observed_state),
                to_state: Some(record.observed_state),
                detail: "replayed idempotent paper run submission".into(),
            })?;
            return Ok(SubmitRunResult {
                accepted: StartRunAccepted {
                    run_id: existing_idem.run_id,
                    generation: existing_idem.generation,
                },
                replayed: true,
                spec_hash,
                spec_hash_hex,
                command_id,
                record,
                outbox_entry,
            });
        }

        let generation = match resolve_new_generation(
            snapshot.runs.get(&command.spec.run_id.0),
            command.generation,
            &command.spec.run_id.0,
        ) {
            Ok(assigned) => assigned,
            Err(error) => {
                self.append_rejection(
                    now_ms,
                    &command.spec.run_id.0,
                    command.generation,
                    Some(&spec_hash_hex),
                    None,
                    "paper run submission rejected by active-run or generation fence",
                )?;
                return Err(error);
            }
        };

        let command_id = allocate_command_id(
            &mut snapshot,
            match command.spec.execution.mode {
                mountainsea_core::ExecutionMode::Sandbox => "paper-start",
                mountainsea_core::ExecutionMode::Venue => "venue-start",
            },
        );
        let run_spec_wire = WorkerRunSpecV1::from_run_spec(&command.spec)?;
        let worker_command = match command.spec.execution.mode {
            mountainsea_core::ExecutionMode::Sandbox => WorkerCommandV1::StartPaperRun {
                run_spec: run_spec_wire,
                authorization_refs,
            },
            mountainsea_core::ExecutionMode::Venue => WorkerCommandV1::StartVenueRun {
                run_spec: run_spec_wire,
                execution_environment: command.spec.execution.environment.ok_or_else(|| {
                    ControlError::Rejected("venue execution requires execution.environment".into())
                })?,
                authorization_refs,
                live_approval_ref: command
                    .spec
                    .execution
                    .live_approval_ref
                    .as_ref()
                    .map(|reference| reference.0.clone()),
            },
        };
        let envelope = WorkerCommandEnvelopeV1 {
            protocol_version: WORKER_PROTOCOL_VERSION_V1,
            command_id: command_id.clone(),
            idempotency_key: idempotency_key.clone(),
            run_id: command.spec.run_id.0.clone(),
            generation,
            expires_at_unix_ms: now_ms.saturating_add(self.command_ttl_ms),
            spec_hash,
            command: worker_command,
        };
        // Enforce v1 worker wire contract before persisting to outbox.
        map_worker_command_envelope_v1(envelope.clone())?;

        let outbox_entry = CommandOutboxEntry {
            command_id: command_id.clone(),
            run_id: command.spec.run_id.clone(),
            generation,
            idempotency_key: idempotency_key.clone(),
            created_at_unix_ms: now_ms,
            updated_at_unix_ms: now_ms,
            status: OutboxCommandStatus::Pending,
            payload: OutboxPayload::PaperWorker(Box::new(envelope)),
        };

        let record = RunRecord {
            run_id: command.spec.run_id.clone(),
            kind: command.spec.kind,
            trading_profile: command.spec.trading_profile,
            generation,
            spec_hash,
            spec_hash_hex: spec_hash_hex.clone(),
            strategy_key: command.spec.strategy.key.clone(),
            strategy_version: command.spec.strategy.version.clone(),
            desired_state: DesiredRunState::Running,
            observed_state: RunState::Queued,
            spec: StoredRunSpec::Paper(Box::new(command.spec)),
            created_at_unix_ms: now_ms,
            updated_at_unix_ms: now_ms,
            last_command_id: Some(command_id.clone()),
            stop_policy: None,
            failure_reason: None,
            backtest_outcome: None,
            paper_outcome: None,
            telemetry: None,
            worker_lease: None,
            worker_lease_expired: false,
        };

        snapshot
            .runs
            .insert(record.run_id.0.clone(), record.clone());
        snapshot.idempotency_index.insert(
            idempotency_key.clone(),
            IdempotencyEntry {
                idempotency_key,
                operation: IdempotencyOperation::StartPaperRun,
                run_id: record.run_id.clone(),
                generation,
                spec_hash,
                command_id: Some(command_id.clone()),
                recorded_at_unix_ms: now_ms,
            },
        );
        snapshot.outbox.push(outbox_entry.clone());

        self.store.save_snapshot(&snapshot)?;

        self.audit.append(AuditEventDraft {
            timestamp_unix_ms: now_ms,
            kind: AuditEventKind::RunSubmitted,
            run_id: record.run_id.0.clone(),
            generation,
            spec_hash_hex: Some(spec_hash_hex.clone()),
            command_id: Some(command_id.clone()),
            from_state: None,
            to_state: Some(RunState::Queued),
            detail: format!(
                "paper run submitted for strategy {}@{}",
                record.strategy_key, record.strategy_version
            ),
        })?;
        self.audit.append(AuditEventDraft {
            timestamp_unix_ms: now_ms,
            kind: AuditEventKind::WorkerCommandIssued,
            run_id: record.run_id.0.clone(),
            generation,
            spec_hash_hex: Some(spec_hash_hex.clone()),
            command_id: Some(command_id.clone()),
            from_state: Some(RunState::Queued),
            to_state: Some(RunState::Queued),
            detail: "issued fenced StartPaperRun worker command".into(),
        })?;

        Ok(SubmitRunResult {
            accepted: StartRunAccepted {
                run_id: record.run_id.clone(),
                generation,
            },
            replayed: false,
            spec_hash,
            spec_hash_hex,
            command_id,
            record,
            outbox_entry,
        })
    }

    /// Persists an offline Backtest run submission, assigns or checks generation fencing,
    /// enqueues a fenced [`BacktestJobCommandV1`], and appends audit events.
    pub fn submit_backtest_run(
        &self,
        command: SubmitBacktestCommand,
    ) -> Result<SubmitRunResult, ControlError> {
        let idempotency_key = validate_idempotency_key(command.idempotency_key)?;
        validate_backtest_static(&command.spec)?;
        let spec_hash = canonical_backtest_spec_hash(&command.spec);
        let spec_hash_hex = spec_hash.to_hex();

        let _guard = self.lock()?;
        let mut snapshot = self.store.load_snapshot()?;
        let now_ms = self.clock.now_unix_ms();

        if let Some(existing_idem) = snapshot.idempotency_index.get(&idempotency_key).cloned() {
            let matches = existing_idem.operation == IdempotencyOperation::StartBacktestRun
                && existing_idem.run_id == command.spec.run_id
                && existing_idem.spec_hash == spec_hash
                && (command.generation == 0 || command.generation == existing_idem.generation);
            if !matches {
                self.append_rejection(
                    now_ms,
                    &command.spec.run_id.0,
                    command.generation,
                    Some(&spec_hash_hex),
                    None,
                    "idempotency key conflict on backtest run submission",
                )?;
                return Err(ControlError::IdempotencyConflict {
                    run_id: command.spec.run_id.0,
                });
            }
            let record = snapshot
                .runs
                .get(&existing_idem.run_id.0)
                .cloned()
                .ok_or_else(|| {
                    ControlError::Storage("idempotency index references missing run record".into())
                })?;
            let command_id = existing_idem.command_id.ok_or_else(|| {
                ControlError::Storage("backtest start idempotency entry missing command_id".into())
            })?;
            let outbox_entry = snapshot
                .outbox
                .iter()
                .find(|entry| entry.command_id == command_id)
                .cloned()
                .ok_or_else(|| {
                    ControlError::Storage(
                        "backtest idempotency entry missing outbox command".into(),
                    )
                })?;
            self.audit.append(AuditEventDraft {
                timestamp_unix_ms: now_ms,
                kind: AuditEventKind::RunSubmissionReplayed,
                run_id: record.run_id.0.clone(),
                generation: existing_idem.generation,
                spec_hash_hex: Some(spec_hash_hex.clone()),
                command_id: Some(command_id.clone()),
                from_state: Some(record.observed_state),
                to_state: Some(record.observed_state),
                detail: "replayed idempotent backtest run submission".into(),
            })?;
            return Ok(SubmitRunResult {
                accepted: StartRunAccepted {
                    run_id: existing_idem.run_id,
                    generation: existing_idem.generation,
                },
                replayed: true,
                spec_hash,
                spec_hash_hex,
                command_id,
                record,
                outbox_entry,
            });
        }

        let generation = match resolve_new_generation(
            snapshot.runs.get(&command.spec.run_id.0),
            command.generation,
            &command.spec.run_id.0,
        ) {
            Ok(assigned) => assigned,
            Err(error) => {
                self.append_rejection(
                    now_ms,
                    &command.spec.run_id.0,
                    command.generation,
                    Some(&spec_hash_hex),
                    None,
                    "backtest run submission rejected by active-run or generation fence",
                )?;
                return Err(error);
            }
        };

        let command_id = allocate_command_id(&mut snapshot, "backtest-start");
        let job = BacktestJobCommandV1 {
            protocol_version: BACKTEST_PROTOCOL_VERSION_V1,
            command_id: command_id.clone(),
            idempotency_key: idempotency_key.clone(),
            run_id: command.spec.run_id.0.clone(),
            generation,
            expires_at_unix_ms: now_ms.saturating_add(self.command_ttl_ms),
            spec_hash,
            strategy_key: command.spec.strategy.key.clone(),
            strategy_version: command.spec.strategy.version.clone(),
            instrument_id: command.spec.instrument.id.0.clone(),
            data_path: command.spec.data.path.clone(),
            data_base_dir: command
                .data_base_dir
                .as_deref()
                .map(|dir| sanitize_free_text(dir, MAX_DETAIL_CHARS))
                .filter(|dir| !dir.is_empty()),
        };
        let outbox_entry = CommandOutboxEntry {
            command_id: command_id.clone(),
            run_id: command.spec.run_id.clone(),
            generation,
            idempotency_key: idempotency_key.clone(),
            created_at_unix_ms: now_ms,
            updated_at_unix_ms: now_ms,
            status: OutboxCommandStatus::Pending,
            payload: OutboxPayload::BacktestJob(Box::new(job)),
        };

        let record = RunRecord {
            run_id: command.spec.run_id.clone(),
            kind: RunKind::Backtest,
            trading_profile: TradingProfile::Backtest,
            generation,
            spec_hash,
            spec_hash_hex: spec_hash_hex.clone(),
            strategy_key: command.spec.strategy.key.clone(),
            strategy_version: command.spec.strategy.version.clone(),
            desired_state: DesiredRunState::Running,
            observed_state: RunState::Queued,
            spec: StoredRunSpec::Backtest(Box::new(command.spec)),
            created_at_unix_ms: now_ms,
            updated_at_unix_ms: now_ms,
            last_command_id: Some(command_id.clone()),
            stop_policy: None,
            failure_reason: None,
            backtest_outcome: None,
            paper_outcome: None,
            telemetry: None,
            worker_lease: None,
            worker_lease_expired: false,
        };

        snapshot
            .runs
            .insert(record.run_id.0.clone(), record.clone());
        snapshot.idempotency_index.insert(
            idempotency_key.clone(),
            IdempotencyEntry {
                idempotency_key,
                operation: IdempotencyOperation::StartBacktestRun,
                run_id: record.run_id.clone(),
                generation,
                spec_hash,
                command_id: Some(command_id.clone()),
                recorded_at_unix_ms: now_ms,
            },
        );
        snapshot.outbox.push(outbox_entry.clone());

        self.store.save_snapshot(&snapshot)?;

        self.audit.append(AuditEventDraft {
            timestamp_unix_ms: now_ms,
            kind: AuditEventKind::RunSubmitted,
            run_id: record.run_id.0.clone(),
            generation,
            spec_hash_hex: Some(spec_hash_hex.clone()),
            command_id: Some(command_id.clone()),
            from_state: None,
            to_state: Some(RunState::Queued),
            detail: format!(
                "backtest run submitted for strategy {}@{}",
                record.strategy_key, record.strategy_version
            ),
        })?;
        self.audit.append(AuditEventDraft {
            timestamp_unix_ms: now_ms,
            kind: AuditEventKind::WorkerCommandIssued,
            run_id: record.run_id.0.clone(),
            generation,
            spec_hash_hex: Some(spec_hash_hex.clone()),
            command_id: Some(command_id.clone()),
            from_state: Some(RunState::Queued),
            to_state: Some(RunState::Queued),
            detail: "issued fenced BacktestJob worker command".into(),
        })?;

        Ok(SubmitRunResult {
            accepted: StartRunAccepted {
                run_id: record.run_id.clone(),
                generation,
            },
            replayed: false,
            spec_hash,
            spec_hash_hex,
            command_id,
            record,
            outbox_entry,
        })
    }

    /// Requests a fenced stop on an active run, persisting desired state, transitioning
    /// observed state to `StopRequested` when applicable, and enqueueing a `StopRun` envelope.
    pub fn request_stop(&self, command: StopRunCommand) -> Result<StopRunAccepted, ControlError> {
        let idempotency_key = validate_idempotency_key(command.idempotency_key)?;
        if command.run_id.0.trim().is_empty() {
            return Err(ControlError::Rejected("run_id must not be empty".into()));
        }

        let _guard = self.lock()?;
        let mut snapshot = self.store.load_snapshot()?;
        let now_ms = self.clock.now_unix_ms();

        if let Some(existing_idem) = snapshot.idempotency_index.get(&idempotency_key).cloned() {
            let matches = existing_idem.operation == IdempotencyOperation::StopRun
                && existing_idem.run_id == command.run_id
                && existing_idem.generation == command.expected_generation;
            if !matches {
                self.append_rejection(
                    now_ms,
                    &command.run_id.0,
                    command.expected_generation,
                    None,
                    None,
                    "idempotency key conflict on stop request",
                )?;
                return Err(ControlError::IdempotencyConflict {
                    run_id: command.run_id.0,
                });
            }
            let record = snapshot
                .runs
                .get(&command.run_id.0)
                .cloned()
                .ok_or_else(|| ControlError::RunNotFound {
                    run_id: command.run_id.0.clone(),
                })?;
            self.audit.append(AuditEventDraft {
                timestamp_unix_ms: now_ms,
                kind: AuditEventKind::StopRequestReplayed,
                run_id: record.run_id.0.clone(),
                generation: record.generation,
                spec_hash_hex: Some(record.spec_hash_hex.clone()),
                command_id: existing_idem.command_id.clone(),
                from_state: Some(record.observed_state),
                to_state: Some(record.observed_state),
                detail: "replayed idempotent stop request".into(),
            })?;
            return Ok(StopRunAccepted {
                run_id: record.run_id.clone(),
                generation: existing_idem.generation,
                replayed: true,
                command_id: existing_idem.command_id,
                record,
            });
        }

        let Some(existing_record) = snapshot.runs.get(&command.run_id.0).cloned() else {
            return Err(ControlError::RunNotFound {
                run_id: command.run_id.0,
            });
        };
        if command.expected_generation != existing_record.generation {
            self.append_rejection(
                now_ms,
                &existing_record.run_id.0,
                command.expected_generation,
                Some(&existing_record.spec_hash_hex),
                None,
                "stale generation on stop request",
            )?;
            return Err(ControlError::StaleGeneration {
                run_id: existing_record.run_id.0,
                expected: existing_record.generation,
                got: command.expected_generation,
            });
        }
        if existing_record.observed_state.is_terminal() {
            self.append_rejection(
                now_ms,
                &existing_record.run_id.0,
                existing_record.generation,
                Some(&existing_record.spec_hash_hex),
                None,
                "stop request rejected for terminal run",
            )?;
            return Err(ControlError::InvalidStateTransition {
                run_id: existing_record.run_id.0,
                from: existing_record.observed_state,
                to: RunState::StopRequested,
            });
        }

        let previous_state = existing_record.observed_state;
        let next_state = match previous_state {
            RunState::StopRequested | RunState::Draining => previous_state,
            other => other.transition(RunState::StopRequested).map_err(|_| {
                ControlError::InvalidStateTransition {
                    run_id: existing_record.run_id.0.clone(),
                    from: previous_state,
                    to: RunState::StopRequested,
                }
            })?,
        };

        let mut command_id = None;
        if existing_record.kind == RunKind::Trading {
            let stop_cmd_id = allocate_command_id(&mut snapshot, "paper-stop");
            let envelope = WorkerCommandEnvelopeV1 {
                protocol_version: WORKER_PROTOCOL_VERSION_V1,
                command_id: stop_cmd_id.clone(),
                idempotency_key: idempotency_key.clone(),
                run_id: existing_record.run_id.0.clone(),
                generation: existing_record.generation,
                expires_at_unix_ms: now_ms.saturating_add(self.command_ttl_ms),
                spec_hash: existing_record.spec_hash,
                command: WorkerCommandV1::StopRun {
                    stop_policy: command.stop_policy,
                },
            };
            map_worker_command_envelope_v1(envelope.clone())?;
            snapshot.outbox.push(CommandOutboxEntry {
                command_id: stop_cmd_id.clone(),
                run_id: existing_record.run_id.clone(),
                generation: existing_record.generation,
                idempotency_key: idempotency_key.clone(),
                created_at_unix_ms: now_ms,
                updated_at_unix_ms: now_ms,
                status: OutboxCommandStatus::Pending,
                payload: OutboxPayload::PaperWorker(Box::new(envelope)),
            });
            command_id = Some(stop_cmd_id);
        }

        let mut updated_record = existing_record;
        updated_record.desired_state = DesiredRunState::Stopped;
        updated_record.observed_state = next_state;
        updated_record.stop_policy = Some(command.stop_policy);
        updated_record.updated_at_unix_ms = now_ms;
        if let Some(ref cid) = command_id {
            updated_record.last_command_id = Some(cid.clone());
        }

        snapshot
            .runs
            .insert(updated_record.run_id.0.clone(), updated_record.clone());
        snapshot.idempotency_index.insert(
            idempotency_key.clone(),
            IdempotencyEntry {
                idempotency_key,
                operation: IdempotencyOperation::StopRun,
                run_id: updated_record.run_id.clone(),
                generation: updated_record.generation,
                spec_hash: updated_record.spec_hash,
                command_id: command_id.clone(),
                recorded_at_unix_ms: now_ms,
            },
        );

        self.store.save_snapshot(&snapshot)?;

        let reason_suffix = command
            .reason
            .as_deref()
            .map(|value| sanitize_free_text(value, MAX_DETAIL_CHARS))
            .filter(|value| !value.is_empty())
            .map_or_else(String::new, |text| format!(": {text}"));
        self.audit.append(AuditEventDraft {
            timestamp_unix_ms: now_ms,
            kind: AuditEventKind::StopRequested,
            run_id: updated_record.run_id.0.clone(),
            generation: updated_record.generation,
            spec_hash_hex: Some(updated_record.spec_hash_hex.clone()),
            command_id: command_id.clone(),
            from_state: Some(previous_state),
            to_state: Some(next_state),
            detail: format!("stop requested ({:?}){reason_suffix}", command.stop_policy),
        })?;
        if let Some(ref cid) = command_id {
            self.audit.append(AuditEventDraft {
                timestamp_unix_ms: now_ms,
                kind: AuditEventKind::WorkerCommandIssued,
                run_id: updated_record.run_id.0.clone(),
                generation: updated_record.generation,
                spec_hash_hex: Some(updated_record.spec_hash_hex.clone()),
                command_id: Some(cid.clone()),
                from_state: Some(next_state),
                to_state: Some(next_state),
                detail: "issued fenced StopRun worker command".into(),
            })?;
        }

        Ok(StopRunAccepted {
            run_id: updated_record.run_id.clone(),
            generation: updated_record.generation,
            replayed: false,
            command_id,
            record: updated_record,
        })
    }

    /// Issues an idempotent, generation-fenced runtime control command (`PauseStrategy`,
    /// `ResumeStrategy`, `CancelOpenOrders`, `FlattenPositions`) for an active Paper/trading run.
    pub fn issue_runtime_control(
        &self,
        command: RuntimeControlCommand,
    ) -> Result<RuntimeControlAccepted, ControlError> {
        let idempotency_key = validate_idempotency_key(command.idempotency_key)?;
        let operation = runtime_action_to_idempotency_op(command.action);
        let _guard = self.lock()?;
        let mut snapshot = self.store.load_snapshot()?;
        let now_ms = self.clock.now_unix_ms();

        if let Some(existing) = snapshot.idempotency_index.get(&idempotency_key).cloned() {
            if existing.operation == operation
                && existing.run_id == command.run_id
                && existing.generation == command.expected_generation
            {
                let Some(record) = snapshot.runs.get(&existing.run_id.0).cloned() else {
                    return Err(ControlError::RunNotFound {
                        run_id: existing.run_id.0,
                    });
                };
                let command_id = existing.command_id.unwrap_or_default();
                self.audit.append(AuditEventDraft {
                    timestamp_unix_ms: now_ms,
                    kind: AuditEventKind::RuntimeControlReplayed,
                    run_id: record.run_id.0.clone(),
                    generation: record.generation,
                    spec_hash_hex: Some(record.spec_hash_hex.clone()),
                    command_id: Some(command_id.clone()),
                    from_state: Some(record.observed_state),
                    to_state: Some(record.observed_state),
                    detail: format!(
                        "idempotent replay of runtime control {}",
                        command.action.as_str()
                    ),
                })?;
                return Ok(RuntimeControlAccepted {
                    run_id: record.run_id.clone(),
                    generation: record.generation,
                    action: command.action,
                    replayed: true,
                    command_id,
                    record,
                });
            }
            self.append_rejection(
                now_ms,
                &command.run_id.0,
                command.expected_generation,
                None,
                None,
                "idempotency key conflict on runtime control request",
            )?;
            return Err(ControlError::IdempotencyConflict {
                run_id: command.run_id.0,
            });
        }

        let Some(existing_record) = snapshot.runs.get(&command.run_id.0).cloned() else {
            return Err(ControlError::RunNotFound {
                run_id: command.run_id.0,
            });
        };
        if existing_record.kind != RunKind::Trading {
            return Err(ControlError::Rejected(
                "runtime control commands are only supported on Trading/Paper runs".into(),
            ));
        }
        if command.expected_generation != existing_record.generation {
            self.append_rejection(
                now_ms,
                &existing_record.run_id.0,
                command.expected_generation,
                Some(&existing_record.spec_hash_hex),
                None,
                "stale generation on runtime control request",
            )?;
            return Err(ControlError::StaleGeneration {
                run_id: existing_record.run_id.0,
                expected: existing_record.generation,
                got: command.expected_generation,
            });
        }
        if existing_record.observed_state.is_terminal() {
            self.append_rejection(
                now_ms,
                &existing_record.run_id.0,
                existing_record.generation,
                Some(&existing_record.spec_hash_hex),
                None,
                "runtime control request rejected for terminal run",
            )?;
            return Err(ControlError::InvalidStateTransition {
                run_id: existing_record.run_id.0,
                from: existing_record.observed_state,
                to: existing_record.observed_state,
            });
        }

        let cmd_id = allocate_command_id(&mut snapshot, command.action.command_prefix());
        let worker_cmd = runtime_action_to_worker_command(command.action);
        let envelope = WorkerCommandEnvelopeV1 {
            protocol_version: WORKER_PROTOCOL_VERSION_V1,
            command_id: cmd_id.clone(),
            idempotency_key: idempotency_key.clone(),
            run_id: existing_record.run_id.0.clone(),
            generation: existing_record.generation,
            expires_at_unix_ms: now_ms.saturating_add(self.command_ttl_ms),
            spec_hash: existing_record.spec_hash,
            command: worker_cmd,
        };
        map_worker_command_envelope_v1(envelope.clone())?;
        snapshot.outbox.push(CommandOutboxEntry {
            command_id: cmd_id.clone(),
            run_id: existing_record.run_id.clone(),
            generation: existing_record.generation,
            idempotency_key: idempotency_key.clone(),
            created_at_unix_ms: now_ms,
            updated_at_unix_ms: now_ms,
            status: OutboxCommandStatus::Pending,
            payload: OutboxPayload::PaperWorker(Box::new(envelope)),
        });

        let mut updated_record = existing_record;
        updated_record.updated_at_unix_ms = now_ms;
        updated_record.last_command_id = Some(cmd_id.clone());

        snapshot
            .runs
            .insert(updated_record.run_id.0.clone(), updated_record.clone());
        snapshot.idempotency_index.insert(
            idempotency_key.clone(),
            IdempotencyEntry {
                idempotency_key,
                operation,
                run_id: updated_record.run_id.clone(),
                generation: updated_record.generation,
                spec_hash: updated_record.spec_hash,
                command_id: Some(cmd_id.clone()),
                recorded_at_unix_ms: now_ms,
            },
        );
        self.store.save_snapshot(&snapshot)?;

        let reason_suffix = command
            .reason
            .as_deref()
            .map(|value| sanitize_free_text(value, MAX_DETAIL_CHARS))
            .filter(|value| !value.is_empty())
            .map_or_else(String::new, |text| format!(": {text}"));
        self.audit.append(AuditEventDraft {
            timestamp_unix_ms: now_ms,
            kind: AuditEventKind::RuntimeControlRequested,
            run_id: updated_record.run_id.0.clone(),
            generation: updated_record.generation,
            spec_hash_hex: Some(updated_record.spec_hash_hex.clone()),
            command_id: Some(cmd_id.clone()),
            from_state: Some(updated_record.observed_state),
            to_state: Some(updated_record.observed_state),
            detail: format!(
                "runtime control requested ({}){reason_suffix}",
                command.action.as_str()
            ),
        })?;
        self.audit.append(AuditEventDraft {
            timestamp_unix_ms: now_ms,
            kind: AuditEventKind::WorkerCommandIssued,
            run_id: updated_record.run_id.0.clone(),
            generation: updated_record.generation,
            spec_hash_hex: Some(updated_record.spec_hash_hex.clone()),
            command_id: Some(cmd_id.clone()),
            from_state: Some(updated_record.observed_state),
            to_state: Some(updated_record.observed_state),
            detail: format!("issued fenced {} worker command", command.action.as_str()),
        })?;

        Ok(RuntimeControlAccepted {
            run_id: updated_record.run_id.clone(),
            generation: updated_record.generation,
            action: command.action,
            replayed: false,
            command_id: cmd_id,
            record: updated_record,
        })
    }

    /// Polls pending fenced runtime control commands targeting `(run_id, generation)` in FIFO order.
    /// Entries remain `Pending` until explicitly acknowledged via [`Self::ack_runtime_command`].
    pub fn poll_runtime_commands(
        &self,
        run_id: &RunId,
        generation: u64,
    ) -> Result<Vec<ClaimedRuntimeCommand>, ControlError> {
        let _guard = self.lock()?;
        let mut snapshot = self.store.load_snapshot()?;
        let now_ms = self.clock.now_unix_ms();

        let Some(existing) = snapshot.runs.get(&run_id.0).cloned() else {
            return Err(ControlError::RunNotFound {
                run_id: run_id.0.clone(),
            });
        };
        if existing.generation != generation {
            return Err(ControlError::StaleGeneration {
                run_id: existing.run_id.0,
                expected: existing.generation,
                got: generation,
            });
        }

        let mut dirty = false;
        let mut pending_audits = Vec::new();
        let mut pending_commands = Vec::new();

        for entry in &mut snapshot.outbox {
            if entry.status != OutboxCommandStatus::Pending
                || entry.run_id != *run_id
                || entry.generation != generation
            {
                continue;
            }
            let OutboxPayload::PaperWorker(ref envelope) = entry.payload else {
                continue;
            };
            let Some(action) = worker_command_to_runtime_action(&envelope.command) else {
                continue;
            };

            if now_ms > envelope.expires_at_unix_ms {
                entry.status = OutboxCommandStatus::Expired;
                entry.updated_at_unix_ms = now_ms;
                dirty = true;
                pending_audits.push(AuditEventDraft {
                    timestamp_unix_ms: now_ms,
                    kind: AuditEventKind::WorkerCommandExpired,
                    run_id: run_id.0.clone(),
                    generation,
                    spec_hash_hex: Some(existing.spec_hash_hex.clone()),
                    command_id: Some(entry.command_id.clone()),
                    from_state: Some(existing.observed_state),
                    to_state: Some(existing.observed_state),
                    detail: format!("expired pending {} envelope", action.as_str()),
                });
                continue;
            }

            if map_worker_command_envelope_v1((**envelope).clone()).is_err()
                || envelope.spec_hash != existing.spec_hash
            {
                entry.status = OutboxCommandStatus::Rejected;
                entry.updated_at_unix_ms = now_ms;
                dirty = true;
                pending_audits.push(AuditEventDraft {
                    timestamp_unix_ms: now_ms,
                    kind: AuditEventKind::CommandRejected,
                    run_id: run_id.0.clone(),
                    generation,
                    spec_hash_hex: Some(existing.spec_hash_hex.clone()),
                    command_id: Some(entry.command_id.clone()),
                    from_state: Some(existing.observed_state),
                    to_state: Some(existing.observed_state),
                    detail: format!(
                        "rejected {} envelope failing v1 wire or spec_hash check",
                        action.as_str()
                    ),
                });
                continue;
            }

            pending_commands.push(ClaimedRuntimeCommand {
                command_id: entry.command_id.clone(),
                run_id: run_id.clone(),
                generation,
                spec_hash: envelope.spec_hash,
                action,
            });
        }

        if dirty {
            self.store.save_snapshot(&snapshot)?;
            for draft in pending_audits {
                self.audit.append(draft)?;
            }
        }

        Ok(pending_commands)
    }

    /// Records the execution outcome of a fenced runtime control command and appends an audit entry.
    pub fn ack_runtime_command(&self, ack: RuntimeCommandAck) -> Result<RunRecord, ControlError> {
        let _guard = self.lock()?;
        let mut snapshot = self.store.load_snapshot()?;
        let now_ms = self.clock.now_unix_ms();

        let Some(existing) = snapshot.runs.get(&ack.run_id.0).cloned() else {
            return Err(ControlError::RunNotFound {
                run_id: ack.run_id.0,
            });
        };
        if ack.generation != existing.generation {
            self.append_rejection(
                now_ms,
                &existing.run_id.0,
                ack.generation,
                Some(&existing.spec_hash_hex),
                Some(&ack.command_id),
                "stale generation on runtime control acknowledgement",
            )?;
            return Err(ControlError::StaleGeneration {
                run_id: existing.run_id.0,
                expected: existing.generation,
                got: ack.generation,
            });
        }
        if ack.spec_hash != existing.spec_hash {
            self.append_rejection(
                now_ms,
                &existing.run_id.0,
                ack.generation,
                Some(&existing.spec_hash_hex),
                Some(&ack.command_id),
                "spec hash mismatch on runtime control acknowledgement",
            )?;
            return Err(ControlError::SpecHashMismatch {
                run_id: existing.run_id.0,
            });
        }

        let Some(entry) = snapshot.outbox.iter_mut().find(|candidate| {
            candidate.command_id == ack.command_id
                && candidate.run_id == ack.run_id
                && candidate.generation == ack.generation
        }) else {
            return Err(ControlError::Rejected(format!(
                "runtime control command not found: {}",
                ack.command_id
            )));
        };
        if entry.status != OutboxCommandStatus::Pending {
            return Ok(existing);
        }

        entry.status = if ack.succeeded {
            OutboxCommandStatus::Acknowledged
        } else {
            OutboxCommandStatus::Rejected
        };
        entry.updated_at_unix_ms = now_ms;

        let mut updated = existing;
        updated.updated_at_unix_ms = now_ms;
        snapshot
            .runs
            .insert(updated.run_id.0.clone(), updated.clone());
        self.store.save_snapshot(&snapshot)?;

        let detail = sanitize_free_text(&ack.detail, MAX_DETAIL_CHARS);
        let detail_suffix = if detail.is_empty() {
            String::new()
        } else {
            format!(": {detail}")
        };
        self.audit.append(AuditEventDraft {
            timestamp_unix_ms: now_ms,
            kind: if ack.succeeded {
                AuditEventKind::RuntimeControlExecuted
            } else {
                AuditEventKind::RuntimeControlFailed
            },
            run_id: updated.run_id.0.clone(),
            generation: updated.generation,
            spec_hash_hex: Some(updated.spec_hash_hex.clone()),
            command_id: Some(ack.command_id),
            from_state: Some(updated.observed_state),
            to_state: Some(updated.observed_state),
            detail: format!(
                "runtime control {} {}{detail_suffix}",
                ack.action.as_str(),
                if ack.succeeded { "executed" } else { "failed" }
            ),
        })?;

        Ok(updated)
    }

    /// Projects a generation- and spec-hash-fenced worker lifecycle state transition.
    pub fn record_worker_state(
        &self,
        update: WorkerStateProjection,
    ) -> Result<RunRecord, ControlError> {
        let _guard = self.lock()?;
        let mut snapshot = self.store.load_snapshot()?;
        let now_ms = self.clock.now_unix_ms();

        let Some(existing) = snapshot.runs.get(&update.run_id.0).cloned() else {
            return Err(ControlError::RunNotFound {
                run_id: update.run_id.0,
            });
        };
        if update.generation != existing.generation {
            self.append_rejection(
                now_ms,
                &existing.run_id.0,
                update.generation,
                Some(&existing.spec_hash_hex),
                None,
                "stale generation on worker state projection",
            )?;
            return Err(ControlError::StaleGeneration {
                run_id: existing.run_id.0,
                expected: existing.generation,
                got: update.generation,
            });
        }
        if update.spec_hash != existing.spec_hash {
            self.append_rejection(
                now_ms,
                &existing.run_id.0,
                update.generation,
                Some(&existing.spec_hash_hex),
                None,
                "spec hash mismatch on worker state projection",
            )?;
            return Err(ControlError::SpecHashMismatch {
                run_id: existing.run_id.0,
            });
        }
        if existing.observed_state == update.next_state {
            return Ok(existing);
        }

        let previous_state = existing.observed_state;
        let next_state = match previous_state.transition(update.next_state) {
            Ok(state) => state,
            Err(_) => {
                self.append_rejection(
                    now_ms,
                    &existing.run_id.0,
                    existing.generation,
                    Some(&existing.spec_hash_hex),
                    None,
                    &format!(
                        "invalid state transition {} -> {}",
                        previous_state.as_str(),
                        update.next_state.as_str()
                    ),
                )?;
                return Err(ControlError::InvalidStateTransition {
                    run_id: existing.run_id.0,
                    from: previous_state,
                    to: update.next_state,
                });
            }
        };

        let mut updated = existing;
        updated.observed_state = next_state;
        updated.updated_at_unix_ms = now_ms;
        if next_state == RunState::Stopped || next_state == RunState::Failed {
            updated.desired_state = DesiredRunState::Stopped;
            updated.worker_lease_expired = false;
        }
        if next_state == RunState::Failed
            && let Some(reason) = update.failure_reason.as_deref()
        {
            updated.failure_reason = Some(sanitize_free_text(reason, MAX_DETAIL_CHARS));
        }

        acknowledge_generation_outbox(
            &mut snapshot.outbox,
            &updated.run_id,
            updated.generation,
            now_ms,
            matches!(
                next_state,
                RunState::Draining | RunState::Stopped | RunState::Failed
            ),
        );
        snapshot
            .runs
            .insert(updated.run_id.0.clone(), updated.clone());
        self.store.save_snapshot(&snapshot)?;

        let detail = update
            .detail
            .as_deref()
            .map(|text| sanitize_free_text(text, MAX_DETAIL_CHARS))
            .filter(|text| !text.is_empty())
            .unwrap_or_else(|| {
                format!(
                    "worker transitioned {} -> {}",
                    previous_state.as_str(),
                    next_state.as_str()
                )
            });
        self.audit.append(AuditEventDraft {
            timestamp_unix_ms: now_ms,
            kind: AuditEventKind::RunStateTransitioned,
            run_id: updated.run_id.0.clone(),
            generation: updated.generation,
            spec_hash_hex: Some(updated.spec_hash_hex.clone()),
            command_id: updated.last_command_id.clone(),
            from_state: Some(previous_state),
            to_state: Some(next_state),
            detail,
        })?;

        Ok(updated)
    }

    /// Projects a fenced backtest report summary onto a persisted backtest run and marks it stopped.
    pub fn record_backtest_outcome(
        &self,
        update: BacktestOutcomeProjection,
    ) -> Result<RunRecord, ControlError> {
        let digest =
            sanitize_required_token(&update.canonical_result_digest, "canonical_result_digest")?;
        let _guard = self.lock()?;
        let mut snapshot = self.store.load_snapshot()?;
        let now_ms = self.clock.now_unix_ms();

        let Some(existing) = snapshot.runs.get(&update.run_id.0).cloned() else {
            return Err(ControlError::RunNotFound {
                run_id: update.run_id.0,
            });
        };
        if existing.kind != RunKind::Backtest {
            return Err(ControlError::Rejected(
                "cannot record backtest outcome on a non-backtest run".into(),
            ));
        }
        if update.generation != existing.generation {
            self.append_rejection(
                now_ms,
                &existing.run_id.0,
                update.generation,
                Some(&existing.spec_hash_hex),
                None,
                "stale generation on backtest outcome projection",
            )?;
            return Err(ControlError::StaleGeneration {
                run_id: existing.run_id.0,
                expected: existing.generation,
                got: update.generation,
            });
        }
        if update.spec_hash != existing.spec_hash {
            self.append_rejection(
                now_ms,
                &existing.run_id.0,
                update.generation,
                Some(&existing.spec_hash_hex),
                None,
                "spec hash mismatch on backtest outcome projection",
            )?;
            return Err(ControlError::SpecHashMismatch {
                run_id: existing.run_id.0,
            });
        }
        if existing.observed_state == RunState::Failed {
            return Err(ControlError::InvalidStateTransition {
                run_id: existing.run_id.0,
                from: RunState::Failed,
                to: RunState::Stopped,
            });
        }

        let previous_state = existing.observed_state;
        let final_state = advance_to_stopped(previous_state, &existing.run_id.0)?;

        let mut updated = existing;
        updated.desired_state = DesiredRunState::Stopped;
        updated.observed_state = final_state;
        updated.updated_at_unix_ms = now_ms;
        updated.backtest_outcome = Some(BacktestOutcomeRecord {
            canonical_result_digest: digest.clone(),
            report_path: update
                .report_path
                .as_deref()
                .map(|path| sanitize_free_text(path, MAX_DETAIL_CHARS)),
            fills_csv_path: update
                .fills_csv_path
                .as_deref()
                .map(|path| sanitize_free_text(path, MAX_DETAIL_CHARS)),
            quotes_processed: update.quotes_processed,
            bars_processed: update.bars_processed,
            total_orders: update.total_orders,
            fills_observed: update.fills_observed,
            recorded_at_unix_ms: now_ms,
        });

        acknowledge_generation_outbox(
            &mut snapshot.outbox,
            &updated.run_id,
            updated.generation,
            now_ms,
            true,
        );
        snapshot
            .runs
            .insert(updated.run_id.0.clone(), updated.clone());
        self.store.save_snapshot(&snapshot)?;

        self.audit.append(AuditEventDraft {
            timestamp_unix_ms: now_ms,
            kind: AuditEventKind::BacktestOutcomeRecorded,
            run_id: updated.run_id.0.clone(),
            generation: updated.generation,
            spec_hash_hex: Some(updated.spec_hash_hex.clone()),
            command_id: updated.last_command_id.clone(),
            from_state: Some(previous_state),
            to_state: Some(final_state),
            detail: if update.bars_processed > 0 {
                format!(
                    "backtest completed: quotes={} bars={} orders={} fills={} digest={digest}",
                    update.quotes_processed,
                    update.bars_processed,
                    update.total_orders,
                    update.fills_observed
                )
            } else {
                format!(
                    "backtest completed: quotes={} orders={} fills={} digest={digest}",
                    update.quotes_processed, update.total_orders, update.fills_observed
                )
            },
        })?;

        Ok(updated)
    }

    /// Projects a fenced Paper worker terminal outcome onto a persisted trading run.
    pub fn record_paper_outcome(
        &self,
        update: PaperOutcomeProjection,
    ) -> Result<RunRecord, ControlError> {
        if !update.final_state.is_terminal() {
            return Err(ControlError::Rejected(
                "paper outcome final_state must be stopped or failed".into(),
            ));
        }

        let _guard = self.lock()?;
        let mut snapshot = self.store.load_snapshot()?;
        let now_ms = self.clock.now_unix_ms();

        let Some(existing) = snapshot.runs.get(&update.run_id.0).cloned() else {
            return Err(ControlError::RunNotFound {
                run_id: update.run_id.0,
            });
        };
        if existing.kind != RunKind::Trading {
            return Err(ControlError::Rejected(
                "cannot record paper outcome on a non-trading run".into(),
            ));
        }
        if update.generation != existing.generation {
            self.append_rejection(
                now_ms,
                &existing.run_id.0,
                update.generation,
                Some(&existing.spec_hash_hex),
                None,
                "stale generation on paper outcome projection",
            )?;
            return Err(ControlError::StaleGeneration {
                run_id: existing.run_id.0,
                expected: existing.generation,
                got: update.generation,
            });
        }
        if update.spec_hash != existing.spec_hash {
            self.append_rejection(
                now_ms,
                &existing.run_id.0,
                update.generation,
                Some(&existing.spec_hash_hex),
                None,
                "spec hash mismatch on paper outcome projection",
            )?;
            return Err(ControlError::SpecHashMismatch {
                run_id: existing.run_id.0,
            });
        }

        let previous_state = existing.observed_state;
        let final_state = match update.final_state {
            RunState::Stopped => advance_to_stopped(previous_state, &existing.run_id.0)?,
            RunState::Failed => {
                if previous_state == RunState::Failed {
                    RunState::Failed
                } else {
                    previous_state.transition(RunState::Failed).map_err(|_| {
                        ControlError::InvalidStateTransition {
                            run_id: existing.run_id.0.clone(),
                            from: previous_state,
                            to: RunState::Failed,
                        }
                    })?
                }
            }
            _ => unreachable!("checked is_terminal above"),
        };

        let sanitized_failure = update
            .failure_reason
            .as_deref()
            .map(|reason| sanitize_free_text(reason, MAX_DETAIL_CHARS));

        let mut updated = existing;
        updated.desired_state = DesiredRunState::Stopped;
        updated.observed_state = final_state;
        updated.updated_at_unix_ms = now_ms;
        updated.worker_lease_expired = false;
        updated.failure_reason.clone_from(&sanitized_failure);
        updated.paper_outcome = Some(PaperOutcomeRecord {
            final_state,
            connected_data_clients: update.connected_data_clients,
            ready_instruments: update.ready_instruments,
            first_market_data_observed: update.first_market_data_observed,
            finalization_completed: update.finalization_completed,
            failure_reason: sanitized_failure,
            recorded_at_unix_ms: now_ms,
        });

        acknowledge_generation_outbox(
            &mut snapshot.outbox,
            &updated.run_id,
            updated.generation,
            now_ms,
            true,
        );
        snapshot
            .runs
            .insert(updated.run_id.0.clone(), updated.clone());
        self.store.save_snapshot(&snapshot)?;

        self.audit.append(AuditEventDraft {
            timestamp_unix_ms: now_ms,
            kind: AuditEventKind::PaperOutcomeRecorded,
            run_id: updated.run_id.0.clone(),
            generation: updated.generation,
            spec_hash_hex: Some(updated.spec_hash_hex.clone()),
            command_id: updated.last_command_id.clone(),
            from_state: Some(previous_state),
            to_state: Some(final_state),
            detail: format!(
                "paper outcome recorded: final_state={} first_market_data={}",
                final_state.as_str(),
                update.first_market_data_observed
            ),
        })?;

        Ok(updated)
    }

    /// Claims the oldest valid pending `StartPaperRun` outbox command (optionally scoped to a
    /// specific `run_id`), expiring stale commands and rejecting commands whose run is no longer
    /// `Queued` / `Running` or fails v1 wire + `spec_hash` verification.
    pub fn claim_paper_start(
        &self,
        target_run_id: Option<&RunId>,
    ) -> Result<Option<ClaimedPaperCommand>, ControlError> {
        let _guard = self.lock()?;
        let mut snapshot = self.store.load_snapshot()?;
        let now_ms = self.clock.now_unix_ms();
        let mut dirty = false;
        let mut pending_audits = Vec::new();
        let mut claimed = None;

        for entry in &mut snapshot.outbox {
            if entry.status != OutboxCommandStatus::Pending {
                continue;
            }
            if let Some(target) = target_run_id
                && entry.run_id != *target
            {
                continue;
            }
            let OutboxPayload::PaperWorker(ref envelope) = entry.payload else {
                continue;
            };
            if !matches!(envelope.command, WorkerCommandV1::StartPaperRun { .. }) {
                continue;
            }

            if now_ms > envelope.expires_at_unix_ms {
                entry.status = OutboxCommandStatus::Expired;
                entry.updated_at_unix_ms = now_ms;
                dirty = true;
                pending_audits.push(AuditEventDraft {
                    timestamp_unix_ms: now_ms,
                    kind: AuditEventKind::WorkerCommandExpired,
                    run_id: entry.run_id.0.clone(),
                    generation: entry.generation,
                    spec_hash_hex: Some(envelope.spec_hash.to_hex()),
                    command_id: Some(entry.command_id.clone()),
                    from_state: None,
                    to_state: None,
                    detail: "expired pending StartPaperRun command before worker claim".into(),
                });
                continue;
            }

            let Some(record) = snapshot.runs.get_mut(&entry.run_id.0) else {
                entry.status = OutboxCommandStatus::Rejected;
                entry.updated_at_unix_ms = now_ms;
                dirty = true;
                pending_audits.push(AuditEventDraft {
                    timestamp_unix_ms: now_ms,
                    kind: AuditEventKind::CommandRejected,
                    run_id: entry.run_id.0.clone(),
                    generation: entry.generation,
                    spec_hash_hex: Some(envelope.spec_hash.to_hex()),
                    command_id: Some(entry.command_id.clone()),
                    from_state: None,
                    to_state: None,
                    detail: "rejected StartPaperRun command for missing run record".into(),
                });
                continue;
            };

            if record.generation != entry.generation
                || record.desired_state != DesiredRunState::Running
                || record.observed_state != RunState::Queued
            {
                entry.status = OutboxCommandStatus::Rejected;
                entry.updated_at_unix_ms = now_ms;
                dirty = true;
                pending_audits.push(AuditEventDraft {
                    timestamp_unix_ms: now_ms,
                    kind: AuditEventKind::CommandRejected,
                    run_id: entry.run_id.0.clone(),
                    generation: entry.generation,
                    spec_hash_hex: Some(record.spec_hash_hex.clone()),
                    command_id: Some(entry.command_id.clone()),
                    from_state: Some(record.observed_state),
                    to_state: Some(record.observed_state),
                    detail: "rejected StartPaperRun command superseded by generation or stop state"
                        .into(),
                });
                continue;
            }

            let Ok(validated) = map_worker_command_envelope_v1((**envelope).clone()) else {
                entry.status = OutboxCommandStatus::Rejected;
                entry.updated_at_unix_ms = now_ms;
                dirty = true;
                pending_audits.push(AuditEventDraft {
                    timestamp_unix_ms: now_ms,
                    kind: AuditEventKind::CommandRejected,
                    run_id: entry.run_id.0.clone(),
                    generation: entry.generation,
                    spec_hash_hex: Some(record.spec_hash_hex.clone()),
                    command_id: Some(entry.command_id.clone()),
                    from_state: Some(record.observed_state),
                    to_state: Some(record.observed_state),
                    detail: "rejected StartPaperRun command failing v1 wire validation".into(),
                });
                continue;
            };

            let ValidatedWorkerAction::StartPaperRun {
                spec,
                authorization_refs,
            } = validated.action
            else {
                continue;
            };

            if validated.spec_hash != record.spec_hash || validated.generation != record.generation
            {
                entry.status = OutboxCommandStatus::Rejected;
                entry.updated_at_unix_ms = now_ms;
                dirty = true;
                pending_audits.push(AuditEventDraft {
                    timestamp_unix_ms: now_ms,
                    kind: AuditEventKind::CommandRejected,
                    run_id: entry.run_id.0.clone(),
                    generation: entry.generation,
                    spec_hash_hex: Some(record.spec_hash_hex.clone()),
                    command_id: Some(entry.command_id.clone()),
                    from_state: Some(record.observed_state),
                    to_state: Some(record.observed_state),
                    detail: "rejected StartPaperRun command failing spec_hash/generation fence"
                        .into(),
                });
                continue;
            }

            let previous_state = record.observed_state;
            record.observed_state =
                previous_state
                    .transition(RunState::Configuring)
                    .map_err(|_| ControlError::InvalidStateTransition {
                        run_id: record.run_id.0.clone(),
                        from: previous_state,
                        to: RunState::Configuring,
                    })?;
            record.updated_at_unix_ms = now_ms;
            record.last_command_id = Some(entry.command_id.clone());
            entry.status = OutboxCommandStatus::Acknowledged;
            entry.updated_at_unix_ms = now_ms;
            dirty = true;

            pending_audits.push(AuditEventDraft {
                timestamp_unix_ms: now_ms,
                kind: AuditEventKind::WorkerCommandAcknowledged,
                run_id: record.run_id.0.clone(),
                generation: record.generation,
                spec_hash_hex: Some(record.spec_hash_hex.clone()),
                command_id: Some(entry.command_id.clone()),
                from_state: Some(previous_state),
                to_state: Some(RunState::Configuring),
                detail: "worker claimed fenced StartPaperRun command".into(),
            });
            pending_audits.push(AuditEventDraft {
                timestamp_unix_ms: now_ms,
                kind: AuditEventKind::RunStateTransitioned,
                run_id: record.run_id.0.clone(),
                generation: record.generation,
                spec_hash_hex: Some(record.spec_hash_hex.clone()),
                command_id: Some(entry.command_id.clone()),
                from_state: Some(previous_state),
                to_state: Some(RunState::Configuring),
                detail: "worker transitioned queued -> configuring".into(),
            });

            claimed = Some(ClaimedPaperCommand {
                command_id: validated.command_id,
                idempotency_key: validated.idempotency_key,
                run_id: validated.run_id,
                generation: validated.generation,
                expires_at_unix_ms: validated.expires_at_unix_ms,
                spec_hash: validated.spec_hash,
                spec,
                authorization_refs,
                record: record.clone(),
            });
            break;
        }

        if dirty {
            self.store.save_snapshot(&snapshot)?;
            for draft in pending_audits {
                self.audit.append(draft)?;
            }
        }
        Ok(claimed)
    }

    /// Claims the oldest valid, unexpired, fenced `StartVenueRun` outbox command whose target
    /// [`ExecutionEnvironment`] is included in `allowed_environments`.
    ///
    /// Transitions the run `Queued -> Configuring`, marks the outbox entry `Acknowledged`, and
    /// appends audit records. Commands targeting disallowed environments (such as `Live` on a
    /// simulated-venue worker) remain untouched in the outbox.
    pub fn claim_venue_start(
        &self,
        target_run_id: Option<&RunId>,
        allowed_environments: &[ExecutionEnvironment],
    ) -> Result<Option<ClaimedVenueCommand>, ControlError> {
        if allowed_environments.contains(&ExecutionEnvironment::Live) {
            return Err(ControlError::Rejected(
                "Live runs must be claimed via claim_live_start with verified approval".into(),
            ));
        }
        if allowed_environments.is_empty() {
            return Ok(None);
        }
        let _guard = self.lock()?;
        let mut snapshot = self.store.load_snapshot()?;
        let now_ms = self.clock.now_unix_ms();

        let mut dirty = false;
        let mut pending_audits = Vec::new();
        let mut claimed: Option<ClaimedVenueCommand> = None;

        for entry in &mut snapshot.outbox {
            if entry.status != OutboxCommandStatus::Pending {
                continue;
            }
            if let Some(target) = target_run_id
                && entry.run_id != *target
            {
                continue;
            }
            let OutboxPayload::PaperWorker(ref envelope) = entry.payload else {
                continue;
            };
            let WorkerCommandV1::StartVenueRun {
                execution_environment,
                ..
            } = envelope.command
            else {
                continue;
            };
            if !allowed_environments.contains(&execution_environment) {
                continue;
            }

            if now_ms > envelope.expires_at_unix_ms {
                entry.status = OutboxCommandStatus::Expired;
                entry.updated_at_unix_ms = now_ms;
                dirty = true;
                pending_audits.push(AuditEventDraft {
                    timestamp_unix_ms: now_ms,
                    kind: AuditEventKind::WorkerCommandExpired,
                    run_id: entry.run_id.0.clone(),
                    generation: entry.generation,
                    spec_hash_hex: Some(envelope.spec_hash.to_hex()),
                    command_id: Some(entry.command_id.clone()),
                    from_state: None,
                    to_state: None,
                    detail: "expired pending StartVenueRun command before worker claim".into(),
                });
                continue;
            }

            let Some(record) = snapshot.runs.get_mut(&entry.run_id.0) else {
                entry.status = OutboxCommandStatus::Rejected;
                entry.updated_at_unix_ms = now_ms;
                dirty = true;
                pending_audits.push(AuditEventDraft {
                    timestamp_unix_ms: now_ms,
                    kind: AuditEventKind::CommandRejected,
                    run_id: entry.run_id.0.clone(),
                    generation: entry.generation,
                    spec_hash_hex: Some(envelope.spec_hash.to_hex()),
                    command_id: Some(entry.command_id.clone()),
                    from_state: None,
                    to_state: None,
                    detail: "rejected StartVenueRun command for missing run record".into(),
                });
                continue;
            };

            if record.generation != entry.generation
                || record.desired_state != DesiredRunState::Running
                || record.observed_state != RunState::Queued
            {
                entry.status = OutboxCommandStatus::Rejected;
                entry.updated_at_unix_ms = now_ms;
                dirty = true;
                pending_audits.push(AuditEventDraft {
                    timestamp_unix_ms: now_ms,
                    kind: AuditEventKind::CommandRejected,
                    run_id: entry.run_id.0.clone(),
                    generation: entry.generation,
                    spec_hash_hex: Some(record.spec_hash_hex.clone()),
                    command_id: Some(entry.command_id.clone()),
                    from_state: Some(record.observed_state),
                    to_state: Some(record.observed_state),
                    detail: "rejected StartVenueRun command superseded by generation or stop state"
                        .into(),
                });
                continue;
            }

            let Ok(validated) = map_worker_command_envelope_v1((**envelope).clone()) else {
                entry.status = OutboxCommandStatus::Rejected;
                entry.updated_at_unix_ms = now_ms;
                dirty = true;
                pending_audits.push(AuditEventDraft {
                    timestamp_unix_ms: now_ms,
                    kind: AuditEventKind::CommandRejected,
                    run_id: entry.run_id.0.clone(),
                    generation: entry.generation,
                    spec_hash_hex: Some(record.spec_hash_hex.clone()),
                    command_id: Some(entry.command_id.clone()),
                    from_state: Some(record.observed_state),
                    to_state: Some(record.observed_state),
                    detail: "rejected StartVenueRun command failing v1 wire validation".into(),
                });
                continue;
            };

            let ValidatedWorkerAction::StartVenueRun {
                spec,
                execution_environment,
                authorization_refs,
                live_approval_ref,
            } = validated.action
            else {
                continue;
            };

            if validated.spec_hash != record.spec_hash || validated.generation != record.generation
            {
                entry.status = OutboxCommandStatus::Rejected;
                entry.updated_at_unix_ms = now_ms;
                dirty = true;
                pending_audits.push(AuditEventDraft {
                    timestamp_unix_ms: now_ms,
                    kind: AuditEventKind::CommandRejected,
                    run_id: entry.run_id.0.clone(),
                    generation: entry.generation,
                    spec_hash_hex: Some(record.spec_hash_hex.clone()),
                    command_id: Some(entry.command_id.clone()),
                    from_state: Some(record.observed_state),
                    to_state: Some(record.observed_state),
                    detail: "rejected StartVenueRun command failing spec_hash/generation fence"
                        .into(),
                });
                continue;
            }

            let previous_state = record.observed_state;
            record.observed_state =
                previous_state
                    .transition(RunState::Configuring)
                    .map_err(|_| ControlError::InvalidStateTransition {
                        run_id: record.run_id.0.clone(),
                        from: previous_state,
                        to: RunState::Configuring,
                    })?;
            record.updated_at_unix_ms = now_ms;
            record.last_command_id = Some(entry.command_id.clone());
            entry.status = OutboxCommandStatus::Acknowledged;
            entry.updated_at_unix_ms = now_ms;
            dirty = true;

            pending_audits.push(AuditEventDraft {
                timestamp_unix_ms: now_ms,
                kind: AuditEventKind::WorkerCommandAcknowledged,
                run_id: record.run_id.0.clone(),
                generation: record.generation,
                spec_hash_hex: Some(record.spec_hash_hex.clone()),
                command_id: Some(entry.command_id.clone()),
                from_state: Some(previous_state),
                to_state: Some(RunState::Configuring),
                detail: format!(
                    "worker claimed fenced StartVenueRun ({}) command",
                    execution_environment.as_str()
                ),
            });
            pending_audits.push(AuditEventDraft {
                timestamp_unix_ms: now_ms,
                kind: AuditEventKind::RunStateTransitioned,
                run_id: record.run_id.0.clone(),
                generation: record.generation,
                spec_hash_hex: Some(record.spec_hash_hex.clone()),
                command_id: Some(entry.command_id.clone()),
                from_state: Some(previous_state),
                to_state: Some(RunState::Configuring),
                detail: "worker transitioned queued -> configuring".into(),
            });

            claimed = Some(ClaimedVenueCommand {
                command_id: validated.command_id,
                run_id: validated.run_id,
                generation: validated.generation,
                spec_hash: validated.spec_hash,
                spec,
                execution_environment,
                authorization_refs,
                live_approval_ref,
            });
            break;
        }

        if dirty {
            self.store.save_snapshot(&snapshot)?;
            for draft in pending_audits {
                self.audit.append(draft)?;
            }
        }
        Ok(claimed)
    }

    /// Claims the oldest valid pending `StartVenueRun (Live)` command, re-verifying that the
    /// bound [`LiveApprovalRecordV1`] is still present, exact, and unexpired at claim time.
    pub fn claim_live_start(
        &self,
        target_run_id: Option<&RunId>,
    ) -> Result<Option<ClaimedLiveCommand>, ControlError> {
        let _guard = self.lock()?;
        let mut snapshot = self.store.load_snapshot()?;
        let now_ms = self.clock.now_unix_ms();
        let mut dirty = false;
        let mut pending_audits = Vec::new();
        let mut claimed = None;

        for entry in &mut snapshot.outbox {
            if entry.status != OutboxCommandStatus::Pending {
                continue;
            }
            if let Some(target) = target_run_id
                && entry.run_id != *target
            {
                continue;
            }
            let OutboxPayload::PaperWorker(ref envelope) = entry.payload else {
                continue;
            };
            let WorkerCommandV1::StartVenueRun {
                execution_environment: ExecutionEnvironment::Live,
                ..
            } = envelope.command
            else {
                continue;
            };

            if now_ms > envelope.expires_at_unix_ms {
                entry.status = OutboxCommandStatus::Expired;
                entry.updated_at_unix_ms = now_ms;
                dirty = true;
                pending_audits.push(AuditEventDraft {
                    timestamp_unix_ms: now_ms,
                    kind: AuditEventKind::WorkerCommandExpired,
                    run_id: entry.run_id.0.clone(),
                    generation: entry.generation,
                    spec_hash_hex: Some(envelope.spec_hash.to_hex()),
                    command_id: Some(entry.command_id.clone()),
                    from_state: None,
                    to_state: None,
                    detail: "expired pending Live StartVenueRun command before worker claim".into(),
                });
                continue;
            }

            let Some(record) = snapshot.runs.get_mut(&entry.run_id.0) else {
                entry.status = OutboxCommandStatus::Rejected;
                entry.updated_at_unix_ms = now_ms;
                dirty = true;
                continue;
            };

            let validated = match map_worker_command_envelope_v1((**envelope).clone()) {
                Ok(validated) => validated,
                Err(_) => {
                    entry.status = OutboxCommandStatus::Rejected;
                    entry.updated_at_unix_ms = now_ms;
                    dirty = true;
                    continue;
                }
            };
            let ValidatedWorkerAction::StartVenueRun {
                spec,
                execution_environment: ExecutionEnvironment::Live,
                authorization_refs,
                live_approval_ref: Some(approval_ref),
            } = validated.action
            else {
                entry.status = OutboxCommandStatus::Rejected;
                entry.updated_at_unix_ms = now_ms;
                dirty = true;
                continue;
            };

            if record.kind != RunKind::Trading
                || record.trading_profile != TradingProfile::Live
                || record.generation != entry.generation
                || record.desired_state != DesiredRunState::Running
                || record.observed_state != RunState::Queued
                || validated.spec_hash != record.spec_hash
            {
                entry.status = OutboxCommandStatus::Rejected;
                entry.updated_at_unix_ms = now_ms;
                dirty = true;
                pending_audits.push(AuditEventDraft {
                    timestamp_unix_ms: now_ms,
                    kind: AuditEventKind::CommandRejected,
                    run_id: entry.run_id.0.clone(),
                    generation: entry.generation,
                    spec_hash_hex: Some(record.spec_hash_hex.clone()),
                    command_id: Some(entry.command_id.clone()),
                    from_state: Some(record.observed_state),
                    to_state: Some(record.observed_state),
                    detail: "rejected Live StartVenueRun failing generation/hash/state fence"
                        .into(),
                });
                continue;
            }

            let Some(approval) = snapshot.approvals.get(&approval_ref.0).cloned() else {
                entry.status = OutboxCommandStatus::Rejected;
                entry.updated_at_unix_ms = now_ms;
                dirty = true;
                pending_audits.push(AuditEventDraft {
                    timestamp_unix_ms: now_ms,
                    kind: AuditEventKind::LiveRunApprovalRejected,
                    run_id: record.run_id.0.clone(),
                    generation: record.generation,
                    spec_hash_hex: Some(record.spec_hash_hex.clone()),
                    command_id: Some(entry.command_id.clone()),
                    from_state: Some(record.observed_state),
                    to_state: Some(record.observed_state),
                    detail: "rejected Live claim: approval record missing at claim time".into(),
                });
                continue;
            };
            if let Err(err) = approval.validate_for(
                &record.run_id,
                record.generation,
                record.spec_hash,
                &approval_ref,
                now_ms,
            ) {
                entry.status = OutboxCommandStatus::Rejected;
                entry.updated_at_unix_ms = now_ms;
                dirty = true;
                pending_audits.push(AuditEventDraft {
                    timestamp_unix_ms: now_ms,
                    kind: AuditEventKind::LiveRunApprovalRejected,
                    run_id: record.run_id.0.clone(),
                    generation: record.generation,
                    spec_hash_hex: Some(record.spec_hash_hex.clone()),
                    command_id: Some(entry.command_id.clone()),
                    from_state: Some(record.observed_state),
                    to_state: Some(record.observed_state),
                    detail: format!("rejected Live claim: {err}"),
                });
                continue;
            }

            let previous_state = record.observed_state;
            record.observed_state =
                previous_state
                    .transition(RunState::Configuring)
                    .map_err(|_| ControlError::InvalidStateTransition {
                        run_id: record.run_id.0.clone(),
                        from: previous_state,
                        to: RunState::Configuring,
                    })?;
            record.updated_at_unix_ms = now_ms;
            record.last_command_id = Some(entry.command_id.clone());
            entry.status = OutboxCommandStatus::Acknowledged;
            entry.updated_at_unix_ms = now_ms;
            dirty = true;

            pending_audits.push(AuditEventDraft {
                timestamp_unix_ms: now_ms,
                kind: AuditEventKind::WorkerCommandAcknowledged,
                run_id: record.run_id.0.clone(),
                generation: record.generation,
                spec_hash_hex: Some(record.spec_hash_hex.clone()),
                command_id: Some(entry.command_id.clone()),
                from_state: Some(previous_state),
                to_state: Some(RunState::Configuring),
                detail: "live worker claimed approved StartVenueRun (live) command".into(),
            });

            claimed = Some(ClaimedLiveCommand {
                command: ClaimedVenueCommand {
                    command_id: validated.command_id,
                    run_id: validated.run_id,
                    generation: validated.generation,
                    spec_hash: validated.spec_hash,
                    spec,
                    execution_environment: ExecutionEnvironment::Live,
                    authorization_refs,
                    live_approval_ref: Some(approval_ref),
                },
                approval,
            });
            break;
        }

        if dirty {
            self.store.save_snapshot(&snapshot)?;
            for draft in pending_audits {
                self.audit.append(draft)?;
            }
        }
        Ok(claimed)
    }

    /// Claims the oldest valid pending `BacktestJobCommandV1` outbox command (optionally scoped to
    /// a specific `run_id`), enforcing expiration, generation fencing, desired state, and
    /// `spec_hash` integrity before transitioning `Queued -> Configuring`.
    pub fn claim_backtest_job(
        &self,
        target_run_id: Option<&RunId>,
    ) -> Result<Option<ClaimedBacktestJob>, ControlError> {
        let _guard = self.lock()?;
        let mut snapshot = self.store.load_snapshot()?;
        let now_ms = self.clock.now_unix_ms();
        let mut dirty = false;
        let mut pending_audits = Vec::new();
        let mut claimed = None;

        for entry in &mut snapshot.outbox {
            if entry.status != OutboxCommandStatus::Pending {
                continue;
            }
            if let Some(target) = target_run_id
                && entry.run_id != *target
            {
                continue;
            }
            let OutboxPayload::BacktestJob(ref job) = entry.payload else {
                continue;
            };

            if now_ms > job.expires_at_unix_ms {
                entry.status = OutboxCommandStatus::Expired;
                entry.updated_at_unix_ms = now_ms;
                dirty = true;
                pending_audits.push(AuditEventDraft {
                    timestamp_unix_ms: now_ms,
                    kind: AuditEventKind::WorkerCommandExpired,
                    run_id: entry.run_id.0.clone(),
                    generation: entry.generation,
                    spec_hash_hex: Some(job.spec_hash.to_hex()),
                    command_id: Some(entry.command_id.clone()),
                    from_state: None,
                    to_state: None,
                    detail: "expired pending BacktestJob command before worker claim".into(),
                });
                continue;
            }

            let Some(record) = snapshot.runs.get_mut(&entry.run_id.0) else {
                entry.status = OutboxCommandStatus::Rejected;
                entry.updated_at_unix_ms = now_ms;
                dirty = true;
                pending_audits.push(AuditEventDraft {
                    timestamp_unix_ms: now_ms,
                    kind: AuditEventKind::CommandRejected,
                    run_id: entry.run_id.0.clone(),
                    generation: entry.generation,
                    spec_hash_hex: Some(job.spec_hash.to_hex()),
                    command_id: Some(entry.command_id.clone()),
                    from_state: None,
                    to_state: None,
                    detail: "rejected BacktestJob command for missing run record".into(),
                });
                continue;
            };

            if record.kind != RunKind::Backtest
                || record.generation != entry.generation
                || record.desired_state != DesiredRunState::Running
                || record.observed_state != RunState::Queued
                || job.spec_hash != record.spec_hash
            {
                entry.status = OutboxCommandStatus::Rejected;
                entry.updated_at_unix_ms = now_ms;
                dirty = true;
                pending_audits.push(AuditEventDraft {
                    timestamp_unix_ms: now_ms,
                    kind: AuditEventKind::CommandRejected,
                    run_id: entry.run_id.0.clone(),
                    generation: entry.generation,
                    spec_hash_hex: Some(record.spec_hash_hex.clone()),
                    command_id: Some(entry.command_id.clone()),
                    from_state: Some(record.observed_state),
                    to_state: Some(record.observed_state),
                    detail: "rejected BacktestJob command superseded by generation, hash, or stop"
                        .into(),
                });
                continue;
            }

            let StoredRunSpec::Backtest(ref spec) = record.spec else {
                entry.status = OutboxCommandStatus::Rejected;
                entry.updated_at_unix_ms = now_ms;
                dirty = true;
                pending_audits.push(AuditEventDraft {
                    timestamp_unix_ms: now_ms,
                    kind: AuditEventKind::CommandRejected,
                    run_id: entry.run_id.0.clone(),
                    generation: entry.generation,
                    spec_hash_hex: Some(record.spec_hash_hex.clone()),
                    command_id: Some(entry.command_id.clone()),
                    from_state: Some(record.observed_state),
                    to_state: Some(record.observed_state),
                    detail: "rejected BacktestJob command with mismatched stored spec kind".into(),
                });
                continue;
            };

            if validate_backtest_static(spec).is_err()
                || canonical_backtest_spec_hash(spec) != job.spec_hash
            {
                entry.status = OutboxCommandStatus::Rejected;
                entry.updated_at_unix_ms = now_ms;
                dirty = true;
                pending_audits.push(AuditEventDraft {
                    timestamp_unix_ms: now_ms,
                    kind: AuditEventKind::CommandRejected,
                    run_id: entry.run_id.0.clone(),
                    generation: entry.generation,
                    spec_hash_hex: Some(record.spec_hash_hex.clone()),
                    command_id: Some(entry.command_id.clone()),
                    from_state: Some(record.observed_state),
                    to_state: Some(record.observed_state),
                    detail: "rejected BacktestJob command failing spec hash re-verification".into(),
                });
                continue;
            }

            let previous_state = record.observed_state;
            record.observed_state =
                previous_state
                    .transition(RunState::Configuring)
                    .map_err(|_| ControlError::InvalidStateTransition {
                        run_id: record.run_id.0.clone(),
                        from: previous_state,
                        to: RunState::Configuring,
                    })?;
            record.updated_at_unix_ms = now_ms;
            record.last_command_id = Some(entry.command_id.clone());
            entry.status = OutboxCommandStatus::Acknowledged;
            entry.updated_at_unix_ms = now_ms;
            dirty = true;

            pending_audits.push(AuditEventDraft {
                timestamp_unix_ms: now_ms,
                kind: AuditEventKind::WorkerCommandAcknowledged,
                run_id: record.run_id.0.clone(),
                generation: record.generation,
                spec_hash_hex: Some(record.spec_hash_hex.clone()),
                command_id: Some(entry.command_id.clone()),
                from_state: Some(previous_state),
                to_state: Some(RunState::Configuring),
                detail: "worker claimed fenced BacktestJob command".into(),
            });
            pending_audits.push(AuditEventDraft {
                timestamp_unix_ms: now_ms,
                kind: AuditEventKind::RunStateTransitioned,
                run_id: record.run_id.0.clone(),
                generation: record.generation,
                spec_hash_hex: Some(record.spec_hash_hex.clone()),
                command_id: Some(entry.command_id.clone()),
                from_state: Some(previous_state),
                to_state: Some(RunState::Configuring),
                detail: "worker transitioned queued -> configuring".into(),
            });

            claimed = Some(ClaimedBacktestJob {
                command_id: job.command_id.clone(),
                idempotency_key: job.idempotency_key.clone(),
                run_id: record.run_id.clone(),
                generation: record.generation,
                expires_at_unix_ms: job.expires_at_unix_ms,
                spec_hash: job.spec_hash,
                data_base_dir: job.data_base_dir.clone(),
                spec: spec.clone(),
                record: record.clone(),
            });
            break;
        }

        if dirty {
            self.store.save_snapshot(&snapshot)?;
            for draft in pending_audits {
                self.audit.append(draft)?;
            }
        }
        Ok(claimed)
    }

    /// Polls for a fenced stop request targeting `(run_id, generation)`.
    /// Returns `Err(ControlError::StaleGeneration)` if the run has already moved to another
    /// generation so a stale worker immediately fences itself off.
    pub fn poll_stop_command(
        &self,
        run_id: &RunId,
        generation: u64,
    ) -> Result<Option<ClaimedStopCommand>, ControlError> {
        let _guard = self.lock()?;
        let mut snapshot = self.store.load_snapshot()?;
        let now_ms = self.clock.now_unix_ms();

        let Some(existing) = snapshot.runs.get(&run_id.0).cloned() else {
            return Err(ControlError::RunNotFound {
                run_id: run_id.0.clone(),
            });
        };
        if existing.generation != generation {
            return Err(ControlError::StaleGeneration {
                run_id: existing.run_id.0,
                expected: existing.generation,
                got: generation,
            });
        }

        let mut dirty = false;
        let mut pending_audits = Vec::new();
        let mut claimed_stop: Option<ClaimedStopCommand> = None;

        for entry in &mut snapshot.outbox {
            if entry.status != OutboxCommandStatus::Pending
                || entry.run_id != *run_id
                || entry.generation != generation
            {
                continue;
            }
            let OutboxPayload::PaperWorker(ref envelope) = entry.payload else {
                continue;
            };
            let WorkerCommandV1::StopRun { stop_policy } = envelope.command else {
                continue;
            };

            if now_ms > envelope.expires_at_unix_ms {
                entry.status = OutboxCommandStatus::Expired;
                entry.updated_at_unix_ms = now_ms;
                dirty = true;
                pending_audits.push(AuditEventDraft {
                    timestamp_unix_ms: now_ms,
                    kind: AuditEventKind::WorkerCommandExpired,
                    run_id: run_id.0.clone(),
                    generation,
                    spec_hash_hex: Some(existing.spec_hash_hex.clone()),
                    command_id: Some(entry.command_id.clone()),
                    from_state: Some(existing.observed_state),
                    to_state: Some(existing.observed_state),
                    detail: "expired pending StopRun envelope".into(),
                });
                continue;
            }

            if map_worker_command_envelope_v1((**envelope).clone()).is_err()
                || envelope.spec_hash != existing.spec_hash
            {
                entry.status = OutboxCommandStatus::Rejected;
                entry.updated_at_unix_ms = now_ms;
                dirty = true;
                pending_audits.push(AuditEventDraft {
                    timestamp_unix_ms: now_ms,
                    kind: AuditEventKind::CommandRejected,
                    run_id: run_id.0.clone(),
                    generation,
                    spec_hash_hex: Some(existing.spec_hash_hex.clone()),
                    command_id: Some(entry.command_id.clone()),
                    from_state: Some(existing.observed_state),
                    to_state: Some(existing.observed_state),
                    detail: "rejected StopRun envelope failing v1 wire or spec_hash check".into(),
                });
                continue;
            }

            entry.status = OutboxCommandStatus::Acknowledged;
            entry.updated_at_unix_ms = now_ms;
            dirty = true;
            pending_audits.push(AuditEventDraft {
                timestamp_unix_ms: now_ms,
                kind: AuditEventKind::WorkerCommandAcknowledged,
                run_id: run_id.0.clone(),
                generation,
                spec_hash_hex: Some(existing.spec_hash_hex.clone()),
                command_id: Some(entry.command_id.clone()),
                from_state: Some(existing.observed_state),
                to_state: Some(existing.observed_state),
                detail: "worker acknowledged fenced StopRun command".into(),
            });
            claimed_stop = Some(ClaimedStopCommand {
                command_id: Some(entry.command_id.clone()),
                run_id: run_id.clone(),
                generation,
                stop_policy,
            });
            break;
        }

        if claimed_stop.is_none()
            && existing.desired_state == DesiredRunState::Stopped
            && !existing.observed_state.is_terminal()
        {
            claimed_stop = Some(ClaimedStopCommand {
                command_id: existing.last_command_id.clone(),
                run_id: run_id.clone(),
                generation,
                stop_policy: existing.stop_policy.unwrap_or(WorkerStopPolicyV1::Graceful),
            });
        }

        if let Some(ref stop) = claimed_stop
            && let Some(record) = snapshot.runs.get_mut(&run_id.0)
            && !record.observed_state.is_terminal()
            && record.observed_state != RunState::Draining
        {
            let previous_state = record.observed_state;
            let next_state = match previous_state {
                RunState::StopRequested => previous_state.transition(RunState::Draining),
                other => other
                    .transition(RunState::StopRequested)
                    .and_then(|state| state.transition(RunState::Draining)),
            };
            if let Ok(draining) = next_state {
                record.observed_state = draining;
                record.updated_at_unix_ms = now_ms;
                dirty = true;
                pending_audits.push(AuditEventDraft {
                    timestamp_unix_ms: now_ms,
                    kind: AuditEventKind::RunStateTransitioned,
                    run_id: record.run_id.0.clone(),
                    generation,
                    spec_hash_hex: Some(record.spec_hash_hex.clone()),
                    command_id: stop.command_id.clone(),
                    from_state: Some(previous_state),
                    to_state: Some(draining),
                    detail: "worker entered draining after fenced stop".into(),
                });
            }
        }

        if dirty {
            self.store.save_snapshot(&snapshot)?;
            for draft in pending_audits {
                self.audit.append(draft)?;
            }
        }

        Ok(claimed_stop)
    }

    /// Marks an outbox command acknowledged using generation fencing.
    pub fn acknowledge_command(
        &self,
        command_id: &str,
        generation: u64,
    ) -> Result<CommandOutboxEntry, ControlError> {
        let _guard = self.lock()?;
        let mut snapshot = self.store.load_snapshot()?;
        let now_ms = self.clock.now_unix_ms();

        let Some(entry) = snapshot
            .outbox
            .iter_mut()
            .find(|candidate| candidate.command_id == command_id)
        else {
            return Err(ControlError::Rejected(format!(
                "outbox command not found: {command_id}"
            )));
        };
        if entry.generation != generation {
            let run_id = entry.run_id.0.clone();
            let expected = entry.generation;
            self.append_rejection(
                now_ms,
                &run_id,
                generation,
                None,
                Some(command_id),
                "stale generation on command acknowledgement",
            )?;
            return Err(ControlError::StaleGeneration {
                run_id,
                expected,
                got: generation,
            });
        }
        entry.status = OutboxCommandStatus::Acknowledged;
        entry.updated_at_unix_ms = now_ms;
        let cloned = entry.clone();

        self.store.save_snapshot(&snapshot)?;
        self.audit.append(AuditEventDraft {
            timestamp_unix_ms: now_ms,
            kind: AuditEventKind::WorkerCommandAcknowledged,
            run_id: cloned.run_id.0.clone(),
            generation: cloned.generation,
            spec_hash_hex: snapshot
                .runs
                .get(&cloned.run_id.0)
                .map(|record| record.spec_hash_hex.clone()),
            command_id: Some(cloned.command_id.clone()),
            from_state: None,
            to_state: None,
            detail: "worker command acknowledged".into(),
        })?;

        Ok(cloned)
    }

    /// Acquires or renews an exclusive worker heartbeat lease for `(run_id, generation)`,
    /// rejecting stale generations, mismatched `spec_hash`, terminal runs, or concurrent active
    /// leases held by another worker instance.
    pub fn record_worker_heartbeat(
        &self,
        command: WorkerHeartbeatCommand,
    ) -> Result<WorkerHeartbeatResult, ControlError> {
        let worker_instance_id = command.worker_instance_id.trim().to_owned();
        if worker_instance_id.is_empty()
            || worker_instance_id.len() > 128
            || worker_instance_id
                .chars()
                .any(|ch| ch.is_control() || ch.is_whitespace())
        {
            return Err(ControlError::Rejected(
                "worker_instance_id must be 1..=128 printable non-whitespace characters".into(),
            ));
        }
        let lease_ttl_ms = command.lease_ttl_ms.unwrap_or(DEFAULT_WORKER_LEASE_TTL_MS);
        if !(MIN_WORKER_LEASE_TTL_MS..=MAX_WORKER_LEASE_TTL_MS).contains(&lease_ttl_ms) {
            return Err(ControlError::Rejected(format!(
                "lease_ttl_ms must be within {MIN_WORKER_LEASE_TTL_MS}..={MAX_WORKER_LEASE_TTL_MS}"
            )));
        }

        let _guard = self.lock()?;
        let mut snapshot = self.store.load_snapshot()?;
        let now_ms = self.clock.now_unix_ms();

        let Some(existing) = snapshot.runs.get(&command.run_id.0).cloned() else {
            return Err(ControlError::RunNotFound {
                run_id: command.run_id.0,
            });
        };
        if command.generation != existing.generation {
            self.append_rejection(
                now_ms,
                &existing.run_id.0,
                command.generation,
                Some(&existing.spec_hash_hex),
                None,
                "stale generation on worker heartbeat",
            )?;
            return Err(ControlError::StaleGeneration {
                run_id: existing.run_id.0,
                expected: existing.generation,
                got: command.generation,
            });
        }
        if command.spec_hash != existing.spec_hash {
            self.append_rejection(
                now_ms,
                &existing.run_id.0,
                command.generation,
                Some(&existing.spec_hash_hex),
                None,
                "spec hash mismatch on worker heartbeat",
            )?;
            return Err(ControlError::SpecHashMismatch {
                run_id: existing.run_id.0,
            });
        }
        if existing.observed_state.is_terminal() {
            return Err(ControlError::InvalidStateTransition {
                run_id: existing.run_id.0,
                from: existing.observed_state,
                to: existing.observed_state,
            });
        }

        let mut acquired_new_lease = false;
        let acquired_at_unix_ms = match existing.worker_lease.as_ref() {
            Some(current)
                if current.generation == existing.generation
                    && current.worker_instance_id == worker_instance_id =>
            {
                current.acquired_at_unix_ms
            }
            Some(current)
                if current.generation == existing.generation && !current.is_expired_at(now_ms) =>
            {
                let holder = current.worker_instance_id.clone();
                self.append_rejection(
                    now_ms,
                    &existing.run_id.0,
                    command.generation,
                    Some(&existing.spec_hash_hex),
                    None,
                    &format!("worker lease conflict: active holder is {holder}"),
                )?;
                return Err(ControlError::WorkerLeaseConflict {
                    run_id: existing.run_id.0,
                    holder,
                });
            }
            _ => {
                acquired_new_lease = true;
                now_ms
            }
        };

        let lease = WorkerLeaseV1 {
            run_id: existing.run_id.clone(),
            generation: existing.generation,
            worker_instance_id: worker_instance_id.clone(),
            acquired_at_unix_ms,
            heartbeat_at_unix_ms: now_ms,
            lease_ttl_ms,
        };

        let mut updated = existing;
        let previous_state = updated.observed_state;
        let recovered_from_degraded = updated.observed_state == RunState::Degraded
            && updated.worker_lease_expired
            && updated.desired_state == DesiredRunState::Running;
        if recovered_from_degraded {
            updated.observed_state = RunState::Running;
        }
        updated.worker_lease = Some(lease.clone());
        updated.worker_lease_expired = false;
        updated.updated_at_unix_ms = now_ms;

        let mut new_fill_count = 0usize;
        let mut total_fills_observed = 0u64;
        if let Some(telemetry) = command.telemetry {
            if telemetry.run_id != updated.run_id
                || telemetry.generation != updated.generation
                || telemetry.spec_hash != updated.spec_hash
            {
                return Err(ControlError::SpecHashMismatch {
                    run_id: updated.run_id.0,
                });
            }
            new_fill_count = telemetry.new_fills.len();
            total_fills_observed = telemetry.fills_observed;
            for order in telemetry.new_orders {
                self.telemetry.append_order(
                    now_ms,
                    &updated.run_id.0,
                    updated.generation,
                    &updated.spec_hash_hex,
                    order,
                )?;
            }
            for fill in telemetry.new_fills {
                self.telemetry.append_fill(
                    now_ms,
                    &updated.run_id.0,
                    updated.generation,
                    &updated.spec_hash_hex,
                    fill,
                )?;
            }
            updated.telemetry = Some(ControlTelemetrySummary {
                quotes_received: telemetry.quotes_received,
                trades_received: telemetry.trades_received,
                bars_received: telemetry.bars_received,
                orders_submitted: telemetry.orders_submitted,
                orders_accepted: telemetry.orders_accepted,
                orders_rejected: telemetry.orders_rejected,
                orders_canceled: telemetry.orders_canceled,
                fills_observed: telemetry.fills_observed,
                last_quote_bid: telemetry.last_quote_bid,
                last_quote_ask: telemetry.last_quote_ask,
                last_trade_price: telemetry.last_trade_price,
                last_bar_close: telemetry.last_bar_close,
                last_market_data_ts_ns: telemetry.last_market_data_ts_ns,
                account: telemetry.account,
                positions: telemetry.positions,
                strategy_paused: telemetry.strategy_paused,
                risk_kill_switch_tripped: telemetry.risk_kill_switch_tripped,
                risk_denials: telemetry.risk_denials,
                strategy_metrics: telemetry.strategy_metrics,
                updated_at_unix_ms: now_ms,
            });
        }

        let stop_requested = updated.desired_state == DesiredRunState::Stopped
            || matches!(
                updated.observed_state,
                RunState::StopRequested | RunState::Draining
            );
        let pending_runtime_commands = snapshot
            .outbox
            .iter()
            .filter(|entry| {
                entry.run_id == updated.run_id
                    && entry.generation == updated.generation
                    && entry.status == OutboxCommandStatus::Pending
                    && matches!(
                        &entry.payload,
                        OutboxPayload::PaperWorker(envelope)
                            if envelope.expires_at_unix_ms > now_ms
                                && matches!(
                                    envelope.command,
                                    WorkerCommandV1::PauseStrategy
                                        | WorkerCommandV1::ResumeStrategy
                                        | WorkerCommandV1::CancelOpenOrders
                                        | WorkerCommandV1::FlattenPositions
                                        | WorkerCommandV1::FlattenUnhedged
                                )
                    )
            })
            .count();

        let observed_state = updated.observed_state;
        snapshot
            .runs
            .insert(updated.run_id.0.clone(), updated.clone());
        self.store.save_snapshot(&snapshot)?;

        if acquired_new_lease {
            self.audit.append(AuditEventDraft {
                timestamp_unix_ms: now_ms,
                kind: AuditEventKind::WorkerLeaseAcquired,
                run_id: updated.run_id.0.clone(),
                generation: updated.generation,
                spec_hash_hex: Some(updated.spec_hash_hex.clone()),
                command_id: updated.last_command_id.clone(),
                from_state: Some(previous_state),
                to_state: Some(observed_state),
                detail: format!(
                    "worker lease acquired by {worker_instance_id} (ttl_ms={lease_ttl_ms})"
                ),
            })?;
        }
        if recovered_from_degraded {
            self.audit.append(AuditEventDraft {
                timestamp_unix_ms: now_ms,
                kind: AuditEventKind::RunStateTransitioned,
                run_id: updated.run_id.0.clone(),
                generation: updated.generation,
                spec_hash_hex: Some(updated.spec_hash_hex.clone()),
                command_id: updated.last_command_id.clone(),
                from_state: Some(previous_state),
                to_state: Some(observed_state),
                detail: format!(
                    "worker lease renewed by {worker_instance_id}; recovered degraded -> running"
                ),
            })?;
        }
        if new_fill_count > 0 {
            self.audit.append(AuditEventDraft {
                timestamp_unix_ms: now_ms,
                kind: AuditEventKind::PaperFillsRecorded,
                run_id: updated.run_id.0.clone(),
                generation: updated.generation,
                spec_hash_hex: Some(updated.spec_hash_hex.clone()),
                command_id: updated.last_command_id.clone(),
                from_state: Some(observed_state),
                to_state: Some(observed_state),
                detail: format!(
                    "recorded {new_fill_count} Paper fill(s) (total_fills={total_fills_observed})"
                ),
            })?;
        }

        Ok(WorkerHeartbeatResult {
            run_id: updated.run_id,
            generation: updated.generation,
            lease,
            observed_state,
            stop_requested,
            pending_runtime_commands,
        })
    }

    /// Evaluates active runs whose worker heartbeat lease has expired, transitioning them to
    /// [`RunState::Degraded`] with `worker_lease_expired = true` and recording an audit event.
    pub fn reconcile_expired_leases(&self) -> Result<Vec<RunId>, ControlError> {
        let _guard = self.lock()?;
        let mut snapshot = self.store.load_snapshot()?;
        let now_ms = self.clock.now_unix_ms();
        let (expired_ids, pending_audits) = expire_leases_in_snapshot(&mut snapshot, now_ms);
        if !expired_ids.is_empty() {
            self.store.save_snapshot(&snapshot)?;
            for draft in pending_audits {
                self.audit.append(draft)?;
            }
        }
        Ok(expired_ids)
    }

    pub fn get_run(&self, run_id: &RunId) -> Result<RunRecord, ControlError> {
        let _guard = self.lock()?;
        let mut snapshot = self.store.load_snapshot()?;
        let now_ms = self.clock.now_unix_ms();
        if let Some(record) = snapshot.runs.get_mut(&run_id.0)
            && let Some(audit) = expire_lease_on_record(record, now_ms)
        {
            let cloned = record.clone();
            self.store.save_snapshot(&snapshot)?;
            self.audit.append(audit)?;
            return Ok(cloned);
        }
        snapshot
            .runs
            .get(&run_id.0)
            .cloned()
            .ok_or_else(|| ControlError::RunNotFound {
                run_id: run_id.0.clone(),
            })
    }

    pub fn list_runs(&self) -> Result<Vec<RunRecord>, ControlError> {
        let _guard = self.lock()?;
        let mut snapshot = self.store.load_snapshot()?;
        let now_ms = self.clock.now_unix_ms();
        let (expired_ids, pending_audits) = expire_leases_in_snapshot(&mut snapshot, now_ms);
        if !expired_ids.is_empty() {
            self.store.save_snapshot(&snapshot)?;
            for draft in pending_audits {
                self.audit.append(draft)?;
            }
        }
        Ok(snapshot.runs.into_values().collect())
    }

    pub fn list_outbox(
        &self,
        run_id: Option<&RunId>,
        pending_only: bool,
    ) -> Result<Vec<CommandOutboxEntry>, ControlError> {
        let _guard = self.lock()?;
        let snapshot = self.store.load_snapshot()?;
        Ok(snapshot
            .outbox
            .into_iter()
            .filter(|entry| run_id.is_none_or(|target| &entry.run_id == target))
            .filter(|entry| !pending_only || entry.status == OutboxCommandStatus::Pending)
            .collect())
    }

    pub fn list_audit(&self, query: &AuditQuery) -> Result<Vec<AuditEventV1>, ControlError> {
        let _guard = self.lock()?;
        self.audit.list(query)
    }

    /// Projects generation- and `spec_hash`-fenced Paper runtime telemetry (latest market-data,
    /// order, fill, account equity, and position snapshot plus append-only order/fill deltas).
    pub fn record_paper_telemetry(
        &self,
        update: PaperTelemetryProjection,
    ) -> Result<RunRecord, ControlError> {
        let _guard = self.lock()?;
        let mut snapshot = self.store.load_snapshot()?;
        let now_ms = self.clock.now_unix_ms();

        let Some(existing) = snapshot.runs.get(&update.run_id.0).cloned() else {
            return Err(ControlError::RunNotFound {
                run_id: update.run_id.0,
            });
        };
        if existing.kind != RunKind::Trading {
            return Err(ControlError::Rejected(
                "cannot record Paper telemetry on a non-trading run".into(),
            ));
        }
        if update.generation != existing.generation {
            self.append_rejection(
                now_ms,
                &existing.run_id.0,
                update.generation,
                Some(&existing.spec_hash_hex),
                None,
                "stale generation on Paper telemetry projection",
            )?;
            return Err(ControlError::StaleGeneration {
                run_id: existing.run_id.0,
                expected: existing.generation,
                got: update.generation,
            });
        }
        if update.spec_hash != existing.spec_hash {
            self.append_rejection(
                now_ms,
                &existing.run_id.0,
                update.generation,
                Some(&existing.spec_hash_hex),
                None,
                "spec hash mismatch on Paper telemetry projection",
            )?;
            return Err(ControlError::SpecHashMismatch {
                run_id: existing.run_id.0,
            });
        }

        let new_fill_count = update.new_fills.len();
        for order in update.new_orders {
            self.telemetry.append_order(
                now_ms,
                &existing.run_id.0,
                existing.generation,
                &existing.spec_hash_hex,
                order,
            )?;
        }
        for fill in update.new_fills {
            self.telemetry.append_fill(
                now_ms,
                &existing.run_id.0,
                existing.generation,
                &existing.spec_hash_hex,
                fill,
            )?;
        }

        let equity_sample_input =
            extract_equity_sample_input(update.account.as_ref(), &update.positions);

        let mut updated = existing;
        updated.updated_at_unix_ms = now_ms;
        updated.telemetry = Some(ControlTelemetrySummary {
            quotes_received: update.quotes_received,
            trades_received: update.trades_received,
            bars_received: update.bars_received,
            orders_submitted: update.orders_submitted,
            orders_accepted: update.orders_accepted,
            orders_rejected: update.orders_rejected,
            orders_canceled: update.orders_canceled,
            fills_observed: update.fills_observed,
            last_quote_bid: update.last_quote_bid,
            last_quote_ask: update.last_quote_ask,
            last_trade_price: update.last_trade_price,
            last_bar_close: update.last_bar_close,
            last_market_data_ts_ns: update.last_market_data_ts_ns,
            account: update.account,
            positions: update.positions,
            strategy_paused: update.strategy_paused,
            risk_kill_switch_tripped: update.risk_kill_switch_tripped,
            risk_denials: update.risk_denials,
            strategy_metrics: update.strategy_metrics,
            updated_at_unix_ms: now_ms,
        });

        snapshot
            .runs
            .insert(updated.run_id.0.clone(), updated.clone());
        self.store.save_snapshot(&snapshot)?;

        if let Some(sample_input) = equity_sample_input {
            self.telemetry.record_equity_sample(
                now_ms,
                &updated.run_id.0,
                updated.generation,
                sample_input,
            )?;
        }

        if new_fill_count > 0 {
            self.audit.append(AuditEventDraft {
                timestamp_unix_ms: now_ms,
                kind: AuditEventKind::PaperFillsRecorded,
                run_id: updated.run_id.0.clone(),
                generation: updated.generation,
                spec_hash_hex: Some(updated.spec_hash_hex.clone()),
                command_id: updated.last_command_id.clone(),
                from_state: Some(updated.observed_state),
                to_state: Some(updated.observed_state),
                detail: format!(
                    "recorded {new_fill_count} Paper fill(s) (total_fills={})",
                    update.fills_observed
                ),
            })?;
        }

        Ok(updated)
    }

    pub fn list_orders(
        &self,
        query: &TelemetryQuery,
    ) -> Result<Vec<ControlOrderEventRecord>, ControlError> {
        let _guard = self.lock()?;
        self.telemetry.list_orders(query)
    }

    pub fn list_fills(
        &self,
        query: &TelemetryQuery,
    ) -> Result<Vec<ControlFillRecord>, ControlError> {
        let _guard = self.lock()?;
        self.telemetry.list_fills(query)
    }

    pub fn list_equity_curve(
        &self,
        query: &TelemetryQuery,
    ) -> Result<(Vec<ControlEquitySampleRecord>, f64), ControlError> {
        let _guard = self.lock()?;
        let samples = self.telemetry.list_equity_samples(query)?;
        let Some(first) = samples.first() else {
            return Ok((samples, 0.0));
        };
        let run_id = query.run_id.as_deref().unwrap_or(first.run_id.as_str());
        let peak_baseline = self
            .telemetry
            .equity_peak_baseline(run_id, query.generation, first.seq)?;
        Ok((samples, peak_baseline))
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, ()>, ControlError> {
        self.coordination_lock
            .lock()
            .map_err(|_| ControlError::Storage("control coordinator lock poisoned".into()))
    }

    fn append_rejection(
        &self,
        timestamp_unix_ms: u64,
        run_id: &str,
        generation: u64,
        spec_hash_hex: Option<&str>,
        command_id: Option<&str>,
        detail: &str,
    ) -> Result<(), ControlError> {
        let _ = self.audit.append(AuditEventDraft {
            timestamp_unix_ms,
            kind: AuditEventKind::CommandRejected,
            run_id: run_id.to_owned(),
            generation,
            spec_hash_hex: spec_hash_hex.map(str::to_owned),
            command_id: command_id.map(str::to_owned),
            from_state: None,
            to_state: None,
            detail: sanitize_free_text(detail, MAX_DETAIL_CHARS),
        })?;
        Ok(())
    }
}

impl<S: RunStore, A: AuditLog, C: Clock> RunControl for LocalRunControl<S, A, C> {
    fn start(&self, command: StartRunCommand) -> Result<StartRunAccepted, ControlError> {
        self.submit_paper_run(command, Vec::new())
            .map(|result| result.accepted)
    }
}

fn validate_idempotency_key(key: String) -> Result<String, ControlError> {
    if key.trim().is_empty() {
        return Err(ControlError::EmptyIdempotencyKey);
    }
    if key.chars().any(char::is_control) {
        return Err(ControlError::Rejected(
            "idempotency_key must not contain control characters".into(),
        ));
    }
    Ok(key)
}

fn sanitize_required_token(value: &str, field: &'static str) -> Result<String, ControlError> {
    if value.trim().is_empty() {
        return Err(ControlError::Rejected(format!("{field} must not be empty")));
    }
    if value.chars().any(char::is_control) {
        return Err(ControlError::Rejected(format!(
            "{field} must not contain control characters"
        )));
    }
    Ok(value.to_owned())
}

fn sanitize_free_text(input: &str, max_chars: usize) -> String {
    input
        .chars()
        .filter(|ch| !ch.is_control())
        .take(max_chars)
        .collect::<String>()
        .trim()
        .to_owned()
}

fn allocate_command_id(snapshot: &mut ControlStateSnapshot, prefix: &str) -> String {
    let seq = snapshot.next_command_seq;
    snapshot.next_command_seq = snapshot.next_command_seq.saturating_add(1);
    format!("cmd-{prefix}-{seq:06}")
}

fn resolve_new_generation(
    existing: Option<&RunRecord>,
    requested_generation: u64,
    run_id: &str,
) -> Result<u64, ControlError> {
    match existing {
        None => Ok(if requested_generation == 0 {
            1
        } else {
            requested_generation
        }),
        Some(record) => {
            if !record.observed_state.is_terminal() {
                return Err(ControlError::RunAlreadyExists {
                    run_id: run_id.to_owned(),
                });
            }
            let min_next = record.generation.saturating_add(1);
            if requested_generation == 0 {
                Ok(min_next)
            } else if requested_generation <= record.generation {
                Err(ControlError::StaleGeneration {
                    run_id: run_id.to_owned(),
                    expected: min_next,
                    got: requested_generation,
                })
            } else {
                Ok(requested_generation)
            }
        }
    }
}

fn expire_leases_in_snapshot(
    snapshot: &mut ControlStateSnapshot,
    now_ms: u64,
) -> (Vec<RunId>, Vec<AuditEventDraft>) {
    let mut expired_ids = Vec::new();
    let mut audits = Vec::new();
    for record in snapshot.runs.values_mut() {
        if let Some(audit) = expire_lease_on_record(record, now_ms) {
            expired_ids.push(record.run_id.clone());
            audits.push(audit);
        }
    }
    (expired_ids, audits)
}

fn expire_lease_on_record(record: &mut RunRecord, now_ms: u64) -> Option<AuditEventDraft> {
    if record.observed_state.is_terminal() || record.worker_lease_expired {
        return None;
    }
    let lease = record.worker_lease.as_ref()?;
    if lease.generation != record.generation || !lease.is_expired_at(now_ms) {
        return None;
    }
    let holder = lease.worker_instance_id.clone();
    let previous_state = record.observed_state;
    let next_state = if matches!(
        previous_state,
        RunState::Configuring | RunState::Starting | RunState::Ready | RunState::Running
    ) {
        RunState::Degraded
    } else {
        previous_state
    };
    record.observed_state = next_state;
    record.worker_lease_expired = true;
    record.updated_at_unix_ms = now_ms;
    Some(AuditEventDraft {
        timestamp_unix_ms: now_ms,
        kind: AuditEventKind::WorkerLeaseExpired,
        run_id: record.run_id.0.clone(),
        generation: record.generation,
        spec_hash_hex: Some(record.spec_hash_hex.clone()),
        command_id: record.last_command_id.clone(),
        from_state: Some(previous_state),
        to_state: Some(next_state),
        detail: format!("worker lease expired for holder {holder}; run marked degraded"),
    })
}

fn advance_to_stopped(current: RunState, run_id: &str) -> Result<RunState, ControlError> {
    let mut state = current;
    match state {
        RunState::Stopped => Ok(RunState::Stopped),
        RunState::Failed => Err(ControlError::InvalidStateTransition {
            run_id: run_id.to_owned(),
            from: RunState::Failed,
            to: RunState::Stopped,
        }),
        RunState::Draining => {
            state = state.transition(RunState::Stopped).map_err(|err| {
                ControlError::InvalidStateTransition {
                    run_id: run_id.to_owned(),
                    from: err.from,
                    to: err.to,
                }
            })?;
            Ok(state)
        }
        RunState::StopRequested => {
            state = state
                .transition(RunState::Draining)
                .and_then(|s| s.transition(RunState::Stopped))
                .map_err(|err| ControlError::InvalidStateTransition {
                    run_id: run_id.to_owned(),
                    from: err.from,
                    to: err.to,
                })?;
            Ok(state)
        }
        _ => {
            state = state
                .transition(RunState::StopRequested)
                .and_then(|s| s.transition(RunState::Draining))
                .and_then(|s| s.transition(RunState::Stopped))
                .map_err(|err| ControlError::InvalidStateTransition {
                    run_id: run_id.to_owned(),
                    from: err.from,
                    to: err.to,
                })?;
            Ok(state)
        }
    }
}

fn parse_leading_f64(raw: &str) -> Option<f64> {
    raw.split_whitespace()
        .next()?
        .parse::<f64>()
        .ok()
        .filter(|v| v.is_finite())
}

fn pick_preferred_money(
    map: &std::collections::BTreeMap<String, String>,
) -> (Option<String>, Option<f64>) {
    for preferred in ["USDT", "pUSD", "USDC", "USDC.e"] {
        if let Some(raw) = map.get(preferred)
            && let Some(val) = parse_leading_f64(raw)
        {
            return (Some(preferred.to_owned()), Some(val));
        }
    }
    for (currency, raw) in map {
        if let Some(val) = parse_leading_f64(raw) {
            return (Some(currency.clone()), Some(val));
        }
    }
    (None, None)
}

fn extract_equity_sample_input(
    account: Option<&ControlAccountSnapshot>,
    positions: &[ControlPositionSnapshot],
) -> Option<EquitySampleInput> {
    let acc = account?;
    let (currency, equity) = pick_preferred_money(&acc.equity);
    let currency = currency?;
    let equity = equity?;
    // Skip transient unpriced open-position snapshots where Nautilus returns empty PnL maps
    // while omitting the unpriced open position's mark value from cash-account equity.
    let has_open_position = positions
        .iter()
        .any(|pos| parse_leading_f64(&pos.net_position).is_some_and(|qty| qty.abs() > 1e-9));
    let (_, unrealized_opt) = pick_preferred_money(&acc.unrealized_pnls);
    let (_, total_opt) = pick_preferred_money(&acc.total_pnls);
    if has_open_position && unrealized_opt.is_none() && total_opt.is_none() {
        return None;
    }
    let (_, locked_opt) = pick_preferred_money(&acc.balances_locked);
    let (_, realized_opt) = pick_preferred_money(&acc.realized_pnls);
    Some(EquitySampleInput {
        currency,
        equity,
        locked_balance: locked_opt.unwrap_or(0.0),
        unrealized_pnl: unrealized_opt.unwrap_or(0.0),
        realized_pnl: realized_opt.unwrap_or(0.0),
        total_pnl: total_opt.unwrap_or(0.0),
    })
}

fn runtime_action_to_idempotency_op(action: RuntimeControlAction) -> IdempotencyOperation {
    match action {
        RuntimeControlAction::PauseStrategy => IdempotencyOperation::PauseStrategy,
        RuntimeControlAction::ResumeStrategy => IdempotencyOperation::ResumeStrategy,
        RuntimeControlAction::CancelOpenOrders => IdempotencyOperation::CancelOpenOrders,
        RuntimeControlAction::FlattenPositions => IdempotencyOperation::FlattenPositions,
        RuntimeControlAction::FlattenUnhedged => IdempotencyOperation::FlattenUnhedged,
    }
}

const fn runtime_action_to_worker_command(action: RuntimeControlAction) -> WorkerCommandV1 {
    match action {
        RuntimeControlAction::PauseStrategy => WorkerCommandV1::PauseStrategy,
        RuntimeControlAction::ResumeStrategy => WorkerCommandV1::ResumeStrategy,
        RuntimeControlAction::CancelOpenOrders => WorkerCommandV1::CancelOpenOrders,
        RuntimeControlAction::FlattenPositions => WorkerCommandV1::FlattenPositions,
        RuntimeControlAction::FlattenUnhedged => WorkerCommandV1::FlattenUnhedged,
    }
}

const fn worker_command_to_runtime_action(
    command: &WorkerCommandV1,
) -> Option<RuntimeControlAction> {
    match command {
        WorkerCommandV1::PauseStrategy => Some(RuntimeControlAction::PauseStrategy),
        WorkerCommandV1::ResumeStrategy => Some(RuntimeControlAction::ResumeStrategy),
        WorkerCommandV1::CancelOpenOrders => Some(RuntimeControlAction::CancelOpenOrders),
        WorkerCommandV1::FlattenPositions => Some(RuntimeControlAction::FlattenPositions),
        WorkerCommandV1::FlattenUnhedged => Some(RuntimeControlAction::FlattenUnhedged),
        WorkerCommandV1::StartPaperRun { .. }
        | WorkerCommandV1::StartVenueRun { .. }
        | WorkerCommandV1::StopRun { .. } => None,
    }
}

fn acknowledge_generation_outbox(
    outbox: &mut [CommandOutboxEntry],
    run_id: &RunId,
    generation: u64,
    now_ms: u64,
    include_stop: bool,
) {
    for entry in outbox {
        if entry.run_id != *run_id
            || entry.generation != generation
            || entry.status != OutboxCommandStatus::Pending
        {
            continue;
        }
        let is_runtime_control = matches!(
            entry.payload,
            OutboxPayload::PaperWorker(ref env)
                if worker_command_to_runtime_action(&env.command).is_some()
        );
        if is_runtime_control {
            // Runtime control commands must only be acknowledged by explicit worker execution
            // (`ack_runtime_command`), or expired if the run terminates before execution.
            if include_stop {
                entry.status = OutboxCommandStatus::Expired;
                entry.updated_at_unix_ms = now_ms;
            }
            continue;
        }
        let is_stop = matches!(
            entry.payload,
            OutboxPayload::PaperWorker(ref env)
                if matches!(env.command, WorkerCommandV1::StopRun { .. })
        );
        if !is_stop || include_stop {
            entry.status = OutboxCommandStatus::Acknowledged;
            entry.updated_at_unix_ms = now_ms;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use mountainsea_core::{
        AccountBinding, BacktestAccountType, BacktestBookType, BacktestDataFormat,
        BacktestDataSourceSpec, BacktestInstrumentSpec, BacktestOmsType, BacktestRunSpec,
        BacktestVenueSpec, ClientId, DataClientSpec, DataEnvironment, DataSubscription,
        ExecutionSpec, InstrumentId, MarketDataProfile, Product, RunSpec, SecretRef, StrategyRef,
        Venue, empty_strategy_parameters,
    };

    use super::*;

    fn sample_paper_spec(run_id: &str) -> RunSpec {
        RunSpec {
            schema_version: 1,
            run_id: RunId(run_id.into()),
            kind: RunKind::Trading,
            trading_profile: TradingProfile::Paper,
            strategy: StrategyRef {
                key: "trend.ema-cross".into(),
                version: "1.0.0".into(),
            },
            strategy_parameters: serde_json::json!({
                "fast_period": 5,
                "slow_period": 15,
                "trade_size": "0.010"
            }),
            data_clients: vec![DataClientSpec {
                id: ClientId("binance-md".into()),
                venue: Venue::Binance,
                product: Product::UsdM,
                environment: DataEnvironment::Live,
                market_data_profile: MarketDataProfile::PublicStream,
                instruments: vec![InstrumentId("BTCUSDT-PERP.BINANCE".into())],
                subscriptions: vec![DataSubscription::Quotes, DataSubscription::Trades],
                credential_ref: None,
                polymarket_discovery: None,
            }],
            execution: ExecutionSpec::sandbox(
                ClientId("paper-exec".into()),
                Venue::Binance,
                Product::UsdM,
                AccountBinding("paper:btc".into()),
            ),
            risk_profile: "paper-conservative".into(),
            risk_limits: None,
        }
    }

    fn sample_backtest_spec(run_id: &str) -> BacktestRunSpec {
        BacktestRunSpec {
            schema_version: 1,
            run_id: RunId(run_id.into()),
            kind: RunKind::Backtest,
            trading_profile: TradingProfile::Backtest,
            strategy: StrategyRef {
                key: "trend.ema-cross".into(),
                version: "1.0.0".into(),
            },
            strategy_parameters: serde_json::json!({
                "fast_period": 5,
                "slow_period": 15,
                "trade_size": "0.010"
            }),
            venue: BacktestVenueSpec {
                venue: Venue::Binance,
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
            instrument: BacktestInstrumentSpec {
                id: InstrumentId("BTCUSDT-PERP.BINANCE".into()),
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
            },
            data: BacktestDataSourceSpec {
                format: BacktestDataFormat::QuoteCsv,
                path: "examples/data/btcusdt-perp-sample-quotes.csv".into(),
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

    #[test]
    fn paper_submission_is_idempotent_and_rejects_conflicting_spec_for_same_key() {
        let clock = FixedClock::new(1_700_000_000_000);
        let control = LocalRunControl::new(InMemoryRunStore::new(), InMemoryAuditLog::new(), clock);

        let first = control
            .submit_paper_run(
                StartRunCommand {
                    idempotency_key: "idem-paper-1".into(),
                    generation: 0,
                    spec: sample_paper_spec("paper-btc-1"),
                },
                vec!["auth-ref-paper".into()],
            )
            .unwrap();
        assert!(!first.replayed);
        assert_eq!(first.accepted.generation, 1);
        assert_eq!(first.record.observed_state, RunState::Queued);
        assert_eq!(first.record.desired_state, DesiredRunState::Running);

        // Repeat with the exact same spec and idempotency key -> returns original without bumping generation.
        let replay = control
            .submit_paper_run(
                StartRunCommand {
                    idempotency_key: "idem-paper-1".into(),
                    generation: 0,
                    spec: sample_paper_spec("paper-btc-1"),
                },
                vec![],
            )
            .unwrap();
        assert!(replay.replayed);
        assert_eq!(replay.accepted, first.accepted);
        assert_eq!(replay.command_id, first.command_id);
        assert_eq!(control.list_outbox(None, false).unwrap().len(), 1);

        // Repeat with the same idempotency key but modified strategy parameters -> conflict!
        let mut modified = sample_paper_spec("paper-btc-1");
        modified.strategy_parameters = serde_json::json!({
            "fast_period": 3,
            "slow_period": 15,
            "trade_size": "0.010"
        });
        let err = control
            .submit_paper_run(
                StartRunCommand {
                    idempotency_key: "idem-paper-1".into(),
                    generation: 0,
                    spec: modified,
                },
                vec![],
            )
            .unwrap_err();
        assert_eq!(
            err,
            ControlError::IdempotencyConflict {
                run_id: "paper-btc-1".into()
            }
        );

        let audit = control.list_audit(&AuditQuery::default()).unwrap();
        assert_eq!(audit.len(), 4);
        assert_eq!(audit[0].kind, AuditEventKind::RunSubmitted);
        assert_eq!(audit[1].kind, AuditEventKind::WorkerCommandIssued);
        assert_eq!(audit[2].kind, AuditEventKind::RunSubmissionReplayed);
        assert_eq!(audit[3].kind, AuditEventKind::CommandRejected);
    }

    #[test]
    fn paper_lifecycle_fences_stale_generations_and_allows_new_generation_after_stop() {
        let dir = tempfile::tempdir().unwrap();
        let control = LocalRunControl::in_state_dir(dir.path());
        let spec = sample_paper_spec("paper-btc-gen");
        let spec_hash = canonical_spec_hash(&spec);

        let accepted = control
            .start(StartRunCommand {
                idempotency_key: "start-gen-1".into(),
                generation: 1,
                spec: spec.clone(),
            })
            .unwrap();
        assert_eq!(accepted.generation, 1);

        // Cannot start another active generation while gen 1 is non-terminal.
        assert_eq!(
            control
                .start(StartRunCommand {
                    idempotency_key: "start-gen-2-too-early".into(),
                    generation: 2,
                    spec: spec.clone(),
                })
                .unwrap_err(),
            ControlError::RunAlreadyExists {
                run_id: "paper-btc-gen".into()
            }
        );

        // Progress through valid lifecycle transitions.
        for next_state in [
            RunState::Configuring,
            RunState::Starting,
            RunState::Ready,
            RunState::Running,
        ] {
            control
                .record_worker_state(WorkerStateProjection {
                    run_id: RunId("paper-btc-gen".into()),
                    generation: 1,
                    spec_hash,
                    next_state,
                    detail: None,
                    failure_reason: None,
                })
                .unwrap();
        }

        // Idempotent duplicate heartbeat does not error.
        let same = control
            .record_worker_state(WorkerStateProjection {
                run_id: RunId("paper-btc-gen".into()),
                generation: 1,
                spec_hash,
                next_state: RunState::Running,
                detail: None,
                failure_reason: None,
            })
            .unwrap();
        assert_eq!(same.observed_state, RunState::Running);

        // Stale generation or wrong spec hash is rejected.
        assert_eq!(
            control
                .record_worker_state(WorkerStateProjection {
                    run_id: RunId("paper-btc-gen".into()),
                    generation: 99,
                    spec_hash,
                    next_state: RunState::Degraded,
                    detail: None,
                    failure_reason: None,
                })
                .unwrap_err(),
            ControlError::StaleGeneration {
                run_id: "paper-btc-gen".into(),
                expected: 1,
                got: 99
            }
        );
        assert_eq!(
            control
                .record_worker_state(WorkerStateProjection {
                    run_id: RunId("paper-btc-gen".into()),
                    generation: 1,
                    spec_hash: SpecHash([0xFF; 32]),
                    next_state: RunState::Degraded,
                    detail: None,
                    failure_reason: None,
                })
                .unwrap_err(),
            ControlError::SpecHashMismatch {
                run_id: "paper-btc-gen".into()
            }
        );

        // Request fenced stop -> transitions to StopRequested and enqueues StopRun command.
        let stop = control
            .request_stop(StopRunCommand {
                idempotency_key: "stop-gen-1".into(),
                run_id: RunId("paper-btc-gen".into()),
                expected_generation: 1,
                stop_policy: WorkerStopPolicyV1::Graceful,
                reason: Some("operator maintenance".into()),
            })
            .unwrap();
        assert!(!stop.replayed);
        assert_eq!(stop.record.observed_state, RunState::StopRequested);
        assert_eq!(stop.record.desired_state, DesiredRunState::Stopped);
        assert!(stop.command_id.is_some());

        // Replaying the same stop idempotency key succeeds idempotently.
        let stop_replay = control
            .request_stop(StopRunCommand {
                idempotency_key: "stop-gen-1".into(),
                run_id: RunId("paper-btc-gen".into()),
                expected_generation: 1,
                stop_policy: WorkerStopPolicyV1::Graceful,
                reason: None,
            })
            .unwrap();
        assert!(stop_replay.replayed);
        assert_eq!(stop_replay.command_id, stop.command_id);

        // Project terminal Paper outcome -> Stopped.
        let stopped = control
            .record_paper_outcome(PaperOutcomeProjection {
                run_id: RunId("paper-btc-gen".into()),
                generation: 1,
                spec_hash,
                final_state: RunState::Stopped,
                connected_data_clients: vec!["binance-md".into()],
                ready_instruments: vec!["BTCUSDT-PERP.BINANCE".into()],
                first_market_data_observed: true,
                finalization_completed: Some(true),
                failure_reason: None,
            })
            .unwrap();
        assert_eq!(stopped.observed_state, RunState::Stopped);
        assert!(stopped.paper_outcome.is_some());

        // Reopen control plane from disk to prove full persistence across restarts!
        let reopened = LocalRunControl::in_state_dir(dir.path());
        assert_eq!(
            reopened
                .get_run(&RunId("paper-btc-gen".into()))
                .unwrap()
                .observed_state,
            RunState::Stopped
        );

        // Rejects reusing generation 1 on restart; auto-assigns generation 2!
        assert_eq!(
            reopened
                .start(StartRunCommand {
                    idempotency_key: "restart-stale".into(),
                    generation: 1,
                    spec: spec.clone(),
                })
                .unwrap_err(),
            ControlError::StaleGeneration {
                run_id: "paper-btc-gen".into(),
                expected: 2,
                got: 1
            }
        );
        let gen2 = reopened
            .start(StartRunCommand {
                idempotency_key: "start-gen-2".into(),
                generation: 0,
                spec,
            })
            .unwrap();
        assert_eq!(gen2.generation, 2);
        let current = reopened.get_run(&RunId("paper-btc-gen".into())).unwrap();
        assert_eq!(current.generation, 2);
        assert_eq!(current.observed_state, RunState::Queued);
        assert!(current.paper_outcome.is_none());
    }

    #[test]
    fn backtest_submission_and_outcome_projection_persist_and_enforce_hash_fencing() {
        let dir = tempfile::tempdir().unwrap();
        let control = LocalRunControl::in_state_dir(dir.path());
        let spec = sample_backtest_spec("bt-ema-1");
        let spec_hash = canonical_backtest_spec_hash(&spec);

        let submitted = control
            .submit_backtest_run(SubmitBacktestCommand {
                idempotency_key: "idem-bt-1".into(),
                generation: 0,
                spec,
                data_base_dir: Some("examples".into()),
            })
            .unwrap();
        assert_eq!(submitted.accepted.generation, 1);
        assert_eq!(submitted.record.kind, RunKind::Backtest);

        // Wrong spec hash rejected.
        assert_eq!(
            control
                .record_backtest_outcome(BacktestOutcomeProjection {
                    run_id: RunId("bt-ema-1".into()),
                    generation: 1,
                    spec_hash: SpecHash([0x11; 32]),
                    canonical_result_digest: "blake3:deadbeef".into(),
                    report_path: Some("report.json".into()),
                    fills_csv_path: None,
                    quotes_processed: 110,
                    bars_processed: 0,
                    total_orders: 4,
                    fills_observed: 4,
                })
                .unwrap_err(),
            ControlError::SpecHashMismatch {
                run_id: "bt-ema-1".into()
            }
        );

        let completed = control
            .record_backtest_outcome(BacktestOutcomeProjection {
                run_id: RunId("bt-ema-1".into()),
                generation: 1,
                spec_hash,
                canonical_result_digest: "blake3:c7a101c8".into(),
                report_path: Some("out/report.json".into()),
                fills_csv_path: Some("out/fills.csv".into()),
                quotes_processed: 110,
                bars_processed: 0,
                total_orders: 4,
                fills_observed: 4,
            })
            .unwrap();
        assert_eq!(completed.observed_state, RunState::Stopped);
        let outcome = completed.backtest_outcome.unwrap();
        assert_eq!(outcome.canonical_result_digest, "blake3:c7a101c8");
        assert_eq!(outcome.fills_observed, 4);

        // Outbox command was acknowledged automatically on outcome projection.
        assert!(
            control
                .list_outbox(Some(&RunId("bt-ema-1".into())), true)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn audit_log_and_error_paths_never_leak_credential_reference_sentinels() {
        let dir = tempfile::tempdir().unwrap();
        let control = LocalRunControl::in_state_dir(dir.path());
        let mut spec = sample_paper_spec("paper-auth-ref");
        spec.strategy_parameters = empty_strategy_parameters();
        spec.data_clients[0].market_data_profile = MarketDataProfile::AuthenticatedStream;
        spec.data_clients[0].credential_ref = Some(SecretRef("OPAQUE_SENTINEL_REF_999".into()));

        control
            .submit_paper_run(
                StartRunCommand {
                    idempotency_key: "idem-auth-1".into(),
                    generation: 1,
                    spec,
                },
                vec![],
            )
            .unwrap();

        let audit_raw = fs::read_to_string(dir.path().join("audit.jsonl")).unwrap();
        assert!(!audit_raw.contains("OPAQUE_SENTINEL_REF_999"));
        assert!(!audit_raw.contains("api_key"));
        assert!(!audit_raw.contains("secret_bytes"));
    }

    #[test]
    fn api_v1_submission_and_command_acknowledgement_enforce_fencing() {
        use crate::wire::{
            API_SCHEMA_VERSION_V1, ApiDataClientInputV1, ApiPaperExecutionInputV1, ApiRunInputV1,
            ApiStrategyRefV1, ApiSubmitRunRequestV1,
        };

        let clock = FixedClock::new(1_800_000_000_000);
        let control = LocalRunControl::new(InMemoryRunStore::new(), InMemoryAuditLog::new(), clock)
            .with_command_ttl_ms(60_000);
        let request = ApiSubmitRunRequestV1 {
            api_schema_version: API_SCHEMA_VERSION_V1,
            idempotency_key: "idem-api-v1".into(),
            generation: 0,
            requested_run: ApiRunInputV1 {
                run_id: "paper-api-1".into(),
                trading_profile: TradingProfile::Paper,
                strategy: ApiStrategyRefV1 {
                    key: "trend.ema-cross".into(),
                    version: "1.0.0".into(),
                    parameters: serde_json::json!({
                        "fast_period": 5,
                        "slow_period": 15,
                        "trade_size": "0.010"
                    }),
                },
                data_clients: vec![ApiDataClientInputV1 {
                    client_id: "binance-md".into(),
                    venue: "binance".into(),
                    product: "usd_m".into(),
                    environment: None,
                    instruments: vec!["BTCUSDT-PERP.BINANCE".into()],
                    subscriptions: vec!["quotes".into(), "trades".into()],
                    credential_reference_id: None,
                    polymarket_discovery: None,
                }],
                execution: ApiPaperExecutionInputV1 {
                    client_id: "paper-exec".into(),
                    mode: "sandbox".into(),
                    venue: "binance".into(),
                    product: "usd_m".into(),
                    account_binding_id: "paper:btc".into(),
                    environment: None,
                    credential_reference_id: None,
                    oms_mode: None,
                    margin_mode: None,
                    default_leverage: None,
                    use_ws_trading: None,
                    reconciliation: None,
                    on_stop_policy: None,
                    live_approval_reference_id: None,
                },
                risk_profile: "paper-default".into(),
                risk_limits: None,
            },
        };

        let result = control
            .submit_api_request_v1(request, vec!["auth-paper-1".into()])
            .unwrap();
        assert_eq!(result.accepted.generation, 1);
        assert_eq!(result.outbox_entry.status, OutboxCommandStatus::Pending);

        // Stale generation ack rejected.
        assert_eq!(
            control
                .acknowledge_command(&result.command_id, 2)
                .unwrap_err(),
            ControlError::StaleGeneration {
                run_id: "paper-api-1".into(),
                expected: 1,
                got: 2
            }
        );

        // Exact generation ack succeeds.
        let acked = control.acknowledge_command(&result.command_id, 1).unwrap();
        assert_eq!(acked.status, OutboxCommandStatus::Acknowledged);
        assert!(control.list_outbox(None, true).unwrap().is_empty());
    }

    #[test]
    fn claim_paper_start_expires_stale_commands_skips_stopped_and_claims_valid_command() {
        let clock = FixedClock::new(1_000);
        let control = LocalRunControl::new(InMemoryRunStore::new(), InMemoryAuditLog::new(), clock)
            .with_command_ttl_ms(100);

        // 1. Submit run A that will expire before being claimed.
        let run_a = control
            .submit_paper_run(
                StartRunCommand {
                    idempotency_key: "idem-expire-a".into(),
                    generation: 1,
                    spec: sample_paper_spec("paper-expired"),
                },
                vec![],
            )
            .unwrap();
        assert_eq!(run_a.accepted.generation, 1);

        // Advance past run A's TTL (1_100).
        control.clock.advance_ms(200);

        // 2. Submit run B, then stop it before any worker claims it.
        control
            .submit_paper_run(
                StartRunCommand {
                    idempotency_key: "idem-stop-b".into(),
                    generation: 1,
                    spec: sample_paper_spec("paper-stopped-before-claim"),
                },
                vec![],
            )
            .unwrap();
        control
            .request_stop(StopRunCommand {
                idempotency_key: "stop-before-claim".into(),
                run_id: RunId("paper-stopped-before-claim".into()),
                expected_generation: 1,
                stop_policy: WorkerStopPolicyV1::Immediate,
                reason: Some("cancelled while queued".into()),
            })
            .unwrap();

        // 3. Submit valid run C.
        let run_c = control
            .submit_paper_run(
                StartRunCommand {
                    idempotency_key: "idem-valid-c".into(),
                    generation: 1,
                    spec: sample_paper_spec("paper-valid-c"),
                },
                vec!["auth-c".into()],
            )
            .unwrap();

        // Claim must expire A, reject B's superseded start command, and claim C.
        let claimed = control.claim_paper_start(None).unwrap().unwrap();
        assert_eq!(claimed.run_id, RunId("paper-valid-c".into()));
        assert_eq!(claimed.command_id, run_c.command_id);
        assert_eq!(claimed.authorization_refs, vec!["auth-c".to_owned()]);
        assert_eq!(claimed.record.observed_state, RunState::Configuring);

        // Second claim returns None.
        assert!(control.claim_paper_start(None).unwrap().is_none());

        // Verify outbox statuses reflect expired + rejected + acknowledged.
        let outbox = control.list_outbox(None, false).unwrap();
        assert_eq!(outbox[0].status, OutboxCommandStatus::Expired);
        assert_eq!(outbox[1].status, OutboxCommandStatus::Rejected);
        assert_eq!(outbox[3].status, OutboxCommandStatus::Acknowledged);
    }

    #[test]
    fn claim_backtest_job_and_poll_stop_enforce_fencing_and_transitions() {
        let clock = FixedClock::new(10_000);
        let control = LocalRunControl::new(InMemoryRunStore::new(), InMemoryAuditLog::new(), clock)
            .with_command_ttl_ms(1_000);

        let bt = control
            .submit_backtest_run(SubmitBacktestCommand {
                idempotency_key: "bt-claim-1".into(),
                generation: 1,
                spec: sample_backtest_spec("bt-claimable"),
                data_base_dir: Some("examples".into()),
            })
            .unwrap();
        let claimed_bt = control
            .claim_backtest_job(Some(&RunId("bt-claimable".into())))
            .unwrap()
            .unwrap();
        assert_eq!(claimed_bt.command_id, bt.command_id);
        assert_eq!(claimed_bt.data_base_dir.as_deref(), Some("examples"));
        assert_eq!(claimed_bt.record.observed_state, RunState::Configuring);
        assert!(control.claim_backtest_job(None).unwrap().is_none());

        // Paper run + poll_stop_command.
        let paper = control
            .submit_paper_run(
                StartRunCommand {
                    idempotency_key: "paper-poll-1".into(),
                    generation: 1,
                    spec: sample_paper_spec("paper-poll"),
                },
                vec![],
            )
            .unwrap();
        let claimed = control
            .claim_paper_start(Some(&RunId("paper-poll".into())))
            .unwrap()
            .unwrap();
        assert_eq!(claimed.generation, 1);
        for state in [RunState::Starting, RunState::Ready, RunState::Running] {
            control
                .record_worker_state(WorkerStateProjection {
                    run_id: RunId("paper-poll".into()),
                    generation: 1,
                    spec_hash: paper.spec_hash,
                    next_state: state,
                    detail: None,
                    failure_reason: None,
                })
                .unwrap();
        }
        assert!(
            control
                .poll_stop_command(&RunId("paper-poll".into()), 1)
                .unwrap()
                .is_none()
        );
        // Stale generation poll immediately fails with StaleGeneration.
        assert_eq!(
            control
                .poll_stop_command(&RunId("paper-poll".into()), 99)
                .unwrap_err(),
            ControlError::StaleGeneration {
                run_id: "paper-poll".into(),
                expected: 1,
                got: 99
            }
        );

        // Request stop and poll -> acknowledges stop command and enters Draining.
        control
            .request_stop(StopRunCommand {
                idempotency_key: "stop-poll-1".into(),
                run_id: RunId("paper-poll".into()),
                expected_generation: 1,
                stop_policy: WorkerStopPolicyV1::Graceful,
                reason: Some("test stop".into()),
            })
            .unwrap();
        let stop = control
            .poll_stop_command(&RunId("paper-poll".into()), 1)
            .unwrap()
            .unwrap();
        assert_eq!(stop.stop_policy, WorkerStopPolicyV1::Graceful);
        assert_eq!(
            control
                .get_run(&RunId("paper-poll".into()))
                .unwrap()
                .observed_state,
            RunState::Draining
        );
    }

    #[test]
    fn runtime_control_commands_enforce_fencing_idempotency_polling_and_ack() {
        let clock = FixedClock::new(10_000);
        let control = LocalRunControl::new(InMemoryRunStore::new(), InMemoryAuditLog::new(), clock)
            .with_command_ttl_ms(60_000);

        let paper = control
            .submit_paper_run(
                StartRunCommand {
                    idempotency_key: "paper-rc-start".into(),
                    generation: 1,
                    spec: sample_paper_spec("paper-rc"),
                },
                vec![],
            )
            .unwrap();
        let _ = control
            .claim_paper_start(Some(&RunId("paper-rc".into())))
            .unwrap()
            .unwrap();
        for state in [RunState::Starting, RunState::Ready, RunState::Running] {
            control
                .record_worker_state(WorkerStateProjection {
                    run_id: RunId("paper-rc".into()),
                    generation: 1,
                    spec_hash: paper.spec_hash,
                    next_state: state,
                    detail: None,
                    failure_reason: None,
                })
                .unwrap();
        }

        // Issue pause -> idempotent replay -> conflict on different action with same key.
        let pause = control
            .issue_runtime_control(RuntimeControlCommand {
                idempotency_key: "rc-pause-1".into(),
                run_id: RunId("paper-rc".into()),
                expected_generation: 1,
                action: RuntimeControlAction::PauseStrategy,
                reason: Some("volatility spike".into()),
            })
            .unwrap();
        assert!(!pause.replayed);

        let pause_replay = control
            .issue_runtime_control(RuntimeControlCommand {
                idempotency_key: "rc-pause-1".into(),
                run_id: RunId("paper-rc".into()),
                expected_generation: 1,
                action: RuntimeControlAction::PauseStrategy,
                reason: None,
            })
            .unwrap();
        assert!(pause_replay.replayed);
        assert_eq!(pause_replay.command_id, pause.command_id);

        assert!(matches!(
            control.issue_runtime_control(RuntimeControlCommand {
                idempotency_key: "rc-pause-1".into(),
                run_id: RunId("paper-rc".into()),
                expected_generation: 1,
                action: RuntimeControlAction::ResumeStrategy,
                reason: None,
            }),
            Err(ControlError::IdempotencyConflict { .. })
        ));

        // Stale generation rejected.
        assert!(matches!(
            control.issue_runtime_control(RuntimeControlCommand {
                idempotency_key: "rc-flatten-stale".into(),
                run_id: RunId("paper-rc".into()),
                expected_generation: 2,
                action: RuntimeControlAction::FlattenPositions,
                reason: None,
            }),
            Err(ControlError::StaleGeneration {
                expected: 1,
                got: 2,
                ..
            })
        ));

        // Poll returns pending command without auto-acknowledging until explicit worker ack.
        let polled = control
            .poll_runtime_commands(&RunId("paper-rc".into()), 1)
            .unwrap();
        assert_eq!(polled.len(), 1);
        assert_eq!(polled[0].command_id, pause.command_id);
        assert_eq!(polled[0].action, RuntimeControlAction::PauseStrategy);

        // Worker acknowledges execution.
        control
            .ack_runtime_command(RuntimeCommandAck {
                command_id: pause.command_id.clone(),
                run_id: RunId("paper-rc".into()),
                generation: 1,
                spec_hash: paper.spec_hash,
                action: RuntimeControlAction::PauseStrategy,
                succeeded: true,
                detail: "strategy paused".into(),
            })
            .unwrap();
        assert!(
            control
                .poll_runtime_commands(&RunId("paper-rc".into()), 1)
                .unwrap()
                .is_empty()
        );

        // Backtest run rejects runtime control commands.
        control
            .submit_backtest_run(SubmitBacktestCommand {
                idempotency_key: "bt-rc-1".into(),
                generation: 1,
                spec: sample_backtest_spec("bt-rc"),
                data_base_dir: None,
            })
            .unwrap();
        assert!(matches!(
            control.issue_runtime_control(RuntimeControlCommand {
                idempotency_key: "bt-pause-1".into(),
                run_id: RunId("bt-rc".into()),
                expected_generation: 1,
                action: RuntimeControlAction::PauseStrategy,
                reason: None,
            }),
            Err(ControlError::Rejected(_))
        ));
    }

    #[test]
    fn claim_venue_start_isolates_simulated_venue_environments_from_sandbox_claims() {
        let control = LocalRunControl::new(
            InMemoryRunStore::new(),
            InMemoryAuditLog::new(),
            FixedClock::new(10_000),
        );
        let mut testnet_spec = sample_paper_spec("paper-testnet");
        testnet_spec.data_clients[0].environment = DataEnvironment::Testnet;
        testnet_spec.execution = ExecutionSpec {
            id: ClientId("binance-testnet-exec".into()),
            mode: mountainsea_core::ExecutionMode::Venue,
            venue: Venue::Binance,
            product: Product::UsdM,
            account_binding: AccountBinding("testnet:btc-sim".into()),
            environment: Some(ExecutionEnvironment::Testnet),
            credential_ref: Some(SecretRef("secret:binance:testnet:btc-sim".into())),
            oms_mode: None,
            margin_mode: None,
            default_leverage: Some(5),
            use_ws_trading: None,
            reconciliation: None,
            on_stop_policy: None,
            live_approval_ref: None,
        };

        let submitted = control
            .submit_paper_run(
                StartRunCommand {
                    idempotency_key: "idem-testnet-1".into(),
                    generation: 1,
                    spec: testnet_spec,
                },
                vec!["auth-testnet".into()],
            )
            .unwrap();
        assert!(matches!(
            submitted.outbox_entry.payload,
            OutboxPayload::PaperWorker(ref env)
                if matches!(
                    env.command,
                    WorkerCommandV1::StartVenueRun {
                        execution_environment: ExecutionEnvironment::Testnet,
                        ..
                    }
                )
        ));

        // Sandbox-only claim must NOT claim a StartVenueRun command.
        assert!(control.claim_paper_start(None).unwrap().is_none());

        // Demo-only venue claim must NOT claim a Testnet command.
        assert!(
            control
                .claim_venue_start(None, &[ExecutionEnvironment::Demo])
                .unwrap()
                .is_none()
        );

        // Simulated-venue claim matching Testnet claims and transitions Queued -> Configuring.
        let claimed = control
            .claim_venue_start(
                None,
                &[ExecutionEnvironment::Testnet, ExecutionEnvironment::Demo],
            )
            .unwrap()
            .expect("expected Testnet StartVenueRun claim");
        assert_eq!(claimed.run_id, RunId("paper-testnet".into()));
        assert_eq!(claimed.execution_environment, ExecutionEnvironment::Testnet);
        assert_eq!(
            control
                .get_run(&RunId("paper-testnet".into()))
                .unwrap()
                .observed_state,
            RunState::Configuring
        );
    }

    #[test]
    fn worker_lease_enforces_exclusivity_expiry_degradation_fencing_and_takeover() {
        let clock = Arc::new(FixedClock::new(10_000));
        let control = LocalRunControl::new(
            InMemoryRunStore::new(),
            InMemoryAuditLog::new(),
            clock.clone(),
        );
        let submitted = control
            .submit_paper_run(
                StartRunCommand {
                    idempotency_key: "lease-start-1".into(),
                    generation: 1,
                    spec: sample_paper_spec("paper-lease"),
                },
                vec![],
            )
            .unwrap();
        let _ = control
            .claim_paper_start(Some(&RunId("paper-lease".into())))
            .unwrap()
            .unwrap();
        for next_state in [RunState::Starting, RunState::Ready, RunState::Running] {
            control
                .record_worker_state(WorkerStateProjection {
                    run_id: RunId("paper-lease".into()),
                    generation: 1,
                    spec_hash: submitted.spec_hash,
                    next_state,
                    detail: None,
                    failure_reason: None,
                })
                .unwrap();
        }

        // Worker A acquires lease with 5s TTL.
        let hb1 = control
            .record_worker_heartbeat(WorkerHeartbeatCommand {
                run_id: RunId("paper-lease".into()),
                generation: 1,
                spec_hash: submitted.spec_hash,
                worker_instance_id: "worker-a".into(),
                lease_ttl_ms: Some(5_000),
                telemetry: None,
            })
            .unwrap();
        assert_eq!(hb1.lease.worker_instance_id, "worker-a");
        assert_eq!(hb1.lease.acquired_at_unix_ms, 10_000);
        assert_eq!(hb1.lease.expires_at_unix_ms(), 15_000);
        assert_eq!(hb1.observed_state, RunState::Running);

        // Worker B cannot hijack an active unexpired lease.
        clock.advance_ms(2_000);
        assert!(matches!(
            control.record_worker_heartbeat(WorkerHeartbeatCommand {
                run_id: RunId("paper-lease".into()),
                generation: 1,
                spec_hash: submitted.spec_hash,
                worker_instance_id: "worker-b".into(),
                lease_ttl_ms: Some(5_000),
                telemetry: None,
            }),
            Err(ControlError::WorkerLeaseConflict { holder, .. }) if holder == "worker-a"
        ));

        // Stale generation heartbeat is rejected with StaleGeneration.
        assert!(matches!(
            control.record_worker_heartbeat(WorkerHeartbeatCommand {
                run_id: RunId("paper-lease".into()),
                generation: 2,
                spec_hash: submitted.spec_hash,
                worker_instance_id: "worker-a".into(),
                lease_ttl_ms: Some(5_000),
                telemetry: None,
            }),
            Err(ControlError::StaleGeneration {
                expected: 1,
                got: 2,
                ..
            })
        ));

        // Worker A renews cleanly (preserves acquired_at, extends expiry, no duplicate audit).
        let hb2 = control
            .record_worker_heartbeat(WorkerHeartbeatCommand {
                run_id: RunId("paper-lease".into()),
                generation: 1,
                spec_hash: submitted.spec_hash,
                worker_instance_id: "worker-a".into(),
                lease_ttl_ms: Some(5_000),
                telemetry: None,
            })
            .unwrap();
        assert_eq!(hb2.lease.acquired_at_unix_ms, 10_000);
        assert_eq!(hb2.lease.heartbeat_at_unix_ms, 12_000);
        assert_eq!(hb2.lease.expires_at_unix_ms(), 17_000);

        // Advance past expiry (17_000): get_run automatically marks run Degraded + expired.
        clock.advance_ms(6_000);
        let degraded = control.get_run(&RunId("paper-lease".into())).unwrap();
        assert_eq!(degraded.observed_state, RunState::Degraded);
        assert!(degraded.worker_lease_expired);
        // Repeated read is idempotent and does not duplicate WorkerLeaseExpired audit events.
        let _ = control.get_run(&RunId("paper-lease".into())).unwrap();
        let expired_audits = control
            .list_audit(&AuditQuery {
                run_id: Some("paper-lease".into()),
                limit: None,
            })
            .unwrap()
            .into_iter()
            .filter(|ev| ev.kind == AuditEventKind::WorkerLeaseExpired)
            .count();
        assert_eq!(expired_audits, 1);

        // Once expired, Worker B can cleanly take over and recover Degraded -> Running.
        let takeover = control
            .record_worker_heartbeat(WorkerHeartbeatCommand {
                run_id: RunId("paper-lease".into()),
                generation: 1,
                spec_hash: submitted.spec_hash,
                worker_instance_id: "worker-b".into(),
                lease_ttl_ms: Some(5_000),
                telemetry: None,
            })
            .unwrap();
        assert_eq!(takeover.lease.worker_instance_id, "worker-b");
        assert_eq!(takeover.lease.acquired_at_unix_ms, 18_000);
        assert_eq!(takeover.observed_state, RunState::Running);
        let recovered = control.get_run(&RunId("paper-lease".into())).unwrap();
        assert_eq!(recovered.observed_state, RunState::Running);
        assert!(!recovered.worker_lease_expired);
    }

    #[test]
    fn live_approval_enforces_existence_ttl_spec_hash_binding_and_claim_isolation() {
        let clock = Arc::new(FixedClock::new(50_000));
        let control = LocalRunControl::new(
            InMemoryRunStore::new(),
            InMemoryAuditLog::new(),
            clock.clone(),
        );

        let mut live_spec = sample_paper_spec("live-btc");
        live_spec.trading_profile = TradingProfile::Live;
        live_spec.data_clients[0].environment = DataEnvironment::Live;
        live_spec.execution = ExecutionSpec {
            id: ClientId("binance-live-exec".into()),
            mode: mountainsea_core::ExecutionMode::Venue,
            venue: Venue::Binance,
            product: Product::UsdM,
            account_binding: AccountBinding("live:btc-main".into()),
            environment: Some(ExecutionEnvironment::Live),
            credential_ref: Some(SecretRef("secret:binance:live:btc-main".into())),
            oms_mode: Some(mountainsea_core::ExecutionOmsMode::Netting),
            margin_mode: Some(mountainsea_core::ExecutionMarginMode::Cross),
            default_leverage: Some(2),
            use_ws_trading: Some(false),
            reconciliation: Some(mountainsea_core::ReconciliationSpec::default()),
            on_stop_policy: Some(mountainsea_core::StopExecutionPolicy::CancelOpenOrders),
            live_approval_ref: Some(ApprovalRef("apr:live:btc:1".into())),
        };
        live_spec.risk_profile = "live-strict".into();
        live_spec.risk_limits = Some(mountainsea_core::RiskLimitsSpec {
            max_order_notional_usdt: Some("500.00".into()),
            max_position_notional_usdt: Some("1000.00".into()),
            max_daily_loss_usdt: Some("100.00".into()),
            max_orders_per_minute: Some(10),
            allowed_sides: None,
        });
        let spec_hash = canonical_spec_hash(&live_spec);

        // 1. Missing approval -> LiveApprovalRequired (audited)
        assert!(matches!(
            control.submit_live_run(
                StartRunCommand {
                    idempotency_key: "live-sub-missing".into(),
                    generation: 1,
                    spec: live_spec.clone(),
                },
                vec![],
            ),
            Err(ControlError::LiveApprovalRequired { .. })
        ));

        // 2. Approve for exact (live-btc, gen=1, spec_hash) with 10s TTL.
        let approved = control
            .approve_live_run(ApproveLiveRunCommand {
                approval_ref: "apr:live:btc:1".into(),
                run_id: RunId("live-btc".into()),
                generation: 1,
                spec_hash,
                approved_by: "ops-alice".into(),
                ttl_ms: 10_000,
                reason: "pre-checked live parameters".into(),
            })
            .unwrap();
        assert_eq!(approved.expires_at_unix_ms, 60_000);

        // 3. Modified spec_hash after approval -> ApprovalSpecMismatch!
        let mut modified = live_spec.clone();
        modified
            .risk_limits
            .as_mut()
            .unwrap()
            .max_order_notional_usdt = Some("999.00".into());
        assert!(matches!(
            control.submit_live_run(
                StartRunCommand {
                    idempotency_key: "live-sub-tampered".into(),
                    generation: 1,
                    spec: modified,
                },
                vec![],
            ),
            Err(ControlError::ApprovalSpecMismatch { .. })
        ));

        // 4. Exact spec succeeds, and Paper/Testnet claim paths CANNOT claim Live runs!
        let submitted = control
            .submit_live_run(
                StartRunCommand {
                    idempotency_key: "live-sub-ok".into(),
                    generation: 1,
                    spec: live_spec.clone(),
                },
                vec!["auth-live-1".into()],
            )
            .unwrap();
        assert_eq!(submitted.record.trading_profile, TradingProfile::Live);
        assert!(control.claim_paper_start(None).unwrap().is_none());
        assert!(
            control
                .claim_venue_start(
                    None,
                    &[ExecutionEnvironment::Testnet, ExecutionEnvironment::Demo]
                )
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            control.claim_venue_start(None, &[ExecutionEnvironment::Live]),
            Err(ControlError::Rejected(_))
        ));

        // 5. Approval expires before claim -> claim_live_start refuses & audits rejection!
        clock.advance_ms(11_000);
        assert!(control.claim_live_start(None).unwrap().is_none());
        let audits = control
            .list_audit(&AuditQuery {
                run_id: Some("live-btc".into()),
                limit: None,
            })
            .unwrap();
        assert!(
            audits
                .iter()
                .any(|ev| ev.kind == AuditEventKind::LiveRunApproved)
        );
        assert!(
            audits
                .iter()
                .any(|ev| ev.kind == AuditEventKind::LiveRunApprovalRejected)
        );

        // 6. Fresh approval on fresh run allows claim_live_start cleanly.
        let mut live_spec2 = live_spec;
        live_spec2.run_id = RunId("live-btc-2".into());
        live_spec2.execution.live_approval_ref = Some(ApprovalRef("apr:live:btc:2".into()));
        let spec_hash2 = canonical_spec_hash(&live_spec2);
        control
            .approve_live_run(ApproveLiveRunCommand {
                approval_ref: "apr:live:btc:2".into(),
                run_id: RunId("live-btc-2".into()),
                generation: 1,
                spec_hash: spec_hash2,
                approved_by: "ops-alice".into(),
                ttl_ms: 10_000,
                reason: "fresh live launch".into(),
            })
            .unwrap();
        control
            .submit_live_run(
                StartRunCommand {
                    idempotency_key: "live-sub-ok-2".into(),
                    generation: 1,
                    spec: live_spec2,
                },
                vec!["auth-live-2".into()],
            )
            .unwrap();
        let claimed = control
            .claim_live_start(Some(&RunId("live-btc-2".into())))
            .unwrap()
            .expect("expected approved Live claim");
        assert_eq!(
            claimed.command.execution_environment,
            ExecutionEnvironment::Live
        );
        assert_eq!(claimed.approval.approval_ref, "apr:live:btc:2");
    }
}
