//! Control-plane CLI facade supporting both local `--state-dir` and remote `--api-url` modes.

use std::{
    fmt::Write as _,
    path::{Path, PathBuf},
};

use mountainsea_backtest::{BacktestOrchestrationError, BacktestReportV1, validate_backtest_spec};
use mountainsea_control::{
    ApproveLiveRunCommand, AuditEventV1, AuditQuery, BacktestOutcomeProjection, CommandOutboxEntry,
    ControlFillRecord, ControlHttpClient, ControlOrderEventRecord, LiveApprovalRecordV1,
    LocalRunControl, OutboxPayload, RunRecord, RuntimeControlAccepted, RuntimeControlAction,
    RuntimeControlCommand, StartRunCommand, StopRunAccepted, StopRunCommand, SubmitBacktestCommand,
    SubmitRunResult, TelemetryQuery, WorkerCommandV1, WorkerStateProjection, WorkerStopPolicyV1,
};
use mountainsea_core::{
    RunId, RunState, SpecHash, TradingProfile,
    config::{
        ConfigError, canonical_spec_hash, parse_backtest_run_file_safe, parse_local_run_file_safe,
        validate_static,
    },
};

use crate::{
    CliError, MAX_CONFIG_BYTES, MAX_REPORT_BYTES, find_toml_syntax_location, read_bounded_utf8_file,
};

pub const DEFAULT_CONTROL_STATE_DIR: &str = ".mountainsea/control";

/// Target backend for `mountainsea-cli control` operations.
#[derive(Clone, Debug)]
pub enum ControlTarget {
    LocalStateDir(PathBuf),
    RemoteApi(ControlHttpClient),
}

impl ControlTarget {
    /// Resolves either an explicit local `--state-dir` or remote `--api-url` (never both).
    pub fn resolve(
        state_dir: Option<PathBuf>,
        api_url: Option<String>,
        bearer_token: Option<String>,
    ) -> Result<Self, CliError> {
        match (state_dir, api_url) {
            (Some(_), Some(_)) => Err(CliError::InvalidArguments),
            (None, Some(url)) => Ok(Self::RemoteApi(ControlHttpClient::new(&url, bearer_token)?)),
            (Some(dir), None) => Ok(Self::LocalStateDir(dir)),
            (None, None) => Ok(Self::LocalStateDir(PathBuf::from(
                DEFAULT_CONTROL_STATE_DIR,
            ))),
        }
    }
}

/// Submits a local Paper/Venue TOML spec to either a local state directory or remote control API.
pub fn submit_paper_run_with_target(
    target: &ControlTarget,
    spec_path: &Path,
    idempotency_key: String,
    generation: u64,
) -> Result<SubmitRunResult, CliError> {
    let text = read_bounded_utf8_file(spec_path, MAX_CONFIG_BYTES)?;
    let spec = parse_local_run_file_safe(&text).map_err(|error| map_parse_error(&text, error))?;
    match target {
        ControlTarget::LocalStateDir(state_dir) => {
            let control = LocalRunControl::in_state_dir(state_dir);
            Ok(control.submit_paper_run(
                StartRunCommand {
                    idempotency_key,
                    generation,
                    spec,
                },
                Vec::new(),
            )?)
        }
        ControlTarget::RemoteApi(client) => {
            Ok(client.submit_paper_run(&spec, idempotency_key, generation)?)
        }
    }
}

/// Submits a local Paper TOML spec to the persisted local control plane.
pub fn submit_paper_run_file(
    state_dir: &Path,
    spec_path: &Path,
    idempotency_key: String,
    generation: u64,
) -> Result<SubmitRunResult, CliError> {
    submit_paper_run_with_target(
        &ControlTarget::LocalStateDir(state_dir.to_path_buf()),
        spec_path,
        idempotency_key,
        generation,
    )
}

/// Records an audited operator approval for an exact Live run specification (`run_id`,
/// `generation`, `spec_hash`, `approval_ref`, and TTL).
#[allow(clippy::too_many_arguments)]
pub fn approve_live_run_file_with_target(
    target: &ControlTarget,
    spec_path: &Path,
    approval_ref: Option<String>,
    generation: u64,
    approved_by: String,
    ttl_ms: u64,
    reason: String,
) -> Result<LiveApprovalRecordV1, CliError> {
    let text = read_bounded_utf8_file(spec_path, MAX_CONFIG_BYTES)?;
    let spec = parse_local_run_file_safe(&text).map_err(|error| map_parse_error(&text, error))?;
    validate_static(&spec)?;
    if spec.trading_profile != TradingProfile::Live {
        return Err(CliError::DomainValidation {
            path: "trading_profile".into(),
            reason: "control approve requires trading_profile = live".into(),
        });
    }
    let resolved_ref = match (approval_ref, spec.execution.live_approval_ref.as_ref()) {
        (Some(explicit), Some(in_spec)) if explicit != in_spec.0 => {
            return Err(CliError::DomainValidation {
                path: "clients.execution.live_approval_ref".into(),
                reason: "--approval-ref does not match spec live_approval_ref".into(),
            });
        }
        (Some(explicit), _) => explicit,
        (None, Some(in_spec)) => in_spec.0.clone(),
        (None, None) => {
            return Err(CliError::DomainValidation {
                path: "clients.execution.live_approval_ref".into(),
                reason: "Live spec must set live_approval_ref".into(),
            });
        }
    };
    let spec_hash = canonical_spec_hash(&spec);
    let command = ApproveLiveRunCommand {
        approval_ref: resolved_ref,
        run_id: spec.run_id,
        generation,
        spec_hash,
        approved_by,
        ttl_ms,
        reason,
    };
    match target {
        ControlTarget::LocalStateDir(state_dir) => {
            Ok(LocalRunControl::in_state_dir(state_dir).approve_live_run(command)?)
        }
        ControlTarget::RemoteApi(client) => Ok(client.approve_live_run(command)?),
    }
}

/// Lists recorded Live approvals (optionally filtered by `run_id`).
pub fn list_live_approvals_with_target(
    target: &ControlTarget,
    run_id: Option<&str>,
) -> Result<Vec<LiveApprovalRecordV1>, CliError> {
    let filter = run_id.map(|id| RunId(id.to_owned()));
    match target {
        ControlTarget::LocalStateDir(state_dir) => {
            Ok(LocalRunControl::in_state_dir(state_dir).list_live_approvals(filter.as_ref())?)
        }
        ControlTarget::RemoteApi(client) => Ok(client.list_live_approvals(filter.as_ref())?),
    }
}

/// Submits a previously approved Live TOML spec to either a local state directory or remote control
/// API. Fails fast in the control plane if no matching unexpired approval record exists.
pub fn submit_live_run_with_target(
    target: &ControlTarget,
    spec_path: &Path,
    idempotency_key: String,
    generation: u64,
) -> Result<SubmitRunResult, CliError> {
    let text = read_bounded_utf8_file(spec_path, MAX_CONFIG_BYTES)?;
    let spec = parse_local_run_file_safe(&text).map_err(|error| map_parse_error(&text, error))?;
    validate_static(&spec)?;
    if spec.trading_profile != TradingProfile::Live {
        return Err(CliError::DomainValidation {
            path: "trading_profile".into(),
            reason: "control submit-live requires trading_profile = live".into(),
        });
    }
    match target {
        ControlTarget::LocalStateDir(state_dir) => {
            let control = LocalRunControl::in_state_dir(state_dir);
            Ok(control.submit_live_run(
                StartRunCommand {
                    idempotency_key,
                    generation,
                    spec,
                },
                Vec::new(),
            )?)
        }
        ControlTarget::RemoteApi(client) => {
            Ok(client.submit_live_run(&spec, idempotency_key, generation)?)
        }
    }
}

/// Submits an offline Backtest TOML spec to either a local state directory or remote control API.
pub fn submit_backtest_run_with_target(
    target: &ControlTarget,
    spec_path: &Path,
    idempotency_key: String,
    generation: u64,
) -> Result<SubmitRunResult, CliError> {
    let text = read_bounded_utf8_file(spec_path, MAX_CONFIG_BYTES)?;
    let spec =
        parse_backtest_run_file_safe(&text).map_err(|error| map_parse_error(&text, error))?;
    validate_backtest_spec(&spec).map_err(map_backtest_validation_error)?;
    let data_base_dir = spec_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .map(|parent| {
            parent
                .canonicalize()
                .unwrap_or_else(|_| parent.to_path_buf())
                .display()
                .to_string()
        });
    match target {
        ControlTarget::LocalStateDir(state_dir) => {
            let control = LocalRunControl::in_state_dir(state_dir);
            Ok(control.submit_backtest_run(SubmitBacktestCommand {
                idempotency_key,
                generation,
                spec,
                data_base_dir,
            })?)
        }
        ControlTarget::RemoteApi(client) => {
            Ok(client.submit_backtest_run(spec, idempotency_key, generation, data_base_dir)?)
        }
    }
}

/// Submits an offline Backtest TOML spec to the persisted local control plane.
pub fn submit_backtest_run_file(
    state_dir: &Path,
    spec_path: &Path,
    idempotency_key: String,
    generation: u64,
) -> Result<SubmitRunResult, CliError> {
    submit_backtest_run_with_target(
        &ControlTarget::LocalStateDir(state_dir.to_path_buf()),
        spec_path,
        idempotency_key,
        generation,
    )
}

/// Requests a fenced stop on an active run via local state directory or remote control API.
pub fn request_stop_run_with_target(
    target: &ControlTarget,
    run_id: &str,
    expected_generation: u64,
    idempotency_key: String,
    stop_policy: WorkerStopPolicyV1,
    reason: Option<String>,
) -> Result<StopRunAccepted, CliError> {
    let run_id = RunId(run_id.to_owned());
    match target {
        ControlTarget::LocalStateDir(state_dir) => {
            let control = LocalRunControl::in_state_dir(state_dir);
            Ok(control.request_stop(StopRunCommand {
                idempotency_key,
                run_id,
                expected_generation,
                stop_policy,
                reason,
            })?)
        }
        ControlTarget::RemoteApi(client) => Ok(client.request_stop(
            &run_id,
            expected_generation,
            idempotency_key,
            stop_policy,
            reason,
        )?),
    }
}

/// Requests a fenced stop on an active run.
pub fn request_stop_run(
    state_dir: &Path,
    run_id: &str,
    expected_generation: u64,
    idempotency_key: String,
    stop_policy: WorkerStopPolicyV1,
    reason: Option<String>,
) -> Result<StopRunAccepted, CliError> {
    request_stop_run_with_target(
        &ControlTarget::LocalStateDir(state_dir.to_path_buf()),
        run_id,
        expected_generation,
        idempotency_key,
        stop_policy,
        reason,
    )
}

/// Issues a fenced runtime control command via local state directory or remote control API.
pub fn request_runtime_control_with_target(
    target: &ControlTarget,
    run_id: &str,
    expected_generation: u64,
    idempotency_key: String,
    action: RuntimeControlAction,
    reason: Option<String>,
) -> Result<RuntimeControlAccepted, CliError> {
    let run_id = RunId(run_id.to_owned());
    match target {
        ControlTarget::LocalStateDir(state_dir) => {
            let control = LocalRunControl::in_state_dir(state_dir);
            Ok(control.issue_runtime_control(RuntimeControlCommand {
                idempotency_key,
                run_id,
                expected_generation,
                action,
                reason,
            })?)
        }
        ControlTarget::RemoteApi(client) => Ok(client.issue_runtime_control(
            &run_id,
            expected_generation,
            idempotency_key,
            action,
            reason,
        )?),
    }
}

/// Issues a fenced runtime control command (`pause` / `resume` / `cancel-orders` / `flatten`)
/// against an active Paper trading run.
pub fn request_runtime_control(
    state_dir: &Path,
    run_id: &str,
    expected_generation: u64,
    idempotency_key: String,
    action: RuntimeControlAction,
    reason: Option<String>,
) -> Result<RuntimeControlAccepted, CliError> {
    request_runtime_control_with_target(
        &ControlTarget::LocalStateDir(state_dir.to_path_buf()),
        run_id,
        expected_generation,
        idempotency_key,
        action,
        reason,
    )
}

/// Projects a worker lifecycle transition via local state directory or remote control API.
pub fn record_worker_state_with_target(
    target: &ControlTarget,
    run_id: &str,
    generation: u64,
    next_state: RunState,
    explicit_spec_hash: Option<&str>,
    reason: Option<String>,
) -> Result<RunRecord, CliError> {
    let run_id_key = RunId(run_id.to_owned());
    let spec_hash = match explicit_spec_hash {
        Some(hex) => SpecHash::from_hex(hex).ok_or(CliError::InvalidArguments)?,
        None => get_run_status_with_target(target, run_id)?.spec_hash,
    };
    let failure_reason = if next_state == RunState::Failed {
        reason.clone()
    } else {
        None
    };
    let update = WorkerStateProjection {
        run_id: run_id_key,
        generation,
        spec_hash,
        next_state,
        detail: reason,
        failure_reason,
    };
    match target {
        ControlTarget::LocalStateDir(state_dir) => {
            Ok(LocalRunControl::in_state_dir(state_dir).record_worker_state(update)?)
        }
        ControlTarget::RemoteApi(client) => Ok(client.record_worker_state(update)?),
    }
}

/// Projects a worker lifecycle transition onto a persisted run.
pub fn record_worker_state_transition(
    state_dir: &Path,
    run_id: &str,
    generation: u64,
    next_state: RunState,
    explicit_spec_hash: Option<&str>,
    reason: Option<String>,
) -> Result<RunRecord, CliError> {
    record_worker_state_with_target(
        &ControlTarget::LocalStateDir(state_dir.to_path_buf()),
        run_id,
        generation,
        next_state,
        explicit_spec_hash,
        reason,
    )
}

/// Reads a versioned `BacktestReportV1` JSON artifact and projects its outcome into the control plane.
pub fn record_backtest_report_file(
    state_dir: &Path,
    report_path: &Path,
    generation: u64,
    fills_csv_path: Option<&Path>,
) -> Result<RunRecord, CliError> {
    let text = read_bounded_utf8_file(report_path, MAX_REPORT_BYTES)?;
    let report = BacktestReportV1::from_json(&text).map_err(|_| CliError::InvalidReport {
        reason: "failed to parse BacktestReportV1 JSON".into(),
    })?;
    let spec_hash =
        SpecHash::from_hex(&report.spec_hash_hex).ok_or_else(|| CliError::InvalidReport {
            reason: "report spec_hash_hex is not a valid 64-character hex digest".into(),
        })?;
    let control = LocalRunControl::in_state_dir(state_dir);
    Ok(control.record_backtest_outcome(BacktestOutcomeProjection {
        run_id: RunId(report.run_id),
        generation,
        spec_hash,
        canonical_result_digest: report.canonical_result_digest,
        report_path: Some(report_path.display().to_string()),
        fills_csv_path: fills_csv_path.map(|path| path.display().to_string()),
        quotes_processed: report.quotes_processed,
        bars_processed: report.bars_processed,
        total_orders: report.total_orders,
        fills_observed: report.fills_observed,
    })?)
}

pub fn get_run_status_with_target(
    target: &ControlTarget,
    run_id: &str,
) -> Result<RunRecord, CliError> {
    let run_id = RunId(run_id.to_owned());
    match target {
        ControlTarget::LocalStateDir(state_dir) => {
            Ok(LocalRunControl::in_state_dir(state_dir).get_run(&run_id)?)
        }
        ControlTarget::RemoteApi(client) => Ok(client.get_run(&run_id)?),
    }
}

pub fn get_run_status(state_dir: &Path, run_id: &str) -> Result<RunRecord, CliError> {
    get_run_status_with_target(
        &ControlTarget::LocalStateDir(state_dir.to_path_buf()),
        run_id,
    )
}

pub fn list_control_runs_with_target(target: &ControlTarget) -> Result<Vec<RunRecord>, CliError> {
    match target {
        ControlTarget::LocalStateDir(state_dir) => {
            Ok(LocalRunControl::in_state_dir(state_dir).list_runs()?)
        }
        ControlTarget::RemoteApi(client) => Ok(client.list_runs()?),
    }
}

pub fn list_control_runs(state_dir: &Path) -> Result<Vec<RunRecord>, CliError> {
    list_control_runs_with_target(&ControlTarget::LocalStateDir(state_dir.to_path_buf()))
}

pub fn list_control_outbox_with_target(
    target: &ControlTarget,
    run_id: Option<&str>,
    pending_only: bool,
) -> Result<Vec<CommandOutboxEntry>, CliError> {
    let filter = run_id.map(|id| RunId(id.to_owned()));
    match target {
        ControlTarget::LocalStateDir(state_dir) => {
            Ok(LocalRunControl::in_state_dir(state_dir)
                .list_outbox(filter.as_ref(), pending_only)?)
        }
        ControlTarget::RemoteApi(client) => Ok(client.list_outbox(filter.as_ref(), pending_only)?),
    }
}

pub fn list_control_outbox(
    state_dir: &Path,
    run_id: Option<&str>,
    pending_only: bool,
) -> Result<Vec<CommandOutboxEntry>, CliError> {
    list_control_outbox_with_target(
        &ControlTarget::LocalStateDir(state_dir.to_path_buf()),
        run_id,
        pending_only,
    )
}

pub fn list_control_audit_with_target(
    target: &ControlTarget,
    run_id: Option<&str>,
    limit: Option<usize>,
) -> Result<Vec<AuditEventV1>, CliError> {
    let query = AuditQuery {
        run_id: run_id.map(str::to_owned),
        limit,
    };
    match target {
        ControlTarget::LocalStateDir(state_dir) => {
            Ok(LocalRunControl::in_state_dir(state_dir).list_audit(&query)?)
        }
        ControlTarget::RemoteApi(client) => Ok(client.list_audit(&query)?),
    }
}

pub fn list_control_audit(
    state_dir: &Path,
    run_id: Option<&str>,
    limit: Option<usize>,
) -> Result<Vec<AuditEventV1>, CliError> {
    list_control_audit_with_target(
        &ControlTarget::LocalStateDir(state_dir.to_path_buf()),
        run_id,
        limit,
    )
}

pub fn list_control_orders_with_target(
    target: &ControlTarget,
    run_id: &str,
    generation: Option<u64>,
    limit: Option<usize>,
) -> Result<Vec<ControlOrderEventRecord>, CliError> {
    let query = TelemetryQuery {
        run_id: Some(run_id.to_owned()),
        generation,
        limit,
    };
    match target {
        ControlTarget::LocalStateDir(state_dir) => {
            let control = LocalRunControl::in_state_dir(state_dir);
            let _ = control.get_run(&RunId(run_id.to_owned()))?;
            Ok(control.list_orders(&query)?)
        }
        ControlTarget::RemoteApi(client) => Ok(client.list_orders(&query)?),
    }
}

pub fn list_control_orders(
    state_dir: &Path,
    run_id: &str,
    generation: Option<u64>,
    limit: Option<usize>,
) -> Result<Vec<ControlOrderEventRecord>, CliError> {
    list_control_orders_with_target(
        &ControlTarget::LocalStateDir(state_dir.to_path_buf()),
        run_id,
        generation,
        limit,
    )
}

pub fn list_control_fills_with_target(
    target: &ControlTarget,
    run_id: &str,
    generation: Option<u64>,
    limit: Option<usize>,
) -> Result<Vec<ControlFillRecord>, CliError> {
    let query = TelemetryQuery {
        run_id: Some(run_id.to_owned()),
        generation,
        limit,
    };
    match target {
        ControlTarget::LocalStateDir(state_dir) => {
            let control = LocalRunControl::in_state_dir(state_dir);
            let _ = control.get_run(&RunId(run_id.to_owned()))?;
            Ok(control.list_fills(&query)?)
        }
        ControlTarget::RemoteApi(client) => Ok(client.list_fills(&query)?),
    }
}

pub fn list_control_fills(
    state_dir: &Path,
    run_id: &str,
    generation: Option<u64>,
    limit: Option<usize>,
) -> Result<Vec<ControlFillRecord>, CliError> {
    list_control_fills_with_target(
        &ControlTarget::LocalStateDir(state_dir.to_path_buf()),
        run_id,
        generation,
        limit,
    )
}

#[must_use]
pub fn format_submit_result_text(result: &SubmitRunResult) -> String {
    format!(
        "Control submission accepted. run_id={} profile={:?} generation={} replayed={} command_id={} desired={} observed={} spec_hash={}. Local control state persisted; start the corresponding worker separately.",
        result.accepted.run_id.0,
        result.record.trading_profile,
        result.accepted.generation,
        result.replayed,
        result.command_id,
        result.record.desired_state.as_str(),
        result.record.observed_state.as_str(),
        result.spec_hash_hex
    )
}

#[must_use]
pub fn format_stop_result_text(result: &StopRunAccepted) -> String {
    let command_id = result.command_id.as_deref().unwrap_or("none");
    format!(
        "Control stop accepted. run_id={} generation={} replayed={} command_id={} desired={} observed={}",
        result.run_id.0,
        result.generation,
        result.replayed,
        command_id,
        result.record.desired_state.as_str(),
        result.record.observed_state.as_str()
    )
}

#[must_use]
pub fn format_runtime_control_result_text(result: &RuntimeControlAccepted) -> String {
    format!(
        "Control runtime command accepted. run_id={} generation={} action={} replayed={} command_id={} desired={} observed={}",
        result.run_id.0,
        result.generation,
        result.action.as_str(),
        result.replayed,
        result.command_id,
        result.record.desired_state.as_str(),
        result.record.observed_state.as_str()
    )
}

#[must_use]
pub fn format_run_record_text(record: &RunRecord) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "run_id: {}", record.run_id.0);
    let _ = writeln!(out, "kind: {:?}", record.kind);
    let _ = writeln!(out, "trading_profile: {:?}", record.trading_profile);
    let _ = writeln!(out, "generation: {}", record.generation);
    let _ = writeln!(
        out,
        "strategy: {}@{}",
        record.strategy_key, record.strategy_version
    );
    let _ = writeln!(out, "desired_state: {}", record.desired_state.as_str());
    let _ = writeln!(out, "observed_state: {}", record.observed_state.as_str());
    let _ = writeln!(out, "spec_hash: {}", record.spec_hash_hex);
    if let Some(ref lease) = record.worker_lease {
        let _ = writeln!(
            out,
            "worker_lease: holder={} ttl_ms={} heartbeat_ms={} expired={}",
            lease.worker_instance_id,
            lease.lease_ttl_ms,
            lease.heartbeat_at_unix_ms,
            record.worker_lease_expired
        );
    } else if record.worker_lease_expired {
        let _ = writeln!(out, "worker_lease_expired: true");
    }
    if let Some(ref command_id) = record.last_command_id {
        let _ = writeln!(out, "last_command_id: {command_id}");
    }
    if let Some(ref reason) = record.failure_reason {
        let _ = writeln!(out, "failure_reason: {reason}");
    }
    if let Some(ref bt) = record.backtest_outcome {
        if bt.bars_processed > 0 {
            let _ = writeln!(
                out,
                "backtest_outcome: quotes={} bars={} orders={} fills={} digest={}",
                bt.quotes_processed,
                bt.bars_processed,
                bt.total_orders,
                bt.fills_observed,
                bt.canonical_result_digest
            );
        } else {
            let _ = writeln!(
                out,
                "backtest_outcome: quotes={} orders={} fills={} digest={}",
                bt.quotes_processed, bt.total_orders, bt.fills_observed, bt.canonical_result_digest
            );
        }
        if let Some(ref path) = bt.report_path {
            let _ = writeln!(out, "report_path: {path}");
        }
        if let Some(ref path) = bt.fills_csv_path {
            let _ = writeln!(out, "fills_csv_path: {path}");
        }
    }
    if let Some(ref paper) = record.paper_outcome {
        let _ = writeln!(
            out,
            "paper_outcome: final_state={} first_market_data={} finalization_completed={:?}",
            paper.final_state.as_str(),
            paper.first_market_data_observed,
            paper.finalization_completed
        );
    }
    if let Some(ref telemetry) = record.telemetry {
        let _ = writeln!(
            out,
            "telemetry: quotes={} trades={} bars={} orders_submitted={} accepted={} rejected={} canceled={} fills={}",
            telemetry.quotes_received,
            telemetry.trades_received,
            telemetry.bars_received,
            telemetry.orders_submitted,
            telemetry.orders_accepted,
            telemetry.orders_rejected,
            telemetry.orders_canceled,
            telemetry.fills_observed
        );
        let _ = writeln!(
            out,
            "risk: paused={} kill_switch={} denials={}",
            telemetry.strategy_paused, telemetry.risk_kill_switch_tripped, telemetry.risk_denials
        );
        if let Some(ref account) = telemetry.account {
            let _ = writeln!(
                out,
                "account: venue={} equity={:?} total_pnls={:?}",
                account.venue, account.equity, account.total_pnls
            );
        }
        for pos in &telemetry.positions {
            let _ = writeln!(
                out,
                "position: instrument={} net_position={} unrealized_pnl={:?} realized_pnl={:?}",
                pos.instrument_id, pos.net_position, pos.unrealized_pnl, pos.realized_pnl
            );
        }
    }
    out.trim_end().to_owned()
}

#[must_use]
pub fn format_telemetry_text(record: &RunRecord) -> String {
    let Some(ref telemetry) = record.telemetry else {
        return format!(
            "No Paper telemetry recorded yet for run {} (gen={}, observed={}).",
            record.run_id.0,
            record.generation,
            record.observed_state.as_str()
        );
    };
    let mut out = String::new();
    let _ = writeln!(
        out,
        "run_id: {} (gen={}, observed={})",
        record.run_id.0,
        record.generation,
        record.observed_state.as_str()
    );
    let _ = writeln!(
        out,
        "market_data: quotes={} trades={} bars={} last_bid={:?} last_ask={:?} last_trade={:?} last_bar_close={:?}",
        telemetry.quotes_received,
        telemetry.trades_received,
        telemetry.bars_received,
        telemetry.last_quote_bid,
        telemetry.last_quote_ask,
        telemetry.last_trade_price,
        telemetry.last_bar_close
    );
    let _ = writeln!(
        out,
        "orders: submitted={} accepted={} rejected={} canceled={} fills={}",
        telemetry.orders_submitted,
        telemetry.orders_accepted,
        telemetry.orders_rejected,
        telemetry.orders_canceled,
        telemetry.fills_observed
    );
    let _ = writeln!(
        out,
        "risk: paused={} kill_switch={} denials={}",
        telemetry.strategy_paused, telemetry.risk_kill_switch_tripped, telemetry.risk_denials
    );
    if let Some(ref account) = telemetry.account {
        let _ = writeln!(
            out,
            "account: venue={} equity={:?} locked={:?} unrealized_pnls={:?} realized_pnls={:?} total_pnls={:?}",
            account.venue,
            account.equity,
            account.balances_locked,
            account.unrealized_pnls,
            account.realized_pnls,
            account.total_pnls
        );
    }
    for pos in &telemetry.positions {
        let _ = writeln!(
            out,
            "position: instrument={} net_position={} net_exposure={:?} unrealized_pnl={:?} realized_pnl={:?} total_pnl={:?}",
            pos.instrument_id,
            pos.net_position,
            pos.net_exposure,
            pos.unrealized_pnl,
            pos.realized_pnl,
            pos.total_pnl
        );
    }
    out.trim_end().to_owned()
}

#[must_use]
pub fn format_orders_text(orders: &[ControlOrderEventRecord]) -> String {
    if orders.is_empty() {
        return "No order events recorded.".into();
    }
    let mut out = String::new();
    for order in orders {
        let _ = writeln!(
            out,
            "#{} | gen={} | {} | client_order_id={} | venue_order_id={:?} | status={} | side={:?} | qty={:?} | px={:?}",
            order.seq,
            order.generation,
            order.instrument_id,
            order.client_order_id,
            order.venue_order_id,
            order.status,
            order.side,
            order.quantity,
            order.price
        );
    }
    out.trim_end().to_owned()
}

#[must_use]
pub fn format_fills_text(fills: &[ControlFillRecord]) -> String {
    if fills.is_empty() {
        return "No execution fills recorded.".into();
    }
    let mut out = String::new();
    for fill in fills {
        let _ = writeln!(
            out,
            "#{} | gen={} | {} | side={} | qty={} | px={} | commission={} | liquidity={} | client_order_id={} | trade_id={:?}",
            fill.seq,
            fill.generation,
            fill.instrument_id,
            fill.side,
            fill.quantity,
            fill.price,
            fill.commission,
            fill.liquidity_side,
            fill.client_order_id,
            fill.trade_id
        );
    }
    out.trim_end().to_owned()
}

#[must_use]
pub fn format_run_list_text(runs: &[RunRecord]) -> String {
    if runs.is_empty() {
        return "No runs registered in local control state.".into();
    }
    let mut out = String::new();
    for record in runs {
        let _ = writeln!(
            out,
            "{} | profile={:?} | gen={} | desired={} | observed={} | strategy={}@{}",
            record.run_id.0,
            record.trading_profile,
            record.generation,
            record.desired_state.as_str(),
            record.observed_state.as_str(),
            record.strategy_key,
            record.strategy_version
        );
    }
    out.trim_end().to_owned()
}

#[must_use]
pub fn format_outbox_text(entries: &[CommandOutboxEntry]) -> String {
    if entries.is_empty() {
        return "No matching outbox commands.".into();
    }
    let mut out = String::new();
    for entry in entries {
        let action = match &entry.payload {
            OutboxPayload::PaperWorker(envelope) => match envelope.command {
                WorkerCommandV1::StartPaperRun { .. } => "paper:start",
                WorkerCommandV1::StartVenueRun {
                    execution_environment,
                    ..
                } => match execution_environment {
                    mountainsea_core::ExecutionEnvironment::Testnet => "venue:start(testnet)",
                    mountainsea_core::ExecutionEnvironment::Demo => "venue:start(demo)",
                    mountainsea_core::ExecutionEnvironment::Live => "venue:start(live)",
                },
                WorkerCommandV1::StopRun { .. } => "paper:stop",
                WorkerCommandV1::PauseStrategy => "paper:pause",
                WorkerCommandV1::ResumeStrategy => "paper:resume",
                WorkerCommandV1::CancelOpenOrders => "paper:cancel-orders",
                WorkerCommandV1::FlattenPositions => "paper:flatten",
                WorkerCommandV1::FlattenUnhedged => "paper:flatten-unhedged",
            },
            OutboxPayload::BacktestJob(_) => "backtest:start",
        };
        let _ = writeln!(
            out,
            "{} | run_id={} | gen={} | status={} | action={action}",
            entry.command_id,
            entry.run_id.0,
            entry.generation,
            entry.status.as_str()
        );
    }
    out.trim_end().to_owned()
}

#[must_use]
pub fn format_audit_text(events: &[AuditEventV1]) -> String {
    if events.is_empty() {
        return "No audit events recorded.".into();
    }
    let mut out = String::new();
    for event in events {
        let _ = writeln!(
            out,
            "#{} | ts={} | kind={} | run_id={} | gen={} | {}",
            event.seq,
            event.timestamp_unix_ms,
            event.kind.as_str(),
            event.run_id,
            event.generation,
            event.detail
        );
    }
    out.trim_end().to_owned()
}

#[must_use]
pub fn format_live_approval_text(record: &LiveApprovalRecordV1) -> String {
    format!(
        "Live approval recorded. approval_ref={} run_id={} generation={} spec_hash={} approved_by={} approved_at_ms={} expires_at_ms={} reason={}",
        record.approval_ref,
        record.run_id,
        record.generation,
        record.spec_hash.to_hex(),
        record.approved_by,
        record.approved_at_unix_ms,
        record.expires_at_unix_ms,
        record.reason,
    )
}

#[must_use]
pub fn format_live_approvals_text(records: &[LiveApprovalRecordV1]) -> String {
    if records.is_empty() {
        return "No Live approval records found.".into();
    }
    let mut out = String::new();
    for record in records {
        let _ = writeln!(
            out,
            "{} | run_id={} | gen={} | spec_hash={} | approved_by={} | expires_at_ms={} | reason={}",
            record.approval_ref,
            record.run_id,
            record.generation,
            record.spec_hash.to_hex(),
            record.approved_by,
            record.expires_at_unix_ms,
            record.reason,
        );
    }
    out.trim_end().to_owned()
}

fn map_parse_error(text: &str, error: ConfigError) -> CliError {
    match error {
        ConfigError::Toml(_) => {
            let (line, column) = find_toml_syntax_location(text);
            CliError::TomlSyntax { line, column }
        }
        other => CliError::from(other),
    }
}

fn map_backtest_validation_error(error: BacktestOrchestrationError) -> CliError {
    match error {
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
    }
}
