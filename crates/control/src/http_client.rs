//! Pure-Rust `std::net` HTTP/1.1 client for remote `mountainsea-control-api` access.
//!
//! Shared by `mountainsea-cli control --api-url` and `mountainsea-trading-worker control-run
//! --api-url`. Zero Nautilus dependencies, zero external HTTP crates, zero `unsafe`, bounded
//! response size, and strict bearer-token redaction.

use std::{
    collections::BTreeMap,
    fmt,
    io::{BufRead, BufReader, Read, Write},
    net::{TcpStream, ToSocketAddrs},
    time::Duration,
};

use mountainsea_core::{BacktestRunSpec, ExecutionEnvironment, RunId, RunSpec, RunState};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::{
    API_SCHEMA_VERSION_V1, ApiApproveLiveRunRequestV1, ApiClaimLiveStartRequestV1,
    ApiClaimLiveStartResponseV1, ApiClaimTradingStartRequestV1, ApiClaimTradingStartResponseV1,
    ApiClaimedTradingStartV1, ApiErrorResponseV1, ApiPaperOutcomeRequestV1,
    ApiRuntimeCommandAckRequestV1, ApiRuntimeControlRequestV1, ApiStopRunRequestV1,
    ApiSubmitBacktestRequestV1, ApiSubmitRunRequestV1, ApiWorkerHeartbeatRequestV1,
    ApiWorkerStateRequestV1, ApiWorkerTelemetryRequestV1, ApproveLiveRunCommand, AuditEventV1,
    AuditQuery, ClaimedLiveCommand, ClaimedRuntimeCommand, ClaimedStopCommand, CommandOutboxEntry,
    ControlError, ControlFillRecord, ControlOrderEventRecord, ControlTelemetrySummary,
    LiveApprovalRecordV1, PaperOutcomeProjection, PaperTelemetryProjection, RunRecord,
    RuntimeCommandAck, RuntimeControlAccepted, RuntimeControlAction, StartRunAccepted,
    StopRunAccepted, SubmitRunResult, TelemetryQuery, WorkerHeartbeatCommand,
    WorkerHeartbeatResult, WorkerStateProjection, WorkerStopPolicyV1,
};

const MAX_RESPONSE_HEADER_BYTES: usize = 32 * 1024;
const MAX_RESPONSE_BODY_BYTES: usize = 16 * 1024 * 1024;
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_IO_TIMEOUT: Duration = Duration::from_secs(10);

/// Pure-Rust HTTP/1.1 JSON client targeting a running `mountainsea-control-api` server.
#[derive(Clone)]
pub struct ControlHttpClient {
    host: String,
    port: u16,
    base_path: String,
    bearer_token: Option<String>,
    connect_timeout: Duration,
    io_timeout: Duration,
}

impl fmt::Debug for ControlHttpClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ControlHttpClient")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("base_path", &self.base_path)
            .field(
                "bearer_token",
                &self.bearer_token.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

#[derive(Deserialize)]
struct SubmitHttpPayload {
    run_id: String,
    generation: u64,
    replayed: bool,
    command_id: String,
    spec_hash_hex: String,
    record: RunRecord,
    outbox_entry: CommandOutboxEntry,
}

#[derive(Deserialize)]
struct StopHttpPayload {
    run_id: String,
    generation: u64,
    replayed: bool,
    command_id: Option<String>,
    record: RunRecord,
}

#[derive(Deserialize)]
struct RuntimeControlHttpPayload {
    run_id: String,
    generation: u64,
    action: RuntimeControlAction,
    replayed: bool,
    command_id: String,
    record: RunRecord,
}

#[derive(Deserialize)]
struct RunsListPayload {
    runs: Vec<RunRecord>,
}

#[derive(Deserialize)]
struct OutboxListPayload {
    entries: Vec<CommandOutboxEntry>,
}

#[derive(Deserialize)]
struct AuditListPayload {
    events: Vec<AuditEventV1>,
}

#[derive(Deserialize)]
struct OrdersListPayload {
    orders: Vec<ControlOrderEventRecord>,
}

#[derive(Deserialize)]
struct FillsListPayload {
    fills: Vec<ControlFillRecord>,
}

#[derive(Deserialize)]
struct ApprovalsListPayload {
    approvals: Vec<LiveApprovalRecordV1>,
}

#[derive(Deserialize)]
struct PollStopPayload {
    command: Option<ClaimedStopCommand>,
}

#[derive(Deserialize)]
struct PollRuntimeCommandsPayload {
    commands: Vec<ClaimedRuntimeCommand>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteTelemetryView {
    pub run_id: String,
    pub generation: u64,
    pub observed_state: RunState,
    pub telemetry: Option<ControlTelemetrySummary>,
}

impl ControlHttpClient {
    /// Parses an `http://host[:port][/prefix]` base URL and optional Bearer token.
    /// Rejects malformed URLs, non-HTTP schemes, embedded credentials (`user:pass@`), or control
    /// characters without echoing untrusted input.
    pub fn new(base_url: &str, bearer_token: Option<String>) -> Result<Self, ControlError> {
        let trimmed = base_url.trim();
        if trimmed.is_empty()
            || trimmed
                .chars()
                .any(|ch| ch.is_control() || ch.is_whitespace())
        {
            return Err(ControlError::Rejected(
                "control API URL must be a non-empty http://host:port URL".into(),
            ));
        }
        let Some(rest) = trimmed.strip_prefix("http://") else {
            return Err(ControlError::Rejected(
                "control API URL must use the http:// scheme".into(),
            ));
        };
        let (authority, raw_path) = match rest.split_once('/') {
            Some((auth, path)) => (auth, format!("/{}", path.trim_end_matches('/'))),
            None => (rest, String::new()),
        };
        if authority.is_empty() || authority.contains('@') || authority.contains('?') {
            return Err(ControlError::Rejected(
                "control API URL authority must not be empty or contain embedded credentials"
                    .into(),
            ));
        }
        let (host, port) = parse_host_port(authority)?;
        let base_path = if raw_path == "/" {
            String::new()
        } else {
            raw_path
        };
        let token = bearer_token.filter(|val| !val.trim().is_empty());
        if let Some(ref value) = token
            && value.chars().any(char::is_control)
        {
            return Err(ControlError::Rejected(
                "control API bearer token contains invalid control characters".into(),
            ));
        }
        Ok(Self {
            host,
            port,
            base_path,
            bearer_token: token,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            io_timeout: DEFAULT_IO_TIMEOUT,
        })
    }

    #[must_use]
    pub const fn with_timeouts(mut self, connect_timeout: Duration, io_timeout: Duration) -> Self {
        self.connect_timeout = connect_timeout;
        self.io_timeout = io_timeout;
        self
    }

    pub fn healthz(&self) -> Result<serde_json::Value, ControlError> {
        self.request_json("GET", "/healthz", None::<&()>)
    }

    pub fn capabilities(&self) -> Result<serde_json::Value, ControlError> {
        self.request_json("GET", "/v1/capabilities", None::<&()>)
    }

    pub fn list_strategies(&self) -> Result<serde_json::Value, ControlError> {
        self.request_json("GET", "/v1/strategies", None::<&()>)
    }

    pub fn get_strategy(
        &self,
        key: &str,
        version: &str,
    ) -> Result<serde_json::Value, ControlError> {
        let path = format!(
            "/v1/strategies/{}/{}",
            percent_encode_segment(key),
            percent_encode_segment(version)
        );
        self.request_json("GET", &path, None::<&()>)
    }

    pub fn submit_paper_run(
        &self,
        spec: &RunSpec,
        idempotency_key: String,
        generation: u64,
    ) -> Result<SubmitRunResult, ControlError> {
        let body = ApiSubmitRunRequestV1::from_run_spec(idempotency_key, generation, spec)?;
        let resp: SubmitHttpPayload = self.request_json("POST", "/v1/runs", Some(&body))?;
        let spec_hash = resp.record.spec_hash;
        Ok(SubmitRunResult {
            accepted: StartRunAccepted {
                run_id: RunId(resp.run_id),
                generation: resp.generation,
            },
            replayed: resp.replayed,
            spec_hash,
            spec_hash_hex: resp.spec_hash_hex,
            command_id: resp.command_id,
            record: resp.record,
            outbox_entry: resp.outbox_entry,
        })
    }

    pub fn submit_live_run(
        &self,
        spec: &RunSpec,
        idempotency_key: String,
        generation: u64,
    ) -> Result<SubmitRunResult, ControlError> {
        if spec.trading_profile != mountainsea_core::TradingProfile::Live {
            return Err(ControlError::Rejected(
                "submit_live_run requires trading_profile = live".into(),
            ));
        }
        let body = ApiSubmitRunRequestV1::from_run_spec(idempotency_key, generation, spec)?;
        let resp: SubmitHttpPayload = self.request_json("POST", "/v1/runs", Some(&body))?;
        let spec_hash = resp.record.spec_hash;
        Ok(SubmitRunResult {
            accepted: StartRunAccepted {
                run_id: RunId(resp.run_id),
                generation: resp.generation,
            },
            replayed: resp.replayed,
            spec_hash,
            spec_hash_hex: resp.spec_hash_hex,
            command_id: resp.command_id,
            record: resp.record,
            outbox_entry: resp.outbox_entry,
        })
    }

    pub fn submit_backtest_run(
        &self,
        spec: BacktestRunSpec,
        idempotency_key: String,
        generation: u64,
        data_base_dir: Option<String>,
    ) -> Result<SubmitRunResult, ControlError> {
        let body = ApiSubmitBacktestRequestV1 {
            api_schema_version: API_SCHEMA_VERSION_V1,
            idempotency_key,
            generation,
            data_base_dir,
            spec,
        };
        let resp: SubmitHttpPayload =
            self.request_json("POST", "/v1/runs/backtest", Some(&body))?;
        let spec_hash = resp.record.spec_hash;
        Ok(SubmitRunResult {
            accepted: StartRunAccepted {
                run_id: RunId(resp.run_id),
                generation: resp.generation,
            },
            replayed: resp.replayed,
            spec_hash,
            spec_hash_hex: resp.spec_hash_hex,
            command_id: resp.command_id,
            record: resp.record,
            outbox_entry: resp.outbox_entry,
        })
    }

    pub fn request_stop(
        &self,
        run_id: &RunId,
        expected_generation: u64,
        idempotency_key: String,
        stop_policy: WorkerStopPolicyV1,
        reason: Option<String>,
    ) -> Result<StopRunAccepted, ControlError> {
        let body = ApiStopRunRequestV1 {
            api_schema_version: API_SCHEMA_VERSION_V1,
            idempotency_key,
            expected_generation,
            stop_policy,
            reason,
        };
        let path = format!("/v1/runs/{}/stop", percent_encode_segment(&run_id.0));
        let resp: StopHttpPayload = self.request_json("POST", &path, Some(&body))?;
        Ok(StopRunAccepted {
            run_id: RunId(resp.run_id),
            generation: resp.generation,
            replayed: resp.replayed,
            command_id: resp.command_id,
            record: resp.record,
        })
    }

    pub fn issue_runtime_control(
        &self,
        run_id: &RunId,
        expected_generation: u64,
        idempotency_key: String,
        action: RuntimeControlAction,
        reason: Option<String>,
    ) -> Result<RuntimeControlAccepted, ControlError> {
        let body = ApiRuntimeControlRequestV1 {
            api_schema_version: API_SCHEMA_VERSION_V1,
            idempotency_key,
            expected_generation,
            reason,
        };
        let route_action = match action {
            RuntimeControlAction::PauseStrategy => "pause",
            RuntimeControlAction::ResumeStrategy => "resume",
            RuntimeControlAction::CancelOpenOrders => "cancel-orders",
            RuntimeControlAction::FlattenPositions => "flatten",
            RuntimeControlAction::FlattenUnhedged => "flatten-unhedged",
        };
        let path = format!(
            "/v1/runs/{}/{route_action}",
            percent_encode_segment(&run_id.0)
        );
        let resp: RuntimeControlHttpPayload = self.request_json("POST", &path, Some(&body))?;
        Ok(RuntimeControlAccepted {
            run_id: RunId(resp.run_id),
            generation: resp.generation,
            action: resp.action,
            replayed: resp.replayed,
            command_id: resp.command_id,
            record: resp.record,
        })
    }

    pub fn get_run(&self, run_id: &RunId) -> Result<RunRecord, ControlError> {
        let path = format!("/v1/runs/{}", percent_encode_segment(&run_id.0));
        self.request_json("GET", &path, None::<&()>)
    }

    pub fn list_runs(&self) -> Result<Vec<RunRecord>, ControlError> {
        let resp: RunsListPayload = self.request_json("GET", "/v1/runs", None::<&()>)?;
        Ok(resp.runs)
    }

    pub fn get_telemetry(&self, run_id: &RunId) -> Result<RemoteTelemetryView, ControlError> {
        let path = format!("/v1/runs/{}/telemetry", percent_encode_segment(&run_id.0));
        self.request_json("GET", &path, None::<&()>)
    }

    pub fn list_orders(
        &self,
        query: &TelemetryQuery,
    ) -> Result<Vec<ControlOrderEventRecord>, ControlError> {
        let run_id = query
            .run_id
            .as_deref()
            .ok_or_else(|| ControlError::Rejected("orders query requires run_id".into()))?;
        let mut qs = Vec::new();
        if let Some(generation) = query.generation {
            qs.push(format!("generation={generation}"));
        }
        if let Some(limit) = query.limit {
            qs.push(format!("limit={limit}"));
        }
        let path = append_query(
            format!("/v1/runs/{}/orders", percent_encode_segment(run_id)),
            &qs,
        );
        let resp: OrdersListPayload = self.request_json("GET", &path, None::<&()>)?;
        Ok(resp.orders)
    }

    pub fn list_fills(
        &self,
        query: &TelemetryQuery,
    ) -> Result<Vec<ControlFillRecord>, ControlError> {
        let run_id = query
            .run_id
            .as_deref()
            .ok_or_else(|| ControlError::Rejected("fills query requires run_id".into()))?;
        let mut qs = Vec::new();
        if let Some(generation) = query.generation {
            qs.push(format!("generation={generation}"));
        }
        if let Some(limit) = query.limit {
            qs.push(format!("limit={limit}"));
        }
        let path = append_query(
            format!("/v1/runs/{}/fills", percent_encode_segment(run_id)),
            &qs,
        );
        let resp: FillsListPayload = self.request_json("GET", &path, None::<&()>)?;
        Ok(resp.fills)
    }

    pub fn list_outbox(
        &self,
        run_id: Option<&RunId>,
        pending_only: bool,
    ) -> Result<Vec<CommandOutboxEntry>, ControlError> {
        let mut qs = Vec::new();
        if let Some(id) = run_id {
            qs.push(format!("run_id={}", percent_encode_segment(&id.0)));
        }
        if !pending_only {
            qs.push("all=true".to_owned());
        }
        let path = append_query("/v1/outbox".to_owned(), &qs);
        let resp: OutboxListPayload = self.request_json("GET", &path, None::<&()>)?;
        Ok(resp.entries)
    }

    pub fn list_audit(&self, query: &AuditQuery) -> Result<Vec<AuditEventV1>, ControlError> {
        let mut qs = Vec::new();
        if let Some(ref run_id) = query.run_id {
            qs.push(format!("run_id={}", percent_encode_segment(run_id)));
        }
        if let Some(limit) = query.limit {
            qs.push(format!("limit={limit}"));
        }
        let path = append_query("/v1/audit".to_owned(), &qs);
        let resp: AuditListPayload = self.request_json("GET", &path, None::<&()>)?;
        Ok(resp.events)
    }

    /// Operator remote operation: records an audited approval for an exact Live run spec.
    pub fn approve_live_run(
        &self,
        command: ApproveLiveRunCommand,
    ) -> Result<LiveApprovalRecordV1, ControlError> {
        let path = format!(
            "/v1/runs/{}/approve",
            percent_encode_segment(&command.run_id.0)
        );
        let body = ApiApproveLiveRunRequestV1 {
            api_schema_version: API_SCHEMA_VERSION_V1,
            approval_ref: command.approval_ref,
            generation: command.generation,
            spec_hash: command.spec_hash,
            approved_by: command.approved_by,
            ttl_ms: command.ttl_ms,
            reason: command.reason,
        };
        self.request_json("POST", &path, Some(&body))
    }

    pub fn list_live_approvals(
        &self,
        run_id: Option<&RunId>,
    ) -> Result<Vec<LiveApprovalRecordV1>, ControlError> {
        let mut qs = Vec::new();
        if let Some(id) = run_id {
            qs.push(format!("run_id={}", percent_encode_segment(&id.0)));
        }
        let path = append_query("/v1/approvals".to_owned(), &qs);
        let resp: ApprovalsListPayload = self.request_json("GET", &path, None::<&()>)?;
        Ok(resp.approvals)
    }

    /// Worker remote operation: claims an approved Live start command with its approval record.
    pub fn claim_live_start(
        &self,
        run_id: Option<&RunId>,
    ) -> Result<Option<ClaimedLiveCommand>, ControlError> {
        let body = ApiClaimLiveStartRequestV1 {
            api_schema_version: API_SCHEMA_VERSION_V1,
            run_id: run_id.map(|id| id.0.clone()),
        };
        let resp: ApiClaimLiveStartResponseV1 =
            self.request_json("POST", "/v1/worker/claim-live-start", Some(&body))?;
        Ok(resp.claimed)
    }

    /// Worker remote operation: atomically claims a Sandbox or simulated-venue start command.
    pub fn claim_trading_start(
        &self,
        run_id: Option<&RunId>,
        allowed_venue_environments: &[ExecutionEnvironment],
    ) -> Result<Option<ApiClaimedTradingStartV1>, ControlError> {
        let body = ApiClaimTradingStartRequestV1 {
            api_schema_version: API_SCHEMA_VERSION_V1,
            run_id: run_id.map(|id| id.0.clone()),
            allowed_venue_environments: allowed_venue_environments.to_vec(),
        };
        let resp: ApiClaimTradingStartResponseV1 =
            self.request_json("POST", "/v1/worker/claim-start", Some(&body))?;
        Ok(resp.claimed)
    }

    /// Worker remote operation: acquires or renews exclusive worker lease via heartbeat.
    pub fn record_worker_heartbeat(
        &self,
        command: WorkerHeartbeatCommand,
    ) -> Result<WorkerHeartbeatResult, ControlError> {
        let path = format!(
            "/v1/runs/{}/heartbeat",
            percent_encode_segment(&command.run_id.0)
        );
        let body = ApiWorkerHeartbeatRequestV1 {
            api_schema_version: API_SCHEMA_VERSION_V1,
            generation: command.generation,
            spec_hash: command.spec_hash,
            worker_instance_id: command.worker_instance_id,
            lease_ttl_ms: command.lease_ttl_ms,
            telemetry: command.telemetry,
        };
        self.request_json("POST", &path, Some(&body))
    }

    /// Worker remote operation: projects a fenced run lifecycle state transition.
    pub fn record_worker_state(
        &self,
        update: WorkerStateProjection,
    ) -> Result<RunRecord, ControlError> {
        let path = format!(
            "/v1/runs/{}/state",
            percent_encode_segment(&update.run_id.0)
        );
        let body = ApiWorkerStateRequestV1 {
            api_schema_version: API_SCHEMA_VERSION_V1,
            generation: update.generation,
            spec_hash: update.spec_hash,
            next_state: update.next_state,
            detail: update.detail,
            failure_reason: update.failure_reason,
        };
        self.request_json("POST", &path, Some(&body))
    }

    /// Worker remote operation: pushes a fenced telemetry delta (snapshot + orders/fills).
    pub fn record_paper_telemetry(
        &self,
        projection: PaperTelemetryProjection,
    ) -> Result<RunRecord, ControlError> {
        let path = format!(
            "/v1/runs/{}/telemetry",
            percent_encode_segment(&projection.run_id.0)
        );
        let body = ApiWorkerTelemetryRequestV1 {
            api_schema_version: API_SCHEMA_VERSION_V1,
            projection,
        };
        self.request_json("POST", &path, Some(&body))
    }

    /// Worker remote operation: projects final Paper terminal outcome.
    pub fn record_paper_outcome(
        &self,
        projection: PaperOutcomeProjection,
    ) -> Result<RunRecord, ControlError> {
        let path = format!(
            "/v1/runs/{}/outcome/paper",
            percent_encode_segment(&projection.run_id.0)
        );
        let body = ApiPaperOutcomeRequestV1 {
            api_schema_version: API_SCHEMA_VERSION_V1,
            projection,
        };
        self.request_json("POST", &path, Some(&body))
    }

    /// Worker remote operation: polls fenced stop commands for `(run_id, generation)`.
    pub fn poll_stop_command(
        &self,
        run_id: &RunId,
        generation: u64,
    ) -> Result<Option<ClaimedStopCommand>, ControlError> {
        let path = format!(
            "/v1/runs/{}/poll-stop?generation={generation}",
            percent_encode_segment(&run_id.0)
        );
        let resp: PollStopPayload = self.request_json("GET", &path, None::<&()>)?;
        Ok(resp.command)
    }

    /// Worker remote operation: polls fenced pending runtime control commands.
    pub fn poll_runtime_commands(
        &self,
        run_id: &RunId,
        generation: u64,
    ) -> Result<Vec<ClaimedRuntimeCommand>, ControlError> {
        let path = format!(
            "/v1/runs/{}/runtime-commands?generation={generation}",
            percent_encode_segment(&run_id.0)
        );
        let resp: PollRuntimeCommandsPayload = self.request_json("GET", &path, None::<&()>)?;
        Ok(resp.commands)
    }

    /// Worker remote operation: acknowledges execution of a runtime control command.
    pub fn acknowledge_runtime_command(
        &self,
        ack: RuntimeCommandAck,
    ) -> Result<RunRecord, ControlError> {
        let path = format!(
            "/v1/runs/{}/runtime-commands/{}/ack",
            percent_encode_segment(&ack.run_id.0),
            percent_encode_segment(&ack.command_id),
        );
        let body = ApiRuntimeCommandAckRequestV1 {
            api_schema_version: API_SCHEMA_VERSION_V1,
            generation: ack.generation,
            spec_hash: ack.spec_hash,
            action: ack.action,
            succeeded: ack.succeeded,
            detail: ack.detail,
        };
        self.request_json("POST", &path, Some(&body))
    }

    fn request_json<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        method: &str,
        path_and_query: &str,
        body: Option<&Req>,
    ) -> Result<Resp, ControlError> {
        let payload = match body {
            Some(value) => serde_json::to_vec(value).map_err(|_| {
                ControlError::Storage("failed to serialize HTTP request body".into())
            })?,
            None => Vec::new(),
        };

        let target = format!("{}{}", self.base_path, path_and_query);
        let mut stream = self.connect()?;
        let _ = stream.set_read_timeout(Some(self.io_timeout));
        let _ = stream.set_write_timeout(Some(self.io_timeout));

        let host_header = if self.host.contains(':') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        };
        let mut raw_request = format!(
            "{method} {target} HTTP/1.1\r\nHost: {host_header}\r\nAccept: application/json\r\nConnection: close\r\n"
        );
        if let Some(ref token) = self.bearer_token {
            raw_request.push_str(&format!("Authorization: Bearer {token}\r\n"));
        }
        if body.is_some() {
            raw_request.push_str(&format!(
                "Content-Type: application/json\r\nContent-Length: {}\r\n",
                payload.len()
            ));
        }
        raw_request.push_str("\r\n");

        stream
            .write_all(raw_request.as_bytes())
            .and_then(|()| {
                if payload.is_empty() {
                    Ok(())
                } else {
                    stream.write_all(&payload)
                }
            })
            .and_then(|()| stream.flush())
            .map_err(|error| {
                ControlError::Storage(format!(
                    "failed to send control API HTTP request ({})",
                    error.kind()
                ))
            })?;

        let (status, resp_body) = read_http_response(&mut stream)?;
        if (200..300).contains(&status) {
            serde_json::from_slice(&resp_body).map_err(|_| {
                ControlError::Storage(format!(
                    "control API returned invalid JSON payload (status={status})"
                ))
            })
        } else {
            Err(decode_http_error(status, &resp_body))
        }
    }

    fn connect(&self) -> Result<TcpStream, ControlError> {
        let addr_str = if self.host.contains(':') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        };
        let mut addrs = addr_str.to_socket_addrs().map_err(|error| {
            ControlError::Storage(format!(
                "failed to resolve control API address ({})",
                error.kind()
            ))
        })?;
        let Some(first) = addrs.next() else {
            return Err(ControlError::Storage(
                "control API address resolved to no endpoints".into(),
            ));
        };
        TcpStream::connect_timeout(&first, self.connect_timeout).map_err(|error| {
            ControlError::Storage(format!(
                "failed to connect to control API ({})",
                error.kind()
            ))
        })
    }
}

fn parse_host_port(authority: &str) -> Result<(String, u16), ControlError> {
    if let Some(rest) = authority.strip_prefix('[') {
        let Some((host, after)) = rest.split_once(']') else {
            return Err(ControlError::Rejected(
                "invalid IPv6 host syntax in control API URL".into(),
            ));
        };
        if host.is_empty() {
            return Err(ControlError::Rejected(
                "empty IPv6 host in control API URL".into(),
            ));
        }
        let port = match after {
            "" => 80,
            s if s.starts_with(':') => s[1..].parse::<u16>().map_err(|_| {
                ControlError::Rejected("invalid port number in control API URL".into())
            })?,
            _ => {
                return Err(ControlError::Rejected(
                    "invalid authority syntax in control API URL".into(),
                ));
            }
        };
        return Ok((host.to_owned(), port));
    }

    match authority.rsplit_once(':') {
        Some((host, raw_port)) if !host.is_empty() && !host.contains(':') => {
            let port = raw_port.parse::<u16>().map_err(|_| {
                ControlError::Rejected("invalid port number in control API URL".into())
            })?;
            Ok((host.to_owned(), port))
        }
        None if !authority.is_empty() => Ok((authority.to_owned(), 80)),
        _ => Err(ControlError::Rejected(
            "invalid host:port authority in control API URL".into(),
        )),
    }
}

fn read_http_response(stream: &mut TcpStream) -> Result<(u16, Vec<u8>), ControlError> {
    let mut reader = BufReader::new(stream);
    let mut status_line = String::new();
    let status_bytes = read_bounded_line(&mut reader, &mut status_line, MAX_RESPONSE_HEADER_BYTES)?;
    if status_bytes == 0 {
        return Err(ControlError::Storage(
            "control API closed connection without response".into(),
        ));
    }
    let mut parts = status_line.trim_end_matches(['\r', '\n']).splitn(3, ' ');
    let version = parts.next().unwrap_or("");
    let code_str = parts.next().unwrap_or("");
    if version != "HTTP/1.1" && version != "HTTP/1.0" {
        return Err(ControlError::Storage(
            "control API returned unsupported HTTP response version".into(),
        ));
    }
    let status = code_str.parse::<u16>().map_err(|_| {
        ControlError::Storage("control API returned malformed HTTP status code".into())
    })?;

    let mut headers = BTreeMap::new();
    let mut total_header_bytes = status_bytes;
    loop {
        let mut line = String::new();
        let count = read_bounded_line(
            &mut reader,
            &mut line,
            MAX_RESPONSE_HEADER_BYTES.saturating_sub(total_header_bytes),
        )?;
        if count == 0 {
            break;
        }
        total_header_bytes = total_header_bytes.saturating_add(count);
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            break;
        }
        if let Some((name, value)) = trimmed.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_owned());
        }
    }

    let body = if let Some(raw_len) = headers.get("content-length") {
        let content_length = raw_len.parse::<usize>().map_err(|_| {
            ControlError::Storage("control API returned invalid Content-Length".into())
        })?;
        if content_length > MAX_RESPONSE_BODY_BYTES {
            return Err(ControlError::Storage(
                "control API response exceeds maximum body size limit".into(),
            ));
        }
        let mut buf = vec![0u8; content_length];
        if content_length > 0 {
            reader.read_exact(&mut buf).map_err(|error| {
                ControlError::Storage(format!(
                    "failed to read control API response body ({})",
                    error.kind()
                ))
            })?;
        }
        buf
    } else {
        let mut buf = Vec::new();
        (&mut reader)
            .take((MAX_RESPONSE_BODY_BYTES + 1) as u64)
            .read_to_end(&mut buf)
            .map_err(|error| {
                ControlError::Storage(format!(
                    "failed to read control API response body ({})",
                    error.kind()
                ))
            })?;
        if buf.len() > MAX_RESPONSE_BODY_BYTES {
            return Err(ControlError::Storage(
                "control API response exceeds maximum body size limit".into(),
            ));
        }
        buf
    };

    Ok((status, body))
}

fn read_bounded_line<R: BufRead>(
    reader: &mut R,
    out: &mut String,
    max_bytes: usize,
) -> Result<usize, ControlError> {
    let mut total = 0usize;
    loop {
        let buf = reader.fill_buf().map_err(|error| {
            ControlError::Storage(format!(
                "failed to read control API response header ({})",
                error.kind()
            ))
        })?;
        if buf.is_empty() {
            return Ok(total);
        }
        let (consume, found_newline) = match buf.iter().position(|byte| *byte == b'\n') {
            Some(pos) => (pos + 1, true),
            None => (buf.len(), false),
        };
        if total + consume > max_bytes {
            return Err(ControlError::Storage(
                "control API response headers exceed limit".into(),
            ));
        }
        let chunk = std::str::from_utf8(&buf[..consume]).map_err(|_| {
            ControlError::Storage("control API returned non-UTF-8 HTTP headers".into())
        })?;
        out.push_str(chunk);
        reader.consume(consume);
        total += consume;
        if found_newline {
            return Ok(total);
        }
    }
}

#[derive(Deserialize)]
struct OwnedApiErrorPayload {
    error_code: String,
    message: String,
}

fn decode_http_error(status: u16, body: &[u8]) -> ControlError {
    if let Ok(parsed) = serde_json::from_slice::<OwnedApiErrorPayload>(body) {
        return match parsed.error_code.as_str() {
            "empty_idempotency_key" => ControlError::EmptyIdempotencyKey,
            "run_not_found" => ControlError::RunNotFound {
                run_id: parsed.message,
            },
            "idempotency_conflict" => ControlError::IdempotencyConflict {
                run_id: parsed.message,
            },
            "run_already_exists" => ControlError::RunAlreadyExists {
                run_id: parsed.message,
            },
            "stale_generation" => ControlError::StaleGeneration {
                run_id: parsed.message,
                expected: 0,
                got: 0,
            },
            "worker_lease_conflict" => ControlError::WorkerLeaseConflict {
                run_id: String::new(),
                holder: parsed.message,
            },
            "live_approval_required" => ControlError::LiveApprovalRequired {
                run_id: parsed.message,
            },
            "live_approval_expired" => ControlError::LiveApprovalExpired {
                run_id: parsed.message,
            },
            "approval_spec_mismatch" => ControlError::ApprovalSpecMismatch {
                run_id: parsed.message,
            },
            "spec_hash_mismatch" => ControlError::SpecHashMismatch {
                run_id: parsed.message,
            },
            "unauthorized" => {
                ControlError::Rejected("control API authentication failed (unauthorized)".into())
            }
            _ => ControlError::Rejected(format!(
                "control API error ({status} {}): {}",
                parsed.error_code, parsed.message
            )),
        };
    }
    let _ = std::any::type_name::<ApiErrorResponseV1>();
    ControlError::Storage(format!(
        "control API returned HTTP status {status} without structured error body"
    ))
}

fn percent_encode_segment(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        let unreserved = byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~');
        if unreserved {
            out.push(char::from(byte));
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

fn append_query(mut path: String, params: &[String]) -> String {
    if !params.is_empty() {
        path.push('?');
        path.push_str(&params.join("&"));
    }
    path
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ControlHttpConfig, ControlHttpServer, FixedClock, InMemoryAuditLog, InMemoryRunStore,
        LocalRunControl,
    };
    use mountainsea_core::{
        AccountBinding, ClientId, DataClientSpec, DataEnvironment, DataSubscription, ExecutionSpec,
        InstrumentId, MarketDataProfile, Product, RunKind, StrategyRef, TradingProfile, Venue,
    };
    use std::sync::Arc;

    fn sample_paper_spec(run_id: &str) -> RunSpec {
        RunSpec {
            schema_version: 1,
            run_id: RunId(run_id.into()),
            kind: RunKind::Trading,
            trading_profile: TradingProfile::Paper,
            strategy: StrategyRef {
                key: "smoke.exec-tester".into(),
                version: "1.0.0".into(),
            },
            strategy_parameters: mountainsea_core::empty_strategy_parameters(),
            data_clients: vec![DataClientSpec {
                id: ClientId("binance-md".into()),
                venue: Venue::Binance,
                product: Product::UsdM,
                environment: DataEnvironment::Live,
                market_data_profile: MarketDataProfile::PublicStream,
                instruments: vec![InstrumentId("BTCUSDT-PERP.BINANCE".into())],
                subscriptions: vec![DataSubscription::Quotes],
                credential_ref: None,
                polymarket_discovery: None,
            }],
            execution: ExecutionSpec::sandbox(
                ClientId("binance-paper".into()),
                Venue::Binance,
                Product::UsdM,
                AccountBinding("paper:btc".into()),
            ),
            risk_profile: "paper-conservative".into(),
            risk_limits: None,
        }
    }

    #[test]
    fn http_client_redacts_token_and_rejects_bad_urls() {
        let client = ControlHttpClient::new(
            "http://127.0.0.1:8080/",
            Some("SECRET_BEARER_TOKEN_123".into()),
        )
        .unwrap();
        let debug = format!("{client:?}");
        assert!(!debug.contains("SECRET_BEARER_TOKEN_123"));
        assert!(debug.contains("<redacted>"));

        assert!(ControlHttpClient::new("https://127.0.0.1:8080", None).is_err());
        assert!(ControlHttpClient::new("http://user:pass@127.0.0.1:8080", None).is_err());
        assert!(ControlHttpClient::new("", None).is_err());
    }

    #[test]
    fn http_client_drives_full_remote_operator_and_worker_lease_lifecycle() {
        let clock = Arc::new(FixedClock::new(100_000));
        let control = Arc::new(
            LocalRunControl::new(
                InMemoryRunStore::new(),
                InMemoryAuditLog::new(),
                Arc::clone(&clock),
            )
            .with_command_ttl_ms(60_000),
        );
        let server = ControlHttpServer::bind(
            "127.0.0.1:0",
            Arc::clone(&control),
            ControlHttpConfig {
                bearer_token: Some("remote-test-token".into()),
                ..ControlHttpConfig::default()
            },
        )
        .unwrap();
        let base_url = format!("http://{}", server.local_addr());
        let handle = server.spawn();

        // Missing token is rejected on /v1/* but allowed on /healthz.
        let unauth = ControlHttpClient::new(&base_url, None).unwrap();
        assert_eq!(unauth.healthz().unwrap()["status"], "ok");
        assert!(unauth.list_runs().is_err());

        let client = ControlHttpClient::new(&base_url, Some("remote-test-token".into())).unwrap();
        let spec = sample_paper_spec("remote-paper-1");
        let submitted = client
            .submit_paper_run(&spec, "remote-idem-1".into(), 1)
            .unwrap();
        assert_eq!(submitted.accepted.generation, 1);

        // Remote worker claims command and acquires exclusive lease via heartbeat.
        let claimed = client
            .claim_trading_start(Some(&RunId("remote-paper-1".into())), &[])
            .unwrap()
            .expect("expected sandbox claim");
        let ApiClaimedTradingStartV1::Sandbox(cmd) = claimed else {
            panic!("expected Sandbox claim");
        };
        assert_eq!(cmd.generation, 1);

        for next_state in [RunState::Starting, RunState::Ready, RunState::Running] {
            client
                .record_worker_state(WorkerStateProjection {
                    run_id: RunId("remote-paper-1".into()),
                    generation: 1,
                    spec_hash: cmd.spec_hash,
                    next_state,
                    detail: None,
                    failure_reason: None,
                })
                .unwrap();
        }
        let hb = client
            .record_worker_heartbeat(WorkerHeartbeatCommand {
                run_id: RunId("remote-paper-1".into()),
                generation: 1,
                spec_hash: cmd.spec_hash,
                worker_instance_id: "remote-worker-1".into(),
                lease_ttl_ms: Some(5_000),
                telemetry: None,
            })
            .unwrap();
        assert_eq!(hb.lease.worker_instance_id, "remote-worker-1");
        assert!(!hb.stop_requested);

        // Competing worker is fenced off with WorkerLeaseConflict over HTTP.
        assert!(matches!(
            client.record_worker_heartbeat(WorkerHeartbeatCommand {
                run_id: RunId("remote-paper-1".into()),
                generation: 1,
                spec_hash: cmd.spec_hash,
                worker_instance_id: "remote-worker-2".into(),
                lease_ttl_ms: Some(5_000),
                telemetry: None,
            }),
            Err(ControlError::WorkerLeaseConflict { .. })
        ));

        // Remote operator issues Pause, worker polls + acks, then Stop.
        client
            .issue_runtime_control(
                &RunId("remote-paper-1".into()),
                1,
                "remote-pause-1".into(),
                RuntimeControlAction::PauseStrategy,
                Some("ops pause".into()),
            )
            .unwrap();
        let pending = client
            .poll_runtime_commands(&RunId("remote-paper-1".into()), 1)
            .unwrap();
        assert_eq!(pending.len(), 1);
        client
            .acknowledge_runtime_command(RuntimeCommandAck {
                command_id: pending[0].command_id.clone(),
                run_id: RunId("remote-paper-1".into()),
                generation: 1,
                spec_hash: cmd.spec_hash,
                action: RuntimeControlAction::PauseStrategy,
                succeeded: true,
                detail: "paused remotely".into(),
            })
            .unwrap();

        client
            .request_stop(
                &RunId("remote-paper-1".into()),
                1,
                "remote-stop-1".into(),
                WorkerStopPolicyV1::Graceful,
                Some("done".into()),
            )
            .unwrap();
        assert!(
            client
                .poll_stop_command(&RunId("remote-paper-1".into()), 1)
                .unwrap()
                .is_some()
        );
        client
            .record_paper_outcome(PaperOutcomeProjection {
                run_id: RunId("remote-paper-1".into()),
                generation: 1,
                spec_hash: cmd.spec_hash,
                final_state: RunState::Stopped,
                connected_data_clients: vec!["binance-md".into()],
                ready_instruments: vec!["BTCUSDT-PERP.BINANCE".into()],
                first_market_data_observed: true,
                finalization_completed: Some(true),
                failure_reason: None,
            })
            .unwrap();
        let final_record = client.get_run(&RunId("remote-paper-1".into())).unwrap();
        assert_eq!(final_record.observed_state, RunState::Stopped);
        assert!(
            !client
                .list_audit(&AuditQuery {
                    run_id: Some("remote-paper-1".into()),
                    limit: None,
                })
                .unwrap()
                .is_empty()
        );

        handle.shutdown();
    }
}
