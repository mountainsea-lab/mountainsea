//! Pure-Rust HTTP/1.1 JSON ingress adapter for the local control plane.
//!
//! Intentionally depends only on `std::net` + `serde_json` + `mountainsea-control` domain types:
//! no Nautilus runtime, no Python, no `unsafe`, bounded request sizes, and zero secret echoing.

use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::Duration,
};

use mountainsea_core::{BacktestRunSpec, ExecutionEnvironment, RunId, RunState, SpecHash};
use mountainsea_strategy::{
    STRATEGY_METADATA_SCHEMA_VERSION_V1, find_strategy_metadata, registered_strategy_catalog,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    API_SCHEMA_VERSION_V1, ApiSubmitRunRequestV1, ApproveLiveRunCommand, AuditLog, AuditQuery,
    ClaimedLiveCommand, ClaimedPaperCommand, ClaimedVenueCommand, Clock, ControlError,
    LocalRunControl, PaperOutcomeProjection, PaperTelemetryProjection, RotatingFileLog, RunStore,
    RuntimeCommandAck, RuntimeControlAction, RuntimeControlCommand, StopRunCommand,
    SubmitBacktestCommand, TelemetryQuery, WORKER_PROTOCOL_VERSION_V1, WorkerHeartbeatCommand,
    WorkerStateProjection, WorkerStopPolicyV1,
};

const MAX_HEADER_BYTES: usize = 16 * 1024;
const MAX_HEADER_COUNT: usize = 64;
const MAX_BODY_BYTES: usize = 1024 * 1024;
const SOCKET_IO_TIMEOUT: Duration = Duration::from_secs(5);
const ACCEPT_POLL_INTERVAL: Duration = Duration::from_millis(25);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiSubmitBacktestRequestV1 {
    pub api_schema_version: u32,
    pub idempotency_key: String,
    #[serde(default)]
    pub generation: u64,
    #[serde(default)]
    pub data_base_dir: Option<String>,
    pub spec: BacktestRunSpec,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiStopRunRequestV1 {
    pub api_schema_version: u32,
    pub idempotency_key: String,
    pub expected_generation: u64,
    #[serde(default = "default_graceful_stop")]
    pub stop_policy: WorkerStopPolicyV1,
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiRuntimeControlRequestV1 {
    pub api_schema_version: u32,
    pub idempotency_key: String,
    pub expected_generation: u64,
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiWorkerHeartbeatRequestV1 {
    pub api_schema_version: u32,
    pub generation: u64,
    pub spec_hash: SpecHash,
    pub worker_instance_id: String,
    #[serde(default)]
    pub lease_ttl_ms: Option<u64>,
    #[serde(default)]
    pub telemetry: Option<PaperTelemetryProjection>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiClaimTradingStartRequestV1 {
    pub api_schema_version: u32,
    #[serde(default)]
    pub run_id: Option<String>,
    #[serde(default)]
    pub allowed_venue_environments: Vec<ExecutionEnvironment>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ApiClaimedTradingStartV1 {
    Sandbox(Box<ClaimedPaperCommand>),
    Venue(Box<ClaimedVenueCommand>),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiClaimTradingStartResponseV1 {
    pub claimed: Option<ApiClaimedTradingStartV1>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiWorkerStateRequestV1 {
    pub api_schema_version: u32,
    pub generation: u64,
    pub spec_hash: SpecHash,
    pub next_state: RunState,
    #[serde(default)]
    pub detail: Option<String>,
    #[serde(default)]
    pub failure_reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiWorkerTelemetryRequestV1 {
    pub api_schema_version: u32,
    pub projection: PaperTelemetryProjection,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiPaperOutcomeRequestV1 {
    pub api_schema_version: u32,
    pub projection: PaperOutcomeProjection,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiApproveLiveRunRequestV1 {
    pub api_schema_version: u32,
    pub approval_ref: String,
    pub generation: u64,
    pub spec_hash: SpecHash,
    pub approved_by: String,
    pub ttl_ms: u64,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiClaimLiveStartRequestV1 {
    pub api_schema_version: u32,
    #[serde(default)]
    pub run_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiClaimLiveStartResponseV1 {
    pub claimed: Option<ClaimedLiveCommand>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiRuntimeCommandAckRequestV1 {
    pub api_schema_version: u32,
    pub generation: u64,
    pub spec_hash: SpecHash,
    pub action: RuntimeControlAction,
    pub succeeded: bool,
    pub detail: String,
}

const fn default_graceful_stop() -> WorkerStopPolicyV1 {
    WorkerStopPolicyV1::Graceful
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiErrorResponseV1 {
    pub error_code: &'static str,
    pub message: String,
}

/// Configuration for [`ControlHttpServer`].
#[derive(Clone, Default)]
pub struct ControlHttpConfig {
    /// Optional operator bearer token required on `/v1/*` routes (`Authorization: Bearer <token>`).
    /// Grants full read + write + runtime-control + worker protocol access.
    /// `/healthz` remains accessible for liveness checks. Never logged or echoed.
    pub bearer_token: Option<String>,
    /// Optional read-only monitoring bearer token (`MOUNTAINSEA_CONTROL_READ_TOKEN`).
    /// Grants strictly read-only `GET` access to observation and metadata routes
    /// (`/v1/capabilities`, `/v1/strategies*`, `/v1/runs`, `/v1/runs/{id}`,
    /// `/v1/runs/{id}/{telemetry,orders,fills}`, `/v1/audit`, `/v1/outbox`, `/v1/approvals`),
    /// explicitly rejecting all `POST` mutations and internal worker endpoints with `403`.
    /// Never logged or echoed.
    pub read_only_token: Option<String>,
    /// Optional storage backend label reported by `GET /v1/capabilities` (e.g. `"json"` or `"sqlite"`).
    pub storage_backend: Option<String>,
    /// Optional size-rotating file log sink for server lifecycle, mutations, and HTTP errors.
    /// Authorization headers and bearer tokens are never written to this sink.
    pub log_sink: Option<RotatingFileLog>,
}

impl std::fmt::Debug for ControlHttpConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ControlHttpConfig")
            .field(
                "bearer_token",
                &self.bearer_token.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "read_only_token",
                &self.read_only_token.as_ref().map(|_| "<redacted>"),
            )
            .field("storage_backend", &self.storage_backend)
            .field("log_sink", &self.log_sink.as_ref().map(|l| l.path()))
            .finish()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AuthScope {
    Operator,
    ReadOnly,
}

impl AuthScope {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Operator => "operator",
            Self::ReadOnly => "read_only",
        }
    }
}

/// Bound pure-Rust HTTP/1.1 server exposing the v1 control-plane JSON routes.
pub struct ControlHttpServer<S, A, C> {
    listener: TcpListener,
    local_addr: SocketAddr,
    control: Arc<LocalRunControl<S, A, C>>,
    config: ControlHttpConfig,
}

/// Background server handle supporting clean shutdown and thread join.
pub struct ControlHttpHandle {
    local_addr: SocketAddr,
    shutdown: Arc<AtomicBool>,
    join: Option<JoinHandle<()>>,
}

impl ControlHttpHandle {
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn shutdown(mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}

impl Drop for ControlHttpHandle {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}

impl<S, A, C> ControlHttpServer<S, A, C>
where
    S: RunStore + 'static,
    A: AuditLog + 'static,
    C: Clock + 'static,
{
    /// Binds a TCP listener at `bind_addr` (e.g. `"127.0.0.1:8080"` or `"127.0.0.1:0"`).
    pub fn bind(
        bind_addr: &str,
        control: Arc<LocalRunControl<S, A, C>>,
        config: ControlHttpConfig,
    ) -> Result<Self, ControlError> {
        let listener = TcpListener::bind(bind_addr).map_err(|error| {
            ControlError::Storage(format!(
                "failed to bind control HTTP listener ({})",
                error.kind()
            ))
        })?;
        let local_addr = listener.local_addr().map_err(|error| {
            ControlError::Storage(format!(
                "failed to inspect bound control HTTP address ({})",
                error.kind()
            ))
        })?;
        listener.set_nonblocking(true).map_err(|error| {
            ControlError::Storage(format!(
                "failed to configure nonblocking listener ({})",
                error.kind()
            ))
        })?;
        Ok(Self {
            listener,
            local_addr,
            control,
            config,
        })
    }

    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Spawns the HTTP accept loop on a dedicated background thread and returns a shutdown handle.
    pub fn spawn(self) -> ControlHttpHandle {
        let local_addr = self.local_addr;
        let shutdown = Arc::new(AtomicBool::new(false));
        let shutdown_flag = Arc::clone(&shutdown);
        let join = thread::spawn(move || {
            self.serve_until(&shutdown_flag);
        });
        ControlHttpHandle {
            local_addr,
            shutdown,
            join: Some(join),
        }
    }

    /// Runs the HTTP accept loop on the current thread until `shutdown` becomes `true`.
    pub fn serve_until(self, shutdown: &AtomicBool) {
        let config = Arc::new(self.config);
        while !shutdown.load(Ordering::SeqCst) {
            match self.listener.accept() {
                Ok((stream, _peer)) => {
                    let control = Arc::clone(&self.control);
                    let config = Arc::clone(&config);
                    thread::spawn(move || {
                        handle_connection(stream, control.as_ref(), config.as_ref());
                    });
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(ACCEPT_POLL_INTERVAL);
                }
                Err(_) => {
                    thread::sleep(ACCEPT_POLL_INTERVAL);
                }
            }
        }
    }
}

struct HttpRequest {
    method: String,
    path: String,
    query: BTreeMap<String, String>,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

struct HttpResponse {
    status: u16,
    reason: &'static str,
    body: String,
}

impl HttpResponse {
    fn json(status: u16, reason: &'static str, value: &Value) -> Self {
        let body = serde_json::to_string_pretty(value).unwrap_or_else(|_| {
            "{\"error_code\":\"internal\",\"message\":\"serialization error\"}".into()
        });
        Self {
            status,
            reason,
            body,
        }
    }

    fn error(
        status: u16,
        reason: &'static str,
        error_code: &'static str,
        message: impl Into<String>,
    ) -> Self {
        let payload = ApiErrorResponseV1 {
            error_code,
            message: message.into(),
        };
        let body = serde_json::to_string_pretty(&payload).unwrap_or_else(|_| {
            "{\"error_code\":\"internal\",\"message\":\"serialization error\"}".into()
        });
        Self {
            status,
            reason,
            body,
        }
    }
}

fn handle_connection<S: RunStore, A: AuditLog, C: Clock>(
    mut stream: TcpStream,
    control: &LocalRunControl<S, A, C>,
    config: &ControlHttpConfig,
) {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_read_timeout(Some(SOCKET_IO_TIMEOUT));
    let _ = stream.set_write_timeout(Some(SOCKET_IO_TIMEOUT));

    let (method, path, response) = match read_http_request(&mut stream) {
        Ok(request) => {
            let method = request.method.clone();
            let path = request.path.clone();
            let response = route_request(&request, control, config);
            (Some(method), Some(path), response)
        }
        Err(response) => (None, None, response),
    };

    if let Some(ref sink) = config.log_sink {
        log_http_exchange(
            sink,
            method.as_deref(),
            path.as_deref(),
            response.status,
            response.reason,
        );
    }

    let _ = write_http_response(&mut stream, &response);
}

fn log_http_exchange(
    sink: &RotatingFileLog,
    method: Option<&str>,
    path: Option<&str>,
    status: u16,
    reason: &str,
) {
    let method = method.unwrap_or("INVALID");
    let path = path.unwrap_or("<malformed>");
    if status >= 500 {
        sink.write_line(
            "ERROR",
            "control-api",
            &format!("http {method} {path} -> {status} {reason}"),
        );
        return;
    }
    if status >= 400 {
        sink.write_line(
            "WARN",
            "control-api",
            &format!("http {method} {path} -> {status} {reason}"),
        );
        return;
    }
    // Skip high-frequency 2xx polls (healthz, GET reads, worker heartbeats/telemetry/claims).
    if method == "GET"
        || path == "/healthz"
        || path.ends_with("/heartbeat")
        || path.ends_with("/telemetry")
        || path.contains("/claim")
    {
        return;
    }
    sink.write_line(
        "INFO",
        "control-api",
        &format!("http {method} {path} -> {status} {reason}"),
    );
}

fn read_http_request(stream: &mut TcpStream) -> Result<HttpRequest, HttpResponse> {
    let mut reader = BufReader::new(stream);
    let mut request_line = String::new();
    let bytes_read =
        read_bounded_line(&mut reader, &mut request_line, MAX_HEADER_BYTES).map_err(|_| {
            HttpResponse::error(
                400,
                "Bad Request",
                "bad_request",
                "invalid HTTP request line",
            )
        })?;
    if bytes_read == 0 {
        return Err(HttpResponse::error(
            400,
            "Bad Request",
            "bad_request",
            "empty HTTP request",
        ));
    }

    let parts: Vec<&str> = request_line
        .trim_end_matches(['\r', '\n'])
        .split(' ')
        .collect();
    if parts.len() != 3 {
        return Err(HttpResponse::error(
            400,
            "Bad Request",
            "bad_request",
            "malformed HTTP request line",
        ));
    }
    let method = parts[0].to_owned();
    let raw_target = parts[1];
    let version = parts[2];
    if version != "HTTP/1.1" && version != "HTTP/1.0" {
        return Err(HttpResponse::error(
            505,
            "HTTP Version Not Supported",
            "unsupported_http_version",
            "only HTTP/1.0 and HTTP/1.1 are supported",
        ));
    }

    let (path, query) = parse_target(raw_target)?;

    let mut headers = BTreeMap::new();
    let mut header_bytes = bytes_read;
    let mut header_count = 0usize;
    loop {
        let mut line = String::new();
        let count = read_bounded_line(
            &mut reader,
            &mut line,
            MAX_HEADER_BYTES.saturating_sub(header_bytes),
        )
        .map_err(|_| {
            HttpResponse::error(
                431,
                "Request Header Fields Too Large",
                "headers_too_large",
                "HTTP headers exceed limit",
            )
        })?;
        if count == 0 {
            break;
        }
        header_bytes = header_bytes.saturating_add(count);
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            break;
        }
        header_count += 1;
        if header_count > MAX_HEADER_COUNT {
            return Err(HttpResponse::error(
                431,
                "Request Header Fields Too Large",
                "too_many_headers",
                "too many HTTP headers",
            ));
        }
        let Some((name, value)) = trimmed.split_once(':') else {
            return Err(HttpResponse::error(
                400,
                "Bad Request",
                "bad_header",
                "malformed HTTP header",
            ));
        };
        headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_owned());
    }

    if headers
        .get("transfer-encoding")
        .is_some_and(|val| !val.eq_ignore_ascii_case("identity"))
    {
        return Err(HttpResponse::error(
            501,
            "Not Implemented",
            "unsupported_transfer_encoding",
            "chunked transfer encoding is not supported; send Content-Length",
        ));
    }

    let content_length = match headers.get("content-length") {
        None => 0usize,
        Some(raw) => raw.parse::<usize>().map_err(|_| {
            HttpResponse::error(
                400,
                "Bad Request",
                "invalid_content_length",
                "invalid Content-Length header",
            )
        })?,
    };
    if content_length > MAX_BODY_BYTES {
        return Err(HttpResponse::error(
            413,
            "Payload Too Large",
            "payload_too_large",
            format!("request body exceeds {MAX_BODY_BYTES} byte limit"),
        ));
    }

    let mut body = vec![0u8; content_length];
    if content_length > 0 {
        reader.read_exact(&mut body).map_err(|_| {
            HttpResponse::error(
                400,
                "Bad Request",
                "incomplete_body",
                "failed to read full HTTP request body",
            )
        })?;
    }

    Ok(HttpRequest {
        method,
        path,
        query,
        headers,
        body,
    })
}

fn read_bounded_line<R: BufRead>(
    reader: &mut R,
    out: &mut String,
    max_bytes: usize,
) -> Result<usize, ()> {
    let mut total = 0usize;
    loop {
        let buf = reader.fill_buf().map_err(|_| ())?;
        if buf.is_empty() {
            return Ok(total);
        }
        let (consume, found_newline) = match buf.iter().position(|byte| *byte == b'\n') {
            Some(pos) => (pos + 1, true),
            None => (buf.len(), false),
        };
        if total + consume > max_bytes {
            return Err(());
        }
        let chunk = std::str::from_utf8(&buf[..consume]).map_err(|_| ())?;
        out.push_str(chunk);
        reader.consume(consume);
        total += consume;
        if found_newline {
            return Ok(total);
        }
    }
}

fn parse_target(target: &str) -> Result<(String, BTreeMap<String, String>), HttpResponse> {
    if !target.starts_with('/') {
        return Err(HttpResponse::error(
            400,
            "Bad Request",
            "bad_target",
            "request path must start with '/'",
        ));
    }
    let (raw_path, raw_query) = match target.split_once('?') {
        Some((path, query)) => (path, Some(query)),
        None => (target, None),
    };
    let path = percent_decode(raw_path).map_err(|_| {
        HttpResponse::error(
            400,
            "Bad Request",
            "bad_path_encoding",
            "invalid percent-encoding in URL path",
        )
    })?;
    let mut query = BTreeMap::new();
    if let Some(raw_query) = raw_query {
        for pair in raw_query.split('&').filter(|entry| !entry.is_empty()) {
            let (raw_key, raw_value) = pair.split_once('=').unwrap_or((pair, ""));
            let key = percent_decode(raw_key).map_err(|_| {
                HttpResponse::error(
                    400,
                    "Bad Request",
                    "bad_query_encoding",
                    "invalid percent-encoding in query key",
                )
            })?;
            let value = percent_decode(raw_value).map_err(|_| {
                HttpResponse::error(
                    400,
                    "Bad Request",
                    "bad_query_encoding",
                    "invalid percent-encoding in query value",
                )
            })?;
            query.insert(key, value);
        }
    }
    Ok((path, query))
}

fn percent_decode(input: &str) -> Result<String, ()> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err(());
            }
            let hi = decode_hex(bytes[i + 1]).ok_or(())?;
            let lo = decode_hex(bytes[i + 2]).ok_or(())?;
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| ())
}

const fn decode_hex(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn route_request<S: RunStore, A: AuditLog, C: Clock>(
    request: &HttpRequest,
    control: &LocalRunControl<S, A, C>,
    config: &ControlHttpConfig,
) -> HttpResponse {
    if request.path == "/healthz" {
        if request.method != "GET" {
            return method_not_allowed();
        }
        return HttpResponse::json(
            200,
            "OK",
            &json!({
                "status": "ok",
                "api_schema_version": API_SCHEMA_VERSION_V1,
                "worker_protocol_version": WORKER_PROTOCOL_VERSION_V1,
            }),
        );
    }

    let auth_scope = match authenticate(&request.headers, config) {
        Ok(scope) => scope,
        Err(response) => return response,
    };

    let segments: Vec<&str> = request
        .path
        .trim_start_matches('/')
        .split('/')
        .filter(|segment| !segment.is_empty())
        .collect();

    if auth_scope == AuthScope::ReadOnly && !is_read_only_route(request.method.as_str(), &segments)
    {
        return HttpResponse::error(
            403,
            "Forbidden",
            "forbidden",
            "read-only token is not permitted to access this route or method",
        );
    }

    match (request.method.as_str(), segments.as_slice()) {
        ("GET", ["v1", "capabilities"]) => handle_get_capabilities(auth_scope, config),
        ("GET", ["v1", "strategies"]) => handle_list_strategies(),
        ("GET", ["v1", "strategies", key, version]) => handle_get_strategy(key, version),
        ("POST", ["v1", "runs"]) => handle_submit_paper(request, control),
        ("POST", ["v1", "runs", "backtest"]) => handle_submit_backtest(request, control),
        ("GET", ["v1", "runs"]) => match control.list_runs() {
            Ok(runs) => HttpResponse::json(200, "OK", &json!({ "runs": runs })),
            Err(error) => map_control_error(error),
        },
        ("GET", ["v1", "runs", run_id]) => match control.get_run(&RunId((*run_id).to_owned())) {
            Ok(record) => HttpResponse::json(200, "OK", &json!(record)),
            Err(error) => map_control_error(error),
        },
        ("GET", ["v1", "runs", run_id, "telemetry"]) => handle_get_telemetry(run_id, control),
        ("GET", ["v1", "runs", run_id, "orders"]) => handle_list_orders(request, run_id, control),
        ("GET", ["v1", "runs", run_id, "fills"]) => handle_list_fills(request, run_id, control),
        ("GET", ["v1", "runs", run_id, "equity-curve"]) => {
            handle_list_equity_curve(request, run_id, control)
        }
        ("POST", ["v1", "runs", run_id, "stop"]) => handle_stop_run(request, run_id, control),
        ("POST", ["v1", "runs", run_id, "pause"]) => handle_runtime_control(
            request,
            run_id,
            RuntimeControlAction::PauseStrategy,
            control,
        ),
        ("POST", ["v1", "runs", run_id, "resume"]) => handle_runtime_control(
            request,
            run_id,
            RuntimeControlAction::ResumeStrategy,
            control,
        ),
        ("POST", ["v1", "runs", run_id, "cancel-orders"]) => handle_runtime_control(
            request,
            run_id,
            RuntimeControlAction::CancelOpenOrders,
            control,
        ),
        ("POST", ["v1", "runs", run_id, "flatten"]) => handle_runtime_control(
            request,
            run_id,
            RuntimeControlAction::FlattenPositions,
            control,
        ),
        ("POST", ["v1", "runs", run_id, "flatten-unhedged"]) => handle_runtime_control(
            request,
            run_id,
            RuntimeControlAction::FlattenUnhedged,
            control,
        ),
        ("POST", ["v1", "runs", run_id, "heartbeat"]) => {
            handle_worker_heartbeat(request, run_id, control)
        }
        ("POST", ["v1", "runs", run_id, "state"]) => handle_worker_state(request, run_id, control),
        ("POST", ["v1", "runs", run_id, "telemetry"]) => {
            handle_worker_telemetry(request, run_id, control)
        }
        ("POST", ["v1", "runs", run_id, "outcome", "paper"]) => {
            handle_paper_outcome(request, run_id, control)
        }
        ("GET", ["v1", "runs", run_id, "poll-stop"]) => handle_poll_stop(request, run_id, control),
        ("GET", ["v1", "runs", run_id, "runtime-commands"]) => {
            handle_poll_runtime_commands(request, run_id, control)
        }
        ("POST", ["v1", "runs", run_id, "runtime-commands", command_id, "ack"]) => {
            handle_ack_runtime_command(request, run_id, command_id, control)
        }
        ("POST", ["v1", "runs", run_id, "approve"]) => {
            handle_approve_live_run(request, run_id, control)
        }
        ("GET", ["v1", "approvals"]) => handle_list_approvals(request, control),
        ("POST", ["v1", "worker", "claim-start"]) => handle_claim_trading_start(request, control),
        ("POST", ["v1", "worker", "claim-live-start"]) => handle_claim_live_start(request, control),
        ("GET", ["v1", "outbox"]) => handle_list_outbox(request, control),
        ("GET", ["v1", "audit"]) => handle_list_audit(request, control),
        (_, ["v1", "capabilities"])
        | (_, ["v1", "strategies"])
        | (_, ["v1", "strategies", _, _])
        | (_, ["v1", "runs"])
        | (_, ["v1", "runs", "backtest"])
        | (_, ["v1", "runs", _])
        | (_, ["v1", "runs", _, "telemetry"])
        | (_, ["v1", "runs", _, "orders"])
        | (_, ["v1", "runs", _, "fills"])
        | (_, ["v1", "runs", _, "equity-curve"])
        | (_, ["v1", "runs", _, "stop"])
        | (_, ["v1", "runs", _, "pause"])
        | (_, ["v1", "runs", _, "resume"])
        | (_, ["v1", "runs", _, "cancel-orders"])
        | (_, ["v1", "runs", _, "flatten"])
        | (_, ["v1", "runs", _, "flatten-unhedged"])
        | (_, ["v1", "runs", _, "approve"])
        | (_, ["v1", "runs", _, "heartbeat"])
        | (_, ["v1", "runs", _, "state"])
        | (_, ["v1", "runs", _, "outcome", "paper"])
        | (_, ["v1", "runs", _, "poll-stop"])
        | (_, ["v1", "runs", _, "runtime-commands"])
        | (_, ["v1", "runs", _, "runtime-commands", _, "ack"])
        | (_, ["v1", "approvals"])
        | (_, ["v1", "worker", "claim-start"])
        | (_, ["v1", "worker", "claim-live-start"])
        | (_, ["v1", "outbox"])
        | (_, ["v1", "audit"]) => method_not_allowed(),
        _ => HttpResponse::error(404, "Not Found", "not_found", "route not found"),
    }
}

fn handle_submit_paper<S: RunStore, A: AuditLog, C: Clock>(
    request: &HttpRequest,
    control: &LocalRunControl<S, A, C>,
) -> HttpResponse {
    let payload: ApiSubmitRunRequestV1 = match serde_json::from_slice(&request.body) {
        Ok(value) => value,
        Err(_) => {
            return HttpResponse::error(
                400,
                "Bad Request",
                "invalid_json",
                "invalid ApiSubmitRunRequestV1 JSON payload",
            );
        }
    };
    match control.submit_api_request_v1(payload, Vec::new()) {
        Ok(result) => {
            let (status, reason) = if result.replayed {
                (200, "OK")
            } else {
                (201, "Created")
            };
            HttpResponse::json(
                status,
                reason,
                &json!({
                    "run_id": result.accepted.run_id.0,
                    "generation": result.accepted.generation,
                    "replayed": result.replayed,
                    "command_id": result.command_id,
                    "spec_hash_hex": result.spec_hash_hex,
                    "record": result.record,
                    "outbox_entry": result.outbox_entry,
                }),
            )
        }
        Err(error) => map_control_error(error),
    }
}

fn handle_submit_backtest<S: RunStore, A: AuditLog, C: Clock>(
    request: &HttpRequest,
    control: &LocalRunControl<S, A, C>,
) -> HttpResponse {
    let payload: ApiSubmitBacktestRequestV1 = match serde_json::from_slice(&request.body) {
        Ok(value) => value,
        Err(_) => {
            return HttpResponse::error(
                400,
                "Bad Request",
                "invalid_json",
                "invalid ApiSubmitBacktestRequestV1 JSON payload",
            );
        }
    };
    if payload.api_schema_version != API_SCHEMA_VERSION_V1 {
        return HttpResponse::error(
            400,
            "Bad Request",
            "unsupported_api_schema_version",
            format!(
                "unsupported API schema version: {}",
                payload.api_schema_version
            ),
        );
    }
    match control.submit_backtest_run(SubmitBacktestCommand {
        idempotency_key: payload.idempotency_key,
        generation: payload.generation,
        spec: payload.spec,
        data_base_dir: payload.data_base_dir,
    }) {
        Ok(result) => {
            let (status, reason) = if result.replayed {
                (200, "OK")
            } else {
                (201, "Created")
            };
            HttpResponse::json(
                status,
                reason,
                &json!({
                    "run_id": result.accepted.run_id.0,
                    "generation": result.accepted.generation,
                    "replayed": result.replayed,
                    "command_id": result.command_id,
                    "spec_hash_hex": result.spec_hash_hex,
                    "record": result.record,
                    "outbox_entry": result.outbox_entry,
                }),
            )
        }
        Err(error) => map_control_error(error),
    }
}

fn handle_stop_run<S: RunStore, A: AuditLog, C: Clock>(
    request: &HttpRequest,
    run_id: &str,
    control: &LocalRunControl<S, A, C>,
) -> HttpResponse {
    let payload: ApiStopRunRequestV1 = match serde_json::from_slice(&request.body) {
        Ok(value) => value,
        Err(_) => {
            return HttpResponse::error(
                400,
                "Bad Request",
                "invalid_json",
                "invalid ApiStopRunRequestV1 JSON payload",
            );
        }
    };
    if payload.api_schema_version != API_SCHEMA_VERSION_V1 {
        return HttpResponse::error(
            400,
            "Bad Request",
            "unsupported_api_schema_version",
            format!(
                "unsupported API schema version: {}",
                payload.api_schema_version
            ),
        );
    }
    match control.request_stop(StopRunCommand {
        idempotency_key: payload.idempotency_key,
        run_id: RunId(run_id.to_owned()),
        expected_generation: payload.expected_generation,
        stop_policy: payload.stop_policy,
        reason: payload.reason,
    }) {
        Ok(accepted) => HttpResponse::json(
            200,
            "OK",
            &json!({
                "run_id": accepted.run_id.0,
                "generation": accepted.generation,
                "replayed": accepted.replayed,
                "command_id": accepted.command_id,
                "record": accepted.record,
            }),
        ),
        Err(error) => map_control_error(error),
    }
}

fn handle_runtime_control<S: RunStore, A: AuditLog, C: Clock>(
    request: &HttpRequest,
    run_id: &str,
    action: RuntimeControlAction,
    control: &LocalRunControl<S, A, C>,
) -> HttpResponse {
    let payload: ApiRuntimeControlRequestV1 = match serde_json::from_slice(&request.body) {
        Ok(value) => value,
        Err(_) => {
            return HttpResponse::error(
                400,
                "Bad Request",
                "invalid_json",
                "invalid ApiRuntimeControlRequestV1 JSON payload",
            );
        }
    };
    if payload.api_schema_version != API_SCHEMA_VERSION_V1 {
        return HttpResponse::error(
            400,
            "Bad Request",
            "unsupported_api_schema_version",
            format!(
                "unsupported API schema version: {}",
                payload.api_schema_version
            ),
        );
    }
    match control.issue_runtime_control(RuntimeControlCommand {
        idempotency_key: payload.idempotency_key,
        run_id: RunId(run_id.to_owned()),
        expected_generation: payload.expected_generation,
        action,
        reason: payload.reason,
    }) {
        Ok(accepted) => {
            let (status, reason) = if accepted.replayed {
                (200, "OK")
            } else {
                (202, "Accepted")
            };
            HttpResponse::json(
                status,
                reason,
                &json!({
                    "run_id": accepted.run_id.0,
                    "generation": accepted.generation,
                    "action": accepted.action.as_str(),
                    "replayed": accepted.replayed,
                    "command_id": accepted.command_id,
                    "record": accepted.record,
                }),
            )
        }
        Err(error) => map_control_error(error),
    }
}

fn handle_worker_heartbeat<S: RunStore, A: AuditLog, C: Clock>(
    request: &HttpRequest,
    run_id: &str,
    control: &LocalRunControl<S, A, C>,
) -> HttpResponse {
    let payload: ApiWorkerHeartbeatRequestV1 = match serde_json::from_slice(&request.body) {
        Ok(value) => value,
        Err(_) => {
            return HttpResponse::error(
                400,
                "Bad Request",
                "invalid_json",
                "invalid ApiWorkerHeartbeatRequestV1 JSON payload",
            );
        }
    };
    if payload.api_schema_version != API_SCHEMA_VERSION_V1 {
        return HttpResponse::error(
            400,
            "Bad Request",
            "unsupported_api_schema_version",
            format!(
                "unsupported API schema version: {}",
                payload.api_schema_version
            ),
        );
    }
    match control.record_worker_heartbeat(WorkerHeartbeatCommand {
        run_id: RunId(run_id.to_owned()),
        generation: payload.generation,
        spec_hash: payload.spec_hash,
        worker_instance_id: payload.worker_instance_id,
        lease_ttl_ms: payload.lease_ttl_ms,
        telemetry: payload.telemetry,
    }) {
        Ok(result) => HttpResponse::json(200, "OK", &json!(result)),
        Err(error) => map_control_error(error),
    }
}

fn handle_worker_state<S: RunStore, A: AuditLog, C: Clock>(
    request: &HttpRequest,
    run_id: &str,
    control: &LocalRunControl<S, A, C>,
) -> HttpResponse {
    let payload: ApiWorkerStateRequestV1 = match serde_json::from_slice(&request.body) {
        Ok(value) => value,
        Err(_) => {
            return HttpResponse::error(
                400,
                "Bad Request",
                "invalid_json",
                "invalid ApiWorkerStateRequestV1 JSON payload",
            );
        }
    };
    if payload.api_schema_version != API_SCHEMA_VERSION_V1 {
        return HttpResponse::error(
            400,
            "Bad Request",
            "unsupported_api_schema_version",
            format!(
                "unsupported API schema version: {}",
                payload.api_schema_version
            ),
        );
    }
    match control.record_worker_state(WorkerStateProjection {
        run_id: RunId(run_id.to_owned()),
        generation: payload.generation,
        spec_hash: payload.spec_hash,
        next_state: payload.next_state,
        detail: payload.detail,
        failure_reason: payload.failure_reason,
    }) {
        Ok(record) => HttpResponse::json(200, "OK", &json!(record)),
        Err(error) => map_control_error(error),
    }
}

fn handle_worker_telemetry<S: RunStore, A: AuditLog, C: Clock>(
    request: &HttpRequest,
    run_id: &str,
    control: &LocalRunControl<S, A, C>,
) -> HttpResponse {
    let payload: ApiWorkerTelemetryRequestV1 = match serde_json::from_slice(&request.body) {
        Ok(value) => value,
        Err(_) => {
            return HttpResponse::error(
                400,
                "Bad Request",
                "invalid_json",
                "invalid ApiWorkerTelemetryRequestV1 JSON payload",
            );
        }
    };
    if payload.api_schema_version != API_SCHEMA_VERSION_V1 {
        return HttpResponse::error(
            400,
            "Bad Request",
            "unsupported_api_schema_version",
            format!(
                "unsupported API schema version: {}",
                payload.api_schema_version
            ),
        );
    }
    if payload.projection.run_id.0 != run_id {
        return HttpResponse::error(
            400,
            "Bad Request",
            "run_id_mismatch",
            "telemetry projection run_id does not match route path",
        );
    }
    match control.record_paper_telemetry(payload.projection) {
        Ok(record) => HttpResponse::json(200, "OK", &json!(record)),
        Err(error) => map_control_error(error),
    }
}

fn handle_paper_outcome<S: RunStore, A: AuditLog, C: Clock>(
    request: &HttpRequest,
    run_id: &str,
    control: &LocalRunControl<S, A, C>,
) -> HttpResponse {
    let payload: ApiPaperOutcomeRequestV1 = match serde_json::from_slice(&request.body) {
        Ok(value) => value,
        Err(_) => {
            return HttpResponse::error(
                400,
                "Bad Request",
                "invalid_json",
                "invalid ApiPaperOutcomeRequestV1 JSON payload",
            );
        }
    };
    if payload.api_schema_version != API_SCHEMA_VERSION_V1 {
        return HttpResponse::error(
            400,
            "Bad Request",
            "unsupported_api_schema_version",
            format!(
                "unsupported API schema version: {}",
                payload.api_schema_version
            ),
        );
    }
    if payload.projection.run_id.0 != run_id {
        return HttpResponse::error(
            400,
            "Bad Request",
            "run_id_mismatch",
            "paper outcome run_id does not match route path",
        );
    }
    match control.record_paper_outcome(payload.projection) {
        Ok(record) => HttpResponse::json(200, "OK", &json!(record)),
        Err(error) => map_control_error(error),
    }
}

fn handle_poll_stop<S: RunStore, A: AuditLog, C: Clock>(
    request: &HttpRequest,
    run_id: &str,
    control: &LocalRunControl<S, A, C>,
) -> HttpResponse {
    let Some(generation) = request
        .query
        .get("generation")
        .and_then(|raw| raw.parse::<u64>().ok())
    else {
        return HttpResponse::error(
            400,
            "Bad Request",
            "invalid_query",
            "query parameter 'generation' is required and must be a non-negative integer",
        );
    };
    match control.poll_stop_command(&RunId(run_id.to_owned()), generation) {
        Ok(command) => HttpResponse::json(200, "OK", &json!({ "command": command })),
        Err(error) => map_control_error(error),
    }
}

fn handle_poll_runtime_commands<S: RunStore, A: AuditLog, C: Clock>(
    request: &HttpRequest,
    run_id: &str,
    control: &LocalRunControl<S, A, C>,
) -> HttpResponse {
    let Some(generation) = request
        .query
        .get("generation")
        .and_then(|raw| raw.parse::<u64>().ok())
    else {
        return HttpResponse::error(
            400,
            "Bad Request",
            "invalid_query",
            "query parameter 'generation' is required and must be a non-negative integer",
        );
    };
    match control.poll_runtime_commands(&RunId(run_id.to_owned()), generation) {
        Ok(commands) => HttpResponse::json(200, "OK", &json!({ "commands": commands })),
        Err(error) => map_control_error(error),
    }
}

fn handle_ack_runtime_command<S: RunStore, A: AuditLog, C: Clock>(
    request: &HttpRequest,
    run_id: &str,
    command_id: &str,
    control: &LocalRunControl<S, A, C>,
) -> HttpResponse {
    let payload: ApiRuntimeCommandAckRequestV1 = match serde_json::from_slice(&request.body) {
        Ok(value) => value,
        Err(_) => {
            return HttpResponse::error(
                400,
                "Bad Request",
                "invalid_json",
                "invalid ApiRuntimeCommandAckRequestV1 JSON payload",
            );
        }
    };
    if payload.api_schema_version != API_SCHEMA_VERSION_V1 {
        return HttpResponse::error(
            400,
            "Bad Request",
            "unsupported_api_schema_version",
            format!(
                "unsupported API schema version: {}",
                payload.api_schema_version
            ),
        );
    }
    match control.ack_runtime_command(RuntimeCommandAck {
        command_id: command_id.to_owned(),
        run_id: RunId(run_id.to_owned()),
        generation: payload.generation,
        spec_hash: payload.spec_hash,
        action: payload.action,
        succeeded: payload.succeeded,
        detail: payload.detail,
    }) {
        Ok(record) => HttpResponse::json(200, "OK", &json!(record)),
        Err(error) => map_control_error(error),
    }
}

fn handle_claim_trading_start<S: RunStore, A: AuditLog, C: Clock>(
    request: &HttpRequest,
    control: &LocalRunControl<S, A, C>,
) -> HttpResponse {
    let payload: ApiClaimTradingStartRequestV1 = match serde_json::from_slice(&request.body) {
        Ok(value) => value,
        Err(_) => {
            return HttpResponse::error(
                400,
                "Bad Request",
                "invalid_json",
                "invalid ApiClaimTradingStartRequestV1 JSON payload",
            );
        }
    };
    if payload.api_schema_version != API_SCHEMA_VERSION_V1 {
        return HttpResponse::error(
            400,
            "Bad Request",
            "unsupported_api_schema_version",
            format!(
                "unsupported API schema version: {}",
                payload.api_schema_version
            ),
        );
    }
    let target = payload.run_id.map(RunId);
    match control.claim_paper_start(target.as_ref()) {
        Ok(Some(cmd)) => HttpResponse::json(
            200,
            "OK",
            &json!(ApiClaimTradingStartResponseV1 {
                claimed: Some(ApiClaimedTradingStartV1::Sandbox(Box::new(cmd))),
            }),
        ),
        Ok(None) if !payload.allowed_venue_environments.is_empty() => {
            match control.claim_venue_start(target.as_ref(), &payload.allowed_venue_environments) {
                Ok(Some(cmd)) => HttpResponse::json(
                    200,
                    "OK",
                    &json!(ApiClaimTradingStartResponseV1 {
                        claimed: Some(ApiClaimedTradingStartV1::Venue(Box::new(cmd))),
                    }),
                ),
                Ok(None) => HttpResponse::json(
                    200,
                    "OK",
                    &json!(ApiClaimTradingStartResponseV1 { claimed: None }),
                ),
                Err(error) => map_control_error(error),
            }
        }
        Ok(None) => HttpResponse::json(
            200,
            "OK",
            &json!(ApiClaimTradingStartResponseV1 { claimed: None }),
        ),
        Err(error) => map_control_error(error),
    }
}

fn handle_approve_live_run<S: RunStore, A: AuditLog, C: Clock>(
    request: &HttpRequest,
    run_id: &str,
    control: &LocalRunControl<S, A, C>,
) -> HttpResponse {
    let payload: ApiApproveLiveRunRequestV1 = match serde_json::from_slice(&request.body) {
        Ok(value) => value,
        Err(_) => {
            return HttpResponse::error(
                400,
                "Bad Request",
                "invalid_json",
                "invalid ApiApproveLiveRunRequestV1 JSON payload",
            );
        }
    };
    if payload.api_schema_version != API_SCHEMA_VERSION_V1 {
        return HttpResponse::error(
            400,
            "Bad Request",
            "unsupported_api_schema_version",
            format!(
                "unsupported API schema version: {}",
                payload.api_schema_version
            ),
        );
    }
    match control.approve_live_run(ApproveLiveRunCommand {
        approval_ref: payload.approval_ref,
        run_id: RunId(run_id.to_owned()),
        generation: payload.generation,
        spec_hash: payload.spec_hash,
        approved_by: payload.approved_by,
        ttl_ms: payload.ttl_ms,
        reason: payload.reason,
    }) {
        Ok(record) => HttpResponse::json(201, "Created", &json!(record)),
        Err(error) => map_control_error(error),
    }
}

fn handle_list_approvals<S: RunStore, A: AuditLog, C: Clock>(
    request: &HttpRequest,
    control: &LocalRunControl<S, A, C>,
) -> HttpResponse {
    let run_id = request.query.get("run_id").map(|id| RunId(id.clone()));
    match control.list_live_approvals(run_id.as_ref()) {
        Ok(approvals) => HttpResponse::json(200, "OK", &json!({ "approvals": approvals })),
        Err(error) => map_control_error(error),
    }
}

fn handle_claim_live_start<S: RunStore, A: AuditLog, C: Clock>(
    request: &HttpRequest,
    control: &LocalRunControl<S, A, C>,
) -> HttpResponse {
    let payload: ApiClaimLiveStartRequestV1 = match serde_json::from_slice(&request.body) {
        Ok(value) => value,
        Err(_) => {
            return HttpResponse::error(
                400,
                "Bad Request",
                "invalid_json",
                "invalid ApiClaimLiveStartRequestV1 JSON payload",
            );
        }
    };
    if payload.api_schema_version != API_SCHEMA_VERSION_V1 {
        return HttpResponse::error(
            400,
            "Bad Request",
            "unsupported_api_schema_version",
            format!(
                "unsupported API schema version: {}",
                payload.api_schema_version
            ),
        );
    }
    let target = payload.run_id.map(RunId);
    match control.claim_live_start(target.as_ref()) {
        Ok(claimed) => {
            HttpResponse::json(200, "OK", &json!(ApiClaimLiveStartResponseV1 { claimed }))
        }
        Err(error) => map_control_error(error),
    }
}

fn handle_list_outbox<S: RunStore, A: AuditLog, C: Clock>(
    request: &HttpRequest,
    control: &LocalRunControl<S, A, C>,
) -> HttpResponse {
    let run_id = request.query.get("run_id").map(|id| RunId(id.clone()));
    let all = match request.query.get("all").map(String::as_str) {
        None | Some("false" | "0") => false,
        Some("true" | "1") => true,
        Some(_) => {
            return HttpResponse::error(
                400,
                "Bad Request",
                "invalid_query",
                "query parameter 'all' must be true or false",
            );
        }
    };
    match control.list_outbox(run_id.as_ref(), !all) {
        Ok(entries) => HttpResponse::json(200, "OK", &json!({ "entries": entries })),
        Err(error) => map_control_error(error),
    }
}

fn handle_get_telemetry<S: RunStore, A: AuditLog, C: Clock>(
    run_id: &str,
    control: &LocalRunControl<S, A, C>,
) -> HttpResponse {
    match control.get_run(&RunId(run_id.to_owned())) {
        Ok(record) => HttpResponse::json(
            200,
            "OK",
            &json!({
                "run_id": record.run_id.0,
                "generation": record.generation,
                "observed_state": record.observed_state,
                "telemetry": record.telemetry,
            }),
        ),
        Err(error) => map_control_error(error),
    }
}

fn handle_list_orders<S: RunStore, A: AuditLog, C: Clock>(
    request: &HttpRequest,
    run_id: &str,
    control: &LocalRunControl<S, A, C>,
) -> HttpResponse {
    let run_key = RunId(run_id.to_owned());
    if let Err(error) = control.get_run(&run_key) {
        return map_control_error(error);
    }
    let query = match parse_telemetry_query(request, run_id) {
        Ok(query) => query,
        Err(response) => return response,
    };
    match control.list_orders(&query) {
        Ok(orders) => HttpResponse::json(200, "OK", &json!({ "orders": orders })),
        Err(error) => map_control_error(error),
    }
}

fn handle_list_fills<S: RunStore, A: AuditLog, C: Clock>(
    request: &HttpRequest,
    run_id: &str,
    control: &LocalRunControl<S, A, C>,
) -> HttpResponse {
    let run_key = RunId(run_id.to_owned());
    if let Err(error) = control.get_run(&run_key) {
        return map_control_error(error);
    }
    let query = match parse_telemetry_query(request, run_id) {
        Ok(query) => query,
        Err(response) => return response,
    };
    match control.list_fills(&query) {
        Ok(fills) => HttpResponse::json(200, "OK", &json!({ "fills": fills })),
        Err(error) => map_control_error(error),
    }
}

fn handle_list_equity_curve<S: RunStore, A: AuditLog, C: Clock>(
    request: &HttpRequest,
    run_id: &str,
    control: &LocalRunControl<S, A, C>,
) -> HttpResponse {
    let run_key = RunId(run_id.to_owned());
    if let Err(error) = control.get_run(&run_key) {
        return map_control_error(error);
    }
    let query = match parse_telemetry_query(request, run_id) {
        Ok(query) => query,
        Err(response) => return response,
    };
    match control.list_equity_curve(&query) {
        Ok((samples, peak_baseline)) => {
            let mut peak = peak_baseline;
            let points: Vec<serde_json::Value> = samples
                .into_iter()
                .map(|s| {
                    if s.equity > peak {
                        peak = s.equity;
                    }
                    let dd_pct = if peak > 0.0 {
                        (((peak - s.equity) / peak) * 100.0).max(0.0)
                    } else {
                        0.0
                    };
                    let dd_rounded = (dd_pct * 10_000.0).round() / 10_000.0;
                    let ts_ns = i64::try_from(s.recorded_at_unix_ms)
                        .unwrap_or(0)
                        .saturating_mul(1_000_000);
                    json!({
                        "seq": s.seq,
                        "recorded_at_unix_ms": s.recorded_at_unix_ms,
                        "ts_ns": ts_ns,
                        "generation": s.generation,
                        "currency": s.currency,
                        "equity": s.equity,
                        "locked_balance": s.locked_balance,
                        "unrealized_pnl": s.unrealized_pnl,
                        "realized_pnl": s.realized_pnl,
                        "total_pnl": s.total_pnl,
                        "drawdown_pct": dd_rounded,
                    })
                })
                .collect();
            HttpResponse::json(
                200,
                "OK",
                &json!({
                    "run_id": run_id,
                    "peak_baseline": peak_baseline,
                    "samples": points,
                }),
            )
        }
        Err(error) => map_control_error(error),
    }
}

fn parse_telemetry_query(
    request: &HttpRequest,
    run_id: &str,
) -> Result<TelemetryQuery, HttpResponse> {
    let limit = match request.query.get("limit") {
        None => None,
        Some(raw) => Some(raw.parse::<usize>().map_err(|_| {
            HttpResponse::error(
                400,
                "Bad Request",
                "invalid_query",
                "query parameter 'limit' must be a non-negative integer",
            )
        })?),
    };
    let generation = match request.query.get("generation") {
        None => None,
        Some(raw) => Some(raw.parse::<u64>().map_err(|_| {
            HttpResponse::error(
                400,
                "Bad Request",
                "invalid_query",
                "query parameter 'generation' must be a non-negative integer",
            )
        })?),
    };
    Ok(TelemetryQuery {
        run_id: Some(run_id.to_owned()),
        generation,
        limit,
    })
}

fn handle_list_audit<S: RunStore, A: AuditLog, C: Clock>(
    request: &HttpRequest,
    control: &LocalRunControl<S, A, C>,
) -> HttpResponse {
    let run_id = request.query.get("run_id").cloned();
    let limit = match request.query.get("limit") {
        None => None,
        Some(raw) => match raw.parse::<usize>() {
            Ok(value) => Some(value),
            Err(_) => {
                return HttpResponse::error(
                    400,
                    "Bad Request",
                    "invalid_query",
                    "query parameter 'limit' must be a non-negative integer",
                );
            }
        },
    };
    match control.list_audit(&AuditQuery { run_id, limit }) {
        Ok(events) => HttpResponse::json(200, "OK", &json!({ "events": events })),
        Err(error) => map_control_error(error),
    }
}

fn map_control_error(error: ControlError) -> HttpResponse {
    match error {
        ControlError::EmptyIdempotencyKey => HttpResponse::error(
            400,
            "Bad Request",
            "empty_idempotency_key",
            error.to_string(),
        ),
        ControlError::Rejected(_) => {
            HttpResponse::error(400, "Bad Request", "rejected", error.to_string())
        }
        ControlError::Wire(_) => HttpResponse::error(
            400,
            "Bad Request",
            "wire_validation_failed",
            error.to_string(),
        ),
        ControlError::Validation(_) => HttpResponse::error(
            400,
            "Bad Request",
            "static_validation_failed",
            error.to_string(),
        ),
        ControlError::RunNotFound { .. } => {
            HttpResponse::error(404, "Not Found", "run_not_found", error.to_string())
        }
        ControlError::IdempotencyConflict { .. } => {
            HttpResponse::error(409, "Conflict", "idempotency_conflict", error.to_string())
        }
        ControlError::RunAlreadyExists { .. } => {
            HttpResponse::error(409, "Conflict", "run_already_exists", error.to_string())
        }
        ControlError::StaleGeneration { .. } => {
            HttpResponse::error(409, "Conflict", "stale_generation", error.to_string())
        }
        ControlError::WorkerLeaseConflict { .. } => {
            HttpResponse::error(409, "Conflict", "worker_lease_conflict", error.to_string())
        }
        ControlError::LiveApprovalRequired { .. } => HttpResponse::error(
            403,
            "Forbidden",
            "live_approval_required",
            error.to_string(),
        ),
        ControlError::LiveApprovalExpired { .. } => {
            HttpResponse::error(403, "Forbidden", "live_approval_expired", error.to_string())
        }
        ControlError::ApprovalSpecMismatch { .. } => {
            HttpResponse::error(409, "Conflict", "approval_spec_mismatch", error.to_string())
        }
        ControlError::SpecHashMismatch { .. } => {
            HttpResponse::error(409, "Conflict", "spec_hash_mismatch", error.to_string())
        }
        ControlError::InvalidStateTransition { .. } => HttpResponse::error(
            409,
            "Conflict",
            "invalid_state_transition",
            error.to_string(),
        ),
        ControlError::Storage(_) => HttpResponse::error(
            500,
            "Internal Server Error",
            "storage_error",
            error.to_string(),
        ),
    }
}

fn method_not_allowed() -> HttpResponse {
    HttpResponse::error(
        405,
        "Method Not Allowed",
        "method_not_allowed",
        "HTTP method not allowed for this route",
    )
}

fn handle_get_capabilities(scope: AuthScope, config: &ControlHttpConfig) -> HttpResponse {
    let storage = config.storage_backend.as_deref().unwrap_or("unknown");
    HttpResponse::json(
        200,
        "OK",
        &json!({
            "api_schema_version": API_SCHEMA_VERSION_V1,
            "worker_protocol_version": WORKER_PROTOCOL_VERSION_V1,
            "metadata_schema_version": STRATEGY_METADATA_SCHEMA_VERSION_V1,
            "engine": "mountainsea",
            "engine_version": env!("CARGO_PKG_VERSION"),
            "storage_backend": storage,
            "token_scope": scope.as_str(),
            "read_only_token_configured": config.read_only_token.is_some(),
            "supported_environments": [
                { "profile": "backtest", "mode": "offline", "environment": "local" },
                { "profile": "paper", "mode": "sandbox", "environment": "sandbox" },
                { "profile": "paper", "mode": "venue", "environment": "testnet" },
                { "profile": "paper", "mode": "venue", "environment": "demo" },
                { "profile": "live", "mode": "venue", "environment": "live" }
            ],
            "features": {
                "strategy_metadata": true,
                "runtime_control": true,
                "live_approvals": true,
                "equity_history": true
            }
        }),
    )
}

fn handle_list_strategies() -> HttpResponse {
    let strategies = registered_strategy_catalog();
    HttpResponse::json(
        200,
        "OK",
        &json!({
            "api_schema_version": API_SCHEMA_VERSION_V1,
            "metadata_schema_version": STRATEGY_METADATA_SCHEMA_VERSION_V1,
            "strategies": strategies,
        }),
    )
}

fn handle_get_strategy(key: &str, version: &str) -> HttpResponse {
    match find_strategy_metadata(key, version) {
        Some(metadata) => HttpResponse::json(200, "OK", &json!(metadata)),
        None => HttpResponse::error(
            404,
            "Not Found",
            "strategy_not_found",
            format!("strategy {key}@{version} is not registered"),
        ),
    }
}

fn authenticate(
    headers: &BTreeMap<String, String>,
    config: &ControlHttpConfig,
) -> Result<AuthScope, HttpResponse> {
    if config.bearer_token.is_none() && config.read_only_token.is_none() {
        return Ok(AuthScope::Operator);
    }
    let Some(header) = headers.get("authorization") else {
        return Err(HttpResponse::error(
            401,
            "Unauthorized",
            "unauthorized",
            "missing or invalid bearer token",
        ));
    };
    let Some(provided) = header.strip_prefix("Bearer ") else {
        return Err(HttpResponse::error(
            401,
            "Unauthorized",
            "unauthorized",
            "missing or invalid bearer token",
        ));
    };
    if let Some(ref operator_token) = config.bearer_token
        && constant_time_eq(provided.as_bytes(), operator_token.as_bytes())
    {
        return Ok(AuthScope::Operator);
    }
    if let Some(ref read_token) = config.read_only_token
        && constant_time_eq(provided.as_bytes(), read_token.as_bytes())
    {
        return Ok(AuthScope::ReadOnly);
    }
    Err(HttpResponse::error(
        401,
        "Unauthorized",
        "unauthorized",
        "missing or invalid bearer token",
    ))
}

/// Fail-closed positive allowlist of safe read-only observation and metadata routes.
/// Worker-internal routes (`/v1/worker/*`, `/poll-stop`, `/runtime-commands`) and all
/// mutating routes are intentionally excluded.
fn is_read_only_route(method: &str, segments: &[&str]) -> bool {
    if method != "GET" {
        return false;
    }
    matches!(
        segments,
        ["v1", "capabilities"]
            | ["v1", "strategies"]
            | ["v1", "strategies", _, _]
            | ["v1", "runs"]
            | ["v1", "runs", _]
            | ["v1", "runs", _, "telemetry"]
            | ["v1", "runs", _, "orders"]
            | ["v1", "runs", _, "fills"]
            | ["v1", "runs", _, "equity-curve"]
            | ["v1", "audit"]
            | ["v1", "outbox"]
            | ["v1", "approvals"]
    )
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&lhs, &rhs) in a.iter().zip(b.iter()) {
        diff |= lhs ^ rhs;
    }
    diff == 0
}

fn write_http_response(stream: &mut TcpStream, response: &HttpResponse) -> std::io::Result<()> {
    let body_bytes = response.body.as_bytes();
    let head = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nX-Content-Type-Options: nosniff\r\nConnection: close\r\n\r\n",
        response.status,
        response.reason,
        body_bytes.len()
    );
    stream.write_all(head.as_bytes())?;
    stream.write_all(body_bytes)?;
    stream.flush()
}
