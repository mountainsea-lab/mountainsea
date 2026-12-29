use std::{
    env,
    ffi::OsString,
    path::PathBuf,
    sync::Mutex,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use crate::secrets::{
    ClientAuthorization, OpaqueAuthorizationRef, RunFence, ScopedFileSecretProvider,
    WorkerAuthorizationContext,
};
use mountainsea_control::{
    ApiClaimedTradingStartV1, ClaimedLiveCommand, ClaimedRuntimeCommand, ClaimedStopCommand,
    ControlAccountSnapshot, ControlError, ControlHttpClient, ControlPositionSnapshot,
    DEFAULT_WORKER_LEASE_TTL_MS, FillEventInput, LocalRunControl, MAX_WORKER_LEASE_TTL_MS,
    MIN_WORKER_LEASE_TTL_MS, OrderEventInput, PaperOutcomeProjection, PaperTelemetryProjection,
    RunRecord, RuntimeCommandAck, RuntimeControlAction, WorkerHeartbeatCommand,
    WorkerHeartbeatResult, WorkerStateProjection,
};
use mountainsea_core::{ApprovalRef, ExecutionEnvironment, ExecutionMode, RunId, RunState, Venue};
use mountainsea_trading::{
    LiveApprovalSnapshot, LiveDeploymentPolicy, ShutdownConfig, any_live_execution_compiled,
};

const DEFAULT_POLL_MS: u64 = 250;
const DEFAULT_SECRET_LEASE_TTL_SECS: u64 = 300;
const LIVE_ARMED_ENV_VAR: &str = "MOUNTAINSEA_LIVE_EXECUTION_ARMED";
// Windows defaults to a 1 MiB main-thread stack, which is too small for unoptimized Nautilus
// LiveNode + Polymarket async connect futures; run the worker entry point on a 16 MiB stack.
const WORKER_THREAD_STACK_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, PartialEq, Eq)]
enum ControlEndpoint {
    StateDir(PathBuf),
    ApiUrl(String),
}

#[derive(Debug, PartialEq, Eq)]
enum Command {
    ValidatePaper(PathBuf),
    PaperRun(PathBuf),
    VenuePaperRun {
        spec_path: PathBuf,
        secrets_file: Option<PathBuf>,
    },
    ControlRun {
        endpoint: ControlEndpoint,
        run_id: Option<String>,
        poll_ms: u64,
        secrets_file: Option<PathBuf>,
        worker_id: Option<String>,
        lease_ttl_ms: u64,
    },
    LiveControlRun {
        endpoint: ControlEndpoint,
        live_policy_file: PathBuf,
        run_id: Option<String>,
        poll_ms: u64,
        secrets_file: Option<PathBuf>,
        worker_id: Option<String>,
        lease_ttl_ms: u64,
    },
}

fn parse_args(args: impl IntoIterator<Item = OsString>) -> Result<Command, &'static str> {
    let mut args = args.into_iter();
    let Some(command) = args.next() else {
        return Err("missing command");
    };
    match command.to_str() {
        Some("validate-paper") => {
            let Some(path) = args.next() else {
                return Err("missing run-spec path");
            };
            if args.next().is_some() {
                return Err("unexpected argument");
            }
            Ok(Command::ValidatePaper(PathBuf::from(path)))
        }
        Some("paper-run") => {
            let Some(path) = args.next() else {
                return Err("missing run-spec path");
            };
            if args.next().is_some() {
                return Err("unexpected argument");
            }
            Ok(Command::PaperRun(PathBuf::from(path)))
        }
        Some("venue-paper-run") => {
            let Some(path) = args.next() else {
                return Err("missing run-spec path");
            };
            let mut secrets_file: Option<PathBuf> = None;
            while let Some(flag) = args.next() {
                match flag.to_str() {
                    Some("--secrets-file") => {
                        if secrets_file.is_some() {
                            return Err("duplicate --secrets-file argument");
                        }
                        let Some(file) = args.next() else {
                            return Err("missing path after --secrets-file");
                        };
                        secrets_file = Some(PathBuf::from(file));
                    }
                    _ => return Err("unexpected argument"),
                }
            }
            Ok(Command::VenuePaperRun {
                spec_path: PathBuf::from(path),
                secrets_file,
            })
        }
        Some("control-run") => {
            let mut state_dir: Option<PathBuf> = None;
            let mut api_url: Option<String> = None;
            let mut run_id: Option<String> = None;
            let mut poll_ms = DEFAULT_POLL_MS;
            let mut secrets_file: Option<PathBuf> = None;
            let mut worker_id: Option<String> = None;
            let mut lease_ttl_ms = DEFAULT_WORKER_LEASE_TTL_MS;
            while let Some(flag) = args.next() {
                match flag.to_str() {
                    Some("--state-dir") => {
                        if state_dir.is_some() {
                            return Err("duplicate --state-dir argument");
                        }
                        let Some(dir) = args.next() else {
                            return Err("missing path after --state-dir");
                        };
                        state_dir = Some(PathBuf::from(dir));
                    }
                    Some("--api-url") => {
                        if api_url.is_some() {
                            return Err("duplicate --api-url argument");
                        }
                        let Some(url) = args.next() else {
                            return Err("missing URL after --api-url");
                        };
                        let url = url.into_string().map_err(|_| "non-utf8 --api-url")?;
                        if url.trim().is_empty() {
                            return Err("empty --api-url");
                        }
                        api_url = Some(url);
                    }
                    Some("--run-id") => {
                        if run_id.is_some() {
                            return Err("duplicate --run-id argument");
                        }
                        let Some(value) = args.next() else {
                            return Err("missing value after --run-id");
                        };
                        let value = value.into_string().map_err(|_| "non-utf8 --run-id")?;
                        if value.trim().is_empty() {
                            return Err("empty --run-id");
                        }
                        run_id = Some(value);
                    }
                    Some("--poll-ms") => {
                        let Some(value) = args.next() else {
                            return Err("missing value after --poll-ms");
                        };
                        let parsed = value
                            .to_str()
                            .and_then(|raw| raw.parse::<u64>().ok())
                            .filter(|ms| *ms >= 50 && *ms <= 10_000)
                            .ok_or("invalid --poll-ms (expected 50..=10000)")?;
                        poll_ms = parsed;
                    }
                    Some("--secrets-file") => {
                        if secrets_file.is_some() {
                            return Err("duplicate --secrets-file argument");
                        }
                        let Some(file) = args.next() else {
                            return Err("missing path after --secrets-file");
                        };
                        secrets_file = Some(PathBuf::from(file));
                    }
                    Some("--worker-id") => {
                        if worker_id.is_some() {
                            return Err("duplicate --worker-id argument");
                        }
                        let Some(value) = args.next() else {
                            return Err("missing value after --worker-id");
                        };
                        let value = value.into_string().map_err(|_| "non-utf8 --worker-id")?;
                        if value.trim().is_empty()
                            || value
                                .chars()
                                .any(|ch| ch.is_control() || ch.is_whitespace())
                        {
                            return Err("invalid --worker-id");
                        }
                        worker_id = Some(value);
                    }
                    Some("--lease-ttl-ms") => {
                        let Some(value) = args.next() else {
                            return Err("missing value after --lease-ttl-ms");
                        };
                        let parsed = value
                            .to_str()
                            .and_then(|raw| raw.parse::<u64>().ok())
                            .filter(|ms| {
                                (MIN_WORKER_LEASE_TTL_MS..=MAX_WORKER_LEASE_TTL_MS).contains(ms)
                            })
                            .ok_or("invalid --lease-ttl-ms (expected 1000..=300000)")?;
                        lease_ttl_ms = parsed;
                    }
                    _ => return Err("unexpected argument"),
                }
            }
            let endpoint = match (state_dir, api_url) {
                (Some(_), Some(_)) => {
                    return Err("--state-dir and --api-url are mutually exclusive");
                }
                (Some(dir), None) => ControlEndpoint::StateDir(dir),
                (None, Some(url)) => ControlEndpoint::ApiUrl(url),
                (None, None) => return Err("missing required --state-dir or --api-url"),
            };
            Ok(Command::ControlRun {
                endpoint,
                run_id,
                poll_ms,
                secrets_file,
                worker_id,
                lease_ttl_ms,
            })
        }
        Some("live-control-run") => {
            let mut state_dir: Option<PathBuf> = None;
            let mut api_url: Option<String> = None;
            let mut live_policy_file: Option<PathBuf> = None;
            let mut run_id: Option<String> = None;
            let mut poll_ms = DEFAULT_POLL_MS;
            let mut secrets_file: Option<PathBuf> = None;
            let mut worker_id: Option<String> = None;
            let mut lease_ttl_ms = DEFAULT_WORKER_LEASE_TTL_MS;
            while let Some(flag) = args.next() {
                match flag.to_str() {
                    Some("--state-dir") => {
                        if state_dir.is_some() {
                            return Err("duplicate --state-dir argument");
                        }
                        let Some(dir) = args.next() else {
                            return Err("missing path after --state-dir");
                        };
                        state_dir = Some(PathBuf::from(dir));
                    }
                    Some("--api-url") => {
                        if api_url.is_some() {
                            return Err("duplicate --api-url argument");
                        }
                        let Some(url) = args.next() else {
                            return Err("missing URL after --api-url");
                        };
                        let url = url.into_string().map_err(|_| "non-utf8 --api-url")?;
                        if url.trim().is_empty() {
                            return Err("empty --api-url");
                        }
                        api_url = Some(url);
                    }
                    Some("--live-policy-file") => {
                        if live_policy_file.is_some() {
                            return Err("duplicate --live-policy-file argument");
                        }
                        let Some(file) = args.next() else {
                            return Err("missing path after --live-policy-file");
                        };
                        live_policy_file = Some(PathBuf::from(file));
                    }
                    Some("--run-id") => {
                        if run_id.is_some() {
                            return Err("duplicate --run-id argument");
                        }
                        let Some(value) = args.next() else {
                            return Err("missing value after --run-id");
                        };
                        let value = value.into_string().map_err(|_| "non-utf8 --run-id")?;
                        if value.trim().is_empty() {
                            return Err("empty --run-id");
                        }
                        run_id = Some(value);
                    }
                    Some("--poll-ms") => {
                        let Some(value) = args.next() else {
                            return Err("missing value after --poll-ms");
                        };
                        let parsed = value
                            .to_str()
                            .and_then(|raw| raw.parse::<u64>().ok())
                            .filter(|ms| *ms >= 50 && *ms <= 10_000)
                            .ok_or("invalid --poll-ms (expected 50..=10000)")?;
                        poll_ms = parsed;
                    }
                    Some("--secrets-file") => {
                        if secrets_file.is_some() {
                            return Err("duplicate --secrets-file argument");
                        }
                        let Some(file) = args.next() else {
                            return Err("missing path after --secrets-file");
                        };
                        secrets_file = Some(PathBuf::from(file));
                    }
                    Some("--worker-id") => {
                        if worker_id.is_some() {
                            return Err("duplicate --worker-id argument");
                        }
                        let Some(value) = args.next() else {
                            return Err("missing value after --worker-id");
                        };
                        let value = value.into_string().map_err(|_| "non-utf8 --worker-id")?;
                        if value.trim().is_empty()
                            || value
                                .chars()
                                .any(|ch| ch.is_control() || ch.is_whitespace())
                        {
                            return Err("invalid --worker-id");
                        }
                        worker_id = Some(value);
                    }
                    Some("--lease-ttl-ms") => {
                        let Some(value) = args.next() else {
                            return Err("missing value after --lease-ttl-ms");
                        };
                        let parsed = value
                            .to_str()
                            .and_then(|raw| raw.parse::<u64>().ok())
                            .filter(|ms| {
                                (MIN_WORKER_LEASE_TTL_MS..=MAX_WORKER_LEASE_TTL_MS).contains(ms)
                            })
                            .ok_or("invalid --lease-ttl-ms (expected 1000..=300000)")?;
                        lease_ttl_ms = parsed;
                    }
                    _ => return Err("unexpected argument"),
                }
            }
            let endpoint = match (state_dir, api_url) {
                (Some(_), Some(_)) => {
                    return Err("--state-dir and --api-url are mutually exclusive");
                }
                (Some(dir), None) => ControlEndpoint::StateDir(dir),
                (None, Some(url)) => ControlEndpoint::ApiUrl(url),
                (None, None) => return Err("missing required --state-dir or --api-url"),
            };
            let live_policy_file = live_policy_file.ok_or("missing required --live-policy-file")?;
            Ok(Command::LiveControlRun {
                endpoint,
                live_policy_file,
                run_id,
                poll_ms,
                secrets_file,
                worker_id,
                lease_ttl_ms,
            })
        }
        _ => Err("unknown command"),
    }
}

/// Executes the MountainSea trading worker CLI using current process arguments on a 16 MiB
/// worker stack, returning the process exit code (`0` on success, `2` on error or thread panic).
///
/// Open-Core host binaries (e.g. `alpha-trading-worker`) call this after installing their
/// compile-time strategy providers once at startup.
#[must_use]
pub fn run_trading_worker_from_env() -> i32 {
    let builder = std::thread::Builder::new()
        .name("mountainsea-trading-worker".into())
        .stack_size(WORKER_THREAD_STACK_BYTES);
    match builder.spawn(|| {
        let mut args = env::args_os();
        let _program = args.next();
        match run_trading_worker_args(args) {
            Ok(()) => 0,
            Err(error) => {
                eprintln!("mountainsea trading worker: {error}");
                2
            }
        }
    }) {
        Ok(handle) => match handle.join() {
            Ok(code) => code,
            Err(_) => {
                eprintln!("mountainsea trading worker: worker thread panicked");
                2
            }
        },
        Err(error) => {
            eprintln!("mountainsea trading worker: failed to spawn worker thread: {error}");
            2
        }
    }
}

/// Executes the MountainSea trading worker CLI for an explicit argument iterator (excluding
/// `argv[0]`).
pub fn run_trading_worker_args(
    args: impl IntoIterator<Item = OsString>,
) -> Result<(), Box<dyn std::error::Error>> {
    let command = parse_args(args).map_err(|_| {
        "usage:\n  mountainsea-trading-worker validate-paper <run-spec.toml>\n  mountainsea-trading-worker paper-run <run-spec.toml>\n  mountainsea-trading-worker venue-paper-run <run-spec.toml> [--secrets-file <secrets.toml>]\n  mountainsea-trading-worker control-run (--state-dir <dir> | --api-url <http://host:port>) [--run-id <id>] [--poll-ms <50..=10000>] [--worker-id <id>] [--lease-ttl-ms <1000..=300000>] [--secrets-file <secrets.toml>]\n  mountainsea-trading-worker live-control-run (--state-dir <dir> | --api-url <http://host:port>) --live-policy-file <policy.json> [--run-id <id>] [--poll-ms <50..=10000>] [--worker-id <id>] [--lease-ttl-ms <1000..=300000>] [--secrets-file <live-secrets.toml>]"
    })?;
    match command {
        Command::ValidatePaper(path) => {
            let text = std::fs::read_to_string(path)?;
            let spec = mountainsea_core::config::parse_local_run_file_safe(&text)?;
            mountainsea_core::config::validate_static(&spec)?;
            eprintln!(
                "static configuration validated for run {} (no network or runtime started)",
                spec.run_id.0
            );
        }
        Command::PaperRun(path) => run_paper(path)?,
        Command::VenuePaperRun {
            spec_path,
            secrets_file,
        } => run_venue_paper(spec_path, secrets_file)?,
        Command::ControlRun {
            endpoint,
            run_id,
            poll_ms,
            secrets_file,
            worker_id,
            lease_ttl_ms,
        } => run_control_paper(
            endpoint,
            run_id,
            poll_ms,
            secrets_file,
            worker_id,
            lease_ttl_ms,
        )?,
        Command::LiveControlRun {
            endpoint,
            live_policy_file,
            run_id,
            poll_ms,
            secrets_file,
            worker_id,
            lease_ttl_ms,
        } => run_control_live(
            endpoint,
            live_policy_file,
            run_id,
            poll_ms,
            secrets_file,
            worker_id,
            lease_ttl_ms,
        )?,
    }
    Ok(())
}

fn is_direct_proxy_sentinel(raw: &str) -> bool {
    matches!(
        raw.trim().to_ascii_lowercase().as_str(),
        "direct" | "none" | "off"
    )
}

fn parse_deployment_transport(
    proxy_env: Option<String>,
) -> Result<mountainsea_trading::DataTransportOptions, &'static str> {
    match proxy_env {
        None => Ok(mountainsea_trading::DataTransportOptions::new()),
        Some(raw) if raw.trim().is_empty() || is_direct_proxy_sentinel(&raw) => {
            Ok(mountainsea_trading::DataTransportOptions::new())
        }
        Some(raw) => {
            let proxy = mountainsea_trading::DataProxyUrl::parse(raw).map_err(
                |_| "invalid MOUNTAINSEA_DATA_PROXY_URL (expected http:// or https:// proxy URL, or 'direct')",
            )?;
            Ok(mountainsea_trading::DataTransportOptions::with_proxy(proxy))
        }
    }
}

fn resolve_deployment_transport(
    explicit_proxy: Option<String>,
    ambient_proxy: Option<String>,
) -> Result<(mountainsea_trading::DataTransportOptions, Option<&'static str>), &'static str> {
    if let Some(raw) = explicit_proxy
        && !raw.trim().is_empty()
    {
        let transport = parse_deployment_transport(Some(raw))?;
        let source = transport.has_proxy().then_some("MOUNTAINSEA_DATA_PROXY_URL");
        return Ok((transport, source));
    }

    if let Some(raw) = ambient_proxy
        && !raw.trim().is_empty()
        && !is_direct_proxy_sentinel(&raw)
    {
        if let Ok(proxy) = mountainsea_trading::DataProxyUrl::parse(raw) {
            return Ok((
                mountainsea_trading::DataTransportOptions::with_proxy(proxy),
                Some("HTTPS_PROXY/HTTP_PROXY"),
            ));
        }
        // Ambient proxy env vars (e.g. socks5:// set alongside a host TUN client) should not break
        // direct/TUN connectivity when MOUNTAINSEA_DATA_PROXY_URL is not explicitly configured.
        return Ok((mountainsea_trading::DataTransportOptions::new(), None));
    }

    Ok((mountainsea_trading::DataTransportOptions::new(), None))
}

fn read_ambient_http_proxy_env() -> Option<String> {
    ["HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy"]
        .into_iter()
        .find_map(|key| env::var(key).ok().filter(|val| !val.trim().is_empty()))
}

fn resolve_deployment_transport_from_env()
-> Result<(mountainsea_trading::DataTransportOptions, Option<&'static str>), &'static str> {
    let explicit = env::var("MOUNTAINSEA_DATA_PROXY_URL").ok();
    let ambient = read_ambient_http_proxy_env();
    let (transport, source) = resolve_deployment_transport(explicit.clone(), ambient.clone())?;
    if source.is_none()
        && explicit.as_deref().map(str::trim).unwrap_or("").is_empty()
        && ambient
            .as_deref()
            .is_some_and(|raw| !raw.trim().is_empty() && !is_direct_proxy_sentinel(raw))
    {
        eprintln!(
            "Ignoring unsupported ambient HTTPS_PROXY/HTTP_PROXY scheme (expected http:// or https://); using direct/TUN transport."
        );
    }
    Ok((transport, source))
}

fn run_paper(path: PathBuf) -> Result<(), Box<dyn std::error::Error>> {
    let text = std::fs::read_to_string(path)?;
    let spec = mountainsea_core::config::parse_local_run_file_safe(&text)?;
    mountainsea_core::config::validate_static(&spec)?;
    let (transport, proxy_source) = resolve_deployment_transport_from_env()?;
    let prepared = crate::bootstrap::prepare_local_public_paper_with_transport(spec, &transport)?;
    if let Some(source) = proxy_source {
        eprintln!("Using worker deployment data proxy from {source} (value redacted).");
    }
    eprintln!(
        "Starting explicit Paper/Sandbox smoke run: Binance public market data only; no credentials; no live execution."
    );
    let outcome = prepared.into_prepared().run_blocking()?;
    report_paper_outcome(outcome)
}

fn resolve_secrets_path(explicit: Option<PathBuf>) -> Option<PathBuf> {
    explicit.or_else(|| {
        env::var_os("MOUNTAINSEA_SECRETS_FILE")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
    })
}

fn run_venue_paper(
    path: PathBuf,
    secrets_file: Option<PathBuf>,
) -> Result<(), Box<dyn std::error::Error>> {
    let text = std::fs::read_to_string(path)?;
    let spec = mountainsea_core::config::parse_local_run_file_safe(&text)?;
    mountainsea_core::config::validate_static(&spec)?;
    let secrets_path = resolve_secrets_path(secrets_file).ok_or(
        "venue-paper-run requires --secrets-file <path> or MOUNTAINSEA_SECRETS_FILE (never reads ambient BINANCE_* env vars)",
    )?;
    let provider = ScopedFileSecretProvider::from_file(
        &secrets_path,
        Duration::from_secs(DEFAULT_SECRET_LEASE_TTL_SECS),
    )?;
    let (transport, proxy_source) = resolve_deployment_transport_from_env()?;
    let spec_hash = mountainsea_core::config::canonical_spec_hash(&spec);
    let deadline = Instant::now() + Duration::from_secs(DEFAULT_SECRET_LEASE_TTL_SECS);
    let authorization = WorkerAuthorizationContext {
        run_id: spec.run_id.clone(),
        profile: spec.trading_profile,
        deadline,
        client_authorizations: vec![ClientAuthorization {
            client_id: spec.execution.id.clone(),
            authorization_ref: OpaqueAuthorizationRef::new("local-venue-paper-exec"),
        }],
    };
    let bootstrap = crate::bootstrap::prepare_venue_paper_worker(
        spec,
        1,
        deadline,
        RunFence {
            generation: 1,
            spec_hash,
        },
        authorization,
        &provider,
        &transport,
    )?;
    if let Some(source) = proxy_source {
        eprintln!("Using worker deployment proxy from {source} (value redacted).");
    }
    eprintln!(
        "Starting Binance USD-M simulated-venue run: run_id={} env={:?} exec_clients={:?} (Testnet/Demo only; no Mainnet live execution).",
        bootstrap.spec().run_id.0,
        bootstrap.spec().execution.environment,
        bootstrap.registrations().venue_execution_client_ids(),
    );
    let outcome = bootstrap.into_prepared().run_blocking()?;
    report_paper_outcome(outcome)
}

enum ClaimedTradingStart {
    Sandbox(Box<mountainsea_control::ClaimedPaperCommand>),
    Venue(mountainsea_control::ClaimedVenueCommand),
}

impl ClaimedTradingStart {
    fn run_id(&self) -> &RunId {
        match self {
            Self::Sandbox(cmd) => &cmd.run_id,
            Self::Venue(cmd) => &cmd.run_id,
        }
    }
    fn generation(&self) -> u64 {
        match self {
            Self::Sandbox(cmd) => cmd.generation,
            Self::Venue(cmd) => cmd.generation,
        }
    }
    fn spec_hash(&self) -> mountainsea_core::SpecHash {
        match self {
            Self::Sandbox(cmd) => cmd.spec_hash,
            Self::Venue(cmd) => cmd.spec_hash,
        }
    }
    fn command_id(&self) -> &str {
        match self {
            Self::Sandbox(cmd) => &cmd.command_id,
            Self::Venue(cmd) => &cmd.command_id,
        }
    }
}

#[derive(Clone)]
enum WorkerControlClient {
    Local(PathBuf),
    Remote(ControlHttpClient),
}

impl WorkerControlClient {
    fn from_endpoint(endpoint: ControlEndpoint) -> Result<Self, ControlError> {
        match endpoint {
            ControlEndpoint::StateDir(dir) => Ok(Self::Local(dir)),
            ControlEndpoint::ApiUrl(url) => {
                let token = env::var("MOUNTAINSEA_CONTROL_API_TOKEN")
                    .ok()
                    .filter(|val| !val.trim().is_empty());
                Ok(Self::Remote(ControlHttpClient::new(&url, token)?))
            }
        }
    }

    fn claim_trading_start(
        &self,
        target: Option<&RunId>,
        allowed_venue_environments: &[ExecutionEnvironment],
    ) -> Result<Option<ClaimedTradingStart>, ControlError> {
        match self {
            Self::Local(dir) => {
                let ctl = LocalRunControl::in_state_dir(dir);
                if let Some(cmd) = ctl.claim_paper_start(target)? {
                    return Ok(Some(ClaimedTradingStart::Sandbox(Box::new(cmd))));
                }
                if !allowed_venue_environments.is_empty()
                    && let Some(cmd) = ctl.claim_venue_start(target, allowed_venue_environments)?
                {
                    return Ok(Some(ClaimedTradingStart::Venue(cmd)));
                }
                Ok(None)
            }
            Self::Remote(client) => {
                match client.claim_trading_start(target, allowed_venue_environments)? {
                    Some(ApiClaimedTradingStartV1::Sandbox(cmd)) => {
                        Ok(Some(ClaimedTradingStart::Sandbox(cmd)))
                    }
                    Some(ApiClaimedTradingStartV1::Venue(cmd)) => {
                        Ok(Some(ClaimedTradingStart::Venue(*cmd)))
                    }
                    None => Ok(None),
                }
            }
        }
    }

    fn claim_live_start(
        &self,
        target: Option<&RunId>,
    ) -> Result<Option<ClaimedLiveCommand>, ControlError> {
        match self {
            Self::Local(dir) => LocalRunControl::in_state_dir(dir).claim_live_start(target),
            Self::Remote(client) => client.claim_live_start(target),
        }
    }

    fn record_worker_heartbeat(
        &self,
        command: WorkerHeartbeatCommand,
    ) -> Result<WorkerHeartbeatResult, ControlError> {
        match self {
            Self::Local(dir) => LocalRunControl::in_state_dir(dir).record_worker_heartbeat(command),
            Self::Remote(client) => client.record_worker_heartbeat(command),
        }
    }

    fn record_worker_state(
        &self,
        update: WorkerStateProjection,
    ) -> Result<RunRecord, ControlError> {
        match self {
            Self::Local(dir) => LocalRunControl::in_state_dir(dir).record_worker_state(update),
            Self::Remote(client) => client.record_worker_state(update),
        }
    }

    fn record_paper_telemetry(
        &self,
        update: PaperTelemetryProjection,
    ) -> Result<RunRecord, ControlError> {
        match self {
            Self::Local(dir) => LocalRunControl::in_state_dir(dir).record_paper_telemetry(update),
            Self::Remote(client) => client.record_paper_telemetry(update),
        }
    }

    fn record_paper_outcome(
        &self,
        update: PaperOutcomeProjection,
    ) -> Result<RunRecord, ControlError> {
        match self {
            Self::Local(dir) => LocalRunControl::in_state_dir(dir).record_paper_outcome(update),
            Self::Remote(client) => client.record_paper_outcome(update),
        }
    }

    fn get_run(&self, run_id: &RunId) -> Result<RunRecord, ControlError> {
        match self {
            Self::Local(dir) => LocalRunControl::in_state_dir(dir).get_run(run_id),
            Self::Remote(client) => client.get_run(run_id),
        }
    }

    fn poll_stop_command(
        &self,
        run_id: &RunId,
        generation: u64,
    ) -> Result<Option<ClaimedStopCommand>, ControlError> {
        match self {
            Self::Local(dir) => {
                LocalRunControl::in_state_dir(dir).poll_stop_command(run_id, generation)
            }
            Self::Remote(client) => client.poll_stop_command(run_id, generation),
        }
    }

    fn poll_runtime_commands(
        &self,
        run_id: &RunId,
        generation: u64,
    ) -> Result<Vec<ClaimedRuntimeCommand>, ControlError> {
        match self {
            Self::Local(dir) => {
                LocalRunControl::in_state_dir(dir).poll_runtime_commands(run_id, generation)
            }
            Self::Remote(client) => client.poll_runtime_commands(run_id, generation),
        }
    }

    fn ack_runtime_command(&self, ack: RuntimeCommandAck) -> Result<RunRecord, ControlError> {
        match self {
            Self::Local(dir) => LocalRunControl::in_state_dir(dir).ack_runtime_command(ack),
            Self::Remote(client) => client.acknowledge_runtime_command(ack),
        }
    }
}

fn run_control_paper(
    endpoint: ControlEndpoint,
    run_id: Option<String>,
    poll_ms: u64,
    secrets_file: Option<PathBuf>,
    worker_id: Option<String>,
    lease_ttl_ms: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let control = WorkerControlClient::from_endpoint(endpoint)?;
    let target = run_id.map(RunId);
    let resolved_secrets_path = resolve_secrets_path(secrets_file);
    let allowed_venue_envs: &[ExecutionEnvironment] = if resolved_secrets_path.is_some() {
        &[ExecutionEnvironment::Testnet, ExecutionEnvironment::Demo]
    } else {
        &[]
    };
    let Some(claimed) = control.claim_trading_start(target.as_ref(), allowed_venue_envs)? else {
        if resolved_secrets_path.is_some() {
            println!("no pending Paper or simulated-venue start command to claim in control state");
        } else {
            println!("no pending Paper start command to claim in control state");
        }
        return Ok(());
    };

    let run_id = claimed.run_id().clone();
    let generation = claimed.generation();
    let spec_hash = claimed.spec_hash();
    let command_id = claimed.command_id().to_owned();
    let worker_instance_id =
        worker_id.unwrap_or_else(|| format!("trading-worker-pid-{}", std::process::id()));

    // Acquire exclusive worker lease before constructing any Nautilus clients or touching secrets.
    if let Err(error) = control.record_worker_heartbeat(WorkerHeartbeatCommand {
        run_id: run_id.clone(),
        generation,
        spec_hash,
        worker_instance_id: worker_instance_id.clone(),
        lease_ttl_ms: Some(lease_ttl_ms),
        telemetry: None,
    }) {
        return Err(format!("failed to acquire worker lease: {error}").into());
    }

    let (transport, proxy_source) = match resolve_deployment_transport_from_env() {
        Ok(res) => res,
        Err(reason) => {
            let _ = control.record_worker_state(WorkerStateProjection {
                run_id,
                generation,
                spec_hash,
                next_state: RunState::Failed,
                detail: Some("worker deployment transport configuration invalid".into()),
                failure_reason: Some(reason.into()),
            });
            return Err(reason.into());
        }
    };
    if let Some(source) = proxy_source {
        eprintln!("Using worker deployment data proxy from {source} (value redacted).");
    }

    let prepared = match claimed {
        ClaimedTradingStart::Sandbox(cmd) => {
            match crate::bootstrap::prepare_local_public_paper_with_transport(
                (*cmd.spec).clone(),
                &transport,
            ) {
                Ok(bootstrap) => bootstrap.into_prepared(),
                Err(error) => {
                    let reason = error.to_string();
                    let _ = control.record_worker_state(WorkerStateProjection {
                        run_id,
                        generation,
                        spec_hash,
                        next_state: RunState::Failed,
                        detail: Some("Paper run preparation rejected before node startup".into()),
                        failure_reason: Some(reason.clone()),
                    });
                    return Err(reason.into());
                }
            }
        }
        ClaimedTradingStart::Venue(cmd) => {
            let secrets_path = resolved_secrets_path.expect("checked before claiming venue start");
            let provider = match ScopedFileSecretProvider::from_file(
                &secrets_path,
                Duration::from_secs(DEFAULT_SECRET_LEASE_TTL_SECS),
            ) {
                Ok(provider) => provider,
                Err(error) => {
                    let reason = error.to_string();
                    let _ = control.record_worker_state(WorkerStateProjection {
                        run_id,
                        generation,
                        spec_hash,
                        next_state: RunState::Failed,
                        detail: Some("secret provider initialization failed".into()),
                        failure_reason: Some(reason.clone()),
                    });
                    return Err(reason.into());
                }
            };
            let deadline = Instant::now() + Duration::from_secs(DEFAULT_SECRET_LEASE_TTL_SECS);
            let auth_ref = cmd
                .authorization_refs
                .first()
                .cloned()
                .unwrap_or_else(|| format!("control-venue-exec:{command_id}"));
            let authorization = WorkerAuthorizationContext {
                run_id: cmd.run_id.clone(),
                profile: cmd.spec.trading_profile,
                deadline,
                client_authorizations: vec![ClientAuthorization {
                    client_id: cmd.spec.execution.id.clone(),
                    authorization_ref: OpaqueAuthorizationRef::new(auth_ref),
                }],
            };
            match crate::bootstrap::prepare_venue_paper_worker(
                (*cmd.spec).clone(),
                cmd.generation,
                deadline,
                RunFence {
                    generation: cmd.generation,
                    spec_hash: cmd.spec_hash,
                },
                authorization,
                &provider,
                &transport,
            ) {
                Ok(bootstrap) => bootstrap.into_prepared(),
                Err(error) => {
                    let reason = error.to_string();
                    let _ = control.record_worker_state(WorkerStateProjection {
                        run_id,
                        generation,
                        spec_hash,
                        next_state: RunState::Failed,
                        detail: Some(
                            "simulated-venue run preparation rejected before node startup".into(),
                        ),
                        failure_reason: Some(reason.clone()),
                    });
                    return Err(reason.into());
                }
            }
        }
    };

    let mode_label = if prepared
        .registrations()
        .venue_execution_client_ids()
        .is_empty()
    {
        "Paper/Sandbox"
    } else {
        "Paper/SimulatedVenue"
    };
    drive_claimed_trading_run(
        control,
        prepared,
        mode_label,
        run_id,
        generation,
        spec_hash,
        command_id,
        worker_instance_id,
        lease_ttl_ms,
        poll_ms,
        &transport,
    )
}

fn live_execution_armed_from_env() -> bool {
    env::var(LIVE_ARMED_ENV_VAR)
        .ok()
        .is_some_and(|raw| raw.trim() == "true")
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |dur| dur.as_millis().min(u128::from(u64::MAX)) as u64)
}

fn run_control_live(
    endpoint: ControlEndpoint,
    live_policy_file: PathBuf,
    run_id: Option<String>,
    poll_ms: u64,
    secrets_file: Option<PathBuf>,
    worker_id: Option<String>,
    lease_ttl_ms: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    // Gate 1: Fail fast BEFORE claiming or touching secrets if no Mainnet Live feature is compiled.
    if !any_live_execution_compiled() {
        return Err(
            "Mainnet Live execution is not compiled into this worker binary (rebuild with --features binance-usdm-live-exec or --features polymarket-live-exec)".into(),
        );
    }

    // Gate 3 pre-check: require explicit process arming and valid read-only deployment policy.
    let armed = live_execution_armed_from_env();
    let policy = LiveDeploymentPolicy::from_file(&live_policy_file, armed)?;
    if !policy.armed {
        return Err(
            "Live execution is disarmed: set MOUNTAINSEA_LIVE_EXECUTION_ARMED=true explicitly"
                .into(),
        );
    }

    let secrets_path = resolve_secrets_path(secrets_file).ok_or(
        "live-control-run requires --secrets-file <live-secrets.toml> or MOUNTAINSEA_SECRETS_FILE (never reads ambient BINANCE_* or POLYMARKET_* env vars)",
    )?;
    let (transport, proxy_source) = resolve_deployment_transport_from_env()?;
    if let Some(source) = proxy_source {
        eprintln!("Using worker deployment data proxy from {source} (value redacted).");
    }
    let control = WorkerControlClient::from_endpoint(endpoint)?;
    let target = run_id.map(RunId);

    let Some(claimed) = control.claim_live_start(target.as_ref())? else {
        println!("no pending approved Live start command to claim in control state");
        return Ok(());
    };

    let cmd = claimed.command;
    let approval_rec = claimed.approval;
    let run_id = cmd.run_id.clone();
    let generation = cmd.generation;
    let spec_hash = cmd.spec_hash;
    let command_id = cmd.command_id.clone();
    let worker_instance_id =
        worker_id.unwrap_or_else(|| format!("live-trading-worker-pid-{}", std::process::id()));

    // Acquire exclusive worker lease before touching secrets or building Nautilus clients.
    if let Err(error) = control.record_worker_heartbeat(WorkerHeartbeatCommand {
        run_id: run_id.clone(),
        generation,
        spec_hash,
        worker_instance_id: worker_instance_id.clone(),
        lease_ttl_ms: Some(lease_ttl_ms),
        telemetry: None,
    }) {
        return Err(format!("failed to acquire worker lease: {error}").into());
    }

    let provider = match ScopedFileSecretProvider::from_file(
        &secrets_path,
        Duration::from_secs(DEFAULT_SECRET_LEASE_TTL_SECS),
    ) {
        Ok(provider) => provider,
        Err(error) => {
            let reason = error.to_string();
            let _ = control.record_worker_state(WorkerStateProjection {
                run_id,
                generation,
                spec_hash,
                next_state: RunState::Failed,
                detail: Some("live secret provider initialization failed".into()),
                failure_reason: Some(reason.clone()),
            });
            return Err(reason.into());
        }
    };

    let approval_snapshot = LiveApprovalSnapshot {
        approval_ref: ApprovalRef(approval_rec.approval_ref),
        run_id: RunId(approval_rec.run_id),
        generation: approval_rec.generation,
        spec_hash: approval_rec.spec_hash,
        approved_by: approval_rec.approved_by,
        approved_at_unix_ms: approval_rec.approved_at_unix_ms,
        expires_at_unix_ms: approval_rec.expires_at_unix_ms,
        reason: approval_rec.reason,
    };
    let deadline = Instant::now() + Duration::from_secs(DEFAULT_SECRET_LEASE_TTL_SECS);
    let auth_ref = cmd
        .authorization_refs
        .first()
        .cloned()
        .unwrap_or_else(|| format!("control-live-exec:{command_id}"));
    let authorization = WorkerAuthorizationContext {
        run_id: cmd.run_id.clone(),
        profile: cmd.spec.trading_profile,
        deadline,
        client_authorizations: vec![ClientAuthorization {
            client_id: cmd.spec.execution.id.clone(),
            authorization_ref: OpaqueAuthorizationRef::new(auth_ref),
        }],
    };

    let prepared = match crate::bootstrap::prepare_live_worker(
        (*cmd.spec).clone(),
        generation,
        Some(&approval_snapshot),
        now_unix_ms(),
        &policy,
        deadline,
        RunFence {
            generation,
            spec_hash,
        },
        authorization,
        &provider,
        &transport,
    ) {
        Ok(bootstrap) => bootstrap.into_prepared(),
        Err(error) => {
            let reason = error.to_string();
            let _ = control.record_worker_state(WorkerStateProjection {
                run_id,
                generation,
                spec_hash,
                next_state: RunState::Failed,
                detail: Some(
                    "Live safety gate or secret preflight rejected run before startup".into(),
                ),
                failure_reason: Some(reason.clone()),
            });
            return Err(reason.into());
        }
    };

    let mode_label = match prepared.spec().execution.venue {
        Venue::Binance => "Live/BinanceMainnet",
        Venue::Polymarket => "Live/PolymarketMainnet",
    };

    drive_claimed_trading_run(
        control,
        prepared,
        mode_label,
        run_id,
        generation,
        spec_hash,
        command_id,
        worker_instance_id,
        lease_ttl_ms,
        poll_ms,
        &transport,
    )
}

#[allow(clippy::too_many_arguments)]
fn drive_claimed_trading_run(
    control: WorkerControlClient,
    prepared: mountainsea_trading::PreparedPaperRun,
    mode_label: &'static str,
    run_id: RunId,
    generation: u64,
    spec_hash: mountainsea_core::SpecHash,
    command_id: String,
    worker_instance_id: String,
    lease_ttl_ms: u64,
    poll_ms: u64,
    transport: &mountainsea_trading::DataTransportOptions,
) -> Result<(), Box<dyn std::error::Error>> {
    control.record_worker_state(WorkerStateProjection {
        run_id: run_id.clone(),
        generation,
        spec_hash,
        next_state: RunState::Starting,
        detail: Some(format!("starting {mode_label} LiveNode")),
        failure_reason: None,
    })?;

    if transport.has_proxy() {
        eprintln!(
            "Using explicit worker deployment proxy from MOUNTAINSEA_DATA_PROXY_URL (value redacted)."
        );
    }
    eprintln!(
        "Starting control-plane {mode_label} run: run_id={} generation={} command_id={} worker_id={} lease_ttl_ms={}.",
        run_id.0, generation, command_id, worker_instance_id, lease_ttl_ms
    );

    let ready_ctl = control.clone();
    let ready_run_id = run_id.clone();
    let ready_generation = generation;
    let ready_spec_hash = spec_hash;

    let stop_ctl = control.clone();
    let stop_run_id = run_id.clone();
    let stop_generation = generation;
    let stop_spec_hash = spec_hash;

    let poll_ctl = control.clone();
    let poll_run_id = run_id.clone();
    let poll_generation = generation;
    let poll_spec_hash = spec_hash;
    let poll_worker_id = worker_instance_id.clone();
    let heartbeat_interval = Duration::from_millis((lease_ttl_ms / 3).max(500));
    let last_heartbeat = Mutex::new(Instant::now());

    let telemetry_ctl = control.clone();
    let telemetry_run_id = run_id.clone();
    let telemetry_generation = generation;
    let telemetry_spec_hash = spec_hash;

    let rc_ctl = control.clone();
    let rc_run_id = run_id.clone();
    let rc_generation = generation;
    let rc_spec_hash = spec_hash;

    let hooks = mountainsea_trading::PaperControlHooks {
        on_ready: Some(Box::new(move |report| {
            let _ = ready_ctl.record_worker_state(WorkerStateProjection {
                run_id: ready_run_id.clone(),
                generation: ready_generation,
                spec_hash: ready_spec_hash,
                next_state: RunState::Ready,
                detail: Some(format!(
                    "Paper runtime reached Ready (clients={:?} instruments={:?})",
                    report.connected_data_clients, report.ready_instruments
                )),
                failure_reason: None,
            });
            let _ = ready_ctl.record_worker_state(WorkerStateProjection {
                run_id: ready_run_id.clone(),
                generation: ready_generation,
                spec_hash: ready_spec_hash,
                next_state: RunState::Running,
                detail: Some("Paper runtime active".into()),
                failure_reason: None,
            });
        })),
        on_stop_requested: Some(Box::new(move || {
            let current_state = stop_ctl
                .get_run(&stop_run_id)
                .ok()
                .map(|r| r.observed_state);
            if !matches!(
                current_state,
                Some(
                    RunState::StopRequested
                        | RunState::Draining
                        | RunState::Stopped
                        | RunState::Failed
                )
            ) {
                let _ = stop_ctl.record_worker_state(WorkerStateProjection {
                    run_id: stop_run_id.clone(),
                    generation: stop_generation,
                    spec_hash: stop_spec_hash,
                    next_state: RunState::StopRequested,
                    detail: Some("stop signal received by Paper worker".into()),
                    failure_reason: None,
                });
            }
            if !matches!(
                current_state,
                Some(RunState::Draining | RunState::Stopped | RunState::Failed)
            ) {
                let _ = stop_ctl.record_worker_state(WorkerStateProjection {
                    run_id: stop_run_id.clone(),
                    generation: stop_generation,
                    spec_hash: stop_spec_hash,
                    next_state: RunState::Draining,
                    detail: Some("draining Paper runtime".into()),
                    failure_reason: None,
                });
            }
        })),
        poll_stop: Some(Box::new(move || {
            let should_heartbeat = last_heartbeat
                .lock()
                .ok()
                .is_some_and(|guard| guard.elapsed() >= heartbeat_interval);
            if should_heartbeat {
                match poll_ctl.record_worker_heartbeat(WorkerHeartbeatCommand {
                    run_id: poll_run_id.clone(),
                    generation: poll_generation,
                    spec_hash: poll_spec_hash,
                    worker_instance_id: poll_worker_id.clone(),
                    lease_ttl_ms: Some(lease_ttl_ms),
                    telemetry: None,
                }) {
                    Ok(result) => {
                        if let Ok(mut guard) = last_heartbeat.lock() {
                            *guard = Instant::now();
                        }
                        if result.stop_requested {
                            return true;
                        }
                    }
                    Err(ControlError::StaleGeneration { .. })
                    | Err(ControlError::WorkerLeaseConflict { .. }) => {
                        eprintln!(
                            "Control plane fenced off worker {} for run {} (lease conflict or newer generation); initiating bounded stop",
                            poll_worker_id, poll_run_id.0
                        );
                        return true;
                    }
                    Err(_) => {}
                }
            }
            match poll_ctl.poll_stop_command(&poll_run_id, poll_generation) {
                Ok(Some(_)) => true,
                Err(ControlError::StaleGeneration { .. }) => {
                    eprintln!(
                        "Control plane moved to newer generation; fencing off stale worker for run {}",
                        poll_run_id.0
                    );
                    true
                }
                Ok(None) | Err(_) => false,
            }
        })),
        on_telemetry_tick: Some(Box::new(move |telemetry| {
            let delta = telemetry.drain_delta();
            if !delta.changed {
                return;
            }
            let _ = telemetry_ctl.record_paper_telemetry(PaperTelemetryProjection {
                run_id: telemetry_run_id.clone(),
                generation: telemetry_generation,
                spec_hash: telemetry_spec_hash,
                quotes_received: delta.snapshot.quotes_received,
                trades_received: delta.snapshot.trades_received,
                bars_received: delta.snapshot.bars_received,
                orders_submitted: delta.snapshot.orders_submitted,
                orders_accepted: delta.snapshot.orders_accepted,
                orders_rejected: delta.snapshot.orders_rejected,
                orders_canceled: delta.snapshot.orders_canceled,
                fills_observed: delta.snapshot.fills_observed,
                strategy_paused: delta.snapshot.strategy_paused,
                risk_kill_switch_tripped: delta.snapshot.risk_kill_switch_tripped,
                risk_denials: delta.snapshot.risk_denials,
                strategy_metrics: delta.snapshot.strategy_metrics,
                last_quote_bid: delta.snapshot.last_quote_bid,
                last_quote_ask: delta.snapshot.last_quote_ask,
                last_trade_price: delta.snapshot.last_trade_price,
                last_bar_close: delta.snapshot.last_bar_close,
                last_market_data_ts_ns: delta.snapshot.last_market_data_ts_ns,
                account: delta.snapshot.account.map(|acct| ControlAccountSnapshot {
                    venue: acct.venue,
                    equity: acct.equity,
                    balances_locked: acct.balances_locked,
                    unrealized_pnls: acct.unrealized_pnls,
                    realized_pnls: acct.realized_pnls,
                    total_pnls: acct.total_pnls,
                }),
                positions: delta
                    .snapshot
                    .positions
                    .into_iter()
                    .map(|pos| ControlPositionSnapshot {
                        instrument_id: pos.instrument_id,
                        net_position: pos.net_position,
                        net_exposure: pos.net_exposure,
                        unrealized_pnl: pos.unrealized_pnl,
                        realized_pnl: pos.realized_pnl,
                        total_pnl: pos.total_pnl,
                        condition_id: pos.condition_id,
                        outcome: pos.outcome,
                        expiration_ns: pos.expiration_ns,
                        best_bid: pos.best_bid,
                        best_ask: pos.best_ask,
                    })
                    .collect(),
                new_orders: delta
                    .new_orders
                    .into_iter()
                    .map(|order| OrderEventInput {
                        client_order_id: order.client_order_id,
                        venue_order_id: order.venue_order_id,
                        instrument_id: order.instrument_id,
                        status: order.status,
                        side: order.side,
                        quantity: order.quantity,
                        price: order.price,
                        reason: order.reason,
                        ts_event_ns: order.ts_event_ns,
                    })
                    .collect(),
                new_fills: delta
                    .new_fills
                    .into_iter()
                    .map(|fill| FillEventInput {
                        client_order_id: fill.client_order_id,
                        venue_order_id: fill.venue_order_id,
                        trade_id: fill.trade_id,
                        instrument_id: fill.instrument_id,
                        side: fill.side,
                        quantity: fill.quantity,
                        price: fill.price,
                        commission: fill.commission,
                        liquidity_side: fill.liquidity_side,
                        ts_event_ns: fill.ts_event_ns,
                    })
                    .collect(),
            });
        })),
        on_runtime_control_tick: Some(Box::new(move |handle| {
            if let Ok(pending) = rc_ctl.poll_runtime_commands(&rc_run_id, rc_generation) {
                for cmd in pending {
                    let kind = match cmd.action {
                        RuntimeControlAction::PauseStrategy => {
                            mountainsea_trading::RuntimeControlCommandKind::PauseStrategy
                        }
                        RuntimeControlAction::ResumeStrategy => {
                            mountainsea_trading::RuntimeControlCommandKind::ResumeStrategy
                        }
                        RuntimeControlAction::CancelOpenOrders => {
                            mountainsea_trading::RuntimeControlCommandKind::CancelOpenOrders
                        }
                        RuntimeControlAction::FlattenPositions => {
                            mountainsea_trading::RuntimeControlCommandKind::FlattenPositions
                        }
                        RuntimeControlAction::FlattenUnhedged => {
                            mountainsea_trading::RuntimeControlCommandKind::FlattenUnhedged
                        }
                    };
                    handle.enqueue(cmd.command_id, kind);
                }
            }
            for outcome in handle.drain_outcomes() {
                let action = match outcome.kind {
                    mountainsea_trading::RuntimeControlCommandKind::PauseStrategy => {
                        RuntimeControlAction::PauseStrategy
                    }
                    mountainsea_trading::RuntimeControlCommandKind::ResumeStrategy => {
                        RuntimeControlAction::ResumeStrategy
                    }
                    mountainsea_trading::RuntimeControlCommandKind::CancelOpenOrders => {
                        RuntimeControlAction::CancelOpenOrders
                    }
                    mountainsea_trading::RuntimeControlCommandKind::FlattenPositions => {
                        RuntimeControlAction::FlattenPositions
                    }
                    mountainsea_trading::RuntimeControlCommandKind::FlattenUnhedged => {
                        RuntimeControlAction::FlattenUnhedged
                    }
                };
                let _ = rc_ctl.ack_runtime_command(RuntimeCommandAck {
                    run_id: rc_run_id.clone(),
                    generation: rc_generation,
                    spec_hash: rc_spec_hash,
                    command_id: outcome.command_id,
                    action,
                    succeeded: outcome.succeeded,
                    detail: outcome.detail,
                });
            }
        })),
        poll_interval: Duration::from_millis(poll_ms),
    };

    // Upstream Polymarket Live execution requires 30s post-stop / disconnection timeouts so
    // pending Polygon on-chain settlement events can drain before LiveNode stops.
    let shutdown_config = if prepared.spec().execution.venue == Venue::Polymarket
        && prepared.spec().execution.mode == ExecutionMode::Venue
    {
        ShutdownConfig {
            stop_deadline: Duration::from_secs(45),
            finalization_grace: Duration::from_secs(10),
        }
    } else {
        ShutdownConfig::default()
    };

    let outcome = match prepared.run_blocking_with_hooks(shutdown_config, hooks) {
        Ok(outcome) => outcome,
        Err(error) => {
            let reason = error.to_string();
            let _ = control.record_worker_state(WorkerStateProjection {
                run_id: run_id.clone(),
                generation,
                spec_hash,
                next_state: RunState::Failed,
                detail: Some("Paper runtime execution returned error".into()),
                failure_reason: Some(reason.clone()),
            });
            return Err(reason.into());
        }
    };

    let projection = match &outcome {
        mountainsea_trading::PaperRunOutcome::Stopped { report } => PaperOutcomeProjection {
            run_id: run_id.clone(),
            generation,
            spec_hash,
            final_state: RunState::Stopped,
            connected_data_clients: report.connected_data_clients.clone(),
            ready_instruments: report.ready_instruments.clone(),
            first_market_data_observed: report.first_market_data_observed,
            finalization_completed: Some(true),
            failure_reason: None,
        },
        mountainsea_trading::PaperRunOutcome::StopIncomplete {
            report,
            finalization_completed,
        } => PaperOutcomeProjection {
            run_id: run_id.clone(),
            generation,
            spec_hash,
            final_state: RunState::Failed,
            connected_data_clients: report.connected_data_clients.clone(),
            ready_instruments: report.ready_instruments.clone(),
            first_market_data_observed: report.first_market_data_observed,
            finalization_completed: Some(*finalization_completed),
            failure_reason: Some(format!(
                "Paper runtime shutdown incomplete (finalization_completed={finalization_completed})"
            )),
        },
        mountainsea_trading::PaperRunOutcome::Failed { failure, report } => {
            PaperOutcomeProjection {
                run_id,
                generation,
                spec_hash,
                final_state: RunState::Failed,
                connected_data_clients: report.connected_data_clients.clone(),
                ready_instruments: report.ready_instruments.clone(),
                first_market_data_observed: report.first_market_data_observed,
                finalization_completed: None,
                failure_reason: Some(format!("Paper runtime failed: {failure:?}")),
            }
        }
    };
    let _ = control.record_paper_outcome(projection);
    report_paper_outcome(outcome)
}

fn report_paper_outcome(
    outcome: mountainsea_trading::PaperRunOutcome,
) -> Result<(), Box<dyn std::error::Error>> {
    match outcome {
        mountainsea_trading::PaperRunOutcome::Stopped { report } => {
            eprintln!(
                "Trading runtime stopped cleanly: phase={:?} data_clients={:?} exec_clients={:?} reconciled={:?} ready_instruments={:?} first_market_data={}",
                report.phase,
                report.connected_data_clients,
                report.connected_execution_clients,
                report.reconciled_execution_clients,
                report.ready_instruments,
                report.first_market_data_observed
            );
            Ok(())
        }
        mountainsea_trading::PaperRunOutcome::StopIncomplete {
            report,
            finalization_completed,
        } => Err(format!(
            "Paper runtime shutdown incomplete: phase={:?} finalization_completed={finalization_completed}",
            report.phase
        )
        .into()),
        mountainsea_trading::PaperRunOutcome::Failed { failure, report } => Err(format!(
            "Paper runtime failed: failure={failure:?} phase={:?}",
            report.phase
        )
        .into()),
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Command, ControlEndpoint, DEFAULT_POLL_MS, DEFAULT_WORKER_LEASE_TTL_MS, parse_args,
        parse_deployment_transport, resolve_deployment_transport,
    };
    use std::{ffi::OsString, path::PathBuf};

    fn args(values: &[&str]) -> Vec<OsString> {
        values.iter().map(OsString::from).collect()
    }

    #[test]
    fn parses_static_validation_without_runtime_side_effects() {
        assert_eq!(
            parse_args(args(&["validate-paper", "run.toml"])),
            Ok(Command::ValidatePaper(PathBuf::from("run.toml")))
        );
    }

    #[test]
    fn parses_explicit_paper_run_and_control_run_without_starting() {
        assert_eq!(
            parse_args(args(&["paper-run", "run.toml"])),
            Ok(Command::PaperRun(PathBuf::from("run.toml")))
        );
        assert_eq!(
            parse_args(args(&[
                "venue-paper-run",
                "testnet.toml",
                "--secrets-file",
                "secrets.toml"
            ])),
            Ok(Command::VenuePaperRun {
                spec_path: PathBuf::from("testnet.toml"),
                secrets_file: Some(PathBuf::from("secrets.toml")),
            })
        );
        assert_eq!(
            parse_args(args(&["control-run", "--state-dir", "state"])),
            Ok(Command::ControlRun {
                endpoint: ControlEndpoint::StateDir(PathBuf::from("state")),
                run_id: None,
                poll_ms: DEFAULT_POLL_MS,
                secrets_file: None,
                worker_id: None,
                lease_ttl_ms: DEFAULT_WORKER_LEASE_TTL_MS,
            })
        );
        assert_eq!(
            parse_args(args(&[
                "control-run",
                "--api-url",
                "http://127.0.0.1:8080",
                "--run-id",
                "paper-1",
                "--poll-ms",
                "100",
                "--worker-id",
                "worker-alpha",
                "--lease-ttl-ms",
                "10000",
                "--secrets-file",
                "secrets.toml"
            ])),
            Ok(Command::ControlRun {
                endpoint: ControlEndpoint::ApiUrl("http://127.0.0.1:8080".into()),
                run_id: Some("paper-1".into()),
                poll_ms: 100,
                secrets_file: Some(PathBuf::from("secrets.toml")),
                worker_id: Some("worker-alpha".into()),
                lease_ttl_ms: 10_000,
            })
        );
        assert_eq!(
            parse_args(args(&[
                "live-control-run",
                "--api-url",
                "http://127.0.0.1:8080",
                "--live-policy-file",
                "live-policy.json",
                "--secrets-file",
                "live-secrets.toml",
                "--run-id",
                "live-btc-1",
                "--poll-ms",
                "200",
                "--worker-id",
                "live-worker-1",
                "--lease-ttl-ms",
                "15000"
            ])),
            Ok(Command::LiveControlRun {
                endpoint: ControlEndpoint::ApiUrl("http://127.0.0.1:8080".into()),
                live_policy_file: PathBuf::from("live-policy.json"),
                run_id: Some("live-btc-1".into()),
                poll_ms: 200,
                secrets_file: Some(PathBuf::from("live-secrets.toml")),
                worker_id: Some("live-worker-1".into()),
                lease_ttl_ms: 15_000,
            })
        );
    }

    #[test]
    fn rejects_unknown_missing_and_extra_arguments() {
        assert!(parse_args(args(&["live", "run.toml"])).is_err());
        assert!(parse_args(args(&["live-control-run", "--state-dir", "s"])).is_err());
        assert!(
            parse_args(args(&[
                "live-control-run",
                "--live-policy-file",
                "policy.json"
            ]))
            .is_err()
        );
        assert!(parse_args(args(&["paper-run"])).is_err());
        assert!(parse_args(args(&["paper-run", "run.toml", "extra"])).is_err());
        assert!(parse_args(args(&["venue-paper-run"])).is_err());
        assert!(parse_args(args(&["venue-paper-run", "run.toml", "--secrets-file"])).is_err());
        assert!(parse_args(args(&["control-run"])).is_err());
        assert!(parse_args(args(&["control-run", "--state-dir"])).is_err());
        assert!(parse_args(args(&["control-run", "--api-url"])).is_err());
        assert!(
            parse_args(args(&[
                "control-run",
                "--state-dir",
                "s",
                "--api-url",
                "http://127.0.0.1:8080"
            ]))
            .is_err()
        );
        assert!(parse_args(args(&["control-run", "--state-dir", "s", "--secrets-file"])).is_err());
        assert!(
            parse_args(args(&[
                "control-run",
                "--state-dir",
                "s",
                "--lease-ttl-ms",
                "100"
            ]))
            .is_err()
        );
        assert!(
            parse_args(args(&[
                "control-run",
                "--state-dir",
                "s",
                "--poll-ms",
                "10"
            ]))
            .is_err()
        );
        assert!(parse_args(args(&["control-run", "--state-dir", "s", "--run-id", ""])).is_err());
    }

    #[test]
    fn parses_optional_deployment_proxy_without_echoing_invalid_credentials() {
        assert!(!parse_deployment_transport(None).unwrap().has_proxy());
        assert!(
            !parse_deployment_transport(Some("   ".into()))
                .unwrap()
                .has_proxy()
        );
        assert!(
            !parse_deployment_transport(Some("direct".into()))
                .unwrap()
                .has_proxy()
        );
        assert!(
            parse_deployment_transport(Some("http://127.0.0.1:7897".into()))
                .unwrap()
                .has_proxy()
        );
        let err =
            parse_deployment_transport(Some("socks5://user:TOP_SECRET@127.0.0.1:7897".into()))
                .unwrap_err();
        assert!(!err.contains("TOP_SECRET"));
    }

    #[test]
    fn resolves_explicit_and_ambient_proxy_without_breaking_tun_direct_mode() {
        // 1. Neither set (pure TUN mode) -> direct transport
        let (t, src) = resolve_deployment_transport(None, None).unwrap();
        assert!(!t.has_proxy());
        assert_eq!(src, None);

        // 2. Explicit 'direct' overrides ambient HTTPS_PROXY so TUN stays clean
        let (t, src) = resolve_deployment_transport(
            Some("direct".into()),
            Some("http://127.0.0.1:7890".into()),
        )
        .unwrap();
        assert!(!t.has_proxy());
        assert_eq!(src, None);

        // 3. Explicit MOUNTAINSEA_DATA_PROXY_URL takes precedence over ambient
        let (t, src) = resolve_deployment_transport(
            Some("http://host.docker.internal:7890".into()),
            Some("http://127.0.0.1:9999".into()),
        )
        .unwrap();
        assert!(t.has_proxy());
        assert_eq!(src, Some("MOUNTAINSEA_DATA_PROXY_URL"));

        // 4. Ambient HTTPS_PROXY/HTTP_PROXY adopted when explicit is unset or blank
        let (t, src) = resolve_deployment_transport(
            Some("   ".into()),
            Some("http://host.docker.internal:7890".into()),
        )
        .unwrap();
        assert!(t.has_proxy());
        assert_eq!(src, Some("HTTPS_PROXY/HTTP_PROXY"));

        // 5. Unsupported ambient socks5:// falls back safely to direct/TUN instead of failing
        let (t, src) =
            resolve_deployment_transport(None, Some("socks5://127.0.0.1:7891".into())).unwrap();
        assert!(!t.has_proxy());
        assert_eq!(src, None);
    }

    #[test]
    fn library_entrypoint_rejects_invalid_args_cleanly() {
        assert!(super::run_trading_worker_args(args(&["unknown-cmd"])).is_err());
    }
}
