use mountainsea_core::{
    AccountBinding, ClientId, DataClientSpec, DataEnvironment, DataSubscription, ExecutionMode,
    ExecutionSpec, InstrumentId, MarketDataProfile, Product, RunId, RunKind, RunSpec, StrategyRef,
    TradingProfile, Venue,
};
use mountainsea_worker::bootstrap::{LocalPaperPrepareError, prepare_local_public_paper};

fn public_paper_spec() -> RunSpec {
    RunSpec {
        schema_version: 1,
        run_id: RunId("paper-btc-local".into()),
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
            subscriptions: vec![DataSubscription::Quotes, DataSubscription::Trades],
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
fn prepare_exposes_only_public_data_and_simulated_execution_identities() {
    let prepared = prepare_local_public_paper(public_paper_spec()).unwrap();
    assert_eq!(prepared.registrations().data_client_ids(), ["binance-md"]);
    assert_eq!(
        prepared.registrations().simulated_execution_client_ids(),
        ["binance-paper"]
    );
    assert_eq!(prepared.spec().trading_profile, TradingProfile::Paper);
    assert_eq!(prepared.spec().execution.mode, ExecutionMode::Sandbox);
}

#[test]
fn rejects_credential_references_without_echoing_the_reference() {
    let sentinel = "secret-reference-must-not-appear";
    let mut spec = public_paper_spec();
    spec.data_clients[0].credential_ref = Some(mountainsea_core::SecretRef(sentinel.into()));

    let error = prepare_local_public_paper(spec)
        .err()
        .expect("credential reference must be rejected");
    assert_eq!(error, LocalPaperPrepareError::CredentialsNotAllowed);
    assert!(!error.to_string().contains(sentinel));
    assert!(!format!("{error:?}").contains(sentinel));
}

#[test]
fn rejects_authenticated_profile_before_building_registrations() {
    let mut spec = public_paper_spec();
    spec.data_clients[0].market_data_profile = MarketDataProfile::AuthenticatedStream;
    assert_eq!(
        prepare_local_public_paper(spec)
            .err()
            .expect("profile must be rejected"),
        LocalPaperPrepareError::CredentialsNotAllowed
    );
}

#[test]
fn rejects_non_paper_and_non_sandbox_profiles_before_node_construction() {
    let mut live_profile = public_paper_spec();
    live_profile.trading_profile = TradingProfile::Live;
    assert_eq!(
        prepare_local_public_paper(live_profile)
            .err()
            .expect("profile must be rejected"),
        LocalPaperPrepareError::UnsupportedProfile
    );

    let mut non_sandbox_profile = public_paper_spec();
    non_sandbox_profile.trading_profile = TradingProfile::Paper;
    non_sandbox_profile.kind = RunKind::Backtest;
    assert_eq!(
        prepare_local_public_paper(non_sandbox_profile)
            .err()
            .expect("non-paper run kind must be rejected"),
        LocalPaperPrepareError::UnsupportedProfile
    );
}

#[test]
fn rejects_non_trading_runs_before_node_construction() {
    let mut backtest = public_paper_spec();
    backtest.kind = RunKind::Backtest;
    assert_eq!(
        prepare_local_public_paper(backtest)
            .err()
            .expect("non-trading run must be rejected"),
        LocalPaperPrepareError::UnsupportedProfile
    );
}

#[test]
fn trading_worker_control_run_handles_empty_outbox_and_fails_authenticated_spec_without_echo() {
    use std::process::Command;

    use mountainsea_control::{LocalRunControl, StartRunCommand};
    use mountainsea_core::{RunState, SecretRef};

    let bin = env!("CARGO_BIN_EXE_mountainsea-trading-worker");
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("control-state");

    // 1. Empty outbox exits cleanly without starting any runtime or network connection.
    let empty = Command::new(bin)
        .args(["control-run", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(
        empty.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&empty.stderr)
    );
    assert!(String::from_utf8_lossy(&empty.stdout).contains("no pending Paper start command"));

    // 2. Authenticated stream spec with sentinel credential_ref is rejected before node start,
    //    recorded durably as Failed, and never leaks the sentinel into stderr or audit.jsonl.
    let sentinel = "WORKER_CONTROL_CRED_SENTINEL_777";
    let mut auth_spec = public_paper_spec();
    auth_spec.run_id = RunId("paper-auth-rejected".into());
    auth_spec.data_clients[0].market_data_profile = MarketDataProfile::AuthenticatedStream;
    auth_spec.data_clients[0].credential_ref = Some(SecretRef(sentinel.into()));

    let control = LocalRunControl::in_state_dir(&state_dir);
    control
        .submit_paper_run(
            StartRunCommand {
                idempotency_key: "paper-auth-fail-1".into(),
                generation: 1,
                spec: auth_spec,
            },
            vec![],
        )
        .unwrap();

    let failed = Command::new(bin)
        .args(["control-run", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(!failed.status.success());
    let stderr = String::from_utf8_lossy(&failed.stderr);
    assert!(!stderr.contains(sentinel));

    let record = control
        .get_run(&RunId("paper-auth-rejected".into()))
        .unwrap();
    assert_eq!(record.observed_state, RunState::Failed);
    assert!(record.failure_reason.is_some());

    let audit_raw = std::fs::read_to_string(state_dir.join("audit.jsonl")).unwrap();
    assert!(!audit_raw.contains(sentinel));
}

#[test]
fn trading_worker_control_run_remote_api_url_handles_empty_outbox_and_lease_fenced_failure() {
    use mountainsea_control::{
        AuditQuery, ControlHttpConfig, ControlHttpServer, LocalRunControl, StartRunCommand,
    };
    use mountainsea_core::{RunState, SecretRef};
    use std::{process::Command, sync::Arc};

    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("remote-control-state");
    let control = Arc::new(LocalRunControl::in_state_dir(&state_dir));
    let token = "WORKER_REMOTE_BEARER_TOKEN_SENTINEL";
    let server = ControlHttpServer::bind(
        "127.0.0.1:0",
        Arc::clone(&control),
        ControlHttpConfig {
            bearer_token: Some(token.into()),
            ..ControlHttpConfig::default()
        },
    )
    .unwrap();
    let api_url = format!("http://{}", server.local_addr());
    let handle = server.spawn();

    let bin = env!("CARGO_BIN_EXE_mountainsea-trading-worker");

    // Empty remote outbox exits cleanly (status 0) without starting Nautilus or touching network exchanges.
    let empty = Command::new(bin)
        .args([
            "control-run",
            "--api-url",
            &api_url,
            "--worker-id",
            "remote-worker-1",
        ])
        .env("MOUNTAINSEA_CONTROL_API_TOKEN", token)
        .output()
        .unwrap();
    assert!(
        empty.status.success(),
        "remote empty control-run failed: {}",
        String::from_utf8_lossy(&empty.stderr)
    );
    assert!(String::from_utf8_lossy(&empty.stdout).contains("no pending Paper start command"));

    // Submit an authenticated-stream spec: worker claims over HTTP, acquires exclusive lease,
    // fails preparation safely without echoing secrets, and projects Failed state back over HTTP.
    let sentinel = "REMOTE_WORKER_CREDENTIAL_SENTINEL";
    let mut auth_spec = public_paper_spec();
    auth_spec.run_id = RunId("paper-remote-auth-rejected".into());
    auth_spec.data_clients[0].market_data_profile = MarketDataProfile::AuthenticatedStream;
    auth_spec.data_clients[0].credential_ref = Some(SecretRef(sentinel.into()));

    control
        .submit_paper_run(
            StartRunCommand {
                idempotency_key: "paper-remote-auth-fail-1".into(),
                generation: 1,
                spec: auth_spec,
            },
            vec![],
        )
        .unwrap();

    let failed = Command::new(bin)
        .args([
            "control-run",
            "--api-url",
            &api_url,
            "--worker-id",
            "remote-worker-1",
            "--lease-ttl-ms",
            "5000",
        ])
        .env("MOUNTAINSEA_CONTROL_API_TOKEN", token)
        .output()
        .unwrap();
    assert!(!failed.status.success());
    let stderr = String::from_utf8_lossy(&failed.stderr);
    assert!(!stderr.contains(sentinel));
    assert!(!stderr.contains(token));

    let record = control
        .get_run(&RunId("paper-remote-auth-rejected".into()))
        .unwrap();
    assert_eq!(record.observed_state, RunState::Failed);
    assert!(record.failure_reason.is_some());
    assert_eq!(
        record
            .worker_lease
            .as_ref()
            .map(|lease| lease.worker_instance_id.as_str()),
        Some("remote-worker-1")
    );

    let audits = control
        .list_audit(&AuditQuery {
            run_id: Some("paper-remote-auth-rejected".into()),
            limit: None,
        })
        .unwrap();
    assert!(
        audits
            .iter()
            .any(|ev| ev.kind == mountainsea_control::AuditEventKind::WorkerLeaseAcquired)
    );
    let audit_raw = std::fs::read_to_string(state_dir.join("audit.jsonl")).unwrap();
    assert!(!audit_raw.contains(sentinel));
    assert!(!audit_raw.contains(token));

    handle.shutdown();
}
