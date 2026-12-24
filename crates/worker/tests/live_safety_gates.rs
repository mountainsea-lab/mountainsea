//! Comprehensive offline negative safety matrix for Mainnet Live Binance USD-M execution.
//!
//! Zero real network calls, zero real credentials, zero orders submitted.
//! Exercises all 4 safety gates, `ScopedFileSecretProvider` scope isolation, control-plane
//! approval binding & TTL, and worker binary fail-fast behavior BEFORE claiming or connecting.

use std::{
    fs,
    process::Command,
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, Instant},
};

use mountainsea_control::{
    ApproveLiveRunCommand, ControlError, FixedClock, InMemoryAuditLog, InMemoryRunStore,
    LocalRunControl, StartRunCommand,
};
use mountainsea_core::{
    AccountBinding, ApprovalRef, ClientId, DataClientSpec, DataEnvironment, DataSubscription,
    ExecutionEnvironment, ExecutionMarginMode, ExecutionMode, ExecutionOmsMode, ExecutionSpec,
    InstrumentId, MarketDataProfile, Product, RiskLimitsSpec, RunId, RunKind, RunSpec, SecretRef,
    StopExecutionPolicy, StrategyRef, TradingProfile, Venue, config::canonical_spec_hash,
};
use mountainsea_trading::{
    DataTransportOptions, LiveApprovalSnapshot, LiveDeploymentPolicy, LiveGateError,
    any_live_execution_compiled, live_execution_compiled, polymarket_live_execution_compiled,
};
use mountainsea_worker::{
    bootstrap::{LiveWorkerPrepareError, prepare_live_worker},
    secrets::{
        ClientAuthorization, OpaqueAuthorizationRef, RunFence, ScopedFileSecretProvider,
        SecretError, SecretLease, SecretProvider, SecretRequest, WorkerAuthorizationContext,
    },
};

const NOW_MS: u64 = 1_770_000_000_000;
const LIVE_POLICY_JSON: &str = r#"{
  "schema_version": 1,
  "allowed_account_bindings": ["live:btc-main"],
  "allowed_instruments": ["BTCUSDT-PERP.BINANCE"],
  "hard_ceiling": {
    "max_order_notional_usdt": "200.00",
    "max_position_notional_usdt": "500.00",
    "max_daily_loss_usdt": "100.00",
    "max_orders_per_minute": 10
  }
}"#;

struct CountingSecretProvider {
    resolve_calls: AtomicUsize,
}

impl CountingSecretProvider {
    const fn new() -> Self {
        Self {
            resolve_calls: AtomicUsize::new(0),
        }
    }
}

impl SecretProvider for CountingSecretProvider {
    fn resolve(&self, _request: SecretRequest) -> Result<SecretLease, SecretError> {
        self.resolve_calls.fetch_add(1, Ordering::SeqCst);
        Err(SecretError::ReferenceNotFound)
    }
}

fn valid_live_spec() -> RunSpec {
    RunSpec {
        schema_version: 1,
        run_id: RunId("live-btc-safety-matrix".into()),
        kind: RunKind::Trading,
        trading_profile: TradingProfile::Live,
        strategy: StrategyRef {
            key: "native.bar-ema".into(),
            version: "1.0.0".into(),
        },
        strategy_parameters: serde_json::json!({
            "fast_period": 5,
            "slow_period": 15,
            "trade_size": "0.002",
            "reduce_only_exit": true,
            "close_on_stop": false
        }),
        data_clients: vec![DataClientSpec {
            id: ClientId("binance-md".into()),
            venue: Venue::Binance,
            product: Product::UsdM,
            environment: DataEnvironment::Live,
            market_data_profile: MarketDataProfile::PublicStream,
            instruments: vec![InstrumentId("BTCUSDT-PERP.BINANCE".into())],
            subscriptions: vec![
                DataSubscription::Quotes,
                DataSubscription::Bars(mountainsea_core::BarInterval::Minute1),
            ],
            credential_ref: None,
            polymarket_discovery: None,
        }],
        execution: ExecutionSpec {
            id: ClientId("binance-live-exec".into()),
            mode: ExecutionMode::Venue,
            venue: Venue::Binance,
            product: Product::UsdM,
            account_binding: AccountBinding("live:btc-main".into()),
            environment: Some(ExecutionEnvironment::Live),
            credential_ref: Some(SecretRef("binance_live_main".into())),
            oms_mode: Some(ExecutionOmsMode::Netting),
            margin_mode: Some(ExecutionMarginMode::Isolated),
            default_leverage: Some(2),
            use_ws_trading: Some(true),
            reconciliation: None,
            on_stop_policy: Some(StopExecutionPolicy::CancelOpenOrders),
            live_approval_ref: Some(ApprovalRef("apr-live-matrix-001".into())),
        },
        risk_profile: "live-strict".into(),
        risk_limits: Some(RiskLimitsSpec {
            max_order_notional_usdt: Some("100.00".into()),
            max_position_notional_usdt: Some("250.00".into()),
            max_daily_loss_usdt: Some("50.00".into()),
            max_orders_per_minute: Some(6),
            allowed_sides: None,
        }),
    }
}

fn valid_policy(armed: bool) -> LiveDeploymentPolicy {
    LiveDeploymentPolicy::from_json_or_toml_str(LIVE_POLICY_JSON, armed).unwrap()
}

fn valid_approval(spec: &RunSpec, generation: u64) -> LiveApprovalSnapshot {
    LiveApprovalSnapshot {
        approval_ref: ApprovalRef("apr-live-matrix-001".into()),
        run_id: spec.run_id.clone(),
        generation,
        spec_hash: canonical_spec_hash(spec),
        approved_by: "risk-officer".into(),
        approved_at_unix_ms: NOW_MS - 1_000,
        expires_at_unix_ms: NOW_MS + 120_000,
        reason: "stage-1 offline verification".into(),
    }
}

fn worker_auth(spec: &RunSpec, deadline: Instant) -> WorkerAuthorizationContext {
    WorkerAuthorizationContext {
        run_id: spec.run_id.clone(),
        profile: spec.trading_profile,
        deadline,
        client_authorizations: vec![ClientAuthorization {
            client_id: spec.execution.id.clone(),
            authorization_ref: OpaqueAuthorizationRef::new("control-live-auth-001"),
        }],
    }
}

#[test]
fn prepare_live_worker_enforces_all_four_gates_before_touching_secret_provider() {
    let spec = valid_live_spec();
    let policy = valid_policy(true);
    let approval = valid_approval(&spec, 1);
    let deadline = Instant::now() + Duration::from_secs(60);
    let fence = RunFence {
        generation: 1,
        spec_hash: canonical_spec_hash(&spec),
    };
    let counting_provider = CountingSecretProvider::new();

    if !live_execution_compiled() {
        // Gate 1: missing compile-time `binance-usdm-live-exec` feature must fail BEFORE secrets.
        let err = match prepare_live_worker(
            spec.clone(),
            1,
            Some(&approval),
            NOW_MS,
            &policy,
            deadline,
            fence,
            worker_auth(&spec, deadline),
            &counting_provider,
            &DataTransportOptions::new(),
        ) {
            Ok(_) => panic!("expected Gate 1 FeatureUnavailable rejection"),
            Err(err) => err,
        };
        assert_eq!(
            err,
            LiveWorkerPrepareError::Gate(LiveGateError::FeatureUnavailable {
                required_feature: "binance-usdm-live-exec",
            })
        );
        assert_eq!(counting_provider.resolve_calls.load(Ordering::SeqCst), 0);
        return;
    }

    // Gate 2a: missing approval.
    let err = match prepare_live_worker(
        spec.clone(),
        1,
        None,
        NOW_MS,
        &policy,
        deadline,
        fence,
        worker_auth(&spec, deadline),
        &counting_provider,
        &DataTransportOptions::new(),
    ) {
        Ok(_) => panic!("missing approval must fail"),
        Err(err) => err,
    };
    assert_eq!(
        err,
        LiveWorkerPrepareError::Gate(LiveGateError::ApprovalMissing)
    );
    assert_eq!(counting_provider.resolve_calls.load(Ordering::SeqCst), 0);

    // Gate 2b: expired approval.
    let err = match prepare_live_worker(
        spec.clone(),
        1,
        Some(&approval),
        approval.expires_at_unix_ms,
        &policy,
        deadline,
        fence,
        worker_auth(&spec, deadline),
        &counting_provider,
        &DataTransportOptions::new(),
    ) {
        Ok(_) => panic!("expired approval must fail"),
        Err(err) => err,
    };
    assert_eq!(
        err,
        LiveWorkerPrepareError::Gate(LiveGateError::ApprovalExpired)
    );
    assert_eq!(counting_provider.resolve_calls.load(Ordering::SeqCst), 0);

    // Gate 2c: tampered spec_hash.
    let mut tampered = spec.clone();
    tampered.risk_limits.as_mut().unwrap().max_orders_per_minute = Some(5);
    let err = match prepare_live_worker(
        tampered.clone(),
        1,
        Some(&approval),
        NOW_MS,
        &policy,
        deadline,
        RunFence {
            generation: 1,
            spec_hash: canonical_spec_hash(&tampered),
        },
        worker_auth(&tampered, deadline),
        &counting_provider,
        &DataTransportOptions::new(),
    ) {
        Ok(_) => panic!("tampered spec_hash must fail"),
        Err(err) => err,
    };
    assert!(matches!(
        err,
        LiveWorkerPrepareError::Gate(LiveGateError::ApprovalMismatch { .. })
    ));
    assert_eq!(counting_provider.resolve_calls.load(Ordering::SeqCst), 0);

    // Gate 3a: disarmed deployment policy (`MOUNTAINSEA_LIVE_EXECUTION_ARMED != true`).
    let disarmed = valid_policy(false);
    let err = match prepare_live_worker(
        spec.clone(),
        1,
        Some(&approval),
        NOW_MS,
        &disarmed,
        deadline,
        fence,
        worker_auth(&spec, deadline),
        &counting_provider,
        &DataTransportOptions::new(),
    ) {
        Ok(_) => panic!("disarmed policy must fail"),
        Err(err) => err,
    };
    assert_eq!(err, LiveWorkerPrepareError::Gate(LiveGateError::NotArmed));
    assert_eq!(counting_provider.resolve_calls.load(Ordering::SeqCst), 0);

    // Gate 3b: account binding not allowlisted.
    let mut rogue_acct = spec.clone();
    rogue_acct.execution.account_binding = AccountBinding("live:rogue-account".into());
    let rogue_approval = valid_approval(&rogue_acct, 1);
    let err = match prepare_live_worker(
        rogue_acct.clone(),
        1,
        Some(&rogue_approval),
        NOW_MS,
        &policy,
        deadline,
        RunFence {
            generation: 1,
            spec_hash: canonical_spec_hash(&rogue_acct),
        },
        worker_auth(&rogue_acct, deadline),
        &counting_provider,
        &DataTransportOptions::new(),
    ) {
        Ok(_) => panic!("unallowlisted account must fail"),
        Err(err) => err,
    };
    assert_eq!(
        err,
        LiveWorkerPrepareError::Gate(LiveGateError::AccountNotAllowlisted)
    );
    assert_eq!(counting_provider.resolve_calls.load(Ordering::SeqCst), 0);

    // Gate 3c: instrument not allowlisted.
    let mut rogue_inst = spec.clone();
    rogue_inst.data_clients[0].instruments = vec![InstrumentId("ETHUSDT-PERP.BINANCE".into())];
    let rogue_inst_approval = valid_approval(&rogue_inst, 1);
    let err = match prepare_live_worker(
        rogue_inst.clone(),
        1,
        Some(&rogue_inst_approval),
        NOW_MS,
        &policy,
        deadline,
        RunFence {
            generation: 1,
            spec_hash: canonical_spec_hash(&rogue_inst),
        },
        worker_auth(&rogue_inst, deadline),
        &counting_provider,
        &DataTransportOptions::new(),
    ) {
        Ok(_) => panic!("unallowlisted instrument must fail"),
        Err(err) => err,
    };
    assert_eq!(
        err,
        LiveWorkerPrepareError::Gate(LiveGateError::InstrumentNotAllowlisted)
    );
    assert_eq!(counting_provider.resolve_calls.load(Ordering::SeqCst), 0);

    // Gate 4a: missing risk limit.
    let mut missing_risk = spec.clone();
    missing_risk
        .risk_limits
        .as_mut()
        .unwrap()
        .max_daily_loss_usdt = None;
    let missing_risk_approval = valid_approval(&missing_risk, 1);
    let err = match prepare_live_worker(
        missing_risk.clone(),
        1,
        Some(&missing_risk_approval),
        NOW_MS,
        &policy,
        deadline,
        RunFence {
            generation: 1,
            spec_hash: canonical_spec_hash(&missing_risk),
        },
        worker_auth(&missing_risk, deadline),
        &counting_provider,
        &DataTransportOptions::new(),
    ) {
        Ok(_) => panic!("missing risk limit must fail"),
        Err(err) => err,
    };
    assert_eq!(
        err,
        LiveWorkerPrepareError::Gate(LiveGateError::MissingRiskLimit {
            field: "risk.limits.max_daily_loss_usdt",
        })
    );
    assert_eq!(counting_provider.resolve_calls.load(Ordering::SeqCst), 0);

    // Gate 4b: risk limit exceeds deployment hard ceiling.
    let mut over_ceiling = spec.clone();
    over_ceiling
        .risk_limits
        .as_mut()
        .unwrap()
        .max_position_notional_usdt = Some("500.01".into());
    let over_approval = valid_approval(&over_ceiling, 1);
    let err = match prepare_live_worker(
        over_ceiling.clone(),
        1,
        Some(&over_approval),
        NOW_MS,
        &policy,
        deadline,
        RunFence {
            generation: 1,
            spec_hash: canonical_spec_hash(&over_ceiling),
        },
        worker_auth(&over_ceiling, deadline),
        &counting_provider,
        &DataTransportOptions::new(),
    ) {
        Ok(_) => panic!("risk limit over hard ceiling must fail"),
        Err(err) => err,
    };
    assert_eq!(
        err,
        LiveWorkerPrepareError::Gate(LiveGateError::RiskLimitExceedsHardCeiling {
            field: "risk.limits.max_position_notional_usdt",
        })
    );
    assert_eq!(counting_provider.resolve_calls.load(Ordering::SeqCst), 0);
}

#[test]
fn prepare_live_worker_rejects_non_live_scoped_secret_without_echo_and_prepares_offline_with_live_scope()
 {
    if !live_execution_compiled() {
        return;
    }

    let dir = tempfile::tempdir().unwrap();
    let spec = valid_live_spec();
    let policy = valid_policy(true);
    let approval = valid_approval(&spec, 1);
    let deadline = Instant::now() + Duration::from_secs(60);
    let fence = RunFence {
        generation: 1,
        spec_hash: canonical_spec_hash(&spec),
    };

    // 1. Secret file scoped for Paper/Testnet MUST be rejected for Live execution with ZERO echo.
    let wrong_scope_path = dir.path().join("wrong-scope-secrets.toml");
    let key_sentinel = "WRONG_SCOPE_KEY_SENTINEL_1234567890";
    let secret_sentinel = "WRONG_SCOPE_SECRET_SENTINEL_1234567890";
    fs::write(
        &wrong_scope_path,
        format!(
            r#"
schema_version = 1

[secrets.binance_live_main]
api_key = "{key_sentinel}"
api_secret = "{secret_sentinel}"
allowed_profile = "paper"
allowed_environment = "testnet"
allowed_account_binding = "live:btc-main"
"#
        ),
    )
    .unwrap();
    let wrong_provider =
        ScopedFileSecretProvider::from_file(&wrong_scope_path, Duration::from_secs(60)).unwrap();
    let err = match prepare_live_worker(
        spec.clone(),
        1,
        Some(&approval),
        NOW_MS,
        &policy,
        deadline,
        fence,
        worker_auth(&spec, deadline),
        &wrong_provider,
        &DataTransportOptions::new(),
    ) {
        Ok(_) => panic!("testnet/paper secret must be rejected for Live"),
        Err(err) => err,
    };
    assert!(
        matches!(
            err,
            LiveWorkerPrepareError::Secret(SecretError::ScopeMismatch)
        ),
        "expected SecretError::ScopeMismatch, got {err:?}"
    );
    let msg = format!("{err} {err:?}");
    assert!(!msg.contains(key_sentinel));
    assert!(!msg.contains(secret_sentinel));

    // 2. Properly `live`-scoped secret succeeds strictly offline without building/connecting node.
    let live_scope_path = dir.path().join("live-secrets.toml");
    let live_key = "OFFLINE_LIVE_DUMMY_API_KEY_1234567890";
    let live_secret = "OFFLINE_LIVE_DUMMY_API_SECRET_1234567890";
    fs::write(
        &live_scope_path,
        format!(
            r#"
schema_version = 1

[secrets.binance_live_main]
api_key = "{live_key}"
api_secret = "{live_secret}"
allowed_profile = "live"
allowed_environment = "live"
allowed_account_binding = "live:btc-main"
"#
        ),
    )
    .unwrap();
    let live_provider =
        ScopedFileSecretProvider::from_file(&live_scope_path, Duration::from_secs(60)).unwrap();
    let bootstrap = prepare_live_worker(
        spec.clone(),
        1,
        Some(&approval),
        NOW_MS,
        &policy,
        deadline,
        fence,
        worker_auth(&spec, deadline),
        &live_provider,
        &DataTransportOptions::new(),
    )
    .expect("offline Live preparation should succeed when all 4 gates + live secret pass");
    assert_eq!(bootstrap.generation(), 1);
    assert_eq!(bootstrap.spec_hash(), canonical_spec_hash(&spec));
    assert_eq!(
        bootstrap.registrations().venue_execution_client_ids(),
        ["binance-live-exec"]
    );
    assert!(
        !bootstrap.registrations().is_built(),
        "LiveNode must NEVER be started during offline preparation"
    );
}

#[test]
fn worker_binary_live_control_run_fails_fast_when_disarmed_or_uncompiled_without_claiming_outbox() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("control-state");
    let policy_path = dir.path().join("live-policy.json");
    let secrets_path = dir.path().join("live-secrets.toml");
    fs::write(&policy_path, LIVE_POLICY_JSON).unwrap();
    fs::write(
        &secrets_path,
        r#"
schema_version = 1

[secrets.binance_live_main]
api_key = "OFFLINE_DUMMY_KEY_1234567890"
api_secret = "OFFLINE_DUMMY_SECRET_1234567890"
allowed_profile = "live"
allowed_environment = "live"
allowed_account_binding = "live:btc-main"
"#,
    )
    .unwrap();

    // Seed an approved Live run in local control state.
    let control = LocalRunControl::in_state_dir(&state_dir);
    let spec = valid_live_spec();
    let spec_hash = canonical_spec_hash(&spec);
    control
        .approve_live_run(ApproveLiveRunCommand {
            approval_ref: "apr-live-matrix-001".into(),
            run_id: spec.run_id.clone(),
            generation: 1,
            spec_hash,
            approved_by: "risk-officer".into(),
            ttl_ms: 600_000,
            reason: "worker fail-fast test".into(),
        })
        .unwrap();
    control
        .submit_live_run(
            StartRunCommand {
                idempotency_key: "live-worker-test-1".into(),
                generation: 1,
                spec: spec.clone(),
            },
            vec!["control-live-auth-001".into()],
        )
        .unwrap();

    // 1. Standard `control-run` (even with `--secrets-file`) MUST NEVER claim the Live outbox item.
    let paper_worker = Command::new(env!("CARGO_BIN_EXE_mountainsea-trading-worker"))
        .args(["control-run", "--state-dir"])
        .arg(&state_dir)
        .arg("--secrets-file")
        .arg(&secrets_path)
        .output()
        .unwrap();
    assert!(
        paper_worker.status.success(),
        "control-run stderr: {}",
        String::from_utf8_lossy(&paper_worker.stderr)
    );
    assert!(
        String::from_utf8_lossy(&paper_worker.stdout)
            .contains("no pending Paper or simulated-venue start command")
    );
    // Outbox entry MUST remain Pending!
    assert_eq!(
        control.list_outbox(Some(&spec.run_id), true).unwrap().len(),
        1
    );

    // 2. `live-control-run` with MOUNTAINSEA_LIVE_EXECUTION_ARMED unset MUST fail fast BEFORE claiming.
    let disarmed_run = Command::new(env!("CARGO_BIN_EXE_mountainsea-trading-worker"))
        .args(["live-control-run", "--state-dir"])
        .arg(&state_dir)
        .arg("--live-policy-file")
        .arg(&policy_path)
        .arg("--secrets-file")
        .arg(&secrets_path)
        .env_remove("MOUNTAINSEA_LIVE_EXECUTION_ARMED")
        .output()
        .unwrap();
    assert!(!disarmed_run.status.success());
    let stderr = String::from_utf8_lossy(&disarmed_run.stderr);
    if any_live_execution_compiled() {
        assert!(
            stderr.contains("MOUNTAINSEA_LIVE_EXECUTION_ARMED"),
            "expected disarmed error, got: {stderr}"
        );
    } else {
        assert!(
            stderr.contains("binance-usdm-live-exec") && stderr.contains("polymarket-live-exec"),
            "expected missing feature error, got: {stderr}"
        );
    }
    // Outbox entry MUST STILL be Pending (never claimed by a disarmed or uncompiled worker)!
    assert_eq!(
        control.list_outbox(Some(&spec.run_id), true).unwrap().len(),
        1
    );
}

#[test]
fn control_plane_rejects_live_submission_on_missing_expired_or_tampered_approval() {
    let clock = FixedClock::new(NOW_MS);
    let control = LocalRunControl::new(InMemoryRunStore::new(), InMemoryAuditLog::new(), clock);
    let spec = valid_live_spec();
    let spec_hash = canonical_spec_hash(&spec);

    // Missing approval.
    assert!(matches!(
        control.submit_live_run(
            StartRunCommand {
                idempotency_key: "live-missing".into(),
                generation: 1,
                spec: spec.clone(),
            },
            vec![],
        ),
        Err(ControlError::LiveApprovalRequired { .. })
    ));

    // Approve with short TTL (60s), then tamper with spec_hash.
    control
        .approve_live_run(ApproveLiveRunCommand {
            approval_ref: "apr-live-matrix-001".into(),
            run_id: spec.run_id.clone(),
            generation: 1,
            spec_hash,
            approved_by: "risk-officer".into(),
            ttl_ms: 60_000,
            reason: "short ttl".into(),
        })
        .unwrap();

    let mut tampered = spec.clone();
    tampered.risk_limits.as_mut().unwrap().max_orders_per_minute = Some(9);
    assert!(matches!(
        control.submit_live_run(
            StartRunCommand {
                idempotency_key: "live-tampered".into(),
                generation: 1,
                spec: tampered,
            },
            vec![],
        ),
        Err(ControlError::ApprovalSpecMismatch { .. })
    ));

    // Expire approval and verify rejection.
    control.clock().advance_ms(61_000);
    assert!(matches!(
        control.submit_live_run(
            StartRunCommand {
                idempotency_key: "live-expired".into(),
                generation: 1,
                spec,
            },
            vec![],
        ),
        Err(ControlError::LiveApprovalExpired { .. })
    ));
}

#[test]
fn ops_zero_secret_live_policy_and_secrets_templates_parse_cleanly_and_default_disarmed() {
    let repo_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let policy_path = repo_root.join("ops/binance-live-policy.example.json");
    let policy = LiveDeploymentPolicy::from_file(&policy_path, false)
        .expect("ops/binance-live-policy.example.json must remain valid schema_version=1");
    assert!(!policy.armed);
    assert!(
        policy
            .allowed_account_bindings
            .contains(&AccountBinding("live:btc-main".into()))
    );
    assert!(
        policy
            .allowed_instruments
            .contains(&InstrumentId("BTCUSDT-PERP.BINANCE".into()))
    );

    // On Unix hosts, ScopedFileSecretProvider rejects repo files whose mode is not 0600, so parse
    // a copy or verify the schema via from_toml_str.
    let live_secrets_text = fs::read_to_string(repo_root.join("ops/binance-live-secrets.example"))
        .expect("ops/binance-live-secrets.example must exist");
    let provider =
        ScopedFileSecretProvider::from_toml_str(&live_secrets_text, Duration::from_secs(60))
            .expect("ops/binance-live-secrets.example must parse cleanly");
    let _ = provider;

    // Verify Polymarket zero-secret Live policy, secrets template, and example run spec.
    let pm_policy_path = repo_root.join("ops/polymarket-live-policy.example.json");
    let pm_policy = LiveDeploymentPolicy::from_file(&pm_policy_path, false)
        .expect("ops/polymarket-live-policy.example.json must remain valid schema_version=1");
    assert!(!pm_policy.armed);
    assert!(
        pm_policy
            .allowed_account_bindings
            .contains(&AccountBinding("live:polymarket-main".into()))
    );
    assert_eq!(pm_policy.allowed_instruments.len(), 1);

    let pm_secrets_text = fs::read_to_string(repo_root.join("ops/polymarket-live-secrets.example"))
        .expect("ops/polymarket-live-secrets.example must exist");
    let pm_provider =
        ScopedFileSecretProvider::from_toml_str(&pm_secrets_text, Duration::from_secs(60))
            .expect("ops/polymarket-live-secrets.example must parse cleanly");
    let _ = pm_provider;

    let pm_spec_text = fs::read_to_string(repo_root.join("examples/polymarket-live.example.toml"))
        .expect("examples/polymarket-live.example.toml must exist");
    let pm_spec = mountainsea_core::config::parse_local_run_file_safe(&pm_spec_text)
        .expect("examples/polymarket-live.example.toml must parse cleanly");
    mountainsea_core::config::validate_static(&pm_spec)
        .expect("examples/polymarket-live.example.toml must pass static validation");
}

#[test]
fn polymarket_live_worker_enforces_four_gates_and_prepares_offline_with_wallet_secrets() {
    const SAMPLE_ID: &str = "0x7ad403c3508f8e3912940fd1a913f227591145ca0614074208e0b962d5fcc422-16040015440196279900485035793550429453516625694844857319147506590755961451627.POLYMARKET";
    const PK_SENTINEL: &str = "0x1111111111111111111111111111111111111111111111111111111111111111";
    const KEY_SENTINEL: &str = "PM_OFFLINE_LIVE_KEY_123456";
    const SECRET_SENTINEL: &str = "dGVzdF9wb2x5bWFya2V0X3NlY3JldF8wMDE=";
    const PASS_SENTINEL: &str = "PM_OFFLINE_LIVE_PASS_123456";
    const FUNDER_ADDR: &str = "0x2222222222222222222222222222222222222222";

    let spec = RunSpec {
        schema_version: 1,
        run_id: RunId("live-polymarket-safety-matrix".into()),
        kind: RunKind::Trading,
        trading_profile: TradingProfile::Live,
        strategy: StrategyRef {
            key: "smoke.exec-tester".into(),
            version: "1.0.0".into(),
        },
        strategy_parameters: mountainsea_core::empty_strategy_parameters(),
        data_clients: vec![DataClientSpec {
            id: ClientId("polymarket-live-md".into()),
            venue: Venue::Polymarket,
            product: Product::Prediction,
            environment: DataEnvironment::Live,
            market_data_profile: MarketDataProfile::PublicStream,
            instruments: vec![InstrumentId(SAMPLE_ID.into())],
            subscriptions: vec![
                DataSubscription::Quotes,
                DataSubscription::Trades,
                DataSubscription::BookDeltas,
            ],
            credential_ref: None,
            polymarket_discovery: None,
        }],
        execution: ExecutionSpec {
            id: ClientId("polymarket-live-exec".into()),
            mode: ExecutionMode::Venue,
            venue: Venue::Polymarket,
            product: Product::Prediction,
            account_binding: AccountBinding("live:polymarket-main".into()),
            environment: Some(ExecutionEnvironment::Live),
            credential_ref: Some(SecretRef("secret:polymarket:live:main".into())),
            oms_mode: Some(ExecutionOmsMode::Netting),
            margin_mode: None,
            default_leverage: None,
            use_ws_trading: None,
            reconciliation: None,
            on_stop_policy: Some(StopExecutionPolicy::CancelOpenOrders),
            live_approval_ref: Some(ApprovalRef("apr-live-matrix-001".into())),
        },
        risk_profile: "live-strict".into(),
        risk_limits: Some(RiskLimitsSpec {
            max_order_notional_usdt: Some("25.00".into()),
            max_position_notional_usdt: Some("100.00".into()),
            max_daily_loss_usdt: Some("20.00".into()),
            max_orders_per_minute: Some(4),
            allowed_sides: None,
        }),
    };
    let policy_json = format!(
        r#"{{
  "schema_version": 1,
  "allowed_account_bindings": ["live:polymarket-main"],
  "allowed_instruments": ["{SAMPLE_ID}"],
  "hard_ceiling": {{
    "max_order_notional_usdt": "50.00",
    "max_position_notional_usdt": "150.00",
    "max_daily_loss_usdt": "25.00",
    "max_orders_per_minute": 6
  }}
}}"#
    );
    let policy = LiveDeploymentPolicy::from_json_or_toml_str(&policy_json, true).unwrap();
    let approval = valid_approval(&spec, 1);
    let deadline = Instant::now() + Duration::from_secs(60);
    let fence = RunFence {
        generation: 1,
        spec_hash: canonical_spec_hash(&spec),
    };
    let counting_provider = CountingSecretProvider::new();

    if !polymarket_live_execution_compiled() {
        let err = match prepare_live_worker(
            spec.clone(),
            1,
            Some(&approval),
            NOW_MS,
            &policy,
            deadline,
            fence,
            worker_auth(&spec, deadline),
            &counting_provider,
            &DataTransportOptions::new(),
        ) {
            Ok(_) => panic!("expected Gate 1 FeatureUnavailable for Polymarket"),
            Err(err) => err,
        };
        assert_eq!(
            err,
            LiveWorkerPrepareError::Gate(LiveGateError::FeatureUnavailable {
                required_feature: "polymarket-live-exec",
            })
        );
        assert_eq!(counting_provider.resolve_calls.load(Ordering::SeqCst), 0);
        return;
    }

    // Gate 3 disarmed must reject BEFORE touching secret provider.
    let disarmed = LiveDeploymentPolicy::from_json_or_toml_str(&policy_json, false).unwrap();
    let err = match prepare_live_worker(
        spec.clone(),
        1,
        Some(&approval),
        NOW_MS,
        &disarmed,
        deadline,
        fence,
        worker_auth(&spec, deadline),
        &counting_provider,
        &DataTransportOptions::new(),
    ) {
        Ok(_) => panic!("disarmed policy must fail"),
        Err(err) => err,
    };
    assert_eq!(err, LiveWorkerPrepareError::Gate(LiveGateError::NotArmed));
    assert_eq!(counting_provider.resolve_calls.load(Ordering::SeqCst), 0);

    // Cross-venue Binance Live secret must be rejected with ScopeMismatch and zero echo.
    let wrong_provider = ScopedFileSecretProvider::from_toml_str(
        r#"
schema_version = 1

[secrets."secret:polymarket:live:main"]
api_key = "BINANCE_WRONG_VENUE_KEY_SENTINEL"
api_secret = "BINANCE_WRONG_VENUE_SECRET_SENTINEL"
allowed_profile = "live"
allowed_environment = "live"
allowed_account_binding = "live:polymarket-main"
allowed_venue = "binance"
allowed_product = "usd_m"
allowed_purpose = "execution"
"#,
        Duration::from_secs(60),
    )
    .unwrap();
    let cross_err = match prepare_live_worker(
        spec.clone(),
        1,
        Some(&approval),
        NOW_MS,
        &policy,
        deadline,
        fence,
        worker_auth(&spec, deadline),
        &wrong_provider,
        &DataTransportOptions::new(),
    ) {
        Ok(_) => panic!("cross-venue secret must be rejected"),
        Err(err) => err,
    };
    assert!(matches!(
        cross_err,
        LiveWorkerPrepareError::Secret(SecretError::ScopeMismatch)
    ));
    let cross_msg = format!("{cross_err} {cross_err:?}");
    assert!(!cross_msg.contains("BINANCE_WRONG_VENUE_KEY_SENTINEL"));
    assert!(!cross_msg.contains("BINANCE_WRONG_VENUE_SECRET_SENTINEL"));

    // Valid Polymarket poly_1271 Live secret prepares strictly offline without starting LiveNode.
    let pm_provider = ScopedFileSecretProvider::from_toml_str(
        &format!(
            r#"
schema_version = 1

[secrets."secret:polymarket:live:main"]
private_key = "{PK_SENTINEL}"
api_key = "{KEY_SENTINEL}"
api_secret = "{SECRET_SENTINEL}"
passphrase = "{PASS_SENTINEL}"
funder = "{FUNDER_ADDR}"
signature_type = "poly_1271"
signer_type = "owner"
allowed_profile = "live"
allowed_environment = "live"
allowed_account_binding = "live:polymarket-main"
allowed_venue = "polymarket"
allowed_product = "prediction"
allowed_purpose = "execution"
"#
        ),
        Duration::from_secs(60),
    )
    .unwrap();
    let bootstrap = prepare_live_worker(
        spec.clone(),
        1,
        Some(&approval),
        NOW_MS,
        &policy,
        deadline,
        fence,
        worker_auth(&spec, deadline),
        &pm_provider,
        &DataTransportOptions::new(),
    )
    .expect(
        "offline Polymarket Live preparation should succeed when all 4 gates + wallet secret pass",
    );
    assert_eq!(bootstrap.generation(), 1);
    assert_eq!(bootstrap.spec_hash(), canonical_spec_hash(&spec));
    assert_eq!(
        bootstrap.registrations().data_client_ids(),
        ["polymarket-live-md"]
    );
    assert_eq!(
        bootstrap.registrations().venue_execution_client_ids(),
        ["polymarket-live-exec"]
    );
    assert!(
        !bootstrap.registrations().is_built(),
        "LiveNode must NEVER be started during offline preparation"
    );

    // Control-plane approval + submit_live_run + claim_live_start end-to-end offline for Polymarket.
    let clock = FixedClock::new(NOW_MS);
    let control = LocalRunControl::new(InMemoryRunStore::new(), InMemoryAuditLog::new(), clock);
    control
        .approve_live_run(ApproveLiveRunCommand {
            approval_ref: "apr-live-matrix-001".into(),
            run_id: spec.run_id.clone(),
            generation: 1,
            spec_hash: canonical_spec_hash(&spec),
            approved_by: "risk-officer".into(),
            ttl_ms: 120_000,
            reason: "polymarket offline stage-1 test".into(),
        })
        .unwrap();
    control
        .submit_live_run(
            StartRunCommand {
                idempotency_key: "pm-live-e2e-1".into(),
                generation: 1,
                spec: spec.clone(),
            },
            vec!["control-pm-live-auth-001".into()],
        )
        .unwrap();
    let claimed = control
        .claim_live_start(Some(&spec.run_id))
        .unwrap()
        .expect("approved Polymarket Live run should be claimable by live worker");
    assert_eq!(claimed.command.run_id, spec.run_id);
    assert_eq!(claimed.command.spec.execution.venue, Venue::Polymarket);
}
