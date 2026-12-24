use std::{fs, process::Command};

use mountainsea_core::config::{canonical_backtest_spec_hash, parse_backtest_run_file_safe};

const PAPER_SPEC_TOML: &str = r#"
schema_version = 1
run_id = "paper-control-cli"
trading_profile = "paper"

[strategy]
key = "trend.ema-cross"
version = "1.0.0"

[strategy.parameters]
fast_period = 5
slow_period = 15
trade_size = "0.010"

[[clients.data]]
id = "binance-md"
venue = "binance"
product = "usd_m"
environment = "live"
market_data_profile = "public_stream"
instruments = ["BTCUSDT-PERP.BINANCE"]
subscriptions = ["quotes", "trades"]

[clients.execution]
id = "paper-exec"
mode = "sandbox"
venue = "binance"
product = "usd_m"
account_binding = "paper:btc"

[risk]
profile = "paper-default"
"#;

const BACKTEST_SPEC_TOML: &str = r#"
schema_version = 1
run_id = "bt-control-cli"
trading_profile = "backtest"

[strategy]
key = "trend.ema-cross"
version = "1.0.0"

[strategy.parameters]
fast_period = 5
slow_period = 15
trade_size = "0.010"

[venue]
venue = "binance"
product = "usd_m"
starting_balance = "10000.00"
base_currency = "USDT"
maker_fee_bps = "2"
taker_fee_bps = "5"

[instrument]
id = "BTCUSDT-PERP.BINANCE"
raw_symbol = "BTCUSDT"
base_currency = "BTC"
quote_currency = "USDT"
settlement_currency = "USDT"
price_precision = 2
size_precision = 3
price_increment = "0.10"
size_increment = "0.001"

[data]
format = "quote_csv"
path = "examples/data/btcusdt-perp-sample-quotes.csv"

[risk]
profile = "backtest-default"
"#;

fn cli() -> Command {
    Command::new(env!("CARGO_BIN_EXE_mountainsea-cli"))
}

#[test]
fn cli_control_paper_end_to_end_idempotency_fencing_stop_and_audit() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("state");
    let spec_path = dir.path().join("paper.toml");
    fs::write(&spec_path, PAPER_SPEC_TOML).unwrap();

    // 1. Submit Paper run.
    let submit = cli()
        .args(["control", "submit-paper"])
        .arg(&spec_path)
        .args(["--idempotency-key", "idem-1", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(
        submit.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&submit.stderr)
    );
    let submit_stdout = String::from_utf8_lossy(&submit.stdout);
    assert!(submit_stdout.contains("run_id=paper-control-cli"));
    assert!(submit_stdout.contains("generation=1"));
    assert!(submit_stdout.contains("replayed=false"));

    // 2. Replay same submission idempotently.
    let replay = cli()
        .args(["control", "submit-paper"])
        .arg(&spec_path)
        .args(["--idempotency-key", "idem-1", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(replay.status.success());
    assert!(String::from_utf8_lossy(&replay.stdout).contains("replayed=true"));

    // 3. Advance worker states cleanly, rejecting stale generation.
    for state in ["configuring", "starting", "ready", "running"] {
        let out = cli()
            .args([
                "control",
                "record-state",
                "paper-control-cli",
                "--generation",
                "1",
                "--state",
                state,
                "--state-dir",
            ])
            .arg(&state_dir)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "state={state} stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    let stale = cli()
        .args([
            "control",
            "record-state",
            "paper-control-cli",
            "--generation",
            "99",
            "--state",
            "degraded",
            "--state-dir",
        ])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(!stale.status.success());
    assert!(String::from_utf8_lossy(&stale.stderr).contains("stale generation"));

    // 4. Request stop -> enqueues StopRun command in outbox.
    let stop = cli()
        .args([
            "control",
            "stop",
            "paper-control-cli",
            "--generation",
            "1",
            "--idempotency-key",
            "stop-1",
            "--policy",
            "graceful",
            "--state-dir",
        ])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(
        stop.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&stop.stderr)
    );
    assert!(String::from_utf8_lossy(&stop.stdout).contains("observed=stop_requested"));

    let outbox = cli()
        .args([
            "control",
            "outbox",
            "--run-id",
            "paper-control-cli",
            "--state-dir",
        ])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(outbox.status.success());
    assert!(String::from_utf8_lossy(&outbox.stdout).contains("paper:stop"));

    // 5. Complete draining -> stopped and inspect JSON status + audit trail.
    for state in ["draining", "stopped"] {
        let out = cli()
            .args([
                "control",
                "record-state",
                "paper-control-cli",
                "--generation",
                "1",
                "--state",
                state,
                "--state-dir",
            ])
            .arg(&state_dir)
            .output()
            .unwrap();
        assert!(out.status.success());
    }

    let status_json = cli()
        .args(["control", "status", "paper-control-cli", "--state-dir"])
        .arg(&state_dir)
        .arg("--json")
        .output()
        .unwrap();
    assert!(status_json.status.success());
    let parsed: serde_json::Value = serde_json::from_slice(&status_json.stdout).unwrap();
    assert_eq!(parsed["observed_state"], "stopped");
    assert_eq!(parsed["desired_state"], "stopped");
    assert_eq!(parsed["generation"], 1);

    let audit = cli()
        .args([
            "control",
            "audit",
            "--run-id",
            "paper-control-cli",
            "--state-dir",
        ])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(audit.status.success());
    let audit_stdout = String::from_utf8_lossy(&audit.stdout);
    assert!(audit_stdout.contains("run_submitted"));
    assert!(audit_stdout.contains("run_submission_replayed"));
    assert!(audit_stdout.contains("command_rejected"));
    assert!(audit_stdout.contains("stop_requested"));
}

#[test]
fn cli_control_backtest_submission_and_report_projection_enforces_spec_hash() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("state");
    let spec_path = dir.path().join("backtest.toml");
    fs::write(&spec_path, BACKTEST_SPEC_TOML).unwrap();

    let parsed_spec = parse_backtest_run_file_safe(BACKTEST_SPEC_TOML).unwrap();
    let expected_hash_hex = canonical_backtest_spec_hash(&parsed_spec).to_hex();

    let submit = cli()
        .args(["control", "submit-backtest"])
        .arg(&spec_path)
        .args(["--idempotency-key", "bt-idem-1", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(
        submit.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&submit.stderr)
    );

    // Mismatched report spec hash must be rejected.
    let bad_report_path = dir.path().join("bad-report.json");
    let bad_report = format!(
        r#"{{
  "report_schema_version": 1,
  "run_id": "bt-control-cli",
  "spec_hash_hex": "{}",
  "canonical_result_digest": "blake3:deadbeef",
  "strategy_key": "trend.ema-cross",
  "strategy_version": "1.0.0",
  "strategy_parameters": {{"fast_period": 5, "slow_period": 15, "trade_size": "0.010"}},
  "venue": "binance",
  "product": "usd_m",
  "instrument_id": "BTCUSDT-PERP.BINANCE",
  "starting_balance": "10000.00",
  "base_currency": "USDT",
  "maker_fee_bps": "2",
  "taker_fee_bps": "5",
  "backtest_start_ns": 1000,
  "backtest_end_ns": 2000,
  "iterations": 110,
  "quotes_processed": 110,
  "total_events": 8,
  "total_orders": 4,
  "total_positions": 2,
  "fills_observed": 4,
  "filled_sides": ["buy", "sell", "buy", "sell"],
  "fills": [],
  "summary": {{}},
  "stats_pnls": {{}},
  "stats_returns": {{}},
  "stats_general": {{}},
  "simulation_notice": "offline simulation"
}}"#,
        "0".repeat(64)
    );
    fs::write(&bad_report_path, &bad_report).unwrap();
    let bad_record = cli()
        .args(["control", "record-backtest-report"])
        .arg(&bad_report_path)
        .args(["--generation", "1", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(!bad_record.status.success());
    assert!(String::from_utf8_lossy(&bad_record.stderr).contains("spec hash mismatch"));

    // Valid matching report succeeds and updates run status + fills path.
    let good_report_path = dir.path().join("good-report.json");
    let good_report = bad_report.replace(&"0".repeat(64), &expected_hash_hex);
    fs::write(&good_report_path, &good_report).unwrap();
    let fills_csv_path = dir.path().join("fills.csv");
    fs::write(&fills_csv_path, "ts_event_ns,side\n").unwrap();

    let good_record = cli()
        .args(["control", "record-backtest-report"])
        .arg(&good_report_path)
        .args(["--generation", "1", "--fills-csv"])
        .arg(&fills_csv_path)
        .args(["--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(
        good_record.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&good_record.stderr)
    );
    let stdout = String::from_utf8_lossy(&good_record.stdout);
    assert!(stdout.contains("observed_state: stopped"));
    assert!(stdout.contains("digest=blake3:deadbeef"));

    let list = cli()
        .args(["control", "list", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(list.status.success());
    assert!(String::from_utf8_lossy(&list.stdout).contains("bt-control-cli"));
}

#[test]
fn cli_control_submit_malformed_toml_never_echoes_secret_sentinel() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("state");
    let spec_path = dir.path().join("broken.toml");
    fs::write(&spec_path, "run_id = \"M3_SECRET_SENTINEL").unwrap();

    let out = cli()
        .args(["control", "submit-paper"])
        .arg(&spec_path)
        .args(["--idempotency-key", "idem-broken", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!stderr.contains("M3_SECRET_SENTINEL"));
    assert!(!state_dir.join("control-state.json").exists());
}

#[test]
fn cli_control_telemetry_orders_and_fills_inspect_persisted_paper_observations() {
    use mountainsea_control::{
        ControlAccountSnapshot, ControlPositionSnapshot, FillEventInput, LocalRunControl,
        OrderEventInput, PaperTelemetryProjection,
    };
    use mountainsea_core::RunId;

    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("state");
    let spec_path = dir.path().join("paper.toml");
    fs::write(&spec_path, PAPER_SPEC_TOML).unwrap();

    let submit = cli()
        .args(["control", "submit-paper"])
        .arg(&spec_path)
        .args(["--idempotency-key", "idem-telem-1", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(submit.status.success());

    let control = LocalRunControl::in_state_dir(&state_dir);
    let record = control.get_run(&RunId("paper-control-cli".into())).unwrap();
    control
        .record_paper_telemetry(PaperTelemetryProjection {
            run_id: record.run_id,
            generation: 1,
            spec_hash: record.spec_hash,
            quotes_received: 12,
            trades_received: 4,
            bars_received: 2,
            orders_submitted: 1,
            orders_accepted: 1,
            orders_rejected: 0,
            orders_canceled: 0,
            fills_observed: 1,
            strategy_paused: false,
            risk_kill_switch_tripped: false,
            risk_denials: 2,
            last_quote_bid: Some("50100.00".into()),
            last_quote_ask: Some("50100.50".into()),
            last_trade_price: Some("50100.20".into()),
            last_bar_close: Some("50105.00".into()),
            last_market_data_ts_ns: Some(1_700_000_000_000_000_000),
            account: Some(ControlAccountSnapshot {
                venue: "BINANCE".into(),
                equity: std::collections::BTreeMap::from([("USDT".into(), "10000.00 USDT".into())]),
                balances_locked: std::collections::BTreeMap::new(),
                unrealized_pnls: std::collections::BTreeMap::new(),
                realized_pnls: std::collections::BTreeMap::new(),
                total_pnls: std::collections::BTreeMap::new(),
            }),
            positions: vec![ControlPositionSnapshot {
                instrument_id: "BTCUSDT-PERP.BINANCE".into(),
                net_position: "0.010".into(),
                net_exposure: Some("501.00 USDT".into()),
                unrealized_pnl: Some("0.20 USDT".into()),
                realized_pnl: Some("0.00 USDT".into()),
                total_pnl: Some("0.20 USDT".into()),
                condition_id: None,
                outcome: None,
                expiration_ns: None,
                best_bid: None,
                best_ask: None,
            }],
            strategy_metrics: None,
            new_orders: vec![OrderEventInput {
                client_order_id: "O-CLI-1".into(),
                venue_order_id: Some("V-CLI-1".into()),
                instrument_id: "BTCUSDT-PERP.BINANCE".into(),
                status: "filled".into(),
                side: Some("buy".into()),
                quantity: Some("0.010".into()),
                price: Some("50100.50".into()),
                reason: None,
                ts_event_ns: 1_700_000_000_000_000_000,
            }],
            new_fills: vec![FillEventInput {
                client_order_id: "O-CLI-1".into(),
                venue_order_id: Some("V-CLI-1".into()),
                trade_id: Some("T-CLI-1".into()),
                instrument_id: "BTCUSDT-PERP.BINANCE".into(),
                side: "buy".into(),
                quantity: "0.010".into(),
                price: "50100.50".into(),
                commission: "0.25 USDT".into(),
                liquidity_side: "TAKER".into(),
                ts_event_ns: 1_700_000_000_000_000_001,
            }],
        })
        .unwrap();

    let telem = cli()
        .args(["control", "telemetry", "paper-control-cli", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(telem.status.success());
    let telem_stdout = String::from_utf8_lossy(&telem.stdout);
    assert!(telem_stdout.contains("quotes=12"));
    assert!(telem_stdout.contains("bars=2"));
    assert!(telem_stdout.contains("risk: paused=false kill_switch=false denials=2"));
    assert!(telem_stdout.contains("10000.00 USDT"));
    assert!(telem_stdout.contains("net_position=0.010"));

    let orders = cli()
        .args(["control", "orders", "paper-control-cli", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(orders.status.success());
    assert!(String::from_utf8_lossy(&orders.stdout).contains("O-CLI-1"));

    let fills = cli()
        .args(["control", "fills", "paper-control-cli", "--state-dir"])
        .arg(&state_dir)
        .arg("--json")
        .output()
        .unwrap();
    assert!(fills.status.success());
    let parsed_fills: serde_json::Value = serde_json::from_slice(&fills.stdout).unwrap();
    assert_eq!(parsed_fills.as_array().unwrap().len(), 1);
    assert_eq!(parsed_fills[0]["price"], "50100.50");
}

#[test]
fn cli_control_runtime_commands_pause_cancel_flatten_resume_enforce_fencing_and_idempotency() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("state");
    let spec_path = dir.path().join("paper.toml");
    fs::write(&spec_path, PAPER_SPEC_TOML).unwrap();

    let submit = cli()
        .args(["control", "submit-paper"])
        .arg(&spec_path)
        .args(["--idempotency-key", "idem-rc-submit", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(submit.status.success());

    for state in ["configuring", "starting", "ready", "running"] {
        let out = cli()
            .args([
                "control",
                "record-state",
                "paper-control-cli",
                "--generation",
                "1",
                "--state",
                state,
                "--state-dir",
            ])
            .arg(&state_dir)
            .output()
            .unwrap();
        assert!(out.status.success(), "record-state {state} failed");
    }

    // Pause (JSON) + idempotent replay
    let pause = cli()
        .args([
            "control",
            "pause",
            "paper-control-cli",
            "--generation",
            "1",
            "--idempotency-key",
            "idem-cli-pause",
            "--reason",
            "risk inspection",
            "--json",
            "--state-dir",
        ])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(
        pause.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&pause.stderr)
    );
    let pause_json: serde_json::Value = serde_json::from_slice(&pause.stdout).unwrap();
    assert_eq!(pause_json["action"], "pause_strategy");
    assert_eq!(pause_json["replayed"], false);
    let pause_cmd_id = pause_json["command_id"].as_str().unwrap().to_owned();

    let pause_replay = cli()
        .args([
            "control",
            "pause",
            "paper-control-cli",
            "--generation",
            "1",
            "--idempotency-key",
            "idem-cli-pause",
            "--json",
            "--state-dir",
        ])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(pause_replay.status.success());
    let replay_json: serde_json::Value = serde_json::from_slice(&pause_replay.stdout).unwrap();
    assert_eq!(replay_json["replayed"], true);
    assert_eq!(replay_json["command_id"], pause_cmd_id);

    // Cancel orders, flatten, resume
    for (subcmd, key, expected_action) in [
        ("cancel-orders", "idem-cli-cancel", "cancel_open_orders"),
        ("flatten", "idem-cli-flatten", "flatten_positions"),
        ("resume", "idem-cli-resume", "resume_strategy"),
    ] {
        let out = cli()
            .args([
                "control",
                subcmd,
                "paper-control-cli",
                "--generation",
                "1",
                "--idempotency-key",
                key,
                "--state-dir",
            ])
            .arg(&state_dir)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "subcmd {subcmd} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(stdout.contains(&format!("action={expected_action}")));
    }

    // Stale generation is fenced off
    let stale = cli()
        .args([
            "control",
            "flatten",
            "paper-control-cli",
            "--generation",
            "99",
            "--idempotency-key",
            "idem-cli-stale",
            "--state-dir",
        ])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(!stale.status.success());

    // Outbox lists all 4 runtime commands cleanly
    let outbox = cli()
        .args([
            "control",
            "outbox",
            "--run-id",
            "paper-control-cli",
            "--state-dir",
        ])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(outbox.status.success());
    let outbox_stdout = String::from_utf8_lossy(&outbox.stdout);
    assert!(outbox_stdout.contains("action=paper:pause"));
    assert!(outbox_stdout.contains("action=paper:cancel-orders"));
    assert!(outbox_stdout.contains("action=paper:flatten"));
    assert!(outbox_stdout.contains("action=paper:resume"));
}

#[test]
fn cli_control_remote_api_url_full_lifecycle_with_bearer_token_and_worker_lease() {
    use mountainsea_control::{
        ApiClaimedTradingStartV1, ControlHttpClient, ControlHttpConfig, ControlHttpServer,
        FixedClock, InMemoryAuditLog, InMemoryRunStore, LocalRunControl, OrderEventInput,
        PaperTelemetryProjection, RuntimeCommandAck, RuntimeControlAction, WorkerHeartbeatCommand,
        WorkerStateProjection,
    };
    use mountainsea_core::{RunId, RunState};
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let spec_path = dir.path().join("paper.toml");
    fs::write(&spec_path, PAPER_SPEC_TOML).unwrap();

    let clock = Arc::new(FixedClock::new(500_000));
    let control = Arc::new(
        LocalRunControl::new(
            InMemoryRunStore::new(),
            InMemoryAuditLog::new(),
            Arc::clone(&clock),
        )
        .with_command_ttl_ms(60_000),
    );
    let token = "CLI_REMOTE_BEARER_TOKEN_SENTINEL";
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

    // Missing token fails cleanly without echoing secrets.
    let unauth = cli()
        .args(["control", "list", "--api-url", &api_url])
        .env_remove("MOUNTAINSEA_CONTROL_API_TOKEN")
        .output()
        .unwrap();
    assert!(!unauth.status.success());

    // Passing both --state-dir and --api-url is rejected as ambiguous.
    let ambiguous = cli()
        .args([
            "control",
            "list",
            "--state-dir",
            "local-dir",
            "--api-url",
            &api_url,
        ])
        .env("MOUNTAINSEA_CONTROL_API_TOKEN", token)
        .output()
        .unwrap();
    assert!(!ambiguous.status.success());

    // Submit via remote CLI --api-url.
    let submit = cli()
        .args(["control", "submit-paper"])
        .arg(&spec_path)
        .args([
            "--idempotency-key",
            "remote-cli-submit-1",
            "--api-url",
            &api_url,
            "--json",
        ])
        .env("MOUNTAINSEA_CONTROL_API_TOKEN", token)
        .output()
        .unwrap();
    assert!(
        submit.status.success(),
        "remote submit failed: {}",
        String::from_utf8_lossy(&submit.stderr)
    );
    let submit_json: serde_json::Value = serde_json::from_slice(&submit.stdout).unwrap();
    assert_eq!(submit_json["run_id"], "paper-control-cli");
    assert_eq!(submit_json["generation"], 1);

    // Remote worker claims command via HTTP, transitions to Running, and acquires exclusive lease.
    let worker_client = ControlHttpClient::new(&api_url, Some(token.into())).unwrap();
    let claimed = worker_client
        .claim_trading_start(Some(&RunId("paper-control-cli".into())), &[])
        .unwrap()
        .expect("expected claimed Sandbox start");
    let ApiClaimedTradingStartV1::Sandbox(cmd) = claimed else {
        panic!("expected Sandbox claim");
    };
    for next_state in [RunState::Starting, RunState::Ready, RunState::Running] {
        worker_client
            .record_worker_state(WorkerStateProjection {
                run_id: RunId("paper-control-cli".into()),
                generation: 1,
                spec_hash: cmd.spec_hash,
                next_state,
                detail: None,
                failure_reason: None,
            })
            .unwrap();
    }
    worker_client
        .record_worker_heartbeat(WorkerHeartbeatCommand {
            run_id: RunId("paper-control-cli".into()),
            generation: 1,
            spec_hash: cmd.spec_hash,
            worker_instance_id: "remote-worker-alpha".into(),
            lease_ttl_ms: Some(5_000),
            telemetry: Some(PaperTelemetryProjection {
                run_id: RunId("paper-control-cli".into()),
                generation: 1,
                spec_hash: cmd.spec_hash,
                quotes_received: 7,
                trades_received: 3,
                bars_received: 1,
                orders_submitted: 1,
                orders_accepted: 1,
                orders_rejected: 0,
                orders_canceled: 0,
                fills_observed: 0,
                last_quote_bid: Some("50000.00".into()),
                last_quote_ask: Some("50000.50".into()),
                last_trade_price: None,
                last_bar_close: None,
                last_market_data_ts_ns: Some(1_000_000_000),
                account: None,
                positions: vec![],
                strategy_paused: false,
                risk_kill_switch_tripped: false,
                risk_denials: 0,
                strategy_metrics: None,
                new_orders: vec![OrderEventInput {
                    client_order_id: "O-REMOTE-1".into(),
                    venue_order_id: None,
                    instrument_id: "BTCUSDT-PERP.BINANCE".into(),
                    status: "ACCEPTED".into(),
                    side: Some("BUY".into()),
                    quantity: Some("0.002".into()),
                    price: Some("50000.00".into()),
                    reason: None,
                    ts_event_ns: 1_000_000_000,
                }],
                new_fills: vec![],
            }),
        })
        .unwrap();

    // Remote CLI status shows active worker lease and telemetry/orders cleanly.
    let status = cli()
        .args([
            "control",
            "status",
            "paper-control-cli",
            "--api-url",
            &api_url,
        ])
        .env("MOUNTAINSEA_CONTROL_API_TOKEN", token)
        .output()
        .unwrap();
    assert!(status.status.success());
    let status_out = String::from_utf8_lossy(&status.stdout);
    assert!(status_out.contains("observed_state: running"));
    assert!(status_out.contains("worker_lease: holder=remote-worker-alpha"));
    assert!(status_out.contains("expired=false"));

    let orders = cli()
        .args([
            "control",
            "orders",
            "paper-control-cli",
            "--api-url",
            &api_url,
        ])
        .env("MOUNTAINSEA_CONTROL_API_TOKEN", token)
        .output()
        .unwrap();
    assert!(orders.status.success());
    assert!(String::from_utf8_lossy(&orders.stdout).contains("O-REMOTE-1"));

    // Remote CLI issues pause; worker polls & acks over HTTP.
    let pause = cli()
        .args([
            "control",
            "pause",
            "paper-control-cli",
            "--generation",
            "1",
            "--idempotency-key",
            "remote-cli-pause-1",
            "--api-url",
            &api_url,
        ])
        .env("MOUNTAINSEA_CONTROL_API_TOKEN", token)
        .output()
        .unwrap();
    assert!(pause.status.success());
    let polled = worker_client
        .poll_runtime_commands(&RunId("paper-control-cli".into()), 1)
        .unwrap();
    assert_eq!(polled.len(), 1);
    worker_client
        .acknowledge_runtime_command(RuntimeCommandAck {
            command_id: polled[0].command_id.clone(),
            run_id: RunId("paper-control-cli".into()),
            generation: 1,
            spec_hash: cmd.spec_hash,
            action: RuntimeControlAction::PauseStrategy,
            succeeded: true,
            detail: "paused over HTTP".into(),
        })
        .unwrap();

    // Advance clock past 5s lease TTL -> remote CLI status observes Degraded + worker_lease_expired.
    clock.advance_ms(6_000);
    let degraded = cli()
        .args([
            "control",
            "status",
            "paper-control-cli",
            "--api-url",
            &api_url,
            "--json",
        ])
        .env("MOUNTAINSEA_CONTROL_API_TOKEN", token)
        .output()
        .unwrap();
    assert!(degraded.status.success());
    let degraded_json: serde_json::Value = serde_json::from_slice(&degraded.stdout).unwrap();
    assert_eq!(degraded_json["observed_state"], "degraded");
    assert_eq!(degraded_json["worker_lease_expired"], true);

    // Remote CLI issues stop and inspects audit log cleanly.
    let stop = cli()
        .args([
            "control",
            "stop",
            "paper-control-cli",
            "--generation",
            "1",
            "--idempotency-key",
            "remote-cli-stop-1",
            "--api-url",
            &api_url,
        ])
        .env("MOUNTAINSEA_CONTROL_API_TOKEN", token)
        .output()
        .unwrap();
    assert!(stop.status.success());

    let audit = cli()
        .args([
            "control",
            "audit",
            "--run-id",
            "paper-control-cli",
            "--api-url",
            &api_url,
        ])
        .env("MOUNTAINSEA_CONTROL_API_TOKEN", token)
        .output()
        .unwrap();
    assert!(audit.status.success());
    let audit_out = String::from_utf8_lossy(&audit.stdout);
    assert!(audit_out.contains("worker_lease_acquired"));
    assert!(audit_out.contains("worker_lease_expired"));
    assert!(audit_out.contains("runtime_control_executed"));
    assert!(audit_out.contains("stop_requested"));
    assert!(!audit_out.contains(token));

    handle.shutdown();
}

const LIVE_SPEC_TOML: &str = r#"
schema_version = 1
run_id = "live-control-cli"
trading_profile = "live"

[strategy]
key = "native.bar-ema"
version = "1.0.0"

[strategy.parameters]
fast_period = 5
slow_period = 15
trade_size = "0.002"
reduce_only_exit = true
close_on_stop = false

[[clients.data]]
id = "binance-md"
venue = "binance"
product = "usd_m"
environment = "live"
market_data_profile = "public_stream"
instruments = ["BTCUSDT-PERP.BINANCE"]
subscriptions = ["quotes", "bars:1m"]

[clients.execution]
id = "binance-live-exec"
mode = "venue"
venue = "binance"
product = "usd_m"
environment = "live"
account_binding = "live:btc-main"
credential_ref = "binance_live_main"
oms_mode = "netting"
margin_mode = "isolated"
default_leverage = 2
live_approval_ref = "apr-cli-live-001"

[risk]
profile = "live-strict"

[risk.limits]
max_order_notional_usdt = "100.00"
max_position_notional_usdt = "250.00"
max_daily_loss_usdt = "50.00"
max_orders_per_minute = 6
"#;

#[test]
fn cli_control_live_approval_and_submission_enforces_binding_locally_and_over_http() {
    use mountainsea_control::{
        ControlHttpConfig, ControlHttpServer, FixedClock, InMemoryAuditLog, InMemoryRunStore,
        LocalRunControl,
    };
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("live-state");
    let spec_path = dir.path().join("live.toml");
    let tampered_path = dir.path().join("live-tampered.toml");
    fs::write(&spec_path, LIVE_SPEC_TOML).unwrap();
    fs::write(
        &tampered_path,
        LIVE_SPEC_TOML.replace("max_orders_per_minute = 6", "max_orders_per_minute = 9"),
    )
    .unwrap();

    // 1. Local mode: submit-live BEFORE approval fails.
    let before = cli()
        .args(["control", "submit-live"])
        .arg(&spec_path)
        .args([
            "--generation",
            "1",
            "--idempotency-key",
            "live-idem-before",
            "--state-dir",
        ])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(!before.status.success());
    assert!(
        String::from_utf8_lossy(&before.stderr).contains("approval"),
        "stderr: {}",
        String::from_utf8_lossy(&before.stderr)
    );

    // 2. Approve exact spec locally and list approvals.
    let approve = cli()
        .args(["control", "approve"])
        .arg(&spec_path)
        .args([
            "--generation",
            "1",
            "--approved-by",
            "risk-officer",
            "--reason",
            "offline stage-1 approval",
            "--ttl-ms",
            "600000",
            "--state-dir",
        ])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(
        approve.status.success(),
        "approve stderr: {}",
        String::from_utf8_lossy(&approve.stderr)
    );
    assert!(String::from_utf8_lossy(&approve.stdout).contains("approval_ref=apr-cli-live-001"));

    let approvals = cli()
        .args([
            "control",
            "approvals",
            "--run-id",
            "live-control-cli",
            "--state-dir",
        ])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(approvals.status.success());
    assert!(String::from_utf8_lossy(&approvals.stdout).contains("apr-cli-live-001"));

    // 3. Tampered spec fails with spec_hash mismatch.
    let tampered = cli()
        .args(["control", "submit-live"])
        .arg(&tampered_path)
        .args([
            "--generation",
            "1",
            "--idempotency-key",
            "live-idem-tampered",
            "--state-dir",
        ])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(!tampered.status.success());

    // 4. Exact approved spec succeeds and replays idempotently; outbox shows venue:start(live).
    let submit = cli()
        .args(["control", "submit-live"])
        .arg(&spec_path)
        .args([
            "--generation",
            "1",
            "--idempotency-key",
            "live-idem-1",
            "--state-dir",
        ])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(
        submit.status.success(),
        "submit-live stderr: {}",
        String::from_utf8_lossy(&submit.stderr)
    );
    let submit_out = String::from_utf8_lossy(&submit.stdout);
    assert!(submit_out.contains("profile=Live"));
    assert!(submit_out.contains("replayed=false"));

    let outbox = cli()
        .args([
            "control",
            "outbox",
            "--run-id",
            "live-control-cli",
            "--state-dir",
        ])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(outbox.status.success());
    assert!(String::from_utf8_lossy(&outbox.stdout).contains("action=venue:start(live)"));

    // 5. Remote HTTP `--api-url` mode: approve -> approvals -> submit-live with Bearer token.
    let clock = Arc::new(FixedClock::new(1_770_000_000_000));
    let control = Arc::new(
        LocalRunControl::new(
            InMemoryRunStore::new(),
            InMemoryAuditLog::new(),
            Arc::clone(&clock),
        )
        .with_command_ttl_ms(60_000),
    );
    let token = "CLI_LIVE_HTTP_TOKEN_SENTINEL";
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

    let http_approve = cli()
        .args(["control", "approve"])
        .arg(&spec_path)
        .args([
            "--generation",
            "1",
            "--approved-by",
            "risk-officer",
            "--reason",
            "http live approval",
            "--ttl-ms",
            "300000",
            "--api-url",
            &api_url,
            "--json",
        ])
        .env("MOUNTAINSEA_CONTROL_API_TOKEN", token)
        .output()
        .unwrap();
    assert!(
        http_approve.status.success(),
        "http approve stderr: {}",
        String::from_utf8_lossy(&http_approve.stderr)
    );
    let approved_json: serde_json::Value = serde_json::from_slice(&http_approve.stdout).unwrap();
    assert_eq!(approved_json["approval_ref"], "apr-cli-live-001");

    let http_submit = cli()
        .args(["control", "submit-live"])
        .arg(&spec_path)
        .args([
            "--generation",
            "1",
            "--idempotency-key",
            "http-live-idem-1",
            "--api-url",
            &api_url,
            "--json",
        ])
        .env("MOUNTAINSEA_CONTROL_API_TOKEN", token)
        .output()
        .unwrap();
    assert!(
        http_submit.status.success(),
        "http submit-live stderr: {}",
        String::from_utf8_lossy(&http_submit.stderr)
    );
    let submitted_json: serde_json::Value = serde_json::from_slice(&http_submit.stdout).unwrap();
    assert_eq!(submitted_json["run_id"], "live-control-cli");
    assert_eq!(submitted_json["record"]["trading_profile"], "live");

    let http_approvals = cli()
        .args([
            "control",
            "approvals",
            "--run-id",
            "live-control-cli",
            "--api-url",
            &api_url,
            "--json",
        ])
        .env("MOUNTAINSEA_CONTROL_API_TOKEN", token)
        .output()
        .unwrap();
    assert!(http_approvals.status.success());
    let approvals_json: serde_json::Value = serde_json::from_slice(&http_approvals.stdout).unwrap();
    assert_eq!(approvals_json.as_array().unwrap().len(), 1);

    handle.shutdown();
}
