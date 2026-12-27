use std::{
    io::{Read, Write},
    net::{SocketAddr, TcpStream},
    sync::Arc,
};

use mountainsea_control::{
    API_SCHEMA_VERSION_V1, ControlHttpConfig, ControlHttpServer, LocalRunControl,
};
use serde_json::{Value, json};

fn send_http(
    addr: SocketAddr,
    method: &str,
    target: &str,
    body: Option<&str>,
    auth_header: Option<&str>,
) -> (u16, Value) {
    let mut stream = TcpStream::connect(addr).unwrap();
    let payload = body.unwrap_or("");
    let auth_line = auth_header
        .map(|value| format!("Authorization: {value}\r\n"))
        .unwrap_or_default();
    let request = format!(
        "{method} {target} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{auth_line}Connection: close\r\n\r\n{payload}",
        payload.len()
    );
    stream.write_all(request.as_bytes()).unwrap();
    stream.flush().unwrap();

    let mut raw = String::new();
    stream.read_to_string(&mut raw).unwrap();
    let (head, body_text) = raw.split_once("\r\n\r\n").unwrap();
    let status_line = head.lines().next().unwrap();
    let status = status_line
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let json_body: Value = serde_json::from_str(body_text).unwrap();
    (status, json_body)
}

fn valid_paper_submit_body(run_id: &str, idempotency_key: &str) -> Value {
    json!({
        "api_schema_version": API_SCHEMA_VERSION_V1,
        "idempotency_key": idempotency_key,
        "requested_run": {
            "run_id": run_id,
            "trading_profile": "paper",
            "strategy": {
                "key": "trend.ema-cross",
                "version": "1.0.0",
                "parameters": {
                    "fast_period": 5,
                    "slow_period": 15,
                    "trade_size": "0.010"
                }
            },
            "data_clients": [{
                "client_id": "binance-usdm-md",
                "venue": "binance",
                "product": "usd_m",
                "instruments": ["BTCUSDT-PERP.BINANCE"],
                "subscriptions": ["quotes", "trades"],
                "credential_reference_id": null
            }],
            "execution": {
                "client_id": "binance-paper-sim",
                "mode": "sandbox",
                "venue": "binance",
                "product": "usd_m",
                "account_binding_id": "paper:btc"
            },
            "risk_profile": "paper-conservative"
        }
    })
}

fn valid_backtest_submit_body(run_id: &str, idempotency_key: &str) -> Value {
    json!({
        "api_schema_version": API_SCHEMA_VERSION_V1,
        "idempotency_key": idempotency_key,
        "data_base_dir": "examples",
        "spec": {
            "schema_version": 1,
            "run_id": run_id,
            "kind": "backtest",
            "trading_profile": "backtest",
            "strategy": {
                "key": "trend.ema-cross",
                "version": "1.0.0"
            },
            "strategy_parameters": {
                "fast_period": 5,
                "slow_period": 15,
                "trade_size": "0.010"
            },
            "venue": {
                "venue": "binance",
                "product": "usd_m",
                "oms_type": "netting",
                "account_type": "margin",
                "book_type": "l1_mbp",
                "starting_balance": "10000.00",
                "base_currency": "USDT",
                "maker_fee_bps": "2",
                "taker_fee_bps": "5"
            },
            "instrument": {
                "id": "BTCUSDT-PERP.BINANCE",
                "raw_symbol": "BTCUSDT",
                "base_currency": "BTC",
                "quote_currency": "USDT",
                "settlement_currency": "USDT",
                "price_precision": 2,
                "size_precision": 3,
                "price_increment": "0.10",
                "size_increment": "0.001",
                "margin_init": "0.05",
                "margin_maint": "0.025"
            },
            "data": {
                "format": "quote_csv",
                "path": "data/btcusdt-perp-sample-quotes.csv"
            },
            "start_ts_ns": null,
            "end_ts_ns": null,
            "risk_profile": "backtest-default"
        }
    })
}

#[test]
fn http_api_full_paper_and_backtest_lifecycle_with_idempotency_and_fencing() {
    let dir = tempfile::tempdir().unwrap();
    let control = Arc::new(LocalRunControl::in_state_dir(dir.path()));
    let server =
        ControlHttpServer::bind("127.0.0.1:0", control, ControlHttpConfig::default()).unwrap();
    let handle = server.spawn();
    let addr = handle.local_addr();

    // 1. Health check.
    let (status, health) = send_http(addr, "GET", "/healthz", None, None);
    assert_eq!(status, 200);
    assert_eq!(health["status"], "ok");
    assert_eq!(health["api_schema_version"], API_SCHEMA_VERSION_V1);

    // 2. Submit Paper run -> 201 Created.
    let body =
        serde_json::to_string(&valid_paper_submit_body("http-paper-1", "idem-http-1")).unwrap();
    let (status, created) = send_http(addr, "POST", "/v1/runs", Some(&body), None);
    assert_eq!(status, 201);
    assert_eq!(created["run_id"], "http-paper-1");
    assert_eq!(created["generation"], 1);
    assert_eq!(created["replayed"], false);

    // 3. Idempotent replay -> 200 OK.
    let (status, replayed) = send_http(addr, "POST", "/v1/runs", Some(&body), None);
    assert_eq!(status, 200);
    assert_eq!(replayed["replayed"], true);
    assert_eq!(replayed["command_id"], created["command_id"]);

    // 4. Conflicting spec with same idempotency key -> 409 Conflict.
    let mut conflict = valid_paper_submit_body("http-paper-1", "idem-http-1");
    conflict["requested_run"]["risk_profile"] = json!("different-risk");
    let conflict_body = serde_json::to_string(&conflict).unwrap();
    let (status, conflict_resp) = send_http(addr, "POST", "/v1/runs", Some(&conflict_body), None);
    assert_eq!(status, 409);
    assert_eq!(conflict_resp["error_code"], "idempotency_conflict");

    // 5. Submit Backtest run -> 201 Created.
    let bt_body =
        serde_json::to_string(&valid_backtest_submit_body("http-bt-1", "idem-bt-1")).unwrap();
    let (status, bt_created) = send_http(addr, "POST", "/v1/runs/backtest", Some(&bt_body), None);
    assert_eq!(status, 201);
    assert_eq!(bt_created["run_id"], "http-bt-1");

    // 6. List runs + get status + 404 unknown run.
    let (status, list) = send_http(addr, "GET", "/v1/runs", None, None);
    assert_eq!(status, 200);
    assert_eq!(list["runs"].as_array().unwrap().len(), 2);

    let (status, fetched) = send_http(addr, "GET", "/v1/runs/http-paper-1", None, None);
    assert_eq!(status, 200);
    assert_eq!(fetched["observed_state"], "queued");

    let (status, missing) = send_http(addr, "GET", "/v1/runs/does-not-exist", None, None);
    assert_eq!(status, 404);
    assert_eq!(missing["error_code"], "run_not_found");

    // 7. Stop with stale generation -> 409 Conflict.
    let stale_stop = serde_json::to_string(&json!({
        "api_schema_version": 1,
        "idempotency_key": "stop-stale",
        "expected_generation": 99,
        "stop_policy": "graceful"
    }))
    .unwrap();
    let (status, stale_resp) = send_http(
        addr,
        "POST",
        "/v1/runs/http-paper-1/stop",
        Some(&stale_stop),
        None,
    );
    assert_eq!(status, 409);
    assert_eq!(stale_resp["error_code"], "stale_generation");

    // 8. Stop with exact generation -> 200 OK.
    let good_stop = serde_json::to_string(&json!({
        "api_schema_version": 1,
        "idempotency_key": "stop-good",
        "expected_generation": 1,
        "stop_policy": "graceful",
        "reason": "http stop test"
    }))
    .unwrap();
    let (status, stopped) = send_http(
        addr,
        "POST",
        "/v1/runs/http-paper-1/stop",
        Some(&good_stop),
        None,
    );
    assert_eq!(status, 200);
    assert_eq!(stopped["record"]["observed_state"], "stop_requested");
    assert_eq!(stopped["record"]["desired_state"], "stopped");

    // 9. Outbox & Audit query endpoints.
    let (status, outbox) = send_http(
        addr,
        "GET",
        "/v1/outbox?run_id=http-paper-1&all=true",
        None,
        None,
    );
    assert_eq!(status, 200);
    assert_eq!(outbox["entries"].as_array().unwrap().len(), 2);

    let (status, audit) = send_http(
        addr,
        "GET",
        "/v1/audit?run_id=http-paper-1&limit=3",
        None,
        None,
    );
    assert_eq!(status, 200);
    assert_eq!(audit["events"].as_array().unwrap().len(), 3);

    // 10. Record fenced Paper telemetry and verify /telemetry, /orders, /fills routes.
    let spec_hash =
        mountainsea_core::SpecHash::from_hex(created["spec_hash_hex"].as_str().unwrap()).unwrap();
    let control_reopen = LocalRunControl::in_state_dir(dir.path());
    control_reopen
        .record_paper_telemetry(mountainsea_control::PaperTelemetryProjection {
            run_id: mountainsea_core::RunId("http-paper-1".into()),
            generation: 1,
            spec_hash,
            quotes_received: 25,
            trades_received: 10,
            bars_received: 3,
            orders_submitted: 1,
            orders_accepted: 1,
            orders_rejected: 0,
            orders_canceled: 0,
            fills_observed: 1,
            last_quote_bid: Some("50000.00".into()),
            last_quote_ask: Some("50000.10".into()),
            last_trade_price: Some("50000.05".into()),
            last_bar_close: Some("50005.00".into()),
            last_market_data_ts_ns: Some(1_700_000_000_000_000_000),
            account: Some(mountainsea_control::ControlAccountSnapshot {
                venue: "BINANCE".into(),
                equity: std::collections::BTreeMap::from([("USDT".into(), "10000.00 USDT".into())]),
                balances_locked: std::collections::BTreeMap::new(),
                unrealized_pnls: std::collections::BTreeMap::new(),
                realized_pnls: std::collections::BTreeMap::new(),
                total_pnls: std::collections::BTreeMap::new(),
            }),
            positions: vec![mountainsea_control::ControlPositionSnapshot {
                instrument_id: "BTCUSDT-PERP.BINANCE".into(),
                net_position: "0.010".into(),
                net_exposure: Some("500.00 USDT".into()),
                unrealized_pnl: Some("0.50 USDT".into()),
                realized_pnl: Some("0.00 USDT".into()),
                total_pnl: Some("0.50 USDT".into()),
                condition_id: None,
                outcome: None,
                expiration_ns: None,
                best_bid: Some("50000.00".into()),
                best_ask: Some("50000.10".into()),
            }],
            strategy_paused: false,
            risk_kill_switch_tripped: false,
            risk_denials: 0,
            strategy_metrics: Some(serde_json::json!({ "kind": "smoke", "healthy": true })),
            new_orders: vec![mountainsea_control::OrderEventInput {
                client_order_id: "O-1".into(),
                venue_order_id: Some("V-1".into()),
                instrument_id: "BTCUSDT-PERP.BINANCE".into(),
                status: "accepted".into(),
                side: Some("buy".into()),
                quantity: Some("0.010".into()),
                price: None,
                reason: None,
                ts_event_ns: 1_700_000_000_000_000_000,
            }],
            new_fills: vec![mountainsea_control::FillEventInput {
                client_order_id: "O-1".into(),
                venue_order_id: Some("V-1".into()),
                trade_id: Some("T-1".into()),
                instrument_id: "BTCUSDT-PERP.BINANCE".into(),
                side: "buy".into(),
                quantity: "0.010".into(),
                price: "50000.10".into(),
                commission: "0.25 USDT".into(),
                liquidity_side: "TAKER".into(),
                ts_event_ns: 1_700_000_000_000_000_001,
            }],
        })
        .unwrap();

    let (status, telem) = send_http(addr, "GET", "/v1/runs/http-paper-1/telemetry", None, None);
    assert_eq!(status, 200);
    assert_eq!(telem["telemetry"]["quotes_received"], 25);
    assert_eq!(telem["telemetry"]["fills_observed"], 1);
    assert_eq!(telem["telemetry"]["positions"][0]["net_position"], "0.010");
    assert_eq!(telem["telemetry"]["positions"][0]["best_bid"], "50000.00");
    assert_eq!(telem["telemetry"]["strategy_metrics"]["kind"], "smoke");
    assert_eq!(telem["telemetry"]["strategy_metrics"]["healthy"], true);

    let flatten_unhedged_body = serde_json::to_string(&json!({
        "api_schema_version": 1,
        "idempotency_key": "idem-http-flatten-unhedged",
        "expected_generation": 1,
        "reason": "test safe flatten unhedged"
    }))
    .unwrap();
    let (status, fu_resp) = send_http(
        addr,
        "POST",
        "/v1/runs/http-paper-1/flatten-unhedged",
        Some(&flatten_unhedged_body),
        None,
    );
    assert_eq!(status, 202);
    assert_eq!(fu_resp["action"], "flatten_unhedged");
    assert_eq!(fu_resp["replayed"], false);
    let (status_replay, fu_replay) = send_http(
        addr,
        "POST",
        "/v1/runs/http-paper-1/flatten-unhedged",
        Some(&flatten_unhedged_body),
        None,
    );
    assert_eq!(status_replay, 200);
    assert_eq!(fu_replay["replayed"], true);

    let (status, orders) = send_http(addr, "GET", "/v1/runs/http-paper-1/orders", None, None);
    assert_eq!(status, 200);
    assert_eq!(orders["orders"].as_array().unwrap().len(), 1);
    assert_eq!(orders["orders"][0]["client_order_id"], "O-1");

    let (status, fills) = send_http(addr, "GET", "/v1/runs/http-paper-1/fills", None, None);
    assert_eq!(status, 200);
    assert_eq!(fills["fills"].as_array().unwrap().len(), 1);
    assert_eq!(fills["fills"][0]["price"], "50000.10");

    let (status, missing_telem) = send_http(addr, "GET", "/v1/runs/missing/telemetry", None, None);
    assert_eq!(status, 404);
    assert_eq!(missing_telem["error_code"], "run_not_found");

    handle.shutdown();
}

#[test]
fn http_api_rejects_unknown_fields_oversized_body_and_never_echoes_secrets() {
    let dir = tempfile::tempdir().unwrap();
    let control = Arc::new(LocalRunControl::in_state_dir(dir.path()));
    let server =
        ControlHttpServer::bind("127.0.0.1:0", control, ControlHttpConfig::default()).unwrap();
    let handle = server.spawn();
    let addr = handle.local_addr();

    let sentinel = "HTTP_API_SECRET_SENTINEL_999";
    let mut injected = valid_paper_submit_body("http-bad", "idem-bad");
    injected["requested_run"]["provider_uri"] = json!(format!("https://evil/{sentinel}"));
    let injected_body = serde_json::to_string(&injected).unwrap();
    let (status, resp) = send_http(addr, "POST", "/v1/runs", Some(&injected_body), None);
    assert_eq!(status, 400);
    assert!(!resp.to_string().contains(sentinel));

    // Oversized Content-Length rejected with 413 without reading/allocating 10 MiB.
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .write_all(
            b"POST /v1/runs HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 10485760\r\nConnection: close\r\n\r\n",
        )
        .unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).unwrap();
    assert!(raw.starts_with("HTTP/1.1 413 Payload Too Large"));

    handle.shutdown();
}

#[test]
fn http_api_enforces_optional_bearer_token_and_keeps_healthz_open() {
    let dir = tempfile::tempdir().unwrap();
    let control = Arc::new(LocalRunControl::in_state_dir(dir.path()));
    let token = "CONTROL_BEARER_SECRET_TOKEN_XYZ";
    let server = ControlHttpServer::bind(
        "127.0.0.1:0",
        control,
        ControlHttpConfig {
            bearer_token: Some(token.into()),
            ..ControlHttpConfig::default()
        },
    )
    .unwrap();
    let handle = server.spawn();
    let addr = handle.local_addr();

    let (status, _) = send_http(addr, "GET", "/healthz", None, None);
    assert_eq!(status, 200);

    let (status, unauth) = send_http(addr, "GET", "/v1/runs", None, None);
    assert_eq!(status, 401);
    assert!(!unauth.to_string().contains(token));

    let (status, wrong) = send_http(addr, "GET", "/v1/runs", None, Some("Bearer wrong-token"));
    assert_eq!(status, 401);
    assert!(!wrong.to_string().contains(token));

    let (status, ok) = send_http(
        addr,
        "GET",
        "/v1/runs",
        None,
        Some(&format!("Bearer {token}")),
    );
    assert_eq!(status, 200);
    assert!(ok["runs"].is_array());

    handle.shutdown();
}

#[test]
fn http_api_runtime_control_routes_enforce_idempotency_fencing_and_audit() {
    let dir = tempfile::tempdir().unwrap();
    let control = Arc::new(LocalRunControl::in_state_dir(dir.path()));
    let server = ControlHttpServer::bind(
        "127.0.0.1:0",
        Arc::clone(&control),
        ControlHttpConfig::default(),
    )
    .unwrap();
    let handle = server.spawn();
    let addr = handle.local_addr();

    let submit_body =
        serde_json::to_string(&valid_paper_submit_body("http-ctrl-1", "idem-ctrl-start-1"))
            .unwrap();
    let (status, _) = send_http(addr, "POST", "/v1/runs", Some(&submit_body), None);
    assert_eq!(status, 201);

    for (slug, action_name, idem_key) in [
        ("pause", "pause_strategy", "idem-pause-1"),
        ("cancel-orders", "cancel_open_orders", "idem-cancel-1"),
        ("flatten", "flatten_positions", "idem-flatten-1"),
        ("resume", "resume_strategy", "idem-resume-1"),
    ] {
        let route = format!("/v1/runs/http-ctrl-1/{slug}");
        let body = serde_json::to_string(&json!({
            "api_schema_version": 1,
            "idempotency_key": idem_key,
            "expected_generation": 1,
            "reason": format!("operator {slug}")
        }))
        .unwrap();

        // First request -> 202 Accepted
        let (status, first) = send_http(addr, "POST", &route, Some(&body), None);
        assert_eq!(status, 202, "route {route} failed: {first}");
        assert_eq!(first["action"], action_name);
        assert_eq!(first["replayed"], false);
        assert!(first["command_id"].as_str().is_some());

        // Exact replay -> 200 OK with same command_id
        let (status, replay) = send_http(addr, "POST", &route, Some(&body), None);
        assert_eq!(status, 200);
        assert_eq!(replay["replayed"], true);
        assert_eq!(replay["command_id"], first["command_id"]);

        // Stale generation -> 409 stale_generation
        let stale_body = serde_json::to_string(&json!({
            "api_schema_version": 1,
            "idempotency_key": format!("{idem_key}-stale"),
            "expected_generation": 99
        }))
        .unwrap();
        let (status, stale) = send_http(addr, "POST", &route, Some(&stale_body), None);
        assert_eq!(status, 409);
        assert_eq!(stale["error_code"], "stale_generation");
    }

    // All 4 commands are pending in FIFO order for generation 1.
    let pending = control
        .poll_runtime_commands(&mountainsea_core::RunId("http-ctrl-1".into()), 1)
        .unwrap();
    assert_eq!(pending.len(), 4);

    // Audit log recorded requested, replayed, and rejected entries.
    let (status, audit) = send_http(addr, "GET", "/v1/audit?run_id=http-ctrl-1", None, None);
    assert_eq!(status, 200);
    let kinds: Vec<&str> = audit["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|e| e["kind"].as_str())
        .collect();
    assert!(kinds.contains(&"runtime_control_requested"));
    assert!(kinds.contains(&"runtime_control_replayed"));
    assert!(kinds.contains(&"command_rejected"));

    handle.shutdown();
}

#[test]
fn http_api_exposes_capabilities_strategy_metadata_and_enforces_read_only_token() {
    let dir = tempfile::tempdir().unwrap();
    let control = Arc::new(LocalRunControl::in_state_dir(dir.path()));
    let op_token = "OPERATOR_SECRET_TOKEN_111";
    let ro_token = "READ_ONLY_SECRET_TOKEN_222";
    let server = ControlHttpServer::bind(
        "127.0.0.1:0",
        control,
        ControlHttpConfig {
            bearer_token: Some(op_token.into()),
            read_only_token: Some(ro_token.into()),
            storage_backend: Some("json".into()),
            ..ControlHttpConfig::default()
        },
    )
    .unwrap();
    let handle = server.spawn();
    let addr = handle.local_addr();

    let op_auth = format!("Bearer {op_token}");
    let ro_auth = format!("Bearer {ro_token}");

    // 1. Operator submits a Paper run so observation routes have data.
    let submit_body =
        serde_json::to_string(&valid_paper_submit_body("ro-test-1", "idem-ro-1")).unwrap();
    let (status, _) = send_http(addr, "POST", "/v1/runs", Some(&submit_body), Some(&op_auth));
    assert_eq!(status, 201);

    // 2. Capabilities reflect token scope accurately.
    let (status, op_caps) = send_http(addr, "GET", "/v1/capabilities", None, Some(&op_auth));
    assert_eq!(status, 200);
    assert_eq!(op_caps["engine"], "mountainsea");
    assert_eq!(op_caps["storage_backend"], "json");
    assert_eq!(op_caps["token_scope"], "operator");
    assert_eq!(op_caps["read_only_token_configured"], true);
    assert_eq!(op_caps["features"]["strategy_metadata"], true);

    let (status, ro_caps) = send_http(addr, "GET", "/v1/capabilities", None, Some(&ro_auth));
    assert_eq!(status, 200);
    assert_eq!(ro_caps["token_scope"], "read_only");

    // 3. Strategy metadata catalog & detail routes succeed with read-only token.
    let (status, strategies) = send_http(addr, "GET", "/v1/strategies", None, Some(&ro_auth));
    assert_eq!(status, 200);
    let list = strategies["strategies"].as_array().unwrap();
    assert!(list.len() >= 4);
    assert!(list.iter().any(|s| s["key"] == "native.ewo-lambo"));

    let (status, ewo) = send_http(
        addr,
        "GET",
        "/v1/strategies/native.ewo-lambo/1.0.0",
        None,
        Some(&ro_auth),
    );
    assert_eq!(status, 200);
    assert_eq!(ewo["key"], "native.ewo-lambo");
    assert!(
        ewo["presets"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["id"] == "s2" && p["preset_value"] == "ls_dca")
    );

    let (status, missing) = send_http(
        addr,
        "GET",
        "/v1/strategies/unknown.strat/9.9.9",
        None,
        Some(&ro_auth),
    );
    assert_eq!(status, 404);
    assert_eq!(missing["error_code"], "strategy_not_found");

    // 4. All safe read-only observation routes succeed with read-only token.
    for path in [
        "/v1/runs",
        "/v1/runs/ro-test-1",
        "/v1/runs/ro-test-1/telemetry",
        "/v1/runs/ro-test-1/orders",
        "/v1/runs/ro-test-1/fills",
        "/v1/audit?run_id=ro-test-1",
        "/v1/outbox?run_id=ro-test-1",
        "/v1/approvals",
    ] {
        let (status, body) = send_http(addr, "GET", path, None, Some(&ro_auth));
        assert_eq!(status, 200, "read-only GET {path} failed: {body}");
    }

    // 5. Mutating routes AND internal worker GET routes are strictly denied (403) for read-only token.
    let pause_body = serde_json::to_string(&json!({
        "api_schema_version": 1,
        "idempotency_key": "idem-ro-pause",
        "expected_generation": 1
    }))
    .unwrap();
    for (method, path, body) in [
        ("POST", "/v1/runs", Some(submit_body.as_str())),
        ("POST", "/v1/runs/backtest", Some("{}")),
        (
            "POST",
            "/v1/runs/ro-test-1/pause",
            Some(pause_body.as_str()),
        ),
        (
            "POST",
            "/v1/runs/ro-test-1/resume",
            Some(pause_body.as_str()),
        ),
        (
            "POST",
            "/v1/runs/ro-test-1/cancel-orders",
            Some(pause_body.as_str()),
        ),
        (
            "POST",
            "/v1/runs/ro-test-1/flatten",
            Some(pause_body.as_str()),
        ),
        ("POST", "/v1/runs/ro-test-1/stop", Some(pause_body.as_str())),
        ("POST", "/v1/worker/claim-start", Some("{}")),
        ("GET", "/v1/runs/ro-test-1/poll-stop?generation=1", None),
        (
            "GET",
            "/v1/runs/ro-test-1/runtime-commands?generation=1",
            None,
        ),
    ] {
        let (status, resp) = send_http(addr, method, path, body, Some(&ro_auth));
        assert_eq!(
            status, 403,
            "expected 403 for read-only {method} {path}, got {status}: {resp}"
        );
        assert_eq!(resp["error_code"], "forbidden");
        let text = resp.to_string();
        assert!(!text.contains(op_token));
        assert!(!text.contains(ro_token));
    }

    // 6. Invalid or missing token returns 401 without echoing secrets.
    let (status, unauth) = send_http(addr, "GET", "/v1/strategies", None, Some("Bearer wrong"));
    assert_eq!(status, 401);
    assert!(!unauth.to_string().contains(op_token));
    assert!(!unauth.to_string().contains(ro_token));

    handle.shutdown();
}

#[cfg(feature = "sqlite")]
#[test]
fn http_api_persists_equity_curve_in_sqlite_with_read_only_access_and_peak_baseline() {
    use mountainsea_control::{
        Clock, ControlAccountSnapshot, PaperTelemetryProjection, SqliteControlDatabase,
    };
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicU64, Ordering};

    struct TestClock(Arc<AtomicU64>);
    impl Clock for TestClock {
        fn now_unix_ms(&self) -> u64 {
            self.0.load(Ordering::Relaxed)
        }
    }

    let clock_ms = Arc::new(AtomicU64::new(1_700_000_000_000));
    let db = SqliteControlDatabase::open_in_memory().unwrap();
    let control = Arc::new(
        LocalRunControl::new(db.run_store(), db.audit_log(), TestClock(Arc::clone(&clock_ms)))
            .with_telemetry_store(Arc::new(db.telemetry_store())),
    );
    let op_token = "OP_EQ_TEST_TOKEN";
    let ro_token = "RO_EQ_TEST_TOKEN";
    let server = ControlHttpServer::bind(
        "127.0.0.1:0",
        Arc::clone(&control),
        ControlHttpConfig {
            bearer_token: Some(op_token.into()),
            read_only_token: Some(ro_token.into()),
            storage_backend: Some("sqlite".into()),
            ..ControlHttpConfig::default()
        },
    )
    .unwrap();
    let handle = server.spawn();
    let addr = handle.local_addr();
    let op_auth = format!("Bearer {op_token}");
    let ro_auth = format!("Bearer {ro_token}");

    let (cap_status, caps) = send_http(addr, "GET", "/v1/capabilities", None, Some(&ro_auth));
    assert_eq!(cap_status, 200);
    assert_eq!(caps["features"]["equity_history"], true);

    let submit_body =
        serde_json::to_string(&valid_paper_submit_body("eq-run-1", "idem-eq-1")).unwrap();
    let (status, submitted) = send_http(addr, "POST", "/v1/runs", Some(&submit_body), Some(&op_auth));
    assert_eq!(status, 201);
    let spec_hash = submitted["spec_hash_hex"].as_str().unwrap();
    let spec_hash_bytes = hex_to_array(spec_hash);

    let push_snap = |eq: &str, upnl: &str, rpnl: &str, tpnl: &str| {
        control
            .record_paper_telemetry(PaperTelemetryProjection {
                run_id: mountainsea_core::RunId("eq-run-1".into()),
                generation: 1,
                spec_hash: mountainsea_core::SpecHash(spec_hash_bytes),
                quotes_received: 1,
                trades_received: 0,
                bars_received: 0,
                orders_submitted: 0,
                orders_accepted: 0,
                orders_rejected: 0,
                orders_canceled: 0,
                fills_observed: 0,
                last_quote_bid: None,
                last_quote_ask: None,
                last_trade_price: None,
                last_bar_close: None,
                last_market_data_ts_ns: None,
                account: Some(ControlAccountSnapshot {
                    venue: "POLYMARKET".into(),
                    equity: BTreeMap::from([("pUSD".into(), format!("{eq} pUSD"))]),
                    balances_locked: BTreeMap::from([("pUSD".into(), "0.00 pUSD".into())]),
                    unrealized_pnls: BTreeMap::from([("pUSD".into(), format!("{upnl} pUSD"))]),
                    realized_pnls: BTreeMap::from([("pUSD".into(), format!("{rpnl} pUSD"))]),
                    total_pnls: BTreeMap::from([("pUSD".into(), format!("{tpnl} pUSD"))]),
                }),
                positions: Vec::new(),
                strategy_paused: false,
                risk_kill_switch_tripped: false,
                risk_denials: 0,
                strategy_metrics: None,
                new_orders: Vec::new(),
                new_fills: Vec::new(),
            })
            .unwrap();
    };

    // t=0: 10000
    push_snap("10000.00", "0.00", "0.00", "0.00");
    // t=+10s: unchanged => deduplicated
    clock_ms.fetch_add(10_000, Ordering::Relaxed);
    push_snap("10000.00", "0.00", "0.00", "0.00");
    // t=+20s: peak 10100
    clock_ms.fetch_add(10_000, Ordering::Relaxed);
    push_snap("10100.00", "100.00", "0.00", "100.00");
    // t=+30s: drop to 9999 => dd = 101 / 10100 = 1.0000%
    clock_ms.fetch_add(10_000, Ordering::Relaxed);
    push_snap("9999.00", "-1.00", "0.00", "-1.00");
    // t=+350s (5m+20s after last): flat heartbeat recorded
    clock_ms.fetch_add(320_000, Ordering::Relaxed);
    push_snap("9999.00", "-1.00", "0.00", "-1.00");

    // Full query with read-only token
    let (status, curve) = send_http(
        addr,
        "GET",
        "/v1/runs/eq-run-1/equity-curve?limit=100",
        None,
        Some(&ro_auth),
    );
    assert_eq!(status, 200);
    let samples = curve["samples"].as_array().unwrap();
    assert_eq!(samples.len(), 4);
    assert_eq!(samples[2]["equity"], 9999.0);
    assert_eq!(samples[2]["drawdown_pct"], 1.0);

    // Windowed query (limit=2) MUST still keep peak_baseline=10100 from prior samples!
    let (status2, windowed) = send_http(
        addr,
        "GET",
        "/v1/runs/eq-run-1/equity-curve?limit=2",
        None,
        Some(&ro_auth),
    );
    assert_eq!(status2, 200);
    assert_eq!(windowed["peak_baseline"], 10100.0);
    let win_samples = windowed["samples"].as_array().unwrap();
    assert_eq!(win_samples.len(), 2);
    assert_eq!(win_samples[0]["drawdown_pct"], 1.0);
    assert_eq!(win_samples[1]["drawdown_pct"], 1.0);

    handle.shutdown();
}

#[cfg(feature = "sqlite")]
fn hex_to_array(hex: &str) -> [u8; 32] {
    let mut out = [0u8; 32];
    for (i, slot) in out.iter_mut().enumerate() {
        *slot = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).unwrap();
    }
    out
}
