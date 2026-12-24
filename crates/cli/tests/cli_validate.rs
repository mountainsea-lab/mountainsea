use std::{fs, process::Command};

#[cfg(feature = "binance-usdm-data")]
#[test]
fn validate_command_runs_static_check_and_prints_scope_notice() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("paper.toml");
    fs::write(
        &path,
        r#"
schema_version = 1
run_id = "paper-cli"
trading_profile = "paper"
[strategy]
key = "smoke"
version = "1"
[[clients.data]]
id = "binance-md"
venue = "binance"
product = "usd_m"
environment = "live"
market_data_profile = "public_stream"
instruments = ["BTCUSDT-PERP.BINANCE"]
subscriptions = ["quotes"]
[clients.execution]
id = "paper-exec"
mode = "sandbox"
venue = "binance"
product = "usd_m"
account_binding = "paper:btc"
[risk]
profile = "paper-default"
"#,
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_mountainsea-cli"))
        .arg("validate")
        .arg(&path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("static validation only"));
    assert!(stdout.contains("credentials, network, accounts and readiness were not checked"));
}

#[test]
fn validate_malformed_toml_does_not_echo_secret_sentinel() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("paper.toml");
    fs::write(&path, "run_id = \"TASK5_SECRET_SENTINEL").unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_mountainsea-cli"))
        .arg("validate")
        .arg(&path)
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!stderr.contains("TASK5_SECRET_SENTINEL"));
    assert!(stderr.contains("line"));
}

#[test]
fn missing_validate_path_returns_nonzero_usage_error() {
    let output = Command::new(env!("CARGO_BIN_EXE_mountainsea-cli"))
        .arg("validate")
        .output()
        .unwrap();
    assert!(!output.status.success());
}

#[cfg(not(feature = "binance-usdm-data"))]
#[test]
fn validate_without_explicit_binance_feature_reports_required_feature() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("paper.toml");
    fs::write(
        &path,
        r#"
schema_version = 1
run_id = "paper-cli"
trading_profile = "paper"
[strategy]
key = "smoke"
version = "1"
[[clients.data]]
id = "binance-md"
venue = "binance"
product = "usd_m"
environment = "live"
market_data_profile = "public_stream"
instruments = ["BTCUSDT-PERP.BINANCE"]
subscriptions = ["quotes"]
[clients.execution]
id = "paper-exec"
mode = "sandbox"
venue = "binance"
product = "usd_m"
account_binding = "paper:btc"
[risk]
profile = "paper-default"
"#,
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_mountainsea-cli"))
        .arg("validate")
        .arg(&path)
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("binance-usdm-data"));
}

const VALID_BACKTEST_TOML: &str = r#"
schema_version = 1
run_id = "cli-backtest-check"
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
path = "does-not-need-to-exist-for-static-validate.csv"

[risk]
profile = "backtest-default"
"#;

#[cfg(feature = "backtest-engine")]
#[test]
fn validate_backtest_command_succeeds_statically_without_touching_dataset_file() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("backtest.toml");
    fs::write(&path, VALID_BACKTEST_TOML).unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_mountainsea-cli"))
        .arg("validate-backtest")
        .arg(&path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("Static backtest validation passed"));
    assert!(stdout.contains("static validation only"));
}

#[cfg(not(feature = "backtest-engine"))]
#[test]
fn validate_backtest_without_feature_reports_required_backtest_engine_feature() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("backtest.toml");
    fs::write(&path, VALID_BACKTEST_TOML).unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_mountainsea-cli"))
        .arg("validate-backtest")
        .arg(&path)
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("backtest-engine"));
}

#[test]
fn report_summary_and_diff_reports_commands_work_offline_without_engine_features() {
    let directory = tempfile::tempdir().unwrap();
    let report_a = directory.path().join("report-a.json");
    let report_b = directory.path().join("report-b.json");
    let json_a = r#"{
  "report_schema_version": 1,
  "run_id": "run-a",
  "spec_hash_hex": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "canonical_result_digest": "blake3:1111",
  "strategy_key": "trend.ema-cross",
  "strategy_version": "1.0.0",
  "strategy_parameters": {"fast_period": 5, "slow_period": 15, "trade_size": "0.010"},
  "venue": "binance",
  "product": "usd_m",
  "instrument_id": "BTCUSDT-PERP.BINANCE",
  "starting_balance": "10000.00",
  "base_currency": "USDT",
  "maker_fee_bps": "2",
  "taker_fee_bps": "5",
  "backtest_start_ns": 1000,
  "backtest_end_ns": 2000,
  "iterations": 40,
  "quotes_processed": 40,
  "total_events": 4,
  "total_orders": 2,
  "total_positions": 1,
  "fills_observed": 2,
  "filled_sides": ["buy", "sell"],
  "fills": [],
  "summary": {},
  "stats_pnls": {},
  "stats_returns": {"Sharpe Ratio": 1.0},
  "stats_general": {},
  "simulation_notice": "offline simulation"
}"#;
    let json_b = json_a
        .replace("\"run-a\"", "\"run-b\"")
        .replace("\"blake3:1111\"", "\"blake3:2222\"")
        .replace("\"total_orders\": 2", "\"total_orders\": 4");
    fs::write(&report_a, json_a).unwrap();
    fs::write(&report_b, json_b).unwrap();

    let summary = Command::new(env!("CARGO_BIN_EXE_mountainsea-cli"))
        .arg("report-summary")
        .arg(&report_a)
        .output()
        .unwrap();
    assert!(
        summary.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&summary.stderr)
    );
    assert!(String::from_utf8_lossy(&summary.stdout).contains("# Backtest Report: run-a"));

    let diff = Command::new(env!("CARGO_BIN_EXE_mountainsea-cli"))
        .arg("diff-reports")
        .arg(&report_a)
        .arg(&report_b)
        .output()
        .unwrap();
    assert!(
        diff.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&diff.stderr)
    );
    let diff_stdout = String::from_utf8_lossy(&diff.stdout);
    assert!(diff_stdout.contains("Identical Reproducibility: `false`"));
    assert!(diff_stdout.contains("orders=+2"));

    let html_out = directory.path().join("report-a.html");
    let html_cmd = Command::new(env!("CARGO_BIN_EXE_mountainsea-cli"))
        .args(["report-html"])
        .arg(&report_a)
        .arg("--out")
        .arg(&html_out)
        .output()
        .unwrap();
    assert!(
        html_cmd.status.success(),
        "report-html stderr: {}",
        String::from_utf8_lossy(&html_cmd.stderr)
    );
    let html_content = fs::read_to_string(&html_out).unwrap();
    assert!(html_content.starts_with("<!DOCTYPE html>"));
    assert!(html_content.contains("run-a"));
    assert!(!html_content.contains("http://"));
    assert!(!html_content.contains("https://"));
}

#[cfg(not(feature = "parquet-catalog"))]
#[test]
fn catalog_commands_and_parquet_spec_validation_report_required_parquet_catalog_feature() {
    let dir = tempfile::tempdir().unwrap();
    let parquet_toml = VALID_BACKTEST_TOML.replace(
        "format = \"quote_csv\"\npath = \"does-not-need-to-exist-for-static-validate.csv\"",
        "format = \"parquet_catalog\"\npath = \"file://./data/binance-perp-bars\"\ndata_types = [\"quote_tick\", \"bar\"]\nbar_interval = \"1m\"\nchunk_size = 50",
    );
    let spec_path = dir.path().join("parquet-bt.toml");
    fs::write(&spec_path, parquet_toml).unwrap();

    let inspect = Command::new(env!("CARGO_BIN_EXE_mountainsea-cli"))
        .args(["catalog", "inspect", "./some-catalog"])
        .output()
        .unwrap();
    assert!(!inspect.status.success());
    assert!(String::from_utf8_lossy(&inspect.stderr).contains("parquet-catalog"));

    #[cfg(feature = "backtest-engine")]
    {
        let validate = Command::new(env!("CARGO_BIN_EXE_mountainsea-cli"))
            .arg("validate-backtest")
            .arg(&spec_path)
            .output()
            .unwrap();
        assert!(!validate.status.success());
        assert!(String::from_utf8_lossy(&validate.stderr).contains("parquet-catalog"));
    }
}

const VALID_POLYMARKET_PAPER_TOML: &str = r#"
schema_version = 1
run_id = "paper-polymarket-cli"
trading_profile = "paper"

[strategy]
key = "smoke.exec-tester"
version = "1.0.0"

[[clients.data]]
id = "polymarket-md"
venue = "polymarket"
product = "prediction"
environment = "live"
market_data_profile = "public_stream"
instruments = ["0x7ad403c3508f8e3912940fd1a913f227591145ca0614074208e0b962d5fcc422-16040015440196279900485035793550429453516625694844857319147506590755961451627.POLYMARKET"]
subscriptions = ["quotes", "trades", "book_deltas"]

[clients.data.polymarket_discovery]
event_slugs = ["presidential-election-winner-2028"]

[clients.data.polymarket_discovery.updown]
assets = ["btc", "eth"]
interval_mins = 5
periods = 3
start_offset_periods = 0

[clients.execution]
id = "polymarket-paper"
mode = "sandbox"
venue = "polymarket"
product = "prediction"
account_binding = "paper:polymarket"

[risk]
profile = "paper-conservative"
"#;

#[cfg(feature = "polymarket-data")]
#[test]
fn validate_polymarket_paper_command_passes_when_polymarket_data_feature_enabled() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("polymarket-paper.toml");
    fs::write(&path, VALID_POLYMARKET_PAPER_TOML).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_mountainsea-cli"))
        .arg("validate")
        .arg(&path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("polymarket-public-data"));
    assert!(stdout.contains("static validation only"));
}

#[cfg(not(feature = "polymarket-data"))]
#[test]
fn validate_polymarket_paper_without_feature_reports_required_polymarket_data_feature() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("polymarket-paper.toml");
    fs::write(&path, VALID_POLYMARKET_PAPER_TOML).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_mountainsea-cli"))
        .arg("validate")
        .arg(&path)
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("polymarket-data"));
}

#[test]
fn validate_polymarket_live_example_enforces_polymarket_live_exec_feature() {
    let repo_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let example_path = repo_root.join("examples/polymarket-live.example.toml");
    let output = Command::new(env!("CARGO_BIN_EXE_mountainsea-cli"))
        .arg("validate")
        .arg(&example_path)
        .output()
        .unwrap();

    #[cfg(feature = "polymarket-live-exec")]
    {
        assert!(
            output.status.success(),
            "stderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(stdout.contains("polymarket-live-execution"));
        assert!(stdout.contains("polymarket-public-data"));
        assert!(stdout.contains("static validation only"));
    }

    #[cfg(not(feature = "polymarket-live-exec"))]
    {
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        #[cfg(feature = "polymarket-data")]
        assert!(
            stderr.contains("polymarket-live-exec"),
            "expected polymarket-live-exec error, got: {stderr}"
        );
        #[cfg(not(feature = "polymarket-data"))]
        assert!(
            stderr.contains("polymarket-data"),
            "expected polymarket-data error, got: {stderr}"
        );
    }
}

#[cfg(feature = "backtest-engine")]
#[test]
fn validate_polymarket_backtest_quote_mm_example_passes_statically() {
    let repo_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let example_path = repo_root.join("examples/polymarket-backtest-quote-mm.toml");
    let output = Command::new(env!("CARGO_BIN_EXE_mountainsea-cli"))
        .arg("validate-backtest")
        .arg(&example_path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("Static backtest validation passed"));
    assert!(stdout.contains("native.polymarket-quote-mm@1.0.0"));
}

#[cfg(feature = "polymarket-data")]
#[test]
fn validate_polymarket_paper_quote_mm_example_passes_statically() {
    let repo_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let example_path = repo_root.join("examples/polymarket-paper-quote-mm.toml");
    let output = Command::new(env!("CARGO_BIN_EXE_mountainsea-cli"))
        .arg("validate")
        .arg(&example_path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("polymarket-public-data"));
}
