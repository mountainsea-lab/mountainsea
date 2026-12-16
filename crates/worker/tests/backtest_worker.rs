#![cfg(feature = "backtest-engine")]

use std::{path::PathBuf, process::Command};

use mountainsea_backtest::{
    BACKTEST_REPORT_SCHEMA_VERSION_V1, BacktestReportV1, OrderSide, execute_backtest_file,
};

fn workspace_example_spec() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("examples")
        .join("binance-usdm-btc-backtest.toml")
}

#[test]
fn example_backtest_executes_deterministically_and_exports_versioned_report() {
    let spec_path = workspace_example_spec();
    let first = execute_backtest_file(&spec_path).unwrap();
    let second = execute_backtest_file(&spec_path).unwrap();

    assert_eq!(
        first.report_schema_version,
        BACKTEST_REPORT_SCHEMA_VERSION_V1
    );
    assert_eq!(first.run_id, "example-btc-backtest");
    assert_eq!(first.strategy_key, "trend.ema-cross");
    assert_eq!(first.strategy_version, "1.0.0");
    assert_eq!(first.instrument_id, "BTCUSDT-PERP.BINANCE");
    assert!(first.quotes_processed >= 80);
    assert!(first.total_orders >= 2);
    assert_eq!(first.fills_observed, first.total_orders);
    assert!(first.filled_sides.contains(&OrderSide::Buy));
    assert!(first.filled_sides.contains(&OrderSide::Sell));
    assert!(first.canonical_result_digest.starts_with("blake3:"));
    assert_eq!(
        first.canonical_result_digest,
        second.canonical_result_digest
    );
    assert_eq!(first.spec_hash_hex, second.spec_hash_hex);

    let dir = tempfile::tempdir().unwrap();
    let report_path = dir.path().join("report.json");
    let json = first.to_pretty_json().unwrap();
    std::fs::write(&report_path, &json).unwrap();
    let decoded =
        BacktestReportV1::from_json(&std::fs::read_to_string(&report_path).unwrap()).unwrap();
    assert_eq!(
        decoded.canonical_result_digest,
        first.canonical_result_digest
    );
    assert!(first.render_markdown_summary().contains("blake3:"));
}

#[test]
fn backtest_worker_binary_validates_and_runs_example_with_report_output() {
    let bin = env!("CARGO_BIN_EXE_mountainsea-backtest-worker");
    let spec_path = workspace_example_spec();

    let validate = Command::new(bin)
        .arg("validate-backtest")
        .arg(&spec_path)
        .output()
        .unwrap();
    assert!(
        validate.status.success(),
        "validate-backtest failed: {}",
        String::from_utf8_lossy(&validate.stderr)
    );
    let validate_stdout = String::from_utf8_lossy(&validate.stdout);
    assert!(validate_stdout.contains("static backtest configuration validated"));

    let dir = tempfile::tempdir().unwrap();
    let report_path = dir.path().join("worker-report.json");
    let fills_csv_path = dir.path().join("worker-fills.csv");
    let run = Command::new(bin)
        .arg("run-backtest")
        .arg(&spec_path)
        .arg("--report")
        .arg(&report_path)
        .arg("--fills-csv")
        .arg(&fills_csv_path)
        .output()
        .unwrap();
    assert!(
        run.status.success(),
        "run-backtest failed: {}",
        String::from_utf8_lossy(&run.stderr)
    );
    let run_stdout = String::from_utf8_lossy(&run.stdout);
    assert!(run_stdout.contains("backtest completed:"));
    assert!(run_stdout.contains("blake3:"));

    let report =
        BacktestReportV1::from_json(&std::fs::read_to_string(&report_path).unwrap()).unwrap();
    assert_eq!(report.run_id, "example-btc-backtest");
    assert!(report.fills_observed >= 2);
    assert_eq!(report.fills.len(), report.fills_observed);

    let csv = std::fs::read_to_string(&fills_csv_path).unwrap();
    assert!(
        csv.starts_with(
            "ts_event_ns,instrument_id,side,quantity,price,commission,liquidity_side\n"
        )
    );
    assert_eq!(csv.lines().count(), report.fills.len() + 1);
}
