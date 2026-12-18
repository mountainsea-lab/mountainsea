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
    let html_path = dir.path().join("worker-report.html");
    let run = Command::new(bin)
        .arg("run-backtest")
        .arg(&spec_path)
        .arg("--report")
        .arg(&report_path)
        .arg("--fills-csv")
        .arg(&fills_csv_path)
        .arg("--html")
        .arg(&html_path)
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
    let perf = report
        .performance
        .as_ref()
        .expect("performance metrics present");
    assert!(!perf.equity_curve.is_empty());
    assert!(perf.total_commission > 0.0);

    let html = std::fs::read_to_string(&html_path).unwrap();
    assert!(html.starts_with("<!DOCTYPE html>"));
    assert!(html.contains("<svg class=\"chart-svg\""));
    assert!(html.contains("example-btc-backtest"));
    assert!(!html.contains("http://"));
    assert!(!html.contains("https://"));

    let csv = std::fs::read_to_string(&fills_csv_path).unwrap();
    assert!(
        csv.starts_with(
            "ts_event_ns,instrument_id,side,quantity,price,commission,liquidity_side\n"
        )
    );
    assert_eq!(csv.lines().count(), report.fills.len() + 1);
}

#[test]
fn backtest_worker_run_control_job_claims_executes_writes_artifacts_and_projects_audit() {
    use mountainsea_control::{AuditEventKind, AuditQuery, LocalRunControl, SubmitBacktestCommand};
    use mountainsea_core::{RunId, RunState, config::parse_backtest_run_file_safe};

    let bin = env!("CARGO_BIN_EXE_mountainsea-backtest-worker");
    let spec_path = workspace_example_spec();
    let spec_text = std::fs::read_to_string(&spec_path).unwrap();
    let spec = parse_backtest_run_file_safe(&spec_text).unwrap();
    let data_base_dir = spec_path.parent().unwrap().display().to_string();

    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("control-state");
    let control = LocalRunControl::in_state_dir(&state_dir);
    control
        .submit_backtest_run(SubmitBacktestCommand {
            idempotency_key: "worker-control-bt-1".into(),
            generation: 0,
            spec,
            data_base_dir: Some(data_base_dir),
        })
        .unwrap();

    let run = Command::new(bin)
        .args(["run-control-job", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(
        run.status.success(),
        "run-control-job failed: {}",
        String::from_utf8_lossy(&run.stderr)
    );
    let stdout = String::from_utf8_lossy(&run.stdout);
    assert!(stdout.contains("control backtest completed:"));
    assert!(stdout.contains("state=stopped"));
    assert!(stdout.contains("blake3:"));

    let record = control
        .get_run(&RunId("example-btc-backtest".into()))
        .unwrap();
    assert_eq!(record.observed_state, RunState::Stopped);
    let outcome = record.backtest_outcome.unwrap();
    assert!(outcome.canonical_result_digest.starts_with("blake3:"));
    assert!(outcome.fills_observed >= 2);
    let report_path = PathBuf::from(outcome.report_path.unwrap());
    let fills_csv_path = PathBuf::from(outcome.fills_csv_path.unwrap());
    let html_report_path = report_path.parent().unwrap().join("report.html");
    assert!(report_path.exists());
    assert!(fills_csv_path.exists());
    assert!(html_report_path.exists());
    let html = std::fs::read_to_string(&html_report_path).unwrap();
    assert!(html.contains("<svg class=\"chart-svg\""));
    assert!(!html.contains("http://"));
    assert!(!html.contains("https://"));
    let decoded =
        BacktestReportV1::from_json(&std::fs::read_to_string(&report_path).unwrap()).unwrap();
    assert_eq!(
        decoded.canonical_result_digest,
        outcome.canonical_result_digest
    );

    assert!(control.list_outbox(None, true).unwrap().is_empty());
    let audit = control
        .list_audit(&AuditQuery {
            run_id: Some("example-btc-backtest".into()),
            limit: None,
        })
        .unwrap();
    assert!(
        audit
            .iter()
            .any(|event| event.kind == AuditEventKind::WorkerCommandAcknowledged)
    );
    assert!(
        audit
            .iter()
            .any(|event| event.kind == AuditEventKind::BacktestOutcomeRecorded)
    );

    // Second invocation finds no pending jobs cleanly.
    let second = Command::new(bin)
        .args(["run-control-job", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(second.status.success());
    assert!(String::from_utf8_lossy(&second.stdout).contains("no pending backtest job"));
}

#[test]
fn backtest_worker_run_control_job_records_failed_state_when_dataset_missing() {
    use mountainsea_control::{LocalRunControl, SubmitBacktestCommand};
    use mountainsea_core::{RunId, RunState, config::parse_backtest_run_file_safe};

    let bin = env!("CARGO_BIN_EXE_mountainsea-backtest-worker");
    let spec_path = workspace_example_spec();
    let spec_text = std::fs::read_to_string(&spec_path).unwrap();
    let mut spec = parse_backtest_run_file_safe(&spec_text).unwrap();
    spec.run_id = RunId("missing-csv-control-bt".into());
    spec.data.path = "definitely-missing-quotes.csv".into();

    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("control-state");
    let control = LocalRunControl::in_state_dir(&state_dir);
    control
        .submit_backtest_run(SubmitBacktestCommand {
            idempotency_key: "worker-control-bt-fail".into(),
            generation: 1,
            spec,
            data_base_dir: Some(dir.path().display().to_string()),
        })
        .unwrap();

    let run = Command::new(bin)
        .args(["run-control-job", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(!run.status.success());

    let record = control
        .get_run(&RunId("missing-csv-control-bt".into()))
        .unwrap();
    assert_eq!(record.observed_state, RunState::Failed);
    assert!(record.failure_reason.is_some());
}

#[cfg(feature = "parquet-catalog")]
#[test]
fn backtest_worker_run_control_job_executes_parquet_catalog_with_csv_parity() {
    use mountainsea_backtest::{CatalogImportRequest, import_csv_to_parquet_catalog};
    use mountainsea_control::{LocalRunControl, SubmitBacktestCommand};
    use mountainsea_core::{
        BacktestDataFormat, BacktestDataSourceSpec, CatalogDataFamily, RunId, RunState,
        config::parse_backtest_run_file_safe,
    };

    let bin = env!("CARGO_BIN_EXE_mountainsea-backtest-worker");
    let csv_spec_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("examples")
        .join("binance-usdm-btc-backtest-native-bar.toml");
    let csv_report = execute_backtest_file(&csv_spec_path).unwrap();

    let csv_spec_text = std::fs::read_to_string(&csv_spec_path).unwrap();
    let mut pq_spec = parse_backtest_run_file_safe(&csv_spec_text).unwrap();
    let csv_data_path = csv_spec_path.parent().unwrap().join(&pq_spec.data.path);

    let dir = tempfile::tempdir().unwrap();
    let catalog_dir = dir.path().join("worker-parquet-catalog");
    import_csv_to_parquet_catalog(&CatalogImportRequest {
        source_csv: csv_data_path,
        catalog_dir: catalog_dir.clone(),
        format: BacktestDataFormat::BarCsv,
        instrument: pq_spec.instrument.clone(),
        bar_interval: pq_spec.data.bar_interval,
        dataset_id: Some("worker-parity-bars".into()),
    })
    .unwrap();

    pq_spec.data = BacktestDataSourceSpec {
        format: BacktestDataFormat::ParquetCatalog,
        path: catalog_dir.to_string_lossy().into_owned(),
        bar_interval: pq_spec.data.bar_interval,
        data_types: vec![CatalogDataFamily::Bar],
        chunk_size: Some(20),
        extra_instruments: Vec::new(),
    };

    let state_dir = dir.path().join("control-state");
    let control = LocalRunControl::in_state_dir(&state_dir);
    control
        .submit_backtest_run(SubmitBacktestCommand {
            idempotency_key: "worker-parquet-bt-1".into(),
            generation: 0,
            spec: pq_spec,
            data_base_dir: Some(dir.path().display().to_string()),
        })
        .unwrap();

    let run = Command::new(bin)
        .args(["run-control-job", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(
        run.status.success(),
        "parquet run-control-job failed: {}",
        String::from_utf8_lossy(&run.stderr)
    );

    let record = control
        .get_run(&RunId("example-btc-backtest-native-bar".into()))
        .unwrap();
    assert_eq!(record.observed_state, RunState::Stopped);
    let outcome = record.backtest_outcome.unwrap();
    assert_eq!(outcome.bars_processed, csv_report.bars_processed);
    assert_eq!(outcome.total_orders, csv_report.total_orders);
    assert_eq!(outcome.fills_observed, csv_report.fills_observed);
    assert_eq!(
        outcome.canonical_result_digest,
        csv_report.canonical_result_digest
    );
}
