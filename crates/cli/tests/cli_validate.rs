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
