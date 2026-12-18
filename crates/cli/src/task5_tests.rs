use std::fs;

use crate::{CliError, validate_file, validate_text};

const VALID_PUBLIC_PAPER: &str = r#"
schema_version = 1
run_id = "paper-local"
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
id = "binance-paper"
mode = "sandbox"
venue = "binance"
product = "usd_m"
account_binding = "paper:btc"

[risk]
profile = "paper-default"
"#;

#[test]
fn capabilities_match_the_cli_binary_feature_set() {
    let result = validate_text(VALID_PUBLIC_PAPER);
    #[cfg(feature = "binance-usdm-data")]
    {
        let report = result.unwrap();
        assert!(report.capabilities.contains(&"binance-usdm-public-data"));
        assert!(report.capabilities.contains(&"sandbox-execution"));
        #[cfg(feature = "binance-usdm-exec")]
        assert!(
            report
                .capabilities
                .contains(&"binance-usdm-testnet-demo-execution")
        );
        #[cfg(not(feature = "binance-usdm-exec"))]
        assert!(
            !report
                .capabilities
                .contains(&"binance-usdm-testnet-demo-execution")
        );
        #[cfg(feature = "binance-usdm-live-exec")]
        assert!(report.capabilities.contains(&"binance-usdm-live-execution"));
        #[cfg(not(feature = "binance-usdm-live-exec"))]
        assert!(!report.capabilities.contains(&"binance-usdm-live-execution"));
        assert!(!report.capabilities.contains(&"binance-venue-execution"));
    }
    #[cfg(not(feature = "binance-usdm-data"))]
    assert!(matches!(result, Err(CliError::FeatureUnavailable { .. })));
}

#[test]
fn malformed_toml_does_not_echo_sentinel_values() {
    let input = VALID_PUBLIC_PAPER.replace(
        "run_id = \"paper-local\"",
        "run_id = \"TASK5_SECRET_SENTINEL\"\nunknown_field = \"TASK5_SECRET_SENTINEL\"",
    );
    let error = validate_text(&input).unwrap_err();
    assert!(!error.to_string().contains("TASK5_SECRET_SENTINEL"));
}

#[test]
fn unknown_schema_field_fails_with_safe_path_without_echoing_value() {
    let input = format!("{VALID_PUBLIC_PAPER}\nunknown_secret_field = \"TASK5_SECRET_SENTINEL\"");
    let error = validate_text(&input).unwrap_err();
    assert!(!error.to_string().contains("TASK5_SECRET_SENTINEL"));
    assert!(error.to_string().contains("syntax"));
}

#[test]
fn unknown_schema_version_reports_field_path_without_exposing_input_value() {
    let input = VALID_PUBLIC_PAPER.replace("schema_version = 1", "schema_version = 99");
    let error = validate_text(&input).unwrap_err();
    assert!(error.to_string().contains("schema_version"));
    assert!(!error.to_string().contains("TASK5_SECRET_SENTINEL"));
}

#[test]
fn authenticated_stream_is_rejected_until_a_compiled_authenticated_builder_exists() {
    let input = VALID_PUBLIC_PAPER.replace(
        "market_data_profile = \"public_stream\"",
        "market_data_profile = \"authenticated_stream\"\ncredential_ref = \"opaque-ref\"",
    );
    let error = validate_text(&input).unwrap_err();
    assert!(matches!(error, CliError::DomainValidation { .. }));
    assert!(!error.to_string().contains("opaque-ref"));
}

#[test]
fn toml_syntax_error_does_not_echo_source_text_or_secret_sentinel() {
    let malformed = format!("{VALID_PUBLIC_PAPER}\ninvalid = \"TASK5_SECRET_SENTINEL");
    let error = validate_text(&malformed).unwrap_err();
    assert!(!error.to_string().contains("TASK5_SECRET_SENTINEL"));
    assert!(error.to_string().contains("line"));
    assert!(!matches!(error, CliError::TomlSyntax { line: 1, .. }));
}

#[test]
fn file_validation_reads_only_the_explicit_path_and_reports_static_only() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("paper.toml");
    fs::write(&path, VALID_PUBLIC_PAPER).unwrap();
    let result = validate_file(&path);
    #[cfg(feature = "binance-usdm-data")]
    let report = result.unwrap();
    #[cfg(not(feature = "binance-usdm-data"))]
    assert!(matches!(result, Err(CliError::FeatureUnavailable { .. })));
    #[cfg(not(feature = "binance-usdm-data"))]
    return;
    #[cfg(feature = "binance-usdm-data")]
    {
        assert!(report.static_only);
        assert!(
            report
                .notice
                .contains("credentials, network, accounts and readiness were not checked")
        );
    }
}

#[test]
fn missing_file_error_does_not_disclose_full_local_path() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory
        .path()
        .join("private-secret-path-do-not-show.toml");
    let error = validate_file(&path).unwrap_err();
    assert!(
        !error
            .to_string()
            .contains("private-secret-path-do-not-show")
    );
}

#[test]
fn oversized_configuration_is_rejected_before_parsing() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("oversized.toml");
    fs::write(&path, vec![b' '; 1024 * 1024 + 1]).unwrap();
    let error = validate_file(&path).unwrap_err();
    assert!(matches!(error, CliError::ConfigTooLarge { .. }));
}

#[test]
fn venue_testnet_and_live_configs_report_exact_missing_execution_feature_without_echoing_refs() {
    let testnet = r#"
schema_version = 1
run_id = "paper-testnet"
trading_profile = "paper"

[strategy]
key = "native.bar-ema"
version = "1.0.0"

[[clients.data]]
id = "binance-md"
venue = "binance"
product = "usd_m"
environment = "testnet"
instruments = ["BTCUSDT-PERP.BINANCE"]
subscriptions = ["quotes"]

[clients.execution]
id = "binance-exec"
mode = "venue"
venue = "binance"
product = "usd_m"
environment = "testnet"
account_binding = "testnet:btc-sim"
credential_ref = "REF_SENTINEL_TESTNET"

[risk]
profile = "paper-conservative"
"#;
    let result = validate_text(testnet);
    #[cfg(feature = "binance-usdm-exec")]
    {
        let report = result.unwrap();
        assert!(report.static_only);
        assert!(
            report
                .capabilities
                .contains(&"binance-usdm-testnet-demo-execution")
        );
        #[cfg(feature = "binance-usdm-live-exec")]
        assert!(report.capabilities.contains(&"binance-usdm-live-execution"));
        #[cfg(not(feature = "binance-usdm-live-exec"))]
        assert!(!report.capabilities.contains(&"binance-usdm-live-execution"));
        let example_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../examples/binance-usdm-btc-testnet-demo.toml");
        let example_report = validate_file(&example_path).unwrap();
        assert!(example_report.static_only);
    }
    #[cfg(all(feature = "binance-usdm-data", not(feature = "binance-usdm-exec")))]
    {
        let err = result.unwrap_err();
        assert_eq!(
            err,
            CliError::FeatureUnavailable {
                capability: "Binance USD-M Testnet/Demo execution",
                required_feature: "binance-usdm-exec",
            }
        );
        assert!(!err.to_string().contains("REF_SENTINEL_TESTNET"));
    }
    #[cfg(not(feature = "binance-usdm-data"))]
    {
        let err = result.unwrap_err();
        assert_eq!(
            err,
            CliError::FeatureUnavailable {
                capability: "Binance USD-M public data",
                required_feature: "binance-usdm-data",
            }
        );
        assert!(!err.to_string().contains("REF_SENTINEL_TESTNET"));
    }

    let live = r#"
schema_version = 1
run_id = "live-prod"
trading_profile = "live"

[strategy]
key = "native.bar-ema"
version = "1.0.0"

[[clients.data]]
id = "binance-md"
venue = "binance"
product = "usd_m"
environment = "live"
instruments = ["BTCUSDT-PERP.BINANCE"]
subscriptions = ["quotes"]

[clients.execution]
id = "binance-exec"
mode = "venue"
venue = "binance"
product = "usd_m"
environment = "live"
account_binding = "live:btc-main"
credential_ref = "REF_SENTINEL_LIVE"
live_approval_ref = "APPROVAL_SENTINEL_LIVE"

[risk]
profile = "live-strict"

[risk.limits]
max_order_notional_usdt = "500.00"
max_position_notional_usdt = "1000.00"
max_daily_loss_usdt = "100.00"
max_orders_per_minute = 10
"#;
    let live_example_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/binance-usdm-btc-live.example.toml");
    let live_result = validate_text(live);
    let live_example_result = validate_file(&live_example_path);
    #[cfg(feature = "binance-usdm-live-exec")]
    {
        let report = live_result.unwrap();
        assert_eq!(report.profile, "live");
        assert!(report.static_only);
        assert!(report.capabilities.contains(&"binance-usdm-live-execution"));

        let example_report = live_example_result.unwrap();
        assert_eq!(example_report.profile, "live");
        assert!(example_report.static_only);
        assert!(
            example_report
                .capabilities
                .contains(&"binance-usdm-live-execution")
        );
    }
    #[cfg(all(feature = "binance-usdm-data", not(feature = "binance-usdm-live-exec")))]
    {
        let live_err = live_result.unwrap_err();
        assert_eq!(
            live_err,
            CliError::FeatureUnavailable {
                capability: "Binance USD-M Live execution",
                required_feature: "binance-usdm-live-exec",
            }
        );
        assert!(!live_err.to_string().contains("REF_SENTINEL_LIVE"));
        assert!(!live_err.to_string().contains("APPROVAL_SENTINEL_LIVE"));
        assert_eq!(
            live_example_result.unwrap_err(),
            CliError::FeatureUnavailable {
                capability: "Binance USD-M Live execution",
                required_feature: "binance-usdm-live-exec",
            }
        );
    }
    #[cfg(not(feature = "binance-usdm-data"))]
    {
        let live_err = live_result.unwrap_err();
        assert_eq!(
            live_err,
            CliError::FeatureUnavailable {
                capability: "Binance USD-M public data",
                required_feature: "binance-usdm-data",
            }
        );
        assert!(!live_err.to_string().contains("REF_SENTINEL_LIVE"));
        assert!(!live_err.to_string().contains("APPROVAL_SENTINEL_LIVE"));
        assert_eq!(
            live_example_result.unwrap_err(),
            CliError::FeatureUnavailable {
                capability: "Binance USD-M public data",
                required_feature: "binance-usdm-data",
            }
        );
    }
}
