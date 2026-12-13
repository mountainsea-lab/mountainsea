use super::*;
use crate::{ExecutionMode, TradingProfile};

const PAPER_TOML: &str = r#"
schema_version = 1
run_id = "paper-btc"
trading_profile = "paper"

[strategy]
key = "smoke.exec-tester"
version = "1.0.0"

[clients]
[[clients.data]]
id = "binance-md"
venue = "binance"
product = "usd_m"
environment = "live"
instruments = ["BTCUSDT-PERP.BINANCE"]
subscriptions = ["quotes", "trades"]

[clients.execution]
id = "binance-paper"
mode = "sandbox"
venue = "binance"
product = "usd_m"
account_binding = "paper:btc"

[risk]
profile = "paper-conservative"
"#;

#[test]
fn parses_paper_toml_into_typed_spec() {
    let spec = parse_local_run_file(PAPER_TOML).unwrap();
    assert_eq!(spec.run_id.0, "paper-btc");
    assert_eq!(spec.trading_profile, TradingProfile::Paper);
    assert_eq!(
        spec.data_clients[0].instruments[0].0,
        "BTCUSDT-PERP.BINANCE"
    );
    assert_eq!(spec.execution.mode, ExecutionMode::Sandbox);
}

#[test]
fn rejects_unknown_schema_version() {
    let toml = PAPER_TOML.replace("schema_version = 1", "schema_version = 9");
    assert!(matches!(
        parse_local_run_file(&toml),
        Err(ConfigError::UnsupportedSchemaVersion(9))
    ));
}

#[test]
fn rejects_live_profile_until_live_runtime_is_implemented() {
    let toml = PAPER_TOML.replace("trading_profile = \"paper\"", "trading_profile = \"live\"");
    assert!(matches!(
        parse_local_run_file(&toml),
        Err(ConfigError::UnsupportedProfileCombination { .. })
    ));
}

#[test]
fn rejects_duplicate_client_ids() {
    let toml = PAPER_TOML.replace("id = \"binance-paper\"", "id = \"binance-md\"");
    assert!(matches!(
        parse_local_run_file(&toml),
        Err(ConfigError::DuplicateClientId(_))
    ));
}

#[test]
fn rejects_cross_venue_or_product_routes() {
    let toml = PAPER_TOML.replace(
        "product = \"usd_m\"\naccount_binding",
        "product = \"spot\"\naccount_binding",
    );
    assert!(matches!(
        parse_local_run_file(&toml),
        Err(ConfigError::UnsupportedProfileCombination { .. })
    ));
}

#[test]
fn public_market_data_does_not_accept_a_credential_reference() {
    let toml = PAPER_TOML.replace(
        "subscriptions = [\"quotes\", \"trades\"]",
        "subscriptions = [\"quotes\"]\ncredential_ref = \"secret:should-not-be-public\"",
    );
    assert!(matches!(
        parse_local_run_file(&toml),
        Err(ConfigError::UnsupportedProfileCombination { .. })
    ));
}

#[test]
fn rejects_unknown_fields() {
    let toml = PAPER_TOML.replace(
        "version = \"1.0.0\"",
        "version = \"1.0.0\"\nprovider_uri = \"https://invalid\"",
    );
    assert!(parse_local_run_file(&toml).is_err());
}

#[test]
fn syntax_error_does_not_include_untrusted_source_values() {
    let malformed = format!("{PAPER_TOML}\ninvalid = \"CORE_SECRET_SENTINEL");
    let error = parse_local_run_file(&malformed).unwrap_err();
    assert!(!error.to_string().contains("CORE_SECRET_SENTINEL"));
}

#[test]
fn canonical_hash_is_order_independent_but_sensitive_to_semantic_fields() {
    let mut first = parse_local_run_file(PAPER_TOML).unwrap();
    let mut second = first.clone();
    second.data_clients[0].instruments.reverse();
    second.data_clients[0].subscriptions.reverse();
    assert_eq!(canonical_spec_hash(&first), canonical_spec_hash(&second));
    first.risk_profile = "paper-more-conservative".into();
    assert_ne!(canonical_spec_hash(&first), canonical_spec_hash(&second));
}
