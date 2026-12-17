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

#[test]
fn risk_limits_validate_merge_presets_and_affect_spec_hash() {
    use crate::{AllowedSides, RiskLimitsSpec, resolve_risk_limits};

    let base = parse_local_run_file(PAPER_TOML).unwrap();
    assert!(base.risk_limits.is_none());

    let preset = resolve_risk_limits("paper-conservative", None);
    assert_eq!(preset.max_order_notional_usdt.as_deref(), Some("5000.00"));
    assert_eq!(preset.max_daily_loss_usdt.as_deref(), Some("1000.00"));
    assert_eq!(preset.max_orders_per_minute, Some(30));
    assert_eq!(preset.effective_allowed_sides(), AllowedSides::Both);

    let with_limits_toml = format!(
        "{PAPER_TOML}\n[risk.limits]\nmax_order_notional_usdt = \"750.00\"\nmax_position_notional_usdt = \"1500.00\"\nmax_daily_loss_usdt = \"150.00\"\nmax_orders_per_minute = 12\nallowed_sides = \"long_only\"\n"
    );
    let limited = parse_local_run_file(&with_limits_toml).unwrap();
    assert_ne!(canonical_spec_hash(&base), canonical_spec_hash(&limited));
    let merged = resolve_risk_limits(&limited.risk_profile, limited.risk_limits.as_ref());
    assert_eq!(merged.max_order_notional_usdt.as_deref(), Some("750.00"));
    assert_eq!(
        merged.max_position_notional_usdt.as_deref(),
        Some("1500.00")
    );
    assert_eq!(merged.max_daily_loss_usdt.as_deref(), Some("150.00"));
    assert_eq!(merged.max_orders_per_minute, Some(12));
    assert_eq!(merged.effective_allowed_sides(), AllowedSides::LongOnly);

    // Zero / negative / invalid risk limits must fail static validation.
    let zero_notional = format!("{PAPER_TOML}\n[risk.limits]\nmax_order_notional_usdt = \"0\"\n");
    assert!(parse_local_run_file(&zero_notional).is_err());

    let negative_loss = format!("{PAPER_TOML}\n[risk.limits]\nmax_daily_loss_usdt = \"-10\"\n");
    assert!(parse_local_run_file(&negative_loss).is_err());

    let zero_rate = format!("{PAPER_TOML}\n[risk.limits]\nmax_orders_per_minute = 0\n");
    assert!(parse_local_run_file(&zero_rate).is_err());

    let empty_override = RiskLimitsSpec::default();
    assert!(empty_override.is_empty());
}
