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

const TESTNET_VENUE_TOML: &str = r#"
schema_version = 1
run_id = "paper-btc-testnet"
trading_profile = "paper"

[strategy]
key = "native.bar-ema"
version = "1.0.0"

[[clients.data]]
id = "binance-testnet-md"
venue = "binance"
product = "usd_m"
environment = "testnet"
instruments = ["BTCUSDT-PERP.BINANCE"]
subscriptions = ["quotes", "bars:1m"]

[clients.execution]
id = "binance-testnet-exec"
mode = "venue"
venue = "binance"
product = "usd_m"
environment = "testnet"
account_binding = "testnet:btc-sim"
credential_ref = "secret:binance:testnet:btc-sim"
oms_mode = "netting"
margin_mode = "cross"
default_leverage = 5
on_stop_policy = "cancel_open_orders"

[clients.execution.reconciliation]
enabled = true
lookback_mins = 60
open_check_interval_secs = 10
position_check_interval_secs = 30

[risk]
profile = "paper-conservative"
"#;

const LIVE_VENUE_TOML: &str = r#"
schema_version = 1
run_id = "live-btc-prod"
trading_profile = "live"

[strategy]
key = "native.bar-ema"
version = "1.0.0"

[[clients.data]]
id = "binance-live-md"
venue = "binance"
product = "usd_m"
environment = "live"
instruments = ["BTCUSDT-PERP.BINANCE"]
subscriptions = ["quotes", "bars:1m"]

[clients.execution]
id = "binance-live-exec"
mode = "venue"
venue = "binance"
product = "usd_m"
environment = "live"
account_binding = "live:btc-main"
credential_ref = "secret:binance:live:btc-main"
live_approval_ref = "approval:live-2026-001"
oms_mode = "hedging"
margin_mode = "isolated"
default_leverage = 3
on_stop_policy = "cancel_open_orders"

[risk]
profile = "live-strict"

[risk.limits]
max_order_notional_usdt = "500.00"
max_position_notional_usdt = "1000.00"
max_daily_loss_usdt = "100.00"
max_orders_per_minute = 10
allowed_sides = "both"
"#;

#[test]
fn parses_and_validates_testnet_demo_and_live_venue_execution_matrix() {
    use crate::{
        DataEnvironment, ExecutionEnvironment, ExecutionMarginMode, ExecutionOmsMode,
        StopExecutionPolicy,
    };

    // 1. Testnet simulated venue execution
    let testnet = parse_local_run_file(TESTNET_VENUE_TOML).unwrap();
    assert_eq!(testnet.trading_profile, TradingProfile::Paper);
    assert_eq!(testnet.execution.mode, ExecutionMode::Venue);
    assert_eq!(
        testnet.execution.environment,
        Some(ExecutionEnvironment::Testnet)
    );
    assert_eq!(
        testnet.data_clients[0].environment,
        DataEnvironment::Testnet
    );
    assert_eq!(testnet.execution.oms_mode, Some(ExecutionOmsMode::Netting));
    assert_eq!(
        testnet.execution.margin_mode,
        Some(ExecutionMarginMode::Cross)
    );
    assert_eq!(testnet.execution.default_leverage, Some(5));
    assert_eq!(
        testnet.execution.on_stop_policy,
        Some(StopExecutionPolicy::CancelOpenOrders)
    );
    assert!(testnet.execution.effective_use_ws_trading());

    // 2. Demo simulated venue execution defaults use_ws_trading to false
    let demo_toml = TESTNET_VENUE_TOML.replace("testnet", "demo");
    let demo = parse_local_run_file(&demo_toml).unwrap();
    assert_eq!(demo.execution.environment, Some(ExecutionEnvironment::Demo));
    assert_eq!(demo.data_clients[0].environment, DataEnvironment::Demo);
    assert!(!demo.execution.effective_use_ws_trading());
    assert_ne!(canonical_spec_hash(&testnet), canonical_spec_hash(&demo));

    // 3. Live venue execution with approval + mandatory hard limits
    let live = parse_local_run_file(LIVE_VENUE_TOML).unwrap();
    assert_eq!(live.trading_profile, TradingProfile::Live);
    assert_eq!(live.execution.mode, ExecutionMode::Venue);
    assert_eq!(live.execution.environment, Some(ExecutionEnvironment::Live));
    assert_eq!(
        live.execution
            .live_approval_ref
            .as_ref()
            .map(|r| r.0.as_str()),
        Some("approval:live-2026-001")
    );
    assert!(live.execution.effective_use_ws_trading());

    // 4. Sandbox spec serializes without venue-only fields (preserves canonical JSON stability)
    let sandbox = parse_local_run_file(PAPER_TOML).unwrap();
    let sandbox_json = serde_json::to_string(&sandbox.execution).unwrap();
    assert!(!sandbox_json.contains("environment"));
    assert!(!sandbox_json.contains("credential_ref"));
    assert!(!sandbox_json.contains("live_approval_ref"));
}

#[test]
fn rejects_invalid_multi_environment_execution_combinations() {
    // Sandbox must reject venue-only fields and non-live data environment.
    let sandbox_with_cred = format!("{PAPER_TOML}\n").replace(
        "account_binding = \"paper:btc\"",
        "account_binding = \"paper:btc\"\ncredential_ref = \"secret:forbidden\"",
    );
    assert!(matches!(
        parse_local_run_file(&sandbox_with_cred),
        Err(ConfigError::UnsupportedProfileCombination { .. })
    ));

    let sandbox_testnet_data =
        PAPER_TOML.replace("environment = \"live\"", "environment = \"testnet\"");
    assert!(matches!(
        parse_local_run_file(&sandbox_testnet_data),
        Err(ConfigError::UnsupportedProfileCombination { .. })
    ));

    // Paper venue must reject live environment, missing credential_ref, live_approval_ref,
    // mismatched data/exec environment, disabled reconciliation, and out-of-range leverage.
    let paper_venue_live_env =
        TESTNET_VENUE_TOML.replace("environment = \"testnet\"", "environment = \"live\"");
    assert!(matches!(
        parse_local_run_file(&paper_venue_live_env),
        Err(ConfigError::UnsupportedProfileCombination { .. })
    ));

    let paper_venue_no_cred =
        TESTNET_VENUE_TOML.replace("credential_ref = \"secret:binance:testnet:btc-sim\"\n", "");
    assert!(matches!(
        parse_local_run_file(&paper_venue_no_cred),
        Err(ConfigError::UnsupportedProfileCombination { .. })
    ));

    let paper_venue_env_mismatch =
        TESTNET_VENUE_TOML.replacen("environment = \"testnet\"", "environment = \"demo\"", 1);
    assert!(matches!(
        parse_local_run_file(&paper_venue_env_mismatch),
        Err(ConfigError::UnsupportedProfileCombination { .. })
    ));

    let paper_venue_with_approval = TESTNET_VENUE_TOML.replace(
        "default_leverage = 5",
        "default_leverage = 5\nlive_approval_ref = \"approval:not-for-paper\"",
    );
    assert!(matches!(
        parse_local_run_file(&paper_venue_with_approval),
        Err(ConfigError::UnsupportedProfileCombination { .. })
    ));

    let paper_venue_rec_disabled = TESTNET_VENUE_TOML.replace("enabled = true", "enabled = false");
    assert!(matches!(
        parse_local_run_file(&paper_venue_rec_disabled),
        Err(ConfigError::UnsupportedProfileCombination { .. })
    ));

    let paper_venue_bad_leverage =
        TESTNET_VENUE_TOML.replace("default_leverage = 5", "default_leverage = 150");
    assert!(matches!(
        parse_local_run_file(&paper_venue_bad_leverage),
        Err(ConfigError::UnsupportedProfileCombination { .. })
    ));

    // Live venue must reject missing approval, missing credential_ref, testnet env, or incomplete
    // mandatory risk limits.
    let live_no_approval =
        LIVE_VENUE_TOML.replace("live_approval_ref = \"approval:live-2026-001\"\n", "");
    assert!(matches!(
        parse_local_run_file(&live_no_approval),
        Err(ConfigError::UnsupportedProfileCombination { .. })
    ));

    let live_missing_daily_loss = LIVE_VENUE_TOML.replace("max_daily_loss_usdt = \"100.00\"\n", "");
    assert!(matches!(
        parse_local_run_file(&live_missing_daily_loss),
        Err(ConfigError::UnsupportedProfileCombination { .. })
    ));

    let live_testnet_env =
        LIVE_VENUE_TOML.replace("environment = \"live\"", "environment = \"testnet\"");
    assert!(matches!(
        parse_local_run_file(&live_testnet_env),
        Err(ConfigError::UnsupportedProfileCombination { .. })
    ));
}

const POLYMARKET_PAPER_TOML: &str = r#"
schema_version = 1
run_id = "paper-polymarket-smoke"
trading_profile = "paper"

[strategy]
key = "smoke.exec-tester"
version = "1.0.0"

[[clients.data]]
id = "polymarket-md"
venue = "polymarket"
product = "prediction"
environment = "live"
instruments = ["0x7ad403c3508f8e3912940fd1a913f227591145ca0614074208e0b962d5fcc422-16040015440196279900485035793550429453516625694844857319147506590755961451627.POLYMARKET"]
subscriptions = ["quotes", "trades", "book_deltas"]

[clients.data.polymarket_discovery]
event_slugs = ["presidential-election-winner-2028"]
market_slugs = ["will-jd-vance-win-the-2028-us-presidential-election"]
series_ids = [10192]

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

#[test]
fn parses_polymarket_paper_toml_and_normalizes_discovery_for_spec_hash() {
    use crate::{DataSubscription, Product, Venue};

    let spec = parse_local_run_file(POLYMARKET_PAPER_TOML).unwrap();
    assert_eq!(spec.data_clients[0].venue, Venue::Polymarket);
    assert_eq!(spec.data_clients[0].product, Product::Prediction);
    assert_eq!(spec.execution.venue, Venue::Polymarket);
    assert_eq!(spec.execution.product, Product::Prediction);
    assert!(
        spec.data_clients[0]
            .subscriptions
            .contains(&DataSubscription::BookDeltas)
    );
    let discovery = spec.data_clients[0]
        .polymarket_discovery
        .as_ref()
        .expect("discovery parsed");
    assert_eq!(discovery.event_slugs, ["presidential-election-winner-2028"]);
    assert_eq!(discovery.updown.as_ref().unwrap().assets, ["btc", "eth"]);

    // Order-insensitive hashing for discovery assets/slugs/subscriptions.
    let mut reordered = spec.clone();
    reordered.data_clients[0].subscriptions.reverse();
    let disc = reordered.data_clients[0]
        .polymarket_discovery
        .as_mut()
        .unwrap();
    disc.updown.as_mut().unwrap().assets = vec!["ETH".into(), "BTC".into()];
    assert_eq!(canonical_spec_hash(&spec), canonical_spec_hash(&reordered));

    // Existing Binance Paper spec omits `polymarket_discovery` in canonical JSON.
    let binance = parse_local_run_file(PAPER_TOML).unwrap();
    let binance_json = serde_json::to_string(&binance.data_clients[0]).unwrap();
    assert!(!binance_json.contains("polymarket_discovery"));

    // Pure rolling Up/Down discovery with omitted `instruments` is valid in core domain model.
    let pure_discovery_toml = r#"
schema_version = 1
run_id = "paper-polymarket-updown"
trading_profile = "paper"

[strategy]
key = "smoke.exec-tester"
version = "1.0.0"

[[clients.data]]
id = "polymarket-md"
venue = "polymarket"
product = "prediction"
environment = "live"
subscriptions = ["quotes", "book_deltas"]

[clients.data.polymarket_discovery.updown]
assets = ["btc"]
interval_mins = 15
periods = 2

[clients.execution]
id = "polymarket-paper"
mode = "sandbox"
venue = "polymarket"
product = "prediction"
account_binding = "paper:polymarket"

[risk]
profile = "paper-conservative"
"#;
    let pure = parse_local_run_file(pure_discovery_toml).unwrap();
    assert!(pure.data_clients[0].instruments.is_empty());
    assert!(pure.data_clients[0].polymarket_discovery.is_some());
}

#[test]
fn rejects_invalid_polymarket_configurations() {
    // 1. Bars are unsupported on Polymarket.
    let with_bars = POLYMARKET_PAPER_TOML.replace(
        "subscriptions = [\"quotes\", \"trades\", \"book_deltas\"]",
        "subscriptions = [\"quotes\", \"bars:5m\"]",
    );
    assert!(matches!(
        parse_local_run_file(&with_bars),
        Err(ConfigError::UnsupportedProfileCombination { path, .. })
            if path == "clients.data.subscriptions"
    ));

    // 2. Non-canonical instrument ID rejected.
    let bad_instrument = POLYMARKET_PAPER_TOML.replace(
        "0x7ad403c3508f8e3912940fd1a913f227591145ca0614074208e0b962d5fcc422-16040015440196279900485035793550429453516625694844857319147506590755961451627.POLYMARKET",
        "BTCUSDT-PERP.POLYMARKET",
    );
    assert!(matches!(
        parse_local_run_file(&bad_instrument),
        Err(ConfigError::UnsupportedProfileCombination { path, .. })
            if path == "clients.data.instruments"
    ));

    // 3. Testnet/Demo not supported on Polymarket (neither data nor Paper Venue).
    let testnet_data =
        POLYMARKET_PAPER_TOML.replace("environment = \"live\"", "environment = \"testnet\"");
    assert!(matches!(
        parse_local_run_file(&testnet_data),
        Err(ConfigError::UnsupportedProfileCombination { .. })
    ));

    // 4. Polymarket Paper Venue mode is rejected (no official Testnet/Demo CLOB).
    let paper_venue = POLYMARKET_PAPER_TOML.replace(
        "mode = \"sandbox\"",
        "mode = \"venue\"\nenvironment = \"testnet\"\ncredential_ref = \"secret:pm:test\"",
    );
    assert!(matches!(
        parse_local_run_file(&paper_venue),
        Err(ConfigError::UnsupportedProfileCombination { .. })
    ));

    // 5. Polymarket with empty instruments and no discovery rejected (never unscoped load_all).
    let unscoped = r#"
schema_version = 1
run_id = "paper-pm-unscoped"
trading_profile = "paper"
[strategy]
key = "smoke.exec-tester"
version = "1.0.0"
[[clients.data]]
id = "polymarket-md"
venue = "polymarket"
product = "prediction"
environment = "live"
instruments = []
subscriptions = ["quotes"]
[clients.execution]
id = "polymarket-paper"
mode = "sandbox"
venue = "polymarket"
product = "prediction"
account_binding = "paper:polymarket"
[risk]
profile = "paper-conservative"
"#;
    assert!(matches!(
        parse_local_run_file(unscoped),
        Err(ConfigError::UnsupportedProfileCombination { path, .. }) if path == "clients.data"
    ));

    // 6. Binance rejects polymarket_discovery.
    let binance_with_pm_disc =
        format!("{PAPER_TOML}\n[clients.data.polymarket_discovery]\nevent_slugs = [\"bad\"]\n");
    assert!(parse_local_run_file(&binance_with_pm_disc).is_err());

    // 7. Polymarket Live rejects futures-only default_leverage / margin_mode / hedging.
    let pm_live_with_leverage = r#"
schema_version = 1
run_id = "live-pm-bad-lev"
trading_profile = "live"
[strategy]
key = "smoke.exec-tester"
version = "1.0.0"
[[clients.data]]
id = "polymarket-md"
venue = "polymarket"
product = "prediction"
environment = "live"
instruments = ["0x7ad403c3508f8e3912940fd1a913f227591145ca0614074208e0b962d5fcc422-16040015440196279900485035793550429453516625694844857319147506590755961451627.POLYMARKET"]
subscriptions = ["quotes"]
[clients.execution]
id = "polymarket-live"
mode = "venue"
venue = "polymarket"
product = "prediction"
environment = "live"
account_binding = "live:polymarket-main"
credential_ref = "secret:polymarket:live:main"
live_approval_ref = "approval:pm-001"
default_leverage = 2
[risk]
profile = "live-strict"
[risk.limits]
max_order_notional_usdt = "50.00"
max_position_notional_usdt = "200.00"
max_daily_loss_usdt = "50.00"
max_orders_per_minute = 5
"#;
    assert!(matches!(
        parse_local_run_file(pm_live_with_leverage),
        Err(ConfigError::UnsupportedProfileCombination { path, .. })
            if path == "clients.execution.default_leverage"
    ));

    // 8. Duplicate or invalid updown assets/interval rejected.
    let bad_updown = POLYMARKET_PAPER_TOML.replace("interval_mins = 5", "interval_mins = 0");
    assert!(matches!(
        parse_local_run_file(&bad_updown),
        Err(ConfigError::UnsupportedProfileCombination { path, .. })
            if path == "clients.data.polymarket_discovery.updown.interval_mins"
    ));
}
