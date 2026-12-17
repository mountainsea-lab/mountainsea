use super::*;
use mountainsea_core::{RunId, RunKind, RunSpec, StrategyRef, TradingProfile};
use serde_json::json;

fn run_spec(strategy: StrategyRef) -> RunSpec {
    RunSpec {
        schema_version: 1,
        run_id: RunId("run-1".into()),
        kind: RunKind::Trading,
        trading_profile: TradingProfile::Paper,
        strategy,
        strategy_parameters: mountainsea_core::empty_strategy_parameters(),
        data_clients: Vec::new(),
        execution: mountainsea_core::ExecutionSpec {
            id: mountainsea_core::ClientId("paper".into()),
            mode: mountainsea_core::ExecutionMode::Sandbox,
            venue: mountainsea_core::Venue::Binance,
            product: mountainsea_core::Product::UsdM,
            account_binding: mountainsea_core::AccountBinding("paper:btc".into()),
        },
        risk_profile: "paper-conservative".into(),
        risk_limits: None,
    }
}

#[test]
fn static_registry_resolves_the_versioned_smoke_strategy_without_parameters() {
    let strategy = static_strategy("smoke.exec-tester", "1.0.0").unwrap();
    assert_eq!(strategy.descriptor().reference.key, "smoke.exec-tester");
    assert_eq!(strategy.descriptor().reference.version, "1.0.0");
    assert!(strategy.validate_parameters(&json!({})).is_ok());
    assert!(
        strategy
            .validate_parameters(&json!({"instrument_id": "BTCUSDT-PERP.BINANCE"}))
            .is_err()
    );
}

#[test]
fn static_registry_rejects_unknown_strategy_versions() {
    assert!(matches!(
        static_strategy("smoke.exec-tester", "2.0.0"),
        Err(StrategyError::IncompatibleRun(_))
    ));
}

#[test]
fn smoke_strategy_configuration_requires_matching_run_reference() {
    let mut strategy = static_strategy("smoke.exec-tester", "1.0.0").unwrap();
    let run = run_spec(StrategyRef {
        key: "other".into(),
        version: "1.0.0".into(),
    });
    assert!(matches!(
        strategy.configure(&run, json!({})),
        Err(StrategyError::IncompatibleRun(_))
    ));
}
