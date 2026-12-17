use crate::bootstrap::{prepare_local_public_paper, prepare_local_public_paper_with_transport};
use mountainsea_core::{
    AccountBinding, ClientId, DataClientSpec, DataEnvironment, DataSubscription, ExecutionMode,
    ExecutionSpec, InstrumentId, MarketDataProfile, Product, RunId, RunKind, RunSpec, StrategyRef,
    TradingProfile, Venue,
};
use mountainsea_trading::{DataProxyUrl, DataTransportOptions};

fn paper_spec() -> RunSpec {
    RunSpec {
        schema_version: 1,
        run_id: RunId("paper-btc-local".into()),
        kind: RunKind::Trading,
        trading_profile: TradingProfile::Paper,
        strategy: StrategyRef {
            key: "smoke.exec-tester".into(),
            version: "1.0.0".into(),
        },
        strategy_parameters: mountainsea_core::empty_strategy_parameters(),
        data_clients: vec![DataClientSpec {
            id: ClientId("binance-md".into()),
            venue: Venue::Binance,
            product: Product::UsdM,
            environment: DataEnvironment::Live,
            market_data_profile: MarketDataProfile::PublicStream,
            instruments: vec![InstrumentId("BTCUSDT-PERP.BINANCE".into())],
            subscriptions: vec![DataSubscription::Quotes, DataSubscription::Trades],
            credential_ref: None,
        }],
        execution: ExecutionSpec {
            id: ClientId("binance-paper".into()),
            mode: ExecutionMode::Sandbox,
            venue: Venue::Binance,
            product: Product::UsdM,
            account_binding: AccountBinding("paper:btc".into()),
        },
        risk_profile: "paper-conservative".into(),
        risk_limits: None,
    }
}

#[test]
fn local_paper_prepare_accepts_anonymous_public_sandbox_spec() {
    let prepared = prepare_local_public_paper(paper_spec()).unwrap();
    assert_eq!(prepared.registrations().data_client_ids(), ["binance-md"]);
    assert_eq!(
        prepared.registrations().simulated_execution_client_ids(),
        ["binance-paper"]
    );
}

#[test]
fn local_paper_prepare_rejects_any_data_credential_reference() {
    let mut spec = paper_spec();
    spec.data_clients[0].credential_ref =
        Some(mountainsea_core::SecretRef("must-not-be-read".into()));
    let result = prepare_local_public_paper(spec);
    assert!(result.is_err());
}

#[test]
fn local_paper_prepare_rejects_authenticated_data_profile_without_reading_credentials() {
    let mut spec = paper_spec();
    spec.data_clients[0].market_data_profile = MarketDataProfile::AuthenticatedStream;
    let result = prepare_local_public_paper(spec);
    assert!(result.is_err());
}

#[test]
fn local_paper_prepare_rejects_non_paper_execution_before_registration() {
    let mut spec = paper_spec();
    spec.trading_profile = TradingProfile::Live;
    spec.execution.mode = ExecutionMode::Sandbox;
    let result = prepare_local_public_paper(spec);
    assert!(result.is_err());
}

#[test]
fn local_paper_prepare_accepts_explicit_http_deployment_proxy_without_starting_node() {
    let proxy = DataProxyUrl::parse("http://127.0.0.1:7897").unwrap();
    let prepared = prepare_local_public_paper_with_transport(
        paper_spec(),
        &DataTransportOptions::with_proxy(proxy),
    )
    .unwrap();
    assert_eq!(prepared.registrations().data_client_ids(), ["binance-md"]);
    assert!(!prepared.registrations().is_built());
}
