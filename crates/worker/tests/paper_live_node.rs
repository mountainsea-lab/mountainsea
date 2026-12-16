use mountainsea_core::{
    AccountBinding, ClientId, DataClientSpec, DataEnvironment, DataSubscription, ExecutionMode,
    ExecutionSpec, InstrumentId, MarketDataProfile, Product, RunId, RunKind, RunSpec, StrategyRef,
    TradingProfile, Venue,
};
use mountainsea_worker::bootstrap::{LocalPaperPrepareError, prepare_local_public_paper};

fn public_paper_spec() -> RunSpec {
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
    }
}

#[test]
fn prepare_exposes_only_public_data_and_simulated_execution_identities() {
    let prepared = prepare_local_public_paper(public_paper_spec()).unwrap();
    assert_eq!(prepared.registrations().data_client_ids(), ["binance-md"]);
    assert_eq!(
        prepared.registrations().simulated_execution_client_ids(),
        ["binance-paper"]
    );
    assert_eq!(prepared.spec().trading_profile, TradingProfile::Paper);
    assert_eq!(prepared.spec().execution.mode, ExecutionMode::Sandbox);
}

#[test]
fn rejects_credential_references_without_echoing_the_reference() {
    let sentinel = "secret-reference-must-not-appear";
    let mut spec = public_paper_spec();
    spec.data_clients[0].credential_ref = Some(mountainsea_core::SecretRef(sentinel.into()));

    let error = prepare_local_public_paper(spec)
        .err()
        .expect("credential reference must be rejected");
    assert_eq!(error, LocalPaperPrepareError::CredentialsNotAllowed);
    assert!(!error.to_string().contains(sentinel));
    assert!(!format!("{error:?}").contains(sentinel));
}

#[test]
fn rejects_authenticated_profile_before_building_registrations() {
    let mut spec = public_paper_spec();
    spec.data_clients[0].market_data_profile = MarketDataProfile::AuthenticatedStream;
    assert_eq!(
        prepare_local_public_paper(spec)
            .err()
            .expect("profile must be rejected"),
        LocalPaperPrepareError::CredentialsNotAllowed
    );
}

#[test]
fn rejects_non_paper_and_non_sandbox_profiles_before_node_construction() {
    let mut live_profile = public_paper_spec();
    live_profile.trading_profile = TradingProfile::Live;
    assert_eq!(
        prepare_local_public_paper(live_profile)
            .err()
            .expect("profile must be rejected"),
        LocalPaperPrepareError::UnsupportedProfile
    );

    let mut non_sandbox_profile = public_paper_spec();
    non_sandbox_profile.trading_profile = TradingProfile::Paper;
    non_sandbox_profile.kind = RunKind::Backtest;
    assert_eq!(
        prepare_local_public_paper(non_sandbox_profile)
            .err()
            .expect("non-paper run kind must be rejected"),
        LocalPaperPrepareError::UnsupportedProfile
    );
}

#[test]
fn rejects_non_trading_runs_before_node_construction() {
    let mut backtest = public_paper_spec();
    backtest.kind = RunKind::Backtest;
    assert_eq!(
        prepare_local_public_paper(backtest)
            .err()
            .expect("non-trading run must be rejected"),
        LocalPaperPrepareError::UnsupportedProfile
    );
}
