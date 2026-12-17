use crate::{WorkerRole, bootstrap::prepare_paper_worker, secrets::*};
use mountainsea_core::{
    AccountBinding, ClientId, DataClientSpec, DataEnvironment, DataSubscription, ExecutionMode,
    ExecutionSpec, InstrumentId, MarketDataProfile, Product, RunId, RunKind, RunSpec, StrategyRef,
    TradingProfile, Venue,
};
use std::{
    sync::Mutex,
    time::{Duration, Instant},
};

struct NoSecretProvider(Mutex<usize>);
impl SecretProvider for NoSecretProvider {
    fn resolve(&self, _request: SecretRequest) -> Result<SecretLease, SecretError> {
        *self.0.lock().unwrap() += 1;
        Err(SecretError::ProviderUnavailable { retryable: false })
    }
}

fn paper_spec() -> RunSpec {
    RunSpec {
        schema_version: 1,
        run_id: RunId("paper-btc".into()),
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

fn authorization() -> WorkerAuthorizationContext {
    WorkerAuthorizationContext {
        run_id: RunId("paper-btc".into()),
        profile: TradingProfile::Paper,
        deadline: Instant::now() + Duration::from_secs(60),
        client_authorizations: vec![],
    }
}

#[test]
fn anonymous_paper_bootstrap_holds_static_registration_without_starting_node_or_resolving_secrets()
{
    let spec = paper_spec();
    let hash = mountainsea_core::config::canonical_spec_hash(&spec);
    let provider = NoSecretProvider(Mutex::new(0));
    let bootstrap = prepare_paper_worker(
        spec,
        8,
        Instant::now() + Duration::from_secs(60),
        RunFence {
            generation: 8,
            spec_hash: hash,
        },
        authorization(),
        &provider,
    )
    .unwrap();
    assert_eq!(bootstrap.role(), WorkerRole::Trading);
    assert_eq!(bootstrap.registrations().data_client_ids(), ["binance-md"]);
    assert_eq!(
        bootstrap.registrations().simulated_execution_client_ids(),
        ["binance-paper"]
    );
    assert_eq!(*provider.0.lock().unwrap(), 0);
}

#[test]
fn stale_generation_stops_before_factory_build_or_secret_resolution() {
    let spec = paper_spec();
    let hash = mountainsea_core::config::canonical_spec_hash(&spec);
    let provider = NoSecretProvider(Mutex::new(0));
    let result = prepare_paper_worker(
        spec,
        8,
        Instant::now() + Duration::from_secs(60),
        RunFence {
            generation: 7,
            spec_hash: hash,
        },
        authorization(),
        &provider,
    );
    assert!(matches!(result, Err(SecretError::StaleGeneration)));
    assert_eq!(*provider.0.lock().unwrap(), 0);
}
