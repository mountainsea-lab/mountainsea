use crate::{
    WorkerRole,
    bootstrap::{prepare_paper_worker, prepare_venue_paper_worker},
    secrets::*,
};
use mountainsea_core::{
    AccountBinding, ClientId, DataClientSpec, DataEnvironment, DataSubscription, ExecutionSpec,
    InstrumentId, MarketDataProfile, Product, RunId, RunKind, RunSpec, StrategyRef, TradingProfile,
    Venue,
};
use mountainsea_trading::DataTransportOptions;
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
            polymarket_discovery: None,
        }],
        execution: ExecutionSpec::sandbox(
            ClientId("binance-paper".into()),
            Venue::Binance,
            Product::UsdM,
            AccountBinding("paper:btc".into()),
        ),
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

#[test]
fn venue_paper_bootstrap_resolves_scoped_secret_and_registers_venue_exec_without_starting() {
    let example_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/binance-usdm-btc-testnet-demo.toml");
    let raw = std::fs::read_to_string(&example_path).unwrap();
    let spec = mountainsea_core::config::parse_local_run_file_safe(&raw).unwrap();
    let hash = mountainsea_core::config::canonical_spec_hash(&spec);
    let provider = ScopedFileSecretProvider::from_toml_str(
        r#"
schema_version = 1

[secrets."secret:binance:testnet:btc-sim"]
api_key = "WORKER_TESTNET_API_KEY_SENTINEL"
api_secret = "WORKER_TESTNET_API_SECRET_SENTINEL"
allowed_profile = "paper"
allowed_environment = "testnet"
allowed_account_binding = "testnet:btc-sim"
allowed_venue = "binance"
allowed_product = "usd_m"
allowed_purpose = "execution"
"#,
        Duration::from_secs(120),
    )
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    let auth = WorkerAuthorizationContext {
        run_id: spec.run_id.clone(),
        profile: TradingProfile::Paper,
        deadline,
        client_authorizations: vec![ClientAuthorization {
            client_id: ClientId("binance-testnet-exec".into()),
            authorization_ref: OpaqueAuthorizationRef::new("auth:testnet:1"),
        }],
    };
    let result = prepare_venue_paper_worker(
        spec,
        9,
        deadline,
        RunFence {
            generation: 9,
            spec_hash: hash,
        },
        auth,
        &provider,
        &DataTransportOptions::new(),
    );

    #[cfg(feature = "binance-usdm-exec")]
    {
        let bootstrap = result.unwrap();
        assert_eq!(bootstrap.role(), WorkerRole::Trading);
        assert_eq!(bootstrap.generation(), 9);
        assert_eq!(
            bootstrap.registrations().data_client_ids(),
            ["binance-testnet-md"]
        );
        assert_eq!(
            bootstrap.registrations().venue_execution_client_ids(),
            ["binance-testnet-exec"]
        );
        assert!(
            bootstrap
                .registrations()
                .simulated_execution_client_ids()
                .is_empty()
        );
    }

    #[cfg(not(feature = "binance-usdm-exec"))]
    {
        let err = result.err().expect("missing feature must be rejected");
        assert!(matches!(
            err,
            SecretError::PolicyViolation {
                path: "clients.execution",
                ..
            }
        ));
        assert!(!err.to_string().contains("WORKER_TESTNET_API_KEY_SENTINEL"));
        assert!(
            !err.to_string()
                .contains("WORKER_TESTNET_API_SECRET_SENTINEL")
        );
    }
}
