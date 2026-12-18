#[cfg(feature = "binance-usdm-data")]
use crate::build_data_client_with_transport;
use crate::{
    BuilderError, Capability, DataProxyUrl, DataTransportOptions, build_data_client,
    build_paper_execution_client, compiled_capabilities,
};
use mountainsea_core::{
    AccountBinding, ClientId, DataClientSpec, DataEnvironment, DataSubscription, ExecutionSpec,
    InstrumentId, MarketDataProfile, Product, SecretRef, Venue,
};

fn data_spec() -> DataClientSpec {
    DataClientSpec {
        id: ClientId("binance-md".into()),
        venue: Venue::Binance,
        product: Product::UsdM,
        environment: DataEnvironment::Live,
        market_data_profile: MarketDataProfile::PublicStream,
        instruments: vec![InstrumentId("BTCUSDT-PERP.BINANCE".into())],
        subscriptions: vec![DataSubscription::Quotes, DataSubscription::Trades],
        credential_ref: None,
    }
}

fn execution_spec() -> ExecutionSpec {
    ExecutionSpec::sandbox(
        ClientId("binance-paper".into()),
        Venue::Binance,
        Product::UsdM,
        AccountBinding("paper:btc".into()),
    )
}

#[test]
fn capabilities_match_compiled_builders_without_claiming_live_execution_support() {
    let capabilities = compiled_capabilities();
    #[cfg(feature = "binance-usdm-data")]
    assert!(capabilities.contains(Capability::BinanceUsdmPublicData));
    #[cfg(not(feature = "binance-usdm-data"))]
    assert!(!capabilities.contains(Capability::BinanceUsdmPublicData));
    assert!(capabilities.contains(Capability::SandboxExecution));
    assert!(!capabilities.contains(Capability::BinanceUsdmTestnetDemoExecution));
    assert!(!capabilities.contains(Capability::BinanceUsdmLiveExecution));
    assert!(!capabilities.contains(Capability::BinanceVenueExecution));
}

#[cfg(feature = "binance-usdm-data")]
#[test]
fn public_binance_data_config_is_anonymous_and_loads_only_requested_instruments() {
    let built = build_data_client(&data_spec()).unwrap();
    let config = built
        .config
        .as_any()
        .downcast_ref::<nautilus_binance::config::BinanceDataClientConfig>()
        .unwrap();
    assert_eq!(
        config.product_type,
        nautilus_binance::common::enums::BinanceProductType::UsdM
    );
    assert_eq!(
        config.environment,
        nautilus_binance::common::enums::BinanceEnvironment::Live
    );
    assert!(config.api_key.is_none());
    assert!(config.api_secret.is_none());
    assert!(!config.instrument_provider.load_all);
    assert_eq!(
        config.instrument_provider.load_ids.as_deref(),
        Some(["BTCUSDT-PERP.BINANCE".to_owned()].as_slice())
    );
}

#[cfg(not(feature = "binance-usdm-data"))]
#[test]
fn data_builder_reports_missing_feature_when_not_compiled() {
    assert!(matches!(
        build_data_client(&data_spec()),
        Err(BuilderError::FeatureUnavailable { .. })
    ));
    assert!(!compiled_capabilities().contains(Capability::BinanceUsdmPublicData));
}

#[cfg(not(feature = "binance-usdm-data"))]
#[test]
fn test_only_binance_dependency_does_not_advertise_or_enable_runtime_builder() {
    assert!(!compiled_capabilities().contains(Capability::BinanceUsdmPublicData));
}

#[test]
fn paper_execution_builds_only_sandbox_and_uses_explicit_account_defaults() {
    let built = build_paper_execution_client(&execution_spec()).unwrap();
    let config = built
        .config
        .as_any()
        .downcast_ref::<nautilus_sandbox::config::SandboxExecutionClientConfig>()
        .unwrap();
    assert_eq!(config.account_id.to_string(), "BINANCE-PAPER");
    assert_eq!(config.venue.as_str(), "BINANCE");
    assert_eq!(config.oms_type, nautilus_model::enums::OmsType::Netting);
    assert_eq!(
        config.account_type,
        nautilus_model::enums::AccountType::Margin
    );
    assert_eq!(config.starting_balances.len(), 1);
    assert_eq!(
        config.starting_balances[0].currency,
        nautilus_model::types::Currency::USDT()
    );
    assert_eq!(
        config.base_currency,
        Some(nautilus_model::types::Currency::USDT())
    );
    assert!(config.fee_model.is_some());
    assert!(!config.frozen_account);
    assert!(config.trade_execution);
    assert!(!config.use_random_ids);
    assert!(config.use_reduce_only);
}

#[test]
fn unsupported_paper_account_binding_is_rejected_instead_of_ignored() {
    let mut spec = execution_spec();
    spec.account_binding = AccountBinding("paper:other".into());
    assert!(matches!(
        build_paper_execution_client(&spec),
        Err(BuilderError::Unsupported {
            path: "account_binding",
            ..
        })
    ));
}

#[test]
fn authenticated_data_is_rejected_until_worker_secret_lease_is_available() {
    let mut spec = data_spec();
    spec.market_data_profile = MarketDataProfile::AuthenticatedStream;
    spec.credential_ref = Some(SecretRef("opaque:ref".into()));
    let error = match build_data_client(&spec) {
        Ok(_) => panic!("authenticated transport must be rejected"),
        Err(error) => error,
    };
    assert!(
        matches!(error, BuilderError::Unsupported { path, .. } if path == "market_data_profile")
    );
    assert!(!error.to_string().contains("opaque:ref"));
}

#[test]
fn unsupported_routes_fail_with_safe_field_path() {
    let mut spec = data_spec();
    spec.product = Product::Spot;
    let error = match build_data_client(&spec) {
        Ok(_) => panic!("unsupported product must be rejected"),
        Err(error) => error,
    };
    assert!(matches!(error, BuilderError::Unsupported { path, .. } if path == "product"));
}

#[test]
fn duplicate_instrument_ids_are_rejected_before_adapter_config_creation() {
    let mut spec = data_spec();
    spec.instruments
        .push(InstrumentId("BTCUSDT-PERP.BINANCE".into()));
    let error = match build_data_client(&spec) {
        Ok(_) => panic!("duplicate instruments must be rejected"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        BuilderError::Unsupported {
            path: "instruments",
            ..
        }
    ));
}

#[cfg(feature = "binance-usdm-data")]
#[test]
fn noncanonical_instrument_is_rejected_without_guessing_provider_mapping() {
    let mut spec = data_spec();
    spec.instruments = vec![InstrumentId("BTCUSDT.BINANCE".into())];
    assert!(matches!(
        build_data_client(&spec),
        Err(BuilderError::Unsupported {
            path: "instruments",
            ..
        })
    ));
}

#[test]
fn data_proxy_url_accepts_http_and_https_and_redacts_credentials() {
    let sentinel = "PROXY_CREDENTIAL_SENTINEL";
    let proxy = DataProxyUrl::parse(format!("http://user:{sentinel}@127.0.0.1:7897")).unwrap();
    let options = DataTransportOptions::with_proxy(proxy.clone());
    assert!(options.has_proxy());
    assert!(!format!("{proxy:?}").contains(sentinel));
    assert!(!format!("{options:?}").contains(sentinel));

    assert!(DataProxyUrl::parse("https://proxy.example:8443").is_ok());
    assert!(DataProxyUrl::parse("http://[::1]:7897").is_ok());
}

#[test]
fn data_proxy_url_rejects_socks_and_malformed_values_without_echoing_input() {
    let sentinel = "SOCKS_SECRET_SENTINEL";
    for bad in [
        format!("socks5://user:{sentinel}@127.0.0.1:7897"),
        format!("socks5h://{sentinel}@127.0.0.1:1080"),
        format!("http://{sentinel}@"),
        format!("http://127.0.0.1:7897\r\nX-Injected: {sentinel}"),
        String::new(),
    ] {
        let err = DataProxyUrl::parse(bad).unwrap_err();
        assert_eq!(err, BuilderError::InvalidProxyUrl);
        assert!(!err.to_string().contains(sentinel));
        assert!(!format!("{err:?}").contains(sentinel));
    }
}

#[cfg(feature = "binance-usdm-data")]
#[test]
fn data_builder_with_transport_wires_explicit_proxy_url_into_binance_config() {
    let proxy = DataProxyUrl::parse("http://127.0.0.1:7897").unwrap();
    let built =
        build_data_client_with_transport(&data_spec(), &DataTransportOptions::with_proxy(proxy))
            .unwrap();
    let config = built
        .config
        .as_any()
        .downcast_ref::<nautilus_binance::config::BinanceDataClientConfig>()
        .unwrap();
    assert_eq!(
        config
            .proxy_url
            .as_ref()
            .map(|secret| secret.expose_secret()),
        Some("http://127.0.0.1:7897")
    );
}

#[cfg(feature = "binance-usdm-data")]
#[test]
fn data_builder_accepts_multiple_canonical_binance_usdm_instruments_and_bar_subscriptions() {
    let mut spec = data_spec();
    spec.instruments = vec![
        InstrumentId("BTCUSDT-PERP.BINANCE".into()),
        InstrumentId("ETHUSDT-PERP.BINANCE".into()),
    ];
    spec.subscriptions = vec![
        DataSubscription::Quotes,
        DataSubscription::Bars(mountainsea_core::BarInterval::Minute1),
    ];
    let built = build_data_client(&spec).unwrap();
    let config = built
        .config
        .as_any()
        .downcast_ref::<nautilus_binance::config::BinanceDataClientConfig>()
        .unwrap();
    assert_eq!(
        config.instrument_provider.load_ids.as_deref(),
        Some(
            [
                "BTCUSDT-PERP.BINANCE".to_owned(),
                "ETHUSDT-PERP.BINANCE".to_owned(),
            ]
            .as_slice()
        )
    );
    assert_eq!(built.subscriptions.len(), 2);
}
