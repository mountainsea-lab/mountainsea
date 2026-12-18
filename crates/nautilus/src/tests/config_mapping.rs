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
    #[cfg(feature = "binance-usdm-exec")]
    assert!(capabilities.contains(Capability::BinanceUsdmTestnetDemoExecution));
    #[cfg(not(feature = "binance-usdm-exec"))]
    assert!(!capabilities.contains(Capability::BinanceUsdmTestnetDemoExecution));
    #[cfg(feature = "binance-usdm-live-exec")]
    assert!(capabilities.contains(Capability::BinanceUsdmLiveExecution));
    #[cfg(not(feature = "binance-usdm-live-exec"))]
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

#[cfg(feature = "binance-usdm-data")]
#[test]
fn data_builder_maps_testnet_and_demo_environments() {
    let mut testnet_spec = data_spec();
    testnet_spec.environment = DataEnvironment::Testnet;
    let built_testnet = build_data_client(&testnet_spec).unwrap();
    let cfg_testnet = built_testnet
        .config
        .as_any()
        .downcast_ref::<nautilus_binance::config::BinanceDataClientConfig>()
        .unwrap();
    assert_eq!(
        cfg_testnet.environment,
        nautilus_binance::common::enums::BinanceEnvironment::Testnet
    );

    let mut demo_spec = data_spec();
    demo_spec.environment = DataEnvironment::Demo;
    let built_demo = build_data_client(&demo_spec).unwrap();
    let cfg_demo = built_demo
        .config
        .as_any()
        .downcast_ref::<nautilus_binance::config::BinanceDataClientConfig>()
        .unwrap();
    assert_eq!(
        cfg_demo.environment,
        nautilus_binance::common::enums::BinanceEnvironment::Demo
    );
}

#[test]
fn venue_execution_builder_enforces_feature_gate_demo_ws_default_redaction_and_live_block() {
    use crate::{
        VenueExecutionCredentials, build_binance_venue_execution_client,
        map_account_binding_to_nautilus_id,
    };
    use mountainsea_core::{
        ExecutionEnvironment, ExecutionMarginMode, ExecutionMode, ExecutionOmsMode, SecretRef,
    };

    let credentials =
        VenueExecutionCredentials::new("EXEC_KEY_SENTINEL", "EXEC_SECRET_SENTINEL").unwrap();
    assert!(!format!("{credentials:?}").contains("EXEC_KEY_SENTINEL"));
    assert!(!format!("{credentials}").contains("EXEC_SECRET_SENTINEL"));

    let mapped_id = map_account_binding_to_nautilus_id(
        &AccountBinding("testnet:btc-sim".into()),
        ExecutionEnvironment::Testnet,
    )
    .unwrap();
    assert_eq!(mapped_id.to_string(), "BINANCE-TESTNET_TESTNET_BTC_SIM");

    let instruments = vec![InstrumentId("BTCUSDT-PERP.BINANCE".into())];
    let mut testnet_exec = ExecutionSpec {
        id: ClientId("binance-testnet-exec".into()),
        mode: ExecutionMode::Venue,
        venue: Venue::Binance,
        product: Product::UsdM,
        account_binding: AccountBinding("testnet:btc-sim".into()),
        environment: Some(ExecutionEnvironment::Testnet),
        credential_ref: Some(SecretRef("secret:testnet".into())),
        oms_mode: Some(ExecutionOmsMode::Hedging),
        margin_mode: Some(ExecutionMarginMode::Isolated),
        default_leverage: Some(5),
        use_ws_trading: None,
        reconciliation: None,
        on_stop_policy: None,
        live_approval_ref: None,
    };
    let proxy = DataProxyUrl::parse("http://user:PROXY_PASS_SENTINEL@127.0.0.1:7897").unwrap();
    let transport = DataTransportOptions::with_proxy(proxy);

    let result =
        build_binance_venue_execution_client(&testnet_exec, &instruments, &credentials, &transport);

    #[cfg(not(feature = "binance-usdm-exec"))]
    assert!(matches!(
        result,
        Err(BuilderError::FeatureUnavailable {
            required_feature: "binance-usdm-exec",
            ..
        })
    ));

    #[cfg(feature = "binance-usdm-exec")]
    {
        let built = result.unwrap();
        assert_eq!(built.environment, ExecutionEnvironment::Testnet);
        let cfg = built
            .config
            .as_any()
            .downcast_ref::<nautilus_binance::config::BinanceExecutionClientConfig>()
            .unwrap();
        assert_eq!(
            cfg.environment,
            nautilus_binance::common::enums::BinanceEnvironment::Testnet
        );
        assert!(cfg.use_ws_trading);
        assert_eq!(cfg.oms_type, Some(nautilus_model::enums::OmsType::Hedging));
        assert_eq!(
            cfg.futures_leverages
                .as_ref()
                .and_then(|m| m.get("BTCUSDT"))
                .copied(),
            Some(5)
        );
        assert_eq!(
            cfg.futures_margin_types
                .as_ref()
                .and_then(|m| m.get("BTCUSDT"))
                .copied(),
            Some(nautilus_binance::common::enums::BinanceMarginType::Isolated)
        );
        assert_eq!(
            cfg.api_key.as_ref().map(|s| s.expose_secret()),
            Some("EXEC_KEY_SENTINEL")
        );
        assert_eq!(
            cfg.proxy_url.as_ref().map(|s| s.expose_secret()),
            Some("http://user:PROXY_PASS_SENTINEL@127.0.0.1:7897")
        );
        let dbg = format!("{cfg:?}");
        assert!(!dbg.contains("EXEC_KEY_SENTINEL"));
        assert!(!dbg.contains("EXEC_SECRET_SENTINEL"));
        assert!(!dbg.contains("PROXY_PASS_SENTINEL"));

        // Demo environment defaults use_ws_trading to false (avoiding Testnet WS API fallback).
        let mut demo_exec = testnet_exec.clone();
        demo_exec.environment = Some(ExecutionEnvironment::Demo);
        let demo_built = build_binance_venue_execution_client(
            &demo_exec,
            &instruments,
            &credentials,
            &transport,
        )
        .unwrap();
        let demo_cfg = demo_built
            .config
            .as_any()
            .downcast_ref::<nautilus_binance::config::BinanceExecutionClientConfig>()
            .unwrap();
        assert_eq!(
            demo_cfg.environment,
            nautilus_binance::common::enums::BinanceEnvironment::Demo
        );
        assert!(!demo_cfg.use_ws_trading);
    }

    // Mainnet Live execution MUST always be rejected by the Testnet/Demo builder even when
    // `binance-usdm-live-exec` is compiled; Live must use `build_binance_live_execution_client`.
    testnet_exec.environment = Some(ExecutionEnvironment::Live);
    assert!(matches!(
        build_binance_venue_execution_client(&testnet_exec, &instruments, &credentials, &transport),
        Err(BuilderError::FeatureUnavailable {
            required_feature: "binance-usdm-live-exec",
            ..
        })
    ));

    // Dedicated Live execution builder: gated by `binance-usdm-live-exec`, requires
    // `ExecutionEnvironment::Live` + `live_approval_ref`, attaches position-mode guard, and
    // redacts credentials & proxy secrets.
    let mut live_exec = testnet_exec.clone();
    live_exec.id = ClientId("binance-live-exec".into());
    live_exec.account_binding = AccountBinding("live:btc-main".into());
    live_exec.oms_mode = Some(ExecutionOmsMode::Netting);
    live_exec.live_approval_ref = Some(mountainsea_core::ApprovalRef("apr-live-test".into()));

    let live_result = crate::build_binance_live_execution_client(
        &live_exec,
        &instruments,
        &credentials,
        &transport,
    );
    #[cfg(not(feature = "binance-usdm-live-exec"))]
    assert!(matches!(
        live_result,
        Err(BuilderError::FeatureUnavailable {
            required_feature: "binance-usdm-live-exec",
            ..
        })
    ));
    #[cfg(feature = "binance-usdm-live-exec")]
    {
        let built = live_result.unwrap();
        assert_eq!(built.environment, ExecutionEnvironment::Live);
        assert!(built.position_mode_guard.is_some());
        let cfg = built
            .config
            .as_any()
            .downcast_ref::<nautilus_binance::config::BinanceExecutionClientConfig>()
            .unwrap();
        assert_eq!(
            cfg.environment,
            nautilus_binance::common::enums::BinanceEnvironment::Live
        );
        assert_eq!(cfg.oms_type, Some(nautilus_model::enums::OmsType::Netting));
        assert_eq!(
            cfg.api_key.as_ref().map(|s| s.expose_secret()),
            Some("EXEC_KEY_SENTINEL")
        );
        let dbg = format!("{cfg:?}");
        assert!(!dbg.contains("EXEC_KEY_SENTINEL"));
        assert!(!dbg.contains("EXEC_SECRET_SENTINEL"));
        assert!(!dbg.contains("PROXY_PASS_SENTINEL"));

        // Rejects missing approval_ref and non-Live environments.
        let mut no_ref = live_exec.clone();
        no_ref.live_approval_ref = None;
        assert!(matches!(
            crate::build_binance_live_execution_client(
                &no_ref,
                &instruments,
                &credentials,
                &transport
            ),
            Err(BuilderError::Unsupported {
                path: "live_approval_ref",
                ..
            })
        ));
        let mut wrong_env = live_exec.clone();
        wrong_env.environment = Some(ExecutionEnvironment::Testnet);
        assert!(matches!(
            crate::build_binance_live_execution_client(
                &wrong_env,
                &instruments,
                &credentials,
                &transport
            ),
            Err(BuilderError::Unsupported {
                path: "environment",
                ..
            })
        ));
    }
}
