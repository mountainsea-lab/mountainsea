#[cfg(any(feature = "binance-usdm-data", feature = "polymarket-data"))]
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
        polymarket_discovery: None,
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
    #[cfg(feature = "polymarket-data")]
    assert!(capabilities.contains(Capability::PolymarketPublicData));
    #[cfg(not(feature = "polymarket-data"))]
    assert!(!capabilities.contains(Capability::PolymarketPublicData));
    #[cfg(feature = "polymarket-live-exec")]
    assert!(capabilities.contains(Capability::PolymarketLiveExecution));
    #[cfg(not(feature = "polymarket-live-exec"))]
    assert!(!capabilities.contains(Capability::PolymarketLiveExecution));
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

#[test]
fn polymarket_data_and_sandbox_builders_enforce_cash_pusd_discovery_proxy_and_feature_gate() {
    use mountainsea_core::{PolymarketDiscoverySpec, PolymarketUpDownSpec};

    let sample_id = "0x7ad403c3508f8e3912940fd1a913f227591145ca0614074208e0b962d5fcc422-16040015440196279900485035793550429453516625694844857319147506590755961451627.POLYMARKET";
    let pm_data = DataClientSpec {
        id: ClientId("polymarket-md".into()),
        venue: Venue::Polymarket,
        product: Product::Prediction,
        environment: DataEnvironment::Live,
        market_data_profile: MarketDataProfile::PublicStream,
        instruments: vec![InstrumentId(sample_id.into())],
        subscriptions: vec![
            DataSubscription::Quotes,
            DataSubscription::Trades,
            DataSubscription::BookDeltas,
        ],
        credential_ref: None,
        polymarket_discovery: Some(PolymarketDiscoverySpec {
            event_slugs: vec!["presidential-election-winner-2028".into()],
            market_slugs: vec!["will-jd-vance-win-the-2028-us-presidential-election".into()],
            updown: Some(PolymarketUpDownSpec {
                assets: vec!["btc".into(), "eth".into()],
                interval_mins: 5,
                periods: 3,
                start_offset_periods: 0,
            }),
            series_ids: vec![10192],
        }),
    };

    // Sandbox Cash (pUSD) execution client builds unconditionally without network/secrets.
    let pm_exec = ExecutionSpec::sandbox(
        ClientId("polymarket-paper".into()),
        Venue::Polymarket,
        Product::Prediction,
        AccountBinding("paper:polymarket".into()),
    );
    let built_exec = build_paper_execution_client(&pm_exec).unwrap();
    let sandbox_cfg = built_exec
        .config
        .as_any()
        .downcast_ref::<nautilus_sandbox::config::SandboxExecutionClientConfig>()
        .unwrap();
    assert_eq!(sandbox_cfg.account_id.to_string(), "POLYMARKET-PAPER");
    assert_eq!(sandbox_cfg.venue.as_str(), "POLYMARKET");
    assert_eq!(
        sandbox_cfg.account_type,
        nautilus_model::enums::AccountType::Cash
    );
    assert_eq!(
        sandbox_cfg.oms_type,
        nautilus_model::enums::OmsType::Netting
    );
    assert_eq!(
        sandbox_cfg.starting_balances[0].currency,
        nautilus_model::types::Currency::pUSD()
    );
    assert_eq!(
        sandbox_cfg.base_currency,
        Some(nautilus_model::types::Currency::pUSD())
    );
    assert!(!sandbox_cfg.use_reduce_only);
    assert!(!sandbox_cfg.bar_execution);

    // Wrong account_binding for Polymarket Sandbox is rejected.
    let mut bad_binding = pm_exec;
    bad_binding.account_binding = AccountBinding("paper:btc".into());
    assert!(matches!(
        build_paper_execution_client(&bad_binding),
        Err(BuilderError::Unsupported {
            path: "account_binding",
            ..
        })
    ));

    // Bars subscription is rejected statically for Polymarket data builder.
    let mut with_bars = pm_data.clone();
    with_bars.subscriptions = vec![DataSubscription::Bars(
        mountainsea_core::BarInterval::Minute5,
    )];
    assert!(matches!(
        build_data_client(&with_bars),
        Err(BuilderError::Unsupported {
            path: "subscriptions",
            ..
        })
    ));

    // Testnet environment is rejected statically for Polymarket data builder.
    let mut testnet_pm = pm_data.clone();
    testnet_pm.environment = DataEnvironment::Testnet;
    assert!(matches!(
        build_data_client(&testnet_pm),
        Err(BuilderError::Unsupported {
            path: "environment",
            ..
        })
    ));

    #[cfg(not(feature = "polymarket-data"))]
    assert!(matches!(
        build_data_client(&pm_data),
        Err(BuilderError::FeatureUnavailable {
            required_feature: "polymarket-data",
            ..
        })
    ));

    #[cfg(feature = "polymarket-data")]
    {
        let proxy = DataProxyUrl::parse("http://user:PM_PROXY_SECRET@127.0.0.1:7897").unwrap();
        let built =
            build_data_client_with_transport(&pm_data, &DataTransportOptions::with_proxy(proxy))
                .unwrap();
        let cfg = built
            .config
            .as_any()
            .downcast_ref::<nautilus_polymarket::config::PolymarketDataClientConfig>()
            .unwrap();
        assert!(cfg.api_key.is_none());
        assert!(cfg.api_secret.is_none());
        assert!(cfg.passphrase.is_none());
        assert_eq!(
            cfg.proxy_url.as_ref().map(|secret| secret.expose_secret()),
            Some("http://user:PM_PROXY_SECRET@127.0.0.1:7897")
        );
        assert!(!format!("{cfg:?}").contains("PM_PROXY_SECRET"));
        let provider = cfg.instrument_config.as_ref().unwrap();
        assert!(!provider.load_all);
        assert_eq!(provider.load_ids.as_ref().unwrap().len(), 1);
        assert_eq!(
            provider.event_slugs.as_deref(),
            Some(["presidential-election-winner-2028".to_owned()].as_slice())
        );
        assert_eq!(
            provider.market_slugs.as_deref(),
            Some(["will-jd-vance-win-the-2028-us-presidential-election".to_owned()].as_slice())
        );
        assert_eq!(provider.series_ids.as_deref(), Some([10192_u64].as_slice()));
        let updown = provider.event_slug_builder.as_ref().unwrap();
        assert_eq!(updown.assets, ["btc", "eth"]);
        assert_eq!(updown.interval_mins, 5);
        assert_eq!(updown.periods, 3);

        // Pure rolling Up/Down discovery with empty explicit `instruments` also builds cleanly.
        let mut pure_updown = pm_data.clone();
        pure_updown.instruments.clear();
        let pure_built = build_data_client(&pure_updown).unwrap();
        let pure_cfg = pure_built
            .config
            .as_any()
            .downcast_ref::<nautilus_polymarket::config::PolymarketDataClientConfig>()
            .unwrap();
        let pure_provider = pure_cfg.instrument_config.as_ref().unwrap();
        assert!(!pure_provider.load_all);
        assert!(pure_provider.load_ids.is_none());
        assert!(pure_provider.event_slug_builder.is_some());
    }
}

#[test]
fn polymarket_live_execution_builder_enforces_feature_gate_wallet_modes_and_redaction() {
    use crate::{
        PolymarketExecutionCredentials, PolymarketWalletSignatureType, PolymarketWalletSignerType,
        build_polymarket_live_execution_client, map_polymarket_account_binding_to_nautilus_id,
    };
    use mountainsea_core::{
        ApprovalRef, ExecutionEnvironment, ExecutionMode, ExecutionOmsMode,
        PolymarketDiscoverySpec, PolymarketUpDownSpec, ReconciliationSpec, SecretRef,
        StopExecutionPolicy,
    };

    const SAMPLE_ID: &str = "0x7ad403c3508f8e3912940fd1a913f227591145ca0614074208e0b962d5fcc422-16040015440196279900485035793550429453516625694844857319147506590755961451627.POLYMARKET";
    const PK_SENTINEL: &str = "0x1111111111111111111111111111111111111111111111111111111111111111";
    const KEY_SENTINEL: &str = "PM_KEY_SENTINEL_001";
    const SECRET_SENTINEL: &str = "dGVzdF9wb2x5bWFya2V0X3NlY3JldF8wMDE=";
    const PASS_SENTINEL: &str = "PM_PASS_SENTINEL_001";
    const FUNDER_ADDR: &str = "0x2222222222222222222222222222222222222222";

    assert_eq!(
        map_polymarket_account_binding_to_nautilus_id(&AccountBinding(
            "live:polymarket-main".into()
        ))
        .unwrap()
        .to_string(),
        "POLYMARKET-LIVE_LIVE_POLYMARKET_MAIN"
    );

    // Carrier validation & redaction.
    assert!(
        PolymarketExecutionCredentials::new(
            "0x1234",
            KEY_SENTINEL,
            SECRET_SENTINEL,
            PASS_SENTINEL,
            Some(FUNDER_ADDR.into()),
            PolymarketWalletSignatureType::Poly1271,
            PolymarketWalletSignerType::Owner,
        )
        .is_err()
    );
    assert!(
        PolymarketExecutionCredentials::new(
            PK_SENTINEL,
            KEY_SENTINEL,
            SECRET_SENTINEL,
            PASS_SENTINEL,
            None,
            PolymarketWalletSignatureType::PolyGnosisSafe,
            PolymarketWalletSignerType::Owner,
        )
        .is_err()
    );
    assert!(
        PolymarketExecutionCredentials::new(
            PK_SENTINEL,
            KEY_SENTINEL,
            SECRET_SENTINEL,
            PASS_SENTINEL,
            Some(FUNDER_ADDR.into()),
            PolymarketWalletSignatureType::PolyGnosisSafe,
            PolymarketWalletSignerType::Session,
        )
        .is_err()
    );

    let creds_1271 = PolymarketExecutionCredentials::new(
        PK_SENTINEL,
        KEY_SENTINEL,
        SECRET_SENTINEL,
        PASS_SENTINEL,
        Some(FUNDER_ADDR.into()),
        PolymarketWalletSignatureType::Poly1271,
        PolymarketWalletSignerType::Owner,
    )
    .unwrap();
    let redacted = format!("{creds_1271:?} {creds_1271}");
    for sentinel in [PK_SENTINEL, KEY_SENTINEL, SECRET_SENTINEL, PASS_SENTINEL] {
        assert!(!redacted.contains(sentinel));
    }

    let exec_spec = ExecutionSpec {
        id: ClientId("polymarket-live-exec".into()),
        mode: ExecutionMode::Venue,
        venue: Venue::Polymarket,
        product: Product::Prediction,
        account_binding: AccountBinding("live:polymarket-main".into()),
        environment: Some(ExecutionEnvironment::Live),
        credential_ref: Some(SecretRef("secret:polymarket:live:main".into())),
        oms_mode: Some(ExecutionOmsMode::Netting),
        margin_mode: None,
        default_leverage: None,
        use_ws_trading: None,
        reconciliation: Some(ReconciliationSpec::default()),
        on_stop_policy: Some(StopExecutionPolicy::CancelOpenOrders),
        live_approval_ref: Some(ApprovalRef("apr-pm-live-001".into())),
    };
    let instruments = vec![InstrumentId(SAMPLE_ID.into())];
    let discovery = PolymarketDiscoverySpec {
        event_slugs: vec!["presidential-election-winner-2028".into()],
        market_slugs: vec![],
        series_ids: vec![],
        updown: Some(PolymarketUpDownSpec {
            assets: vec!["btc".into()],
            interval_mins: 5,
            periods: 2,
            start_offset_periods: 0,
        }),
    };

    #[cfg(not(feature = "polymarket-live-exec"))]
    {
        assert!(
            !compiled_capabilities().contains(Capability::PolymarketLiveExecution),
            "PolymarketLiveExecution must NOT be exposed without polymarket-live-exec feature"
        );
        assert!(matches!(
            build_polymarket_live_execution_client(
                &exec_spec,
                &instruments,
                Some(&discovery),
                &creds_1271,
                &DataTransportOptions::new(),
            ),
            Err(BuilderError::FeatureUnavailable {
                required_feature: "polymarket-live-exec",
                ..
            })
        ));
    }

    #[cfg(feature = "polymarket-live-exec")]
    {
        use nautilus_polymarket::{
            common::enums::{PolymarketSignatureType, PolymarketSignerType},
            config::PolymarketExecutionClientConfig,
        };

        assert!(compiled_capabilities().contains(Capability::PolymarketLiveExecution));
        #[cfg(not(feature = "binance-usdm-live-exec"))]
        assert!(
            !compiled_capabilities().contains(Capability::BinanceUsdmLiveExecution),
            "polymarket-live-exec must NEVER enable BinanceUsdmLiveExecution"
        );

        let proxy = DataProxyUrl::parse("http://user:PM_EXEC_PROXY_SECRET@127.0.0.1:7897").unwrap();
        let built = build_polymarket_live_execution_client(
            &exec_spec,
            &instruments,
            Some(&discovery),
            &creds_1271,
            &DataTransportOptions::with_proxy(proxy),
        )
        .unwrap();
        let cfg = built
            .config
            .as_any()
            .downcast_ref::<PolymarketExecutionClientConfig>()
            .unwrap();
        assert_eq!(
            cfg.account_id.to_string(),
            "POLYMARKET-LIVE_LIVE_POLYMARKET_MAIN"
        );
        assert_eq!(cfg.signature_type, PolymarketSignatureType::Poly1271);
        assert_eq!(cfg.signer_type, PolymarketSignerType::Owner);
        assert_eq!(cfg.funder.as_deref(), Some(FUNDER_ADDR));
        assert!(cfg.private_key.is_some());
        assert!(cfg.api_key.is_some());
        assert!(cfg.api_secret.is_some());
        assert!(cfg.passphrase.is_some());
        assert!(!cfg.heartbeat_enabled);
        assert_eq!(
            cfg.proxy_url.as_ref().map(|s| s.expose_secret()),
            Some("http://user:PM_EXEC_PROXY_SECRET@127.0.0.1:7897")
        );
        let provider = cfg.instrument_config.as_ref().unwrap();
        assert!(!provider.load_all);
        assert_eq!(provider.load_ids.as_ref().unwrap().len(), 1);
        assert!(provider.event_slug_builder.is_some());
        let cfg_debug = format!("{cfg:?}");
        for sentinel in [
            PK_SENTINEL,
            KEY_SENTINEL,
            SECRET_SENTINEL,
            PASS_SENTINEL,
            "PM_EXEC_PROXY_SECRET",
        ] {
            assert!(!cfg_debug.contains(sentinel));
        }

        // Delegated session key on Poly1271.
        let creds_session = PolymarketExecutionCredentials::new(
            PK_SENTINEL,
            KEY_SENTINEL,
            SECRET_SENTINEL,
            PASS_SENTINEL,
            Some(FUNDER_ADDR.into()),
            PolymarketWalletSignatureType::Poly1271,
            PolymarketWalletSignerType::Session,
        )
        .unwrap();
        let built_session = build_polymarket_live_execution_client(
            &exec_spec,
            &instruments,
            None,
            &creds_session,
            &DataTransportOptions::new(),
        )
        .unwrap();
        let cfg_session = built_session
            .config
            .as_any()
            .downcast_ref::<PolymarketExecutionClientConfig>()
            .unwrap();
        assert_eq!(
            cfg_session.signature_type,
            PolymarketSignatureType::Poly1271
        );
        assert_eq!(cfg_session.signer_type, PolymarketSignerType::Session);

        // Gnosis Safe & PolyProxy.
        for (sig_type, expected) in [
            (
                PolymarketWalletSignatureType::PolyGnosisSafe,
                PolymarketSignatureType::PolyGnosisSafe,
            ),
            (
                PolymarketWalletSignatureType::PolyProxy,
                PolymarketSignatureType::PolyProxy,
            ),
        ] {
            let creds = PolymarketExecutionCredentials::new(
                PK_SENTINEL,
                KEY_SENTINEL,
                SECRET_SENTINEL,
                PASS_SENTINEL,
                Some(FUNDER_ADDR.into()),
                sig_type,
                PolymarketWalletSignerType::Owner,
            )
            .unwrap();
            let built_mode = build_polymarket_live_execution_client(
                &exec_spec,
                &instruments,
                None,
                &creds,
                &DataTransportOptions::new(),
            )
            .unwrap();
            let cfg_mode = built_mode
                .config
                .as_any()
                .downcast_ref::<PolymarketExecutionClientConfig>()
                .unwrap();
            assert_eq!(cfg_mode.signature_type, expected);
        }

        // EOA derives maker address explicitly as `cfg.funder = Some(signer_address)` so ambient
        // `POLYMARKET_FUNDER` env vars can never leak in.
        let creds_eoa = PolymarketExecutionCredentials::new(
            PK_SENTINEL,
            KEY_SENTINEL,
            SECRET_SENTINEL,
            PASS_SENTINEL,
            None,
            PolymarketWalletSignatureType::Eoa,
            PolymarketWalletSignerType::Owner,
        )
        .unwrap();
        let built_eoa = build_polymarket_live_execution_client(
            &exec_spec,
            &instruments,
            None,
            &creds_eoa,
            &DataTransportOptions::new(),
        )
        .unwrap();
        let cfg_eoa = built_eoa
            .config
            .as_any()
            .downcast_ref::<PolymarketExecutionClientConfig>()
            .unwrap();
        assert_eq!(cfg_eoa.signature_type, PolymarketSignatureType::Eoa);
        let derived_signer = cfg_eoa
            .funder
            .clone()
            .expect("EOA builder must inject derived signer address to disable env fallback");
        assert!(derived_signer.starts_with("0x"));
        assert_eq!(derived_signer.len(), 42);

        // EOA with mismatched funder must fail.
        let creds_eoa_mismatch = PolymarketExecutionCredentials::new(
            PK_SENTINEL,
            KEY_SENTINEL,
            SECRET_SENTINEL,
            PASS_SENTINEL,
            Some(FUNDER_ADDR.into()),
            PolymarketWalletSignatureType::Eoa,
            PolymarketWalletSignerType::Owner,
        )
        .unwrap();
        assert!(matches!(
            build_polymarket_live_execution_client(
                &exec_spec,
                &instruments,
                None,
                &creds_eoa_mismatch,
                &DataTransportOptions::new(),
            ),
            Err(BuilderError::Unsupported {
                path: "credentials.funder",
                ..
            })
        ));

        // Non-EOA where funder == signer address must fail.
        let creds_same_funder = PolymarketExecutionCredentials::new(
            PK_SENTINEL,
            KEY_SENTINEL,
            SECRET_SENTINEL,
            PASS_SENTINEL,
            Some(derived_signer),
            PolymarketWalletSignatureType::Poly1271,
            PolymarketWalletSignerType::Owner,
        )
        .unwrap();
        assert!(matches!(
            build_polymarket_live_execution_client(
                &exec_spec,
                &instruments,
                None,
                &creds_same_funder,
                &DataTransportOptions::new(),
            ),
            Err(BuilderError::Unsupported {
                path: "credentials.funder",
                ..
            })
        ));

        // Zero private key (used in example placeholder) fails secp256k1 cryptographic validation.
        let zero_pk_creds = PolymarketExecutionCredentials::new(
            "0x0000000000000000000000000000000000000000000000000000000000000000",
            KEY_SENTINEL,
            SECRET_SENTINEL,
            PASS_SENTINEL,
            Some(FUNDER_ADDR.into()),
            PolymarketWalletSignatureType::Poly1271,
            PolymarketWalletSignerType::Owner,
        )
        .unwrap();
        assert!(matches!(
            build_polymarket_live_execution_client(
                &exec_spec,
                &instruments,
                None,
                &zero_pk_creds,
                &DataTransportOptions::new(),
            ),
            Err(BuilderError::Unsupported {
                path: "credentials.private_key",
                ..
            })
        ));

        // Malformed base64 secret fails PolymarketCredential decoding.
        let bad_b64_creds = PolymarketExecutionCredentials::new(
            PK_SENTINEL,
            KEY_SENTINEL,
            "not-valid-base64!",
            PASS_SENTINEL,
            Some(FUNDER_ADDR.into()),
            PolymarketWalletSignatureType::Poly1271,
            PolymarketWalletSignerType::Owner,
        );
        assert!(bad_b64_creds.is_err());
        let bad_b64_len_creds = PolymarketExecutionCredentials::new(
            PK_SENTINEL,
            KEY_SENTINEL,
            "a",
            PASS_SENTINEL,
            Some(FUNDER_ADDR.into()),
            PolymarketWalletSignatureType::Poly1271,
            PolymarketWalletSignerType::Owner,
        )
        .unwrap();
        assert!(matches!(
            build_polymarket_live_execution_client(
                &exec_spec,
                &instruments,
                None,
                &bad_b64_len_creds,
                &DataTransportOptions::new(),
            ),
            Err(BuilderError::Unsupported {
                path: "credentials.api_secret",
                ..
            })
        ));
    }
}

#[cfg(feature = "binance-usdm-data")]
#[test]
fn binance_dynamic_universe_enables_load_all_usdt_perpetuals_filter() {
    let spec = data_spec();

    // Default (dynamic_universe disabled): strictly pinned load_ids.
    let fixed =
        crate::builders::build_data_client_with_options(&spec, &DataTransportOptions::new(), false)
            .unwrap();
    let fixed_cfg = fixed
        .config
        .as_any()
        .downcast_ref::<nautilus_binance::config::BinanceDataClientConfig>()
        .unwrap();
    assert!(!fixed_cfg.instrument_provider.load_all);
    assert_eq!(
        fixed_cfg.instrument_provider.load_ids,
        Some(vec!["BTCUSDT-PERP.BINANCE".to_owned()])
    );

    // Dynamic universe enabled: loads all Binance USD-M USDT perpetuals in one exchangeInfo call.
    let dynamic =
        crate::builders::build_data_client_with_options(&spec, &DataTransportOptions::new(), true)
            .unwrap();
    let dynamic_cfg = dynamic
        .config
        .as_any()
        .downcast_ref::<nautilus_binance::config::BinanceDataClientConfig>()
        .unwrap();
    assert!(dynamic_cfg.instrument_provider.load_all);
    assert!(dynamic_cfg.instrument_provider.load_ids.is_none());
    assert_eq!(
        dynamic_cfg.instrument_provider.filters.get("quotes"),
        Some(&serde_json::json!(["USDT"]))
    );
    assert_eq!(
        dynamic_cfg
            .instrument_provider
            .filters
            .get("contract_types"),
        Some(&serde_json::json!(["PERPETUAL"]))
    );
    assert!(!dynamic_cfg.instrument_provider.log_warnings);
}

#[cfg(feature = "binance-usdm-exec")]
#[test]
fn binance_dynamic_universe_attaches_preseeded_leverage_margin_sync() {
    use mountainsea_core::{
        ExecutionEnvironment, ExecutionMarginMode, ExecutionMode, ExecutionOmsMode,
    };

    let spec = ExecutionSpec {
        id: ClientId("binance-demo-exec".into()),
        mode: ExecutionMode::Venue,
        venue: Venue::Binance,
        product: Product::UsdM,
        account_binding: AccountBinding("demo:btc-sim".into()),
        environment: Some(ExecutionEnvironment::Demo),
        credential_ref: Some(SecretRef("secret:binance:demo:btc-sim".into())),
        oms_mode: Some(ExecutionOmsMode::Netting),
        margin_mode: Some(ExecutionMarginMode::Cross),
        default_leverage: Some(5),
        use_ws_trading: None,
        reconciliation: None,
        on_stop_policy: None,
        live_approval_ref: None,
    };
    let instruments = vec![InstrumentId("BTCUSDT-PERP.BINANCE".into())];
    let creds = crate::VenueExecutionCredentials::new("test-api-key", "test-api-secret").unwrap();

    // Fixed universe: no dynamic symbol sync attached.
    let fixed = crate::builders::build_binance_venue_execution_client_with_options(
        &spec,
        &instruments,
        &creds,
        &DataTransportOptions::new(),
        false,
    )
    .unwrap();
    assert!(fixed.symbol_config_sync.is_none());

    // Dynamic universe: sync is attached, pre-seeded with core BTCUSDT, and omits dynamic symbols.
    let dynamic = crate::builders::build_binance_venue_execution_client_with_options(
        &spec,
        &instruments,
        &creds,
        &DataTransportOptions::new(),
        true,
    )
    .unwrap();
    let sync = dynamic
        .symbol_config_sync
        .as_ref()
        .expect("dynamic universe should attach Binance futures symbol config sync");
    assert!(sync.is_configured("BTCUSDT"));
    assert!(!sync.is_configured("ACUUSDT"));
    assert_eq!(sync.configured_count(), 1);
}
