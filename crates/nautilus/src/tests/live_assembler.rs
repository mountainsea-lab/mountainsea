use crate::{BuilderError, assemble_paper_node, build_paper_clients};
use mountainsea_core::{
    AccountBinding, ClientId, DataClientSpec, DataEnvironment, DataSubscription, ExecutionSpec,
    InstrumentId, MarketDataProfile, Product, RunId, RunKind, RunSpec, StrategyRef, TradingProfile,
    Venue,
};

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

#[test]
fn paper_assembler_records_static_clients_without_creating_or_starting_them() {
    let plan = build_paper_clients(&paper_spec()).unwrap();
    let registrations = assemble_paper_node(plan).unwrap();
    assert_eq!(registrations.data_client_ids(), ["binance-md"]);
    assert_eq!(
        registrations.simulated_execution_client_ids(),
        ["binance-paper"]
    );
    assert_eq!(registrations.strategy_key(), "smoke.exec-tester");
    assert_eq!(registrations.strategy_version(), "1.0.0");
    assert!(!registrations.is_built());
}

#[test]
fn paper_assembler_rejects_duplicate_ids_before_registration() {
    let mut spec = paper_spec();
    spec.execution.id = spec.data_clients[0].id.clone();
    assert!(matches!(
        build_paper_clients(&spec),
        Err(BuilderError::DuplicateClientId(_))
    ));
}

#[test]
fn paper_assembler_rejects_non_sandbox_execution() {
    let mut spec = paper_spec();
    spec.trading_profile = TradingProfile::Live;
    assert!(matches!(
        build_paper_clients(&spec),
        Err(BuilderError::Unsupported {
            path: "trading_profile",
            ..
        })
    ));
}

#[test]
fn paper_assembler_rejects_ambiguous_multiple_data_routes_before_build() {
    let mut spec = paper_spec();
    let mut second = spec.data_clients[0].clone();
    second.id = ClientId("binance-md-secondary".into());
    spec.data_clients.push(second);
    assert!(matches!(
        build_paper_clients(&spec),
        Err(BuilderError::Unsupported {
            path: "run_spec",
            ..
        })
    ));
}

#[test]
fn paper_assembler_rejects_unregistered_strategy_version() {
    let mut spec = paper_spec();
    spec.strategy.version = "2.0.0".into();
    assert!(matches!(
        build_paper_clients(&spec),
        Err(BuilderError::Unsupported {
            path: "strategy",
            ..
        })
    ));
}

#[test]
fn paper_assembler_accepts_shared_ema_cross_strategy_and_rejects_bad_parameters() {
    let mut spec = paper_spec();
    spec.strategy = StrategyRef {
        key: "trend.ema-cross".into(),
        version: "1.0.0".into(),
    };
    spec.strategy_parameters = serde_json::json!({
        "fast_period": 5,
        "slow_period": 15,
        "trade_size": "0.010"
    });
    let plan = build_paper_clients(&spec).unwrap();
    let registrations = assemble_paper_node(plan).unwrap();
    assert_eq!(registrations.strategy_key(), "trend.ema-cross");
    assert!(!registrations.is_built());

    spec.strategy_parameters = serde_json::json!({
        "fast_period": 20,
        "slow_period": 10,
        "trade_size": "0.010"
    });
    assert!(matches!(
        build_paper_clients(&spec),
        Err(BuilderError::Unsupported {
            path: "strategy.parameters",
            ..
        })
    ));
}

#[test]
fn paper_assembler_accepts_multi_instrument_and_bar_subscriptions() {
    let mut spec = paper_spec();
    spec.strategy = StrategyRef {
        key: "trend.ema-cross".into(),
        version: "1.0.0".into(),
    };
    spec.strategy_parameters = serde_json::json!({
        "fast_period": 5,
        "slow_period": 15,
        "trade_size": "0.010",
        "price_source": "bar_close"
    });
    spec.data_clients[0].instruments = vec![
        InstrumentId("BTCUSDT-PERP.BINANCE".into()),
        InstrumentId("ETHUSDT-PERP.BINANCE".into()),
    ];
    spec.data_clients[0].subscriptions = vec![
        DataSubscription::Quotes,
        DataSubscription::Bars(mountainsea_core::BarInterval::Minute1),
    ];
    let plan = build_paper_clients(&spec).unwrap();
    let registrations = assemble_paper_node(plan).unwrap();
    assert_eq!(registrations.strategy_key(), "trend.ema-cross");
    assert_eq!(registrations.data_client_ids(), ["binance-md"]);
    assert!(!registrations.is_built());
}

#[test]
fn paper_assembler_accepts_native_bar_ema_strategy_and_requires_bar_subscription() {
    let mut spec = paper_spec();
    spec.strategy = StrategyRef {
        key: "native.bar-ema".into(),
        version: "1.0.0".into(),
    };
    spec.strategy_parameters = serde_json::json!({
        "fast_period": 5,
        "slow_period": 15,
        "trade_size": "0.010",
        "reduce_only_exit": true,
        "close_on_stop": true
    });
    spec.data_clients[0].instruments = vec![
        InstrumentId("BTCUSDT-PERP.BINANCE".into()),
        InstrumentId("ETHUSDT-PERP.BINANCE".into()),
    ];
    spec.data_clients[0].subscriptions = vec![
        DataSubscription::Quotes,
        DataSubscription::Bars(mountainsea_core::BarInterval::Minute1),
    ];

    let plan = build_paper_clients(&spec).unwrap();
    let registrations = assemble_paper_node(plan).unwrap();
    assert_eq!(registrations.strategy_key(), "native.bar-ema");
    assert_eq!(registrations.strategy_version(), "1.0.0");
    assert!(!registrations.is_built());

    // Missing bars:* subscription must be rejected statically at assembly time.
    let mut quotes_only = spec.clone();
    quotes_only.data_clients[0].subscriptions = vec![DataSubscription::Quotes];
    let quotes_only_plan = build_paper_clients(&quotes_only).unwrap();
    assert!(assemble_paper_node(quotes_only_plan).is_err());

    // Invalid native strategy parameters must be rejected in build_paper_clients.
    let mut bad_params = spec;
    bad_params.strategy_parameters = serde_json::json!({
        "fast_period": 20,
        "slow_period": 10,
        "trade_size": "0.010"
    });
    assert!(matches!(
        build_paper_clients(&bad_params),
        Err(BuilderError::Unsupported {
            path: "strategy.parameters",
            ..
        })
    ));
}

#[cfg(feature = "binance-usdm-exec")]
#[test]
fn venue_paper_assembler_registers_binance_testnet_and_demo_exec_without_building_node() {
    use crate::{
        DataTransportOptions, VenueExecutionCredentials, build_venue_paper_clients_with_transport,
    };
    use mountainsea_core::{
        ExecutionEnvironment, ExecutionMode, ReconciliationSpec, SecretRef, StopExecutionPolicy,
    };

    let mut spec = paper_spec();
    spec.data_clients[0].environment = DataEnvironment::Demo;
    spec.execution = ExecutionSpec {
        id: ClientId("binance-demo-exec".into()),
        mode: ExecutionMode::Venue,
        venue: Venue::Binance,
        product: Product::UsdM,
        account_binding: AccountBinding("demo:btc-sim".into()),
        environment: Some(ExecutionEnvironment::Demo),
        credential_ref: Some(SecretRef("secret:demo:btc".into())),
        oms_mode: None,
        margin_mode: None,
        default_leverage: Some(5),
        use_ws_trading: None,
        reconciliation: Some(ReconciliationSpec::default()),
        on_stop_policy: Some(StopExecutionPolicy::CancelOpenOrders),
        live_approval_ref: None,
    };
    let credentials = VenueExecutionCredentials::new("DEMO_KEY", "DEMO_SECRET").unwrap();
    let plan =
        build_venue_paper_clients_with_transport(&spec, &credentials, &DataTransportOptions::new())
            .unwrap();
    let registrations = assemble_paper_node(plan).unwrap();
    assert_eq!(registrations.data_client_ids(), ["binance-md"]);
    assert!(registrations.simulated_execution_client_ids().is_empty());
    assert_eq!(
        registrations.venue_execution_client_ids(),
        ["binance-demo-exec"]
    );
    assert!(!registrations.is_built());
}

#[cfg(feature = "polymarket-data")]
#[test]
fn polymarket_paper_assembler_registers_data_and_cash_sandbox_without_starting_node() {
    use mountainsea_core::PolymarketDiscoverySpec;

    let sample_id = "0x7ad403c3508f8e3912940fd1a913f227591145ca0614074208e0b962d5fcc422-16040015440196279900485035793550429453516625694844857319147506590755961451627.POLYMARKET";
    let mut spec = paper_spec();
    spec.run_id = RunId("paper-polymarket-smoke".into());
    spec.data_clients = vec![DataClientSpec {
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
            ..Default::default()
        }),
    }];
    spec.execution = ExecutionSpec::sandbox(
        ClientId("polymarket-paper".into()),
        Venue::Polymarket,
        Product::Prediction,
        AccountBinding("paper:polymarket".into()),
    );

    let plan = build_paper_clients(&spec).unwrap();
    let registrations = assemble_paper_node(plan).unwrap();
    assert_eq!(registrations.data_client_ids(), ["polymarket-md"]);
    assert_eq!(
        registrations.simulated_execution_client_ids(),
        ["polymarket-paper"]
    );
    assert_eq!(registrations.strategy_key(), "smoke.exec-tester");
    assert!(!registrations.is_built());
}
