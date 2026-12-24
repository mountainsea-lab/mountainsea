#![cfg(all(feature = "paper-live-node", feature = "backtest-engine"))]

//! Strategy parity integration test: proves that the exact same `mountainsea-strategy`
//! implementation (`trend.ema-cross@1.0.0`) fed the exact same deterministic quote sequence
//! produces identical fill count and order side sequence across:
//! 1. `BacktestEngine` (offline deterministic replay)
//! 2. Hosted `LiveNode` + `SandboxExecutionClient` (Paper runtime path)

use std::{
    cell::RefCell,
    rc::Rc,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use mountainsea_core::{
    AllowedSides, BacktestAccountType, BacktestBookType, BacktestDataFormat,
    BacktestDataSourceSpec, BacktestInstrumentSpec, BacktestOmsType, BacktestRunSpec,
    BacktestVenueSpec, BarInterval, DataSubscription, InstrumentId, Product, RiskLimitsSpec, RunId,
    RunKind, StrategyRef, TradingProfile, Venue as DomainVenue,
};
use mountainsea_nautilus::{
    DataConnectionObserver, LiveNodeStrategyRegistrar, MountainSeaRuntimeObserver,
    NATIVE_STRATEGY_ID, NautilusSharedStrategy, ObservedDataClientFactory, PaperNodeCoordinator,
    PaperPhase, PaperRunOutcome, PaperTelemetrySink, PlatformRiskLimits, RuntimeControlCommandKind,
    RuntimeControlHandle, SharedRiskGuard, SharedStrategyMetrics, ShutdownConfig,
    TargetStrategyActions, build_backtest_instrument, run_backtest_with_bars,
    run_backtest_with_quotes, to_nautilus_bar_type,
};
use mountainsea_strategy::{
    EMA_CROSS_STRATEGY_KEY, EMA_CROSS_STRATEGY_VERSION, NATIVE_BAR_EMA_KEY, NATIVE_BAR_EMA_VERSION,
    NativeStrategyLaunchContext, OrderSide as DomainOrderSide, register_native_strategy,
    static_signal_strategy,
};
use nautilus_common::{
    cache::CacheView,
    clients::DataClient,
    clock::Clock,
    enums::Environment,
    factories::{ClientConfig, DataClientFactory},
    live::{runner::get_data_event_sender, sender::EventSender},
    messages::{
        DataEvent,
        data::{SubscribeBars, SubscribeInstrument, SubscribeQuotes},
    },
};
use nautilus_core::UnixNanos;
use nautilus_execution::models::{
    fee::{FeeModelAny, MakerTakerFeeModel},
    fill::{DefaultFillModel, FillModelAny},
};
use nautilus_live::node::LiveNode;
use nautilus_model::{
    data::{Bar, Data, QuoteTick},
    identifiers::{ClientId, InstrumentId as NautilusInstrumentId, StrategyId, TraderId, Venue},
    types::{Currency, Money, Price, Quantity},
};
use nautilus_sandbox::{SandboxExecutionClientConfig, SandboxExecutionClientFactory};
use rust_decimal::Decimal;
use serde_json::json;

static LIVE_NODE_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn parity_spec() -> BacktestRunSpec {
    BacktestRunSpec {
        schema_version: 1,
        run_id: RunId("parity-ema-btc".into()),
        kind: RunKind::Backtest,
        trading_profile: TradingProfile::Backtest,
        strategy: StrategyRef {
            key: EMA_CROSS_STRATEGY_KEY.into(),
            version: EMA_CROSS_STRATEGY_VERSION.into(),
        },
        strategy_parameters: json!({
            "fast_period": 3,
            "slow_period": 6,
            "trade_size": "0.010"
        }),
        venue: BacktestVenueSpec {
            venue: DomainVenue::Binance,
            product: Product::UsdM,
            oms_type: BacktestOmsType::Netting,
            account_type: BacktestAccountType::Margin,
            book_type: BacktestBookType::L1Mbp,
            starting_balance: "10000.00".into(),
            base_currency: "USDT".into(),
            maker_fee_bps: "2".into(),
            taker_fee_bps: "5".into(),
            slippage_bps: None,
            latency_ms: None,
            default_leverage: None,
        },
        instrument: BacktestInstrumentSpec {
            id: InstrumentId("BTCUSDT-PERP.BINANCE".into()),
            raw_symbol: "BTCUSDT".into(),
            base_currency: "BTC".into(),
            quote_currency: "USDT".into(),
            settlement_currency: "USDT".into(),
            price_precision: 2,
            size_precision: 3,
            price_increment: "0.10".into(),
            size_increment: "0.001".into(),
            margin_init: "0.05".into(),
            margin_maint: "0.025".into(),
            outcome: None,
            activation_ns: None,
            expiration_ns: None,
        },
        data: BacktestDataSourceSpec {
            format: BacktestDataFormat::QuoteCsv,
            path: "in-memory".into(),
            bar_interval: None,
            data_types: Vec::new(),
            chunk_size: None,
            extra_instruments: Vec::new(),
        },
        start_ts_ns: None,
        end_ts_ns: None,
        risk_profile: "parity-test".into(),
        risk_limits: None,
    }
}

fn parity_quotes(instrument_id: NautilusInstrumentId) -> Vec<QuoteTick> {
    let base_ts: u64 = 1_735_689_600_000_000_000;
    let step_ns: u64 = 1_000_000_000;
    let mut mids = vec![50_000.0; 8];
    for i in 1..=14 {
        mids.push(50_000.0 + f64::from(i) * 80.0);
    }
    for i in 1..=18 {
        mids.push(51_120.0 - f64::from(i) * 80.0);
    }
    mids.into_iter()
        .enumerate()
        .map(|(idx, mid)| {
            let ts = UnixNanos::from(base_ts + (idx as u64) * step_ns);
            QuoteTick::new(
                instrument_id,
                Price::from(format!("{:.2}", mid - 0.50).as_str()),
                Price::from(format!("{:.2}", mid + 0.50).as_str()),
                Quantity::from("1.000"),
                Quantity::from("1.000"),
                ts,
                ts,
            )
        })
        .collect()
}

#[derive(Debug)]
struct ParityFixtureConfig;
impl ClientConfig for ParityFixtureConfig {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

#[derive(Debug, Default)]
struct ParityFixtureState {
    sender: OnceLock<EventSender<DataEvent>>,
    subscribed: AtomicBool,
    subscribed_notify: tokio::sync::Notify,
}

struct ParityFixtureClient {
    client_id: ClientId,
    connected: bool,
    state: Arc<ParityFixtureState>,
}

#[async_trait(?Send)]
impl DataClient for ParityFixtureClient {
    fn client_id(&self) -> ClientId {
        self.client_id
    }

    fn venue(&self) -> Option<Venue> {
        Some(Venue::from("BINANCE"))
    }

    fn start(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    fn reset(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    fn dispose(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    fn is_connected(&self) -> bool {
        self.connected
    }

    fn is_disconnected(&self) -> bool {
        !self.connected
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        let _ = self.state.sender.set(get_data_event_sender());
        self.connected = true;
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.connected = false;
        Ok(())
    }

    fn subscribe_instrument(&mut self, _cmd: SubscribeInstrument) -> anyhow::Result<()> {
        Ok(())
    }

    fn subscribe_quotes(&mut self, _cmd: SubscribeQuotes) -> anyhow::Result<()> {
        self.state.subscribed.store(true, Ordering::SeqCst);
        self.state.subscribed_notify.notify_waiters();
        Ok(())
    }

    fn subscribe_bars(&mut self, _cmd: SubscribeBars) -> anyhow::Result<()> {
        self.state.subscribed.store(true, Ordering::SeqCst);
        self.state.subscribed_notify.notify_waiters();
        Ok(())
    }
}

#[derive(Debug)]
struct ParityFixtureFactory(Arc<ParityFixtureState>);

impl DataClientFactory for ParityFixtureFactory {
    fn create(
        &self,
        name: &str,
        _config: &dyn ClientConfig,
        _cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn DataClient>> {
        Ok(Box::new(ParityFixtureClient {
            client_id: ClientId::from(name),
            connected: false,
            state: Arc::clone(&self.0),
        }))
    }

    fn name(&self) -> &'static str {
        "PARITY-FIXTURE"
    }

    fn config_type(&self) -> &'static str {
        "ParityFixtureConfig"
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_ema_cross_strategy_matches_between_backtest_engine_and_paper_sandbox() {
    let _guard = LIVE_NODE_LOCK.lock().await;
    let spec = parity_spec();
    let instrument_id = NautilusInstrumentId::from("BTCUSDT-PERP.BINANCE");
    let quotes = parity_quotes(instrument_id);

    // 1. Run in BacktestEngine
    let backtest_first = run_backtest_with_quotes(&spec, quotes.clone()).unwrap();
    let backtest_second = run_backtest_with_quotes(&spec, quotes.clone()).unwrap();
    assert_eq!(
        backtest_first.canonical_result_digest,
        backtest_second.canonical_result_digest
    );
    assert_eq!(
        backtest_first.filled_sides,
        vec![DomainOrderSide::Buy, DomainOrderSide::Sell]
    );

    // 2. Run the exact same mountainsea-strategy implementation in Hosted LiveNode + Sandbox
    let fixture_state = Arc::new(ParityFixtureState::default());
    let data_observer = DataConnectionObserver::new(["PARITY-MD".to_owned()]);
    let factory = ObservedDataClientFactory::wrap(
        Box::new(ParityFixtureFactory(Arc::clone(&fixture_state))),
        data_observer.clone(),
    );
    let builder = LiveNode::builder(TraderId::from("MOUNTAINSEA-PARITY"), Environment::Live)
        .unwrap()
        .with_reconciliation(false)
        .with_timeout_connection_secs(2)
        .with_timeout_disconnection_secs(2)
        .with_delay_post_stop_secs(0)
        .add_data_client(
            Some("PARITY-MD".into()),
            Box::new(factory),
            Box::new(ParityFixtureConfig),
        )
        .unwrap();

    let sandbox_config = SandboxExecutionClientConfig {
        venue: Venue::from("BINANCE"),
        starting_balances: vec![Money::new(10_000.0, Currency::USDT())],
        base_currency: Some(Currency::USDT()),
        oms_type: nautilus_model::enums::OmsType::Netting,
        account_type: nautilus_model::enums::AccountType::Margin,
        default_leverage: Decimal::ONE,
        leverages: Default::default(),
        book_type: nautilus_model::enums::BookType::L1_MBP,
        frozen_account: false,
        bar_execution: false,
        trade_execution: false,
        reject_stop_orders: true,
        support_gtd_orders: true,
        support_contingent_orders: true,
        use_position_ids: true,
        use_random_ids: false,
        use_reduce_only: true,
        fill_model: Some(FillModelAny::Default(DefaultFillModel::default())),
        fee_model: Some(FeeModelAny::MakerTaker(MakerTakerFeeModel::new(
            Decimal::new(2, 4),
            Decimal::new(5, 4),
        ))),
        ..Default::default()
    };
    let builder = builder
        .add_simulated_exec_client(
            Some("PARITY-SANDBOX".into()),
            Box::new(SandboxExecutionClientFactory::new()),
            Box::new(sandbox_config),
        )
        .unwrap();

    let paper_metrics = Arc::new(SharedStrategyMetrics::default());
    let metrics_for_strategy = Arc::clone(&paper_metrics);
    let (telemetry_sink, telemetry_handle) = PaperTelemetrySink::pair();
    let signal_strategy = static_signal_strategy(
        &spec.strategy.key,
        &spec.strategy.version,
        &spec.strategy_parameters,
    )
    .unwrap();

    let coordinator = PaperNodeCoordinator::build_hosted(
        builder,
        data_observer,
        vec!["PARITY-MD".into()],
        vec!["BTCUSDT-PERP.BINANCE".into()],
        ShutdownConfig {
            stop_deadline: Duration::from_secs(5),
            finalization_grace: Duration::from_secs(2),
        },
        move |node, reporter| {
            let shared = NautilusSharedStrategy::new(
                StrategyId::from("PARITY-001"),
                instrument_id,
                Some(ClientId::from("PARITY-MD")),
                signal_strategy,
                metrics_for_strategy,
            )
            .with_readiness(reporter)
            .with_telemetry(telemetry_sink);
            node.add_strategy(shared)
        },
    )
    .unwrap();

    let readiness = coordinator.readiness();
    let shutdown = coordinator.shutdown_handle();
    let run_fut = coordinator.run();
    let instrument = build_backtest_instrument(&spec.instrument).unwrap();

    let metrics_for_driver = Arc::clone(&paper_metrics);
    let expected_fills = backtest_first.fills_observed;
    let driver = async move {
        // Wait until LiveNode has connected and strategy subscribed to quotes.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !fixture_state.subscribed.load(Ordering::SeqCst) {
            tokio::select! {
                () = fixture_state.subscribed_notify.notified() => {}
                () = tokio::time::sleep_until(deadline) => panic!("timed out waiting for quote subscription"),
            }
        }
        let sender = fixture_state
            .sender
            .get()
            .expect("data sender must exist after connect");
        sender
            .send(DataEvent::Data(Data::Instrument(Box::new(instrument))))
            .unwrap();
        for q in quotes {
            sender.send(DataEvent::Data(Data::Quote(q))).unwrap();
        }

        let ready_report = tokio::time::timeout(
            Duration::from_secs(5),
            readiness.wait_for_ready_or_terminal(),
        )
        .await
        .expect("readiness wait timed out");
        assert_eq!(ready_report.phase, PaperPhase::Ready);

        // Wait briefly for all fills to settle in the local Sandbox matching engine.
        let fill_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while metrics_for_driver.fills_observed() < expected_fills {
            assert!(
                tokio::time::Instant::now() < fill_deadline,
                "timed out waiting for Sandbox fills; got {} expected {}",
                metrics_for_driver.fills_observed(),
                expected_fills
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        shutdown.request_stop();
    };

    let (outcome, ()) = tokio::join!(run_fut, driver);
    assert!(
        matches!(outcome, PaperRunOutcome::Stopped { .. }),
        "expected clean Paper stop, got {outcome:?}"
    );
    assert_eq!(
        paper_metrics.quotes_received(),
        backtest_first.quotes_processed
    );
    assert_eq!(
        paper_metrics.orders_submitted(),
        backtest_first.total_orders
    );
    assert_eq!(
        paper_metrics.fills_observed(),
        backtest_first.fills_observed
    );
    assert_eq!(paper_metrics.filled_sides(), backtest_first.filled_sides);

    // 3. Verify Paper telemetry captured real orders, fills, account equity, and position snapshot.
    let delta = telemetry_handle.drain_delta();
    assert!(delta.changed);
    assert_eq!(
        delta.snapshot.quotes_received,
        backtest_first.quotes_processed as u64
    );
    assert_eq!(
        delta.snapshot.orders_submitted,
        backtest_first.total_orders as u64
    );
    assert_eq!(
        delta.snapshot.fills_observed,
        backtest_first.fills_observed as u64
    );
    assert_eq!(delta.new_fills.len(), backtest_first.fills_observed);
    assert_eq!(
        delta
            .new_orders
            .iter()
            .filter(|o| o.status == "submitted")
            .count(),
        backtest_first.total_orders
    );
    assert_eq!(
        delta
            .new_orders
            .iter()
            .filter(|o| o.status == "filled")
            .count(),
        backtest_first.fills_observed
    );
    let account = delta
        .snapshot
        .account
        .expect("Paper account snapshot must be captured");
    assert_eq!(account.venue, "BINANCE");
    assert!(
        account.equity.contains_key("USDT"),
        "expected USDT equity in account snapshot: {account:?}"
    );
    assert_eq!(delta.snapshot.positions.len(), 1);
    assert_eq!(
        delta.snapshot.positions[0].instrument_id,
        "BTCUSDT-PERP.BINANCE"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_ema_cross_bar_strategy_matches_between_backtest_engine_and_paper_sandbox() {
    let _guard = LIVE_NODE_LOCK.lock().await;
    let mut spec = parity_spec();
    spec.run_id = RunId("parity-ema-btc-bars".into());
    spec.strategy_parameters = json!({
        "fast_period": 3,
        "slow_period": 6,
        "trade_size": "0.010",
        "price_source": "bar_close"
    });
    spec.data = BacktestDataSourceSpec {
        format: BacktestDataFormat::BarCsv,
        path: "in-memory-bars".into(),
        bar_interval: Some(BarInterval::Minute1),
        data_types: Vec::new(),
        chunk_size: None,
        extra_instruments: Vec::new(),
    };

    let instrument_id = NautilusInstrumentId::from("BTCUSDT-PERP.BINANCE");
    let bar_type = to_nautilus_bar_type(instrument_id, BarInterval::Minute1);
    let base_ts: u64 = 1_735_689_600_000_000_000;
    let step_ns: u64 = 60_000_000_000;
    let mut closes = vec![50_000.0; 8];
    for i in 1..=14 {
        closes.push(50_000.0 + f64::from(i) * 80.0);
    }
    for i in 1..=18 {
        closes.push(51_120.0 - f64::from(i) * 80.0);
    }
    let bars: Vec<Bar> = closes
        .into_iter()
        .enumerate()
        .map(|(idx, close)| {
            let ts = UnixNanos::from(base_ts + (idx as u64) * step_ns);
            Bar::new(
                bar_type,
                Price::from(format!("{close:.2}").as_str()),
                Price::from(format!("{:.2}", close + 15.0).as_str()),
                Price::from(format!("{:.2}", close - 15.0).as_str()),
                Price::from(format!("{close:.2}").as_str()),
                Quantity::from("10.000"),
                ts,
                ts,
            )
        })
        .collect();

    // 1. Run bar-driven strategy in BacktestEngine
    let backtest_first = run_backtest_with_bars(&spec, bars.clone()).unwrap();
    let backtest_second = run_backtest_with_bars(&spec, bars.clone()).unwrap();
    assert_eq!(backtest_first.bars_processed, 40);
    assert_eq!(backtest_first.quotes_processed, 0);
    assert_eq!(
        backtest_first.canonical_result_digest,
        backtest_second.canonical_result_digest
    );
    assert_eq!(
        backtest_first.filled_sides,
        vec![DomainOrderSide::Buy, DomainOrderSide::Sell]
    );

    // 2. Run the exact same bar-driven strategy in Hosted LiveNode + Sandbox
    let fixture_state = Arc::new(ParityFixtureState::default());
    let data_observer = DataConnectionObserver::new(["PARITY-BAR-MD".to_owned()]);
    let factory = ObservedDataClientFactory::wrap(
        Box::new(ParityFixtureFactory(Arc::clone(&fixture_state))),
        data_observer.clone(),
    );
    let builder = LiveNode::builder(TraderId::from("MOUNTAINSEA-BAR-PARITY"), Environment::Live)
        .unwrap()
        .with_reconciliation(false)
        .with_timeout_connection_secs(2)
        .with_timeout_disconnection_secs(2)
        .with_delay_post_stop_secs(0)
        .add_data_client(
            Some("PARITY-BAR-MD".into()),
            Box::new(factory),
            Box::new(ParityFixtureConfig),
        )
        .unwrap();

    let sandbox_config = SandboxExecutionClientConfig {
        venue: Venue::from("BINANCE"),
        starting_balances: vec![Money::new(10_000.0, Currency::USDT())],
        base_currency: Some(Currency::USDT()),
        oms_type: nautilus_model::enums::OmsType::Netting,
        account_type: nautilus_model::enums::AccountType::Margin,
        default_leverage: Decimal::ONE,
        leverages: Default::default(),
        book_type: nautilus_model::enums::BookType::L1_MBP,
        frozen_account: false,
        bar_execution: true,
        trade_execution: false,
        reject_stop_orders: true,
        support_gtd_orders: true,
        support_contingent_orders: true,
        use_position_ids: true,
        use_random_ids: false,
        use_reduce_only: true,
        fill_model: Some(FillModelAny::Default(DefaultFillModel::default())),
        fee_model: Some(FeeModelAny::MakerTaker(MakerTakerFeeModel::new(
            Decimal::new(2, 4),
            Decimal::new(5, 4),
        ))),
        ..Default::default()
    };
    let builder = builder
        .add_simulated_exec_client(
            Some("PARITY-BAR-SANDBOX".into()),
            Box::new(SandboxExecutionClientFactory::new()),
            Box::new(sandbox_config),
        )
        .unwrap();

    let paper_metrics = Arc::new(SharedStrategyMetrics::default());
    let metrics_for_strategy = Arc::clone(&paper_metrics);
    let (telemetry_sink, telemetry_handle) = PaperTelemetrySink::pair();
    let signal_strategy = static_signal_strategy(
        &spec.strategy.key,
        &spec.strategy.version,
        &spec.strategy_parameters,
    )
    .unwrap();

    let coordinator = PaperNodeCoordinator::build_hosted(
        builder,
        data_observer,
        vec!["PARITY-BAR-MD".into()],
        vec!["BTCUSDT-PERP.BINANCE".into()],
        ShutdownConfig {
            stop_deadline: Duration::from_secs(5),
            finalization_grace: Duration::from_secs(2),
        },
        move |node, reporter| {
            let shared = NautilusSharedStrategy::new_multi(
                StrategyId::from("PARITY-BAR-001"),
                vec![instrument_id],
                vec![DataSubscription::Bars(BarInterval::Minute1)],
                Some(ClientId::from("PARITY-BAR-MD")),
                signal_strategy,
                metrics_for_strategy,
            )
            .with_readiness(reporter)
            .with_telemetry(telemetry_sink);
            node.add_strategy(shared)
        },
    )
    .unwrap();

    let readiness = coordinator.readiness();
    let shutdown = coordinator.shutdown_handle();
    let run_fut = coordinator.run();
    let instrument = build_backtest_instrument(&spec.instrument).unwrap();

    let metrics_for_driver = Arc::clone(&paper_metrics);
    let expected_fills = backtest_first.fills_observed;
    let driver = async move {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !fixture_state.subscribed.load(Ordering::SeqCst) {
            tokio::select! {
                () = fixture_state.subscribed_notify.notified() => {}
                () = tokio::time::sleep_until(deadline) => panic!("timed out waiting for bar subscription"),
            }
        }
        let sender = fixture_state
            .sender
            .get()
            .expect("data sender must exist after connect");
        sender
            .send(DataEvent::Data(Data::Instrument(Box::new(instrument))))
            .unwrap();
        for bar in bars {
            sender.send(DataEvent::Data(Data::Bar(bar))).unwrap();
        }

        let ready_report = tokio::time::timeout(
            Duration::from_secs(5),
            readiness.wait_for_ready_or_terminal(),
        )
        .await
        .expect("readiness wait timed out");
        assert_eq!(ready_report.phase, PaperPhase::Ready);

        let fill_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while metrics_for_driver.fills_observed() < expected_fills {
            assert!(
                tokio::time::Instant::now() < fill_deadline,
                "timed out waiting for Sandbox bar fills; got {} expected {}",
                metrics_for_driver.fills_observed(),
                expected_fills
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        shutdown.request_stop();
    };

    let (outcome, ()) = tokio::join!(run_fut, driver);
    assert!(
        matches!(outcome, PaperRunOutcome::Stopped { .. }),
        "expected clean Paper stop, got {outcome:?}"
    );
    assert_eq!(paper_metrics.bars_received(), backtest_first.bars_processed);
    assert_eq!(
        paper_metrics.orders_submitted(),
        backtest_first.total_orders
    );
    assert_eq!(
        paper_metrics.fills_observed(),
        backtest_first.fills_observed
    );
    assert_eq!(paper_metrics.filled_sides(), backtest_first.filled_sides);

    let delta = telemetry_handle.drain_delta();
    assert!(delta.changed);
    assert_eq!(
        delta.snapshot.bars_received,
        backtest_first.bars_processed as u64
    );
    assert!(delta.snapshot.last_bar_close.is_some());
    assert_eq!(delta.new_fills.len(), backtest_first.fills_observed);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_bar_ema_strategy_matches_between_backtest_engine_and_paper_sandbox() {
    let _guard = LIVE_NODE_LOCK.lock().await;
    let mut spec = parity_spec();
    spec.run_id = RunId("parity-native-bar-ema".into());
    spec.strategy = StrategyRef {
        key: NATIVE_BAR_EMA_KEY.into(),
        version: NATIVE_BAR_EMA_VERSION.into(),
    };
    spec.strategy_parameters = json!({
        "fast_period": 3,
        "slow_period": 6,
        "trade_size": "0.010",
        "reduce_only_exit": true,
        "close_on_stop": false
    });
    spec.data = BacktestDataSourceSpec {
        format: BacktestDataFormat::BarCsv,
        path: "in-memory-native-bars".into(),
        bar_interval: Some(BarInterval::Minute1),
        data_types: Vec::new(),
        chunk_size: None,
        extra_instruments: Vec::new(),
    };

    let instrument_id = NautilusInstrumentId::from("BTCUSDT-PERP.BINANCE");
    let bar_type = to_nautilus_bar_type(instrument_id, BarInterval::Minute1);
    let base_ts: u64 = 1_735_689_600_000_000_000;
    let step_ns: u64 = 60_000_000_000;
    let mut closes = vec![50_000.0; 8];
    for i in 1..=14 {
        closes.push(50_000.0 + f64::from(i) * 80.0);
    }
    for i in 1..=18 {
        closes.push(51_120.0 - f64::from(i) * 80.0);
    }
    let bars: Vec<Bar> = closes
        .into_iter()
        .enumerate()
        .map(|(idx, close)| {
            let ts = UnixNanos::from(base_ts + (idx as u64) * step_ns);
            Bar::new(
                bar_type,
                Price::from(format!("{close:.2}").as_str()),
                Price::from(format!("{:.2}", close + 15.0).as_str()),
                Price::from(format!("{:.2}", close - 15.0).as_str()),
                Price::from(format!("{close:.2}").as_str()),
                Quantity::from("10.000"),
                ts,
                ts,
            )
        })
        .collect();

    // 1. Run native.bar-ema@1.0.0 in BacktestEngine
    let backtest_first = run_backtest_with_bars(&spec, bars.clone()).unwrap();
    let backtest_second = run_backtest_with_bars(&spec, bars.clone()).unwrap();
    assert_eq!(backtest_first.bars_processed, 40);
    assert_eq!(backtest_first.quotes_processed, 0);
    assert_eq!(backtest_first.total_orders, 3);
    assert_eq!(backtest_first.fills_observed, 3);
    assert_eq!(
        backtest_first.canonical_result_digest,
        backtest_second.canonical_result_digest
    );
    assert_eq!(
        backtest_first.filled_sides,
        vec![
            DomainOrderSide::Buy,
            DomainOrderSide::Sell,
            DomainOrderSide::Sell
        ]
    );

    // 2. Run the exact same native Nautilus strategy in Hosted LiveNode + Sandbox + Observer
    let fixture_state = Arc::new(ParityFixtureState::default());
    let data_observer = DataConnectionObserver::new(["PARITY-NATIVE-MD".to_owned()]);
    let factory = ObservedDataClientFactory::wrap(
        Box::new(ParityFixtureFactory(Arc::clone(&fixture_state))),
        data_observer.clone(),
    );
    let builder = LiveNode::builder(
        TraderId::from("MOUNTAINSEA-NATIVE-PARITY"),
        Environment::Live,
    )
    .unwrap()
    .with_reconciliation(false)
    .with_timeout_connection_secs(2)
    .with_timeout_disconnection_secs(2)
    .with_delay_post_stop_secs(0)
    .add_data_client(
        Some("PARITY-NATIVE-MD".into()),
        Box::new(factory),
        Box::new(ParityFixtureConfig),
    )
    .unwrap();

    let sandbox_config = SandboxExecutionClientConfig {
        venue: Venue::from("BINANCE"),
        starting_balances: vec![Money::new(10_000.0, Currency::USDT())],
        base_currency: Some(Currency::USDT()),
        oms_type: nautilus_model::enums::OmsType::Netting,
        account_type: nautilus_model::enums::AccountType::Margin,
        default_leverage: Decimal::ONE,
        leverages: Default::default(),
        book_type: nautilus_model::enums::BookType::L1_MBP,
        frozen_account: false,
        bar_execution: true,
        trade_execution: false,
        reject_stop_orders: true,
        support_gtd_orders: true,
        support_contingent_orders: true,
        use_position_ids: true,
        use_random_ids: false,
        use_reduce_only: true,
        fill_model: Some(FillModelAny::Default(DefaultFillModel::default())),
        fee_model: Some(FeeModelAny::MakerTaker(MakerTakerFeeModel::new(
            Decimal::new(2, 4),
            Decimal::new(5, 4),
        ))),
        ..Default::default()
    };
    let builder = builder
        .add_simulated_exec_client(
            Some("PARITY-NATIVE-SANDBOX".into()),
            Box::new(SandboxExecutionClientFactory::new()),
            Box::new(sandbox_config),
        )
        .unwrap();

    let paper_metrics = Arc::new(SharedStrategyMetrics::default());
    let metrics_for_observer = Arc::clone(&paper_metrics);
    let (telemetry_sink, telemetry_handle) = PaperTelemetrySink::pair();
    let strategy_key = spec.strategy.key.clone();
    let strategy_version = spec.strategy.version.clone();
    let strategy_parameters = spec.strategy_parameters.clone();

    let coordinator = PaperNodeCoordinator::build_hosted(
        builder,
        data_observer,
        vec!["PARITY-NATIVE-MD".into()],
        vec!["BTCUSDT-PERP.BINANCE".into()],
        ShutdownConfig {
            stop_deadline: Duration::from_secs(5),
            finalization_grace: Duration::from_secs(2),
        },
        move |node, reporter| {
            let native_strategy_id = StrategyId::from(NATIVE_STRATEGY_ID);
            let client_id = ClientId::from("PARITY-NATIVE-MD");
            let subscriptions = vec![DataSubscription::Bars(BarInterval::Minute1)];

            let observer = MountainSeaRuntimeObserver::new(
                native_strategy_id,
                vec![instrument_id],
                subscriptions.clone(),
                Some(client_id),
                metrics_for_observer,
            )
            .with_readiness(reporter)
            .with_telemetry(telemetry_sink);
            node.add_strategy(observer)?;

            let ctx = NativeStrategyLaunchContext {
                strategy_id: native_strategy_id,
                client_id: Some(client_id),
                instruments: vec![instrument_id],
                subscriptions,
                bar_types: vec![bar_type],
                parameters: strategy_parameters,
                metrics_sink: None,
            };
            let mut registrar = LiveNodeStrategyRegistrar::new(node);
            let registered =
                register_native_strategy(&strategy_key, &strategy_version, ctx, &mut registrar)?;
            assert!(registered);
            Ok(())
        },
    )
    .unwrap();

    let readiness = coordinator.readiness();
    let shutdown = coordinator.shutdown_handle();
    let run_fut = coordinator.run();
    let instrument = build_backtest_instrument(&spec.instrument).unwrap();

    let metrics_for_driver = Arc::clone(&paper_metrics);
    let expected_fills = backtest_first.fills_observed;
    let driver = async move {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !fixture_state.subscribed.load(Ordering::SeqCst) {
            tokio::select! {
                () = fixture_state.subscribed_notify.notified() => {}
                () = tokio::time::sleep_until(deadline) => panic!("timed out waiting for native bar subscription"),
            }
        }
        let sender = fixture_state
            .sender
            .get()
            .expect("data sender must exist after connect");
        sender
            .send(DataEvent::Data(Data::Instrument(Box::new(instrument))))
            .unwrap();
        for bar in bars {
            sender.send(DataEvent::Data(Data::Bar(bar))).unwrap();
        }

        let ready_report = tokio::time::timeout(
            Duration::from_secs(5),
            readiness.wait_for_ready_or_terminal(),
        )
        .await
        .expect("readiness wait timed out");
        assert_eq!(ready_report.phase, PaperPhase::Ready);

        let fill_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while metrics_for_driver.fills_observed() < expected_fills {
            assert!(
                tokio::time::Instant::now() < fill_deadline,
                "timed out waiting for native Sandbox bar fills; got {} expected {}",
                metrics_for_driver.fills_observed(),
                expected_fills
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        shutdown.request_stop();
    };

    let (outcome, ()) = tokio::join!(run_fut, driver);
    assert!(
        matches!(outcome, PaperRunOutcome::Stopped { .. }),
        "expected clean Paper stop, got {outcome:?}"
    );
    assert_eq!(paper_metrics.bars_received(), backtest_first.bars_processed);
    assert_eq!(
        paper_metrics.orders_submitted(),
        backtest_first.total_orders
    );
    assert_eq!(
        paper_metrics.fills_observed(),
        backtest_first.fills_observed
    );
    assert_eq!(paper_metrics.filled_sides(), backtest_first.filled_sides);

    let delta = telemetry_handle.drain_delta();
    assert!(delta.changed);
    assert_eq!(
        delta.snapshot.bars_received,
        backtest_first.bars_processed as u64
    );
    assert_eq!(
        delta.snapshot.orders_submitted,
        backtest_first.total_orders as u64
    );
    assert_eq!(
        delta.snapshot.fills_observed,
        backtest_first.fills_observed as u64
    );
    assert!(delta.snapshot.last_bar_close.is_some());
    assert_eq!(delta.new_fills.len(), backtest_first.fills_observed);
    assert_eq!(
        delta
            .new_orders
            .iter()
            .filter(|o| o.status == "submitted")
            .count(),
        backtest_first.total_orders
    );
    assert_eq!(
        delta
            .new_orders
            .iter()
            .filter(|o| o.status == "filled")
            .count(),
        backtest_first.fills_observed
    );
    let account = delta
        .snapshot
        .account
        .expect("Paper account snapshot must be captured by observer");
    assert_eq!(account.venue, "BINANCE");
    assert!(account.equity.contains_key("USDT"));
    assert_eq!(delta.snapshot.positions.len(), 1);
    assert_eq!(
        delta.snapshot.positions[0].instrument_id,
        "BTCUSDT-PERP.BINANCE"
    );
    assert_eq!(
        delta.snapshot.positions[0]
            .net_position
            .parse::<Decimal>()
            .unwrap(),
        Decimal::new(-1, 2)
    );
}

#[test]
fn platform_risk_guard_blocks_oversized_and_disallowed_side_orders_in_native_backtest() {
    let mut spec = parity_spec();
    spec.run_id = RunId("risk-guard-native-bt".into());
    spec.strategy = StrategyRef {
        key: NATIVE_BAR_EMA_KEY.into(),
        version: NATIVE_BAR_EMA_VERSION.into(),
    };
    spec.strategy_parameters = json!({
        "fast_period": 3,
        "slow_period": 6,
        "trade_size": "0.010",
        "reduce_only_exit": true,
        "close_on_stop": false
    });
    spec.data = BacktestDataSourceSpec {
        format: BacktestDataFormat::BarCsv,
        path: "in-memory-risk-bars".into(),
        bar_interval: Some(BarInterval::Minute1),
        data_types: Vec::new(),
        chunk_size: None,
        extra_instruments: Vec::new(),
    };

    let instrument_id = NautilusInstrumentId::from("BTCUSDT-PERP.BINANCE");
    let bar_type = to_nautilus_bar_type(instrument_id, BarInterval::Minute1);
    let base_ts: u64 = 1_735_689_600_000_000_000;
    let step_ns: u64 = 60_000_000_000;
    let mut closes = vec![50_000.0; 8];
    for i in 1..=14 {
        closes.push(50_000.0 + f64::from(i) * 80.0);
    }
    for i in 1..=18 {
        closes.push(51_120.0 - f64::from(i) * 80.0);
    }
    let bars: Vec<Bar> = closes
        .into_iter()
        .enumerate()
        .map(|(idx, close)| {
            let ts = UnixNanos::from(base_ts + (idx as u64) * step_ns);
            Bar::new(
                bar_type,
                Price::from(format!("{close:.2}").as_str()),
                Price::from(format!("{:.2}", close + 15.0).as_str()),
                Price::from(format!("{:.2}", close - 15.0).as_str()),
                Price::from(format!("{close:.2}").as_str()),
                Quantity::from("10.000"),
                ts,
                ts,
            )
        })
        .collect();

    // 1. LongOnly: Buy 0.010 allowed -> reduce_only Sell 0.010 (flat) allowed -> new short Sell 0.010 DENIED!
    spec.risk_limits = Some(RiskLimitsSpec {
        allowed_sides: Some(AllowedSides::LongOnly),
        ..Default::default()
    });
    let long_only_out = run_backtest_with_bars(&spec, bars.clone()).unwrap();
    assert_eq!(long_only_out.fills_observed, 2);
    assert_eq!(
        long_only_out.filled_sides,
        vec![DomainOrderSide::Buy, DomainOrderSide::Sell]
    );
    assert_eq!(long_only_out.risk_denials, 1);

    // 2. Tight max_order_notional_usdt = 100.00 blocks all ~$500 opening orders (0 fills, 2 denials).
    spec.risk_limits = Some(RiskLimitsSpec {
        max_order_notional_usdt: Some("100.00".into()),
        ..Default::default()
    });
    let notional_capped = run_backtest_with_bars(&spec, bars).unwrap();
    assert_eq!(notional_capped.fills_observed, 0);
    assert_eq!(notional_capped.risk_denials, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn paper_sandbox_runtime_control_pause_cancel_flatten_resume_and_stop() {
    let _guard = LIVE_NODE_LOCK.lock().await;
    let mut spec = parity_spec();
    spec.run_id = RunId("sandbox-runtime-control".into());
    spec.strategy = StrategyRef {
        key: NATIVE_BAR_EMA_KEY.into(),
        version: NATIVE_BAR_EMA_VERSION.into(),
    };
    spec.strategy_parameters = json!({
        "fast_period": 3,
        "slow_period": 6,
        "trade_size": "0.010",
        "reduce_only_exit": true,
        "close_on_stop": false
    });
    spec.data = BacktestDataSourceSpec {
        format: BacktestDataFormat::BarCsv,
        path: "in-memory-runtime-control".into(),
        bar_interval: Some(BarInterval::Minute1),
        data_types: Vec::new(),
        chunk_size: None,
        extra_instruments: Vec::new(),
    };

    let instrument_id = NautilusInstrumentId::from("BTCUSDT-PERP.BINANCE");
    let bar_type = to_nautilus_bar_type(instrument_id, BarInterval::Minute1);
    let base_ts: u64 = 1_735_689_600_000_000_000;
    let step_ns: u64 = 60_000_000_000;

    let make_bar = |idx: u64, close: f64| {
        let ts = UnixNanos::from(base_ts + idx * step_ns);
        Bar::new(
            bar_type,
            Price::from(format!("{close:.2}").as_str()),
            Price::from(format!("{:.2}", close + 15.0).as_str()),
            Price::from(format!("{:.2}", close - 15.0).as_str()),
            Price::from(format!("{close:.2}").as_str()),
            Quantity::from("10.000"),
            ts,
            ts,
        )
    };

    // Wave 1: flat warmup + uptrend -> triggers Buy 0.010 (long +0.010).
    let mut wave1 = Vec::new();
    for i in 0..8 {
        wave1.push(make_bar(i, 50_000.0));
    }
    for i in 1..=14 {
        wave1.push(make_bar(7 + i, 50_000.0 + (i as f64) * 80.0));
    }
    // Wave 2 (fed while PAUSED): downtrend -> triggers Sell signal; opening Sell must be DENIED
    // while reduce_only close would pass, so let's run with reduce_only_exit = false to prove
    // Pause completely blocks new Sell orders from the paused strategy!
    spec.strategy_parameters = json!({
        "fast_period": 3,
        "slow_period": 6,
        "trade_size": "0.010",
        "reduce_only_exit": false,
        "close_on_stop": false
    });
    let mut wave2 = Vec::new();
    for i in 1..=18 {
        wave2.push(make_bar(21 + i, 51_120.0 - (i as f64) * 80.0));
    }
    let last_close = 51_120.0 - 18.0 * 80.0;
    let settle_bar = make_bar(40, last_close);

    let fixture_state = Arc::new(ParityFixtureState::default());
    let data_observer = DataConnectionObserver::new(["CTRL-MD".to_owned()]);
    let factory = ObservedDataClientFactory::wrap(
        Box::new(ParityFixtureFactory(Arc::clone(&fixture_state))),
        data_observer.clone(),
    );
    let builder = LiveNode::builder(TraderId::from("MOUNTAINSEA-CTRL"), Environment::Live)
        .unwrap()
        .with_reconciliation(false)
        .with_timeout_connection_secs(2)
        .with_timeout_disconnection_secs(2)
        .with_delay_post_stop_secs(0)
        .add_data_client(
            Some("CTRL-MD".into()),
            Box::new(factory),
            Box::new(ParityFixtureConfig),
        )
        .unwrap();

    let sandbox_config = SandboxExecutionClientConfig {
        venue: Venue::from("BINANCE"),
        starting_balances: vec![Money::new(10_000.0, Currency::USDT())],
        base_currency: Some(Currency::USDT()),
        oms_type: nautilus_model::enums::OmsType::Netting,
        account_type: nautilus_model::enums::AccountType::Margin,
        default_leverage: Decimal::ONE,
        leverages: Default::default(),
        book_type: nautilus_model::enums::BookType::L1_MBP,
        frozen_account: false,
        bar_execution: true,
        trade_execution: false,
        reject_stop_orders: true,
        support_gtd_orders: true,
        support_contingent_orders: true,
        use_position_ids: true,
        use_random_ids: false,
        use_reduce_only: true,
        fill_model: Some(FillModelAny::Default(DefaultFillModel::default())),
        fee_model: Some(FeeModelAny::MakerTaker(MakerTakerFeeModel::new(
            Decimal::new(2, 4),
            Decimal::new(5, 4),
        ))),
        ..Default::default()
    };
    let builder = builder
        .add_simulated_exec_client(
            Some("CTRL-SANDBOX".into()),
            Box::new(SandboxExecutionClientFactory::new()),
            Box::new(sandbox_config),
        )
        .unwrap();

    let paper_metrics = Arc::new(SharedStrategyMetrics::default());
    let metrics_for_observer = Arc::clone(&paper_metrics);
    let (telemetry_sink, telemetry_handle) = PaperTelemetrySink::pair();
    let risk_guard = SharedRiskGuard::new(PlatformRiskLimits::default());
    let runtime_control = RuntimeControlHandle::new(risk_guard);
    let runtime_control_for_observer = runtime_control.clone();
    let strategy_key = spec.strategy.key.clone();
    let strategy_version = spec.strategy.version.clone();
    let strategy_parameters = spec.strategy_parameters.clone();

    let coordinator = PaperNodeCoordinator::build_hosted(
        builder,
        data_observer,
        vec!["CTRL-MD".into()],
        vec!["BTCUSDT-PERP.BINANCE".into()],
        ShutdownConfig {
            stop_deadline: Duration::from_secs(5),
            finalization_grace: Duration::from_secs(2),
        },
        move |node, reporter| {
            let native_strategy_id = StrategyId::from(NATIVE_STRATEGY_ID);
            let client_id = ClientId::from("CTRL-MD");
            let subscriptions = vec![DataSubscription::Bars(BarInterval::Minute1)];
            let target_actions = TargetStrategyActions::new();

            let observer = MountainSeaRuntimeObserver::new(
                native_strategy_id,
                vec![instrument_id],
                subscriptions.clone(),
                Some(client_id),
                metrics_for_observer,
            )
            .with_readiness(reporter)
            .with_telemetry(telemetry_sink)
            .with_runtime_control(runtime_control_for_observer, target_actions.clone());
            node.add_strategy(observer)?;

            let ctx = NativeStrategyLaunchContext {
                strategy_id: native_strategy_id,
                client_id: Some(client_id),
                instruments: vec![instrument_id],
                subscriptions,
                bar_types: vec![bar_type],
                parameters: strategy_parameters,
                metrics_sink: None,
            };
            let mut registrar = LiveNodeStrategyRegistrar::with_actions(node, target_actions);
            assert!(register_native_strategy(
                &strategy_key,
                &strategy_version,
                ctx,
                &mut registrar
            )?);
            Ok(())
        },
    )
    .unwrap();

    let readiness = coordinator.readiness();
    let shutdown = coordinator.shutdown_handle();
    let run_fut = coordinator.run();
    let instrument = build_backtest_instrument(&spec.instrument).unwrap();
    let metrics_for_driver = Arc::clone(&paper_metrics);
    let telemetry_for_driver = telemetry_handle.clone();
    let control_for_driver = runtime_control.clone();

    let driver = async move {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !fixture_state.subscribed.load(Ordering::SeqCst) {
            tokio::select! {
                () = fixture_state.subscribed_notify.notified() => {}
                () = tokio::time::sleep_until(deadline) => panic!("timed out waiting for bar subscription"),
            }
        }
        let sender = fixture_state.sender.get().unwrap();
        sender
            .send(DataEvent::Data(Data::Instrument(Box::new(instrument))))
            .unwrap();

        // 1. Feed Wave 1 -> Buy 0.010 opens Long +0.010.
        for bar in wave1 {
            sender.send(DataEvent::Data(Data::Bar(bar))).unwrap();
        }
        let ready = tokio::time::timeout(
            Duration::from_secs(5),
            readiness.wait_for_ready_or_terminal(),
        )
        .await
        .unwrap();
        assert_eq!(ready.phase, PaperPhase::Ready);

        let wait_fill1 = tokio::time::Instant::now() + Duration::from_secs(5);
        while metrics_for_driver.fills_observed() < 1 {
            assert!(
                tokio::time::Instant::now() < wait_fill1,
                "wave1 Buy fill timeout"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            metrics_for_driver.filled_sides(),
            vec![DomainOrderSide::Buy]
        );

        // Helper to wait for a single runtime command completion.
        let wait_cmd = |ctrl: &RuntimeControlHandle, expected_id: &str| {
            let ctrl = ctrl.clone();
            let expected = expected_id.to_owned();
            async move {
                let d = tokio::time::Instant::now() + Duration::from_secs(5);
                loop {
                    for out in ctrl.drain_outcomes() {
                        if out.command_id == expected {
                            return out;
                        }
                    }
                    assert!(
                        tokio::time::Instant::now() < d,
                        "timed out waiting for runtime command {expected}"
                    );
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            }
        };

        // 2. Pause -> verify strategy_paused = true, feed Wave 2 -> Sell signal DENIED!
        assert!(control_for_driver.enqueue(
            "cmd-pause-1".into(),
            RuntimeControlCommandKind::PauseStrategy
        ));
        let pause_out = wait_cmd(&control_for_driver, "cmd-pause-1").await;
        assert!(pause_out.succeeded);
        assert!(control_for_driver.risk_snapshot().strategy_paused);

        for bar in wave2 {
            sender.send(DataEvent::Data(Data::Bar(bar))).unwrap();
        }
        let wait_denial = tokio::time::Instant::now() + Duration::from_secs(5);
        while control_for_driver.risk_snapshot().denials_count < 1 {
            assert!(
                tokio::time::Instant::now() < wait_denial,
                "expected Pause to deny Wave 2 Sell signal"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            metrics_for_driver.fills_observed(),
            1,
            "paused strategy must not fill new opening orders"
        );

        // 3. CancelOpenOrders -> succeeds cleanly.
        assert!(control_for_driver.enqueue(
            "cmd-cancel-1".into(),
            RuntimeControlCommandKind::CancelOpenOrders
        ));
        let cancel_out = wait_cmd(&control_for_driver, "cmd-cancel-1").await;
        assert!(cancel_out.succeeded);

        // 4. FlattenPositions WHILE PAUSED -> reduce_only close bypasses Pause and flattens to 0!
        assert!(control_for_driver.enqueue(
            "cmd-flatten-1".into(),
            RuntimeControlCommandKind::FlattenPositions
        ));
        let flatten_out = wait_cmd(&control_for_driver, "cmd-flatten-1").await;
        assert!(
            flatten_out.succeeded,
            "flatten failed: {}",
            flatten_out.detail
        );

        // Feed one bar so Sandbox bar matching fills the reduce_only market close if needed.
        sender.send(DataEvent::Data(Data::Bar(settle_bar))).unwrap();
        let wait_flat = tokio::time::Instant::now() + Duration::from_secs(5);
        while metrics_for_driver.fills_observed() < 2 {
            assert!(
                tokio::time::Instant::now() < wait_flat,
                "timed out waiting for reduce_only flatten fill"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            metrics_for_driver.filled_sides(),
            vec![DomainOrderSide::Buy, DomainOrderSide::Sell]
        );

        let wait_zero_pos = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let snap = telemetry_for_driver.snapshot();
            if snap
                .positions
                .first()
                .and_then(|p| p.net_position.parse::<Decimal>().ok())
                == Some(Decimal::ZERO)
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < wait_zero_pos,
                "expected net_position == 0 after flatten; got {:?}",
                snap.positions
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // 5. Resume -> clears pause state cleanly.
        assert!(control_for_driver.enqueue(
            "cmd-resume-1".into(),
            RuntimeControlCommandKind::ResumeStrategy
        ));
        let resume_out = wait_cmd(&control_for_driver, "cmd-resume-1").await;
        assert!(resume_out.succeeded);
        assert!(!control_for_driver.risk_snapshot().strategy_paused);

        // 6. Stop cleanly.
        shutdown.request_stop();
    };

    let (outcome, ()) = tokio::join!(run_fut, driver);
    assert!(
        matches!(outcome, PaperRunOutcome::Stopped { .. }),
        "expected clean Paper stop, got {outcome:?}"
    );
    let final_snap = telemetry_handle.snapshot();
    assert!(!final_snap.strategy_paused);
    assert!(!final_snap.risk_kill_switch_tripped);
    assert!(final_snap.risk_denials >= 1);
    assert_eq!(
        final_snap.positions[0]
            .net_position
            .parse::<Decimal>()
            .unwrap(),
        Decimal::ZERO
    );
}

#[derive(Debug)]
struct PolymarketParityClient {
    client_id: ClientId,
    connected: bool,
    state: Arc<ParityFixtureState>,
}

#[async_trait(?Send)]
impl DataClient for PolymarketParityClient {
    fn client_id(&self) -> ClientId {
        self.client_id
    }

    fn venue(&self) -> Option<Venue> {
        Some(Venue::from("POLYMARKET"))
    }

    fn start(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    fn reset(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    fn dispose(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    fn is_connected(&self) -> bool {
        self.connected
    }

    fn is_disconnected(&self) -> bool {
        !self.connected
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        let _ = self.state.sender.set(get_data_event_sender());
        self.connected = true;
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.connected = false;
        Ok(())
    }

    fn subscribe_instrument(&mut self, _cmd: SubscribeInstrument) -> anyhow::Result<()> {
        Ok(())
    }

    fn subscribe_quotes(&mut self, _cmd: SubscribeQuotes) -> anyhow::Result<()> {
        self.state.subscribed.store(true, Ordering::SeqCst);
        self.state.subscribed_notify.notify_waiters();
        Ok(())
    }
}

#[derive(Debug)]
struct PolymarketParityFactory(Arc<ParityFixtureState>);

impl DataClientFactory for PolymarketParityFactory {
    fn create(
        &self,
        name: &str,
        _config: &dyn ClientConfig,
        _cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn DataClient>> {
        Ok(Box::new(PolymarketParityClient {
            client_id: ClientId::from(name),
            connected: false,
            state: Arc::clone(&self.0),
        }))
    }

    fn name(&self) -> &'static str {
        "POLYMARKET-PARITY-FIXTURE"
    }

    fn config_type(&self) -> &'static str {
        "ParityFixtureConfig"
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn polymarket_native_quote_mm_backtest_and_paper_sandbox_parity() {
    let _serial_guard = LIVE_NODE_LOCK.lock().await;

    const SAMPLE_PM_ID: &str = "0x7ad403c3508f8e3912940fd1a913f227591145ca0614074208e0b962d5fcc422-16040015440196279900485035793550429453516625694844857319147506590755961451627.POLYMARKET";
    // Keep `activation_ns` in the past and `expiration_ns` strictly in the future relative to
    // `LiveClock` so `SandboxExecutionClient`'s expiry sweep does not mark the BinaryOption
    // expired while still exercising the strategy's `expiry_guard_secs` relative to `quote.ts_event`.
    let activation_ns: u64 = 1_700_000_000_000_000_000;
    let base_ts: u64 = 4_070_908_800_000_000_000;
    let step_ns: u64 = 60_000_000_000;
    let expiration_ns = base_ts + 20 * step_ns;

    let spec = BacktestRunSpec {
        schema_version: 1,
        run_id: RunId("parity-polymarket-quote-mm".into()),
        kind: RunKind::Backtest,
        trading_profile: TradingProfile::Backtest,
        strategy: StrategyRef {
            key: mountainsea_strategy::NATIVE_POLYMARKET_QUOTE_MM_KEY.into(),
            version: mountainsea_strategy::NATIVE_POLYMARKET_QUOTE_MM_VERSION.into(),
        },
        strategy_parameters: json!({
            "entry_min_probability": "0.25",
            "entry_max_probability": "0.45",
            "take_profit_probability": "0.60",
            "stop_loss_probability": "0.15",
            "max_spread": "0.05",
            "order_shares": "10",
            "min_order_shares": "5",
            "max_position_shares": "10",
            "entry_order_type": "limit_gtc",
            "expiry_guard_secs": 300,
            "close_on_stop": true
        }),
        venue: BacktestVenueSpec {
            venue: DomainVenue::Polymarket,
            product: Product::Prediction,
            oms_type: BacktestOmsType::Netting,
            account_type: BacktestAccountType::Cash,
            book_type: BacktestBookType::L1Mbp,
            starting_balance: "1000.00".into(),
            base_currency: "pUSD".into(),
            maker_fee_bps: "0".into(),
            taker_fee_bps: "0".into(),
            slippage_bps: None,
            latency_ms: None,
            default_leverage: None,
        },
        instrument: BacktestInstrumentSpec {
            id: InstrumentId(SAMPLE_PM_ID.into()),
            raw_symbol:
                "16040015440196279900485035793550429453516625694844857319147506590755961451627"
                    .into(),
            base_currency: "pUSD".into(),
            quote_currency: "pUSD".into(),
            settlement_currency: "pUSD".into(),
            price_precision: 4,
            size_precision: 6,
            price_increment: "0.0010".into(),
            size_increment: "0.000001".into(),
            margin_init: "0".into(),
            margin_maint: "0".into(),
            outcome: Some("Yes".into()),
            activation_ns: Some(activation_ns),
            expiration_ns: Some(expiration_ns),
        },
        data: BacktestDataSourceSpec {
            format: BacktestDataFormat::QuoteCsv,
            path: "in-memory-pm-parity".into(),
            bar_interval: None,
            data_types: Vec::new(),
            chunk_size: None,
            extra_instruments: Vec::new(),
        },
        start_ts_ns: None,
        end_ts_ns: None,
        risk_profile: "parity-test".into(),
        risk_limits: None,
    };

    let instrument_id = NautilusInstrumentId::from(SAMPLE_PM_ID);
    let quotes: Vec<QuoteTick> = [
        (0_u64, "0.3000", "0.4200"),
        (1, "0.3800", "0.4000"),
        (2, "0.4500", "0.4700"),
        (3, "0.6200", "0.6400"),
        (4, "0.5200", "0.5400"),
        (5, "0.3400", "0.3600"),
        (6, "0.4400", "0.4600"),
        (16, "0.4800", "0.5000"),
        (17, "0.3400", "0.3600"),
    ]
    .iter()
    .map(|(min, bid, ask)| {
        let ts = UnixNanos::from(base_ts + min * step_ns);
        QuoteTick::new(
            instrument_id,
            Price::from(*bid),
            Price::from(*ask),
            Quantity::from("100.000000"),
            Quantity::from("100.000000"),
            ts,
            ts,
        )
    })
    .collect();

    // 1. Offline BacktestEngine baseline.
    let bt = run_backtest_with_quotes(&spec, quotes.clone()).unwrap();
    assert_eq!(
        bt.filled_sides,
        vec![
            DomainOrderSide::Buy,
            DomainOrderSide::Sell,
            DomainOrderSide::Buy,
            DomainOrderSide::Sell,
        ]
    );
    assert_eq!(bt.fills_observed, 4);

    // 2. Hosted LiveNode + Cash (pUSD) SandboxExecutionClient (`use_reduce_only: false`).
    let fixture_state = Arc::new(ParityFixtureState::default());
    let data_observer = DataConnectionObserver::new(["PARITY-PM-MD".to_owned()]);
    let factory = ObservedDataClientFactory::wrap(
        Box::new(PolymarketParityFactory(Arc::clone(&fixture_state))),
        data_observer.clone(),
    );
    let builder = LiveNode::builder(TraderId::from("MOUNTAINSEA-PM-PARITY"), Environment::Live)
        .unwrap()
        .with_reconciliation(false)
        .with_timeout_connection_secs(2)
        .with_timeout_disconnection_secs(2)
        .with_delay_post_stop_secs(0)
        .add_data_client(
            Some("PARITY-PM-MD".into()),
            Box::new(factory),
            Box::new(ParityFixtureConfig),
        )
        .unwrap();

    let sandbox_config = SandboxExecutionClientConfig {
        venue: Venue::from("POLYMARKET"),
        starting_balances: vec![Money::new(1_000.0, Currency::pUSD())],
        base_currency: Some(Currency::pUSD()),
        oms_type: nautilus_model::enums::OmsType::Netting,
        account_type: nautilus_model::enums::AccountType::Cash,
        default_leverage: Decimal::ONE,
        leverages: Default::default(),
        book_type: nautilus_model::enums::BookType::L1_MBP,
        frozen_account: false,
        bar_execution: false,
        trade_execution: true,
        reject_stop_orders: true,
        support_gtd_orders: true,
        support_contingent_orders: false,
        use_position_ids: true,
        use_random_ids: false,
        use_reduce_only: false,
        fill_model: Some(FillModelAny::Default(DefaultFillModel::default())),
        fee_model: Some(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero())),
        ..Default::default()
    };
    let builder = builder
        .add_simulated_exec_client(
            Some("PARITY-PM-SANDBOX".into()),
            Box::new(SandboxExecutionClientFactory::new()),
            Box::new(sandbox_config),
        )
        .unwrap();

    let paper_metrics = Arc::new(SharedStrategyMetrics::default());
    let metrics_for_observer = Arc::clone(&paper_metrics);
    let (telemetry_sink, telemetry_handle) = PaperTelemetrySink::pair();
    let strategy_key = spec.strategy.key.clone();
    let strategy_version = spec.strategy.version.clone();
    let strategy_params = spec.strategy_parameters.clone();

    let coordinator = PaperNodeCoordinator::build_hosted(
        builder,
        data_observer,
        vec!["PARITY-PM-MD".into()],
        vec![SAMPLE_PM_ID.into()],
        ShutdownConfig {
            stop_deadline: Duration::from_secs(5),
            finalization_grace: Duration::from_secs(2),
        },
        move |node, reporter| {
            let native_strategy_id = StrategyId::from(NATIVE_STRATEGY_ID);
            let observer = MountainSeaRuntimeObserver::new(
                native_strategy_id,
                vec![instrument_id],
                vec![DataSubscription::Quotes],
                Some(ClientId::from("PARITY-PM-MD")),
                metrics_for_observer,
            )
            .with_readiness(reporter)
            .with_telemetry(telemetry_sink);
            node.add_strategy(observer)?;

            let ctx = NativeStrategyLaunchContext {
                strategy_id: native_strategy_id,
                client_id: Some(ClientId::from("PARITY-PM-MD")),
                instruments: vec![instrument_id],
                subscriptions: vec![DataSubscription::Quotes],
                bar_types: Vec::new(),
                parameters: strategy_params,
                metrics_sink: None,
            };
            let mut registrar = LiveNodeStrategyRegistrar::new(node);
            let registered =
                register_native_strategy(&strategy_key, &strategy_version, ctx, &mut registrar)?;
            assert!(registered);
            Ok(())
        },
    )
    .unwrap();

    let readiness = coordinator.readiness();
    let shutdown = coordinator.shutdown_handle();
    let instrument = build_backtest_instrument(&spec.instrument).unwrap();
    let fixture_for_driver = Arc::clone(&fixture_state);
    let metrics_for_driver = Arc::clone(&paper_metrics);
    let telemetry_for_driver = telemetry_handle.clone();

    let run_fut = coordinator.run();
    let driver = async move {
        let sub_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !fixture_for_driver.subscribed.load(Ordering::SeqCst) {
            let remaining = sub_deadline.saturating_duration_since(tokio::time::Instant::now());
            assert!(
                !remaining.is_zero(),
                "Polymarket parity subscription timeout"
            );
            let _ =
                tokio::time::timeout(remaining, fixture_for_driver.subscribed_notify.notified())
                    .await;
        }
        let sender = fixture_for_driver
            .sender
            .get()
            .expect("data sender must be initialized")
            .clone();
        sender
            .send(DataEvent::Data(Data::Instrument(Box::new(instrument))))
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        for quote in quotes {
            sender.send(DataEvent::Data(Data::Quote(quote))).unwrap();
            // Yield so async Sandbox matching settles fills before the next quote arrives.
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        let ready_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while readiness.snapshot().phase != PaperPhase::Ready {
            assert!(
                tokio::time::Instant::now() < ready_deadline,
                "expected PaperPhase::Ready, got {:?}",
                readiness.snapshot().phase
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let fill_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while metrics_for_driver.fills_observed() < bt.fills_observed {
            assert!(
                tokio::time::Instant::now() < fill_deadline,
                "Polymarket parity fill timeout: got {} expected {}; telemetry={:?}",
                metrics_for_driver.fills_observed(),
                bt.fills_observed,
                telemetry_for_driver.snapshot(),
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        shutdown.request_stop();
    };

    let (outcome, ()) = tokio::join!(run_fut, driver);
    assert!(
        matches!(outcome, PaperRunOutcome::Stopped { .. }),
        "expected clean Paper stop, got {outcome:?}"
    );
    assert_eq!(paper_metrics.fills_observed(), bt.fills_observed);
    assert_eq!(paper_metrics.filled_sides(), bt.filled_sides);
    let paper_fills = paper_metrics.fills();
    assert_eq!(paper_fills.len(), bt.fills.len());
    for (p, b) in paper_fills.iter().zip(bt.fills.iter()) {
        assert_eq!(p.side, b.side);
        assert_eq!(p.quantity, b.quantity);
        assert_eq!(p.price, b.price);
    }
    let final_snap = telemetry_handle.snapshot();
    assert_eq!(final_snap.fills_observed as usize, bt.fills_observed);
    assert_eq!(final_snap.orders_rejected, 0);
}
