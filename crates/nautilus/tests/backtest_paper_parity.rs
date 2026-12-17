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
    BacktestAccountType, BacktestBookType, BacktestDataFormat, BacktestDataSourceSpec,
    BacktestInstrumentSpec, BacktestOmsType, BacktestRunSpec, BacktestVenueSpec, BarInterval,
    DataSubscription, InstrumentId, Product, RunId, RunKind, StrategyRef, TradingProfile,
    Venue as DomainVenue,
};
use mountainsea_nautilus::{
    DataConnectionObserver, LiveNodeStrategyRegistrar, MountainSeaRuntimeObserver,
    NATIVE_STRATEGY_ID, NautilusSharedStrategy, ObservedDataClientFactory, PaperNodeCoordinator,
    PaperPhase, PaperRunOutcome, PaperTelemetrySink, SharedStrategyMetrics, ShutdownConfig,
    build_backtest_instrument, run_backtest_with_bars, run_backtest_with_quotes,
    to_nautilus_bar_type,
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
        },
        data: BacktestDataSourceSpec {
            format: BacktestDataFormat::QuoteCsv,
            path: "in-memory".into(),
            bar_interval: None,
        },
        start_ts_ns: None,
        end_ts_ns: None,
        risk_profile: "parity-test".into(),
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
            };
            let mut registrar = LiveNodeStrategyRegistrar(node);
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
