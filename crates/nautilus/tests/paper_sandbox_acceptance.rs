#![cfg(feature = "paper-live-node")]

use std::{
    cell::RefCell,
    rc::Rc,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use mountainsea_nautilus::{
    DataConnectionObserver, ObservedDataClientFactory, PaperNodeCoordinator, PaperPhase,
    PaperRunOutcome, ReadinessFailure, ShutdownConfig, StrategyReadinessReporter,
};
use nautilus_common::actor::DataActor;
use nautilus_common::{
    cache::CacheView,
    clients::DataClient,
    clock::Clock,
    enums::Environment,
    factories::{ClientConfig, DataClientFactory},
    live::{runner::get_data_event_sender, sender::EventSender},
    messages::{
        DataEvent,
        data::{SubscribeInstrument, SubscribeQuotes},
    },
};
use nautilus_core::UnixNanos;
use nautilus_execution::models::{
    fee::{FeeModelAny, MakerTakerFeeModel},
    fill::{DefaultFillModel, FillModelAny},
};
use nautilus_live::node::LiveNode;
use nautilus_model::{
    data::{Data, QuoteTick},
    enums::{OrderSide, TimeInForce},
    identifiers::{ClientId, InstrumentId, StrategyId, TraderId, Venue},
    instruments::{Instrument, InstrumentAny, stubs::crypto_perpetual_ethusdt},
    types::{Currency, Money, Price, Quantity},
};
use nautilus_sandbox::{SandboxExecutionClientConfig, SandboxExecutionClientFactory};
use nautilus_trading::{
    nautilus_strategy,
    strategy::{Strategy, StrategyConfig, StrategyCore},
};

static LIVE_NODE_SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Clone, Copy, Debug)]
enum FixtureFault {
    None,
    ConnectError,
    ConnectHang,
    ConnectNeverMarksConnected,
    DisconnectDelay(Duration),
}

#[derive(Debug)]
struct FixtureState {
    fault: FixtureFault,
    connected_clients: AtomicUsize,
    published_events: AtomicUsize,
    observed_instruments: AtomicUsize,
    observed_quotes: AtomicUsize,
    submitted_orders: AtomicUsize,
    observed_fills: AtomicUsize,
    strategy_started: AtomicUsize,
    data_sender: OnceLock<EventSender<DataEvent>>,
    strategy_started_notify: tokio::sync::Notify,
    fill_notify: tokio::sync::Notify,
}

impl FixtureState {
    fn new(fault: FixtureFault) -> Self {
        Self {
            fault,
            connected_clients: AtomicUsize::new(0),
            published_events: AtomicUsize::new(0),
            observed_instruments: AtomicUsize::new(0),
            observed_quotes: AtomicUsize::new(0),
            submitted_orders: AtomicUsize::new(0),
            observed_fills: AtomicUsize::new(0),
            strategy_started: AtomicUsize::new(0),
            data_sender: OnceLock::new(),
            strategy_started_notify: tokio::sync::Notify::new(),
            fill_notify: tokio::sync::Notify::new(),
        }
    }
}

fn publish_fixture_market_data(state: &FixtureState) -> anyhow::Result<()> {
    let sender = state
        .data_sender
        .get()
        .ok_or_else(|| anyhow::anyhow!("local data fixture is not connected"))?;
    let instrument = InstrumentAny::CryptoPerpetual(crypto_perpetual_ethusdt());
    let quote = QuoteTick::new(
        InstrumentId::from("ETHUSDT-PERP.BINANCE"),
        Price::from("100.00"),
        Price::from("100.01"),
        Quantity::from("10.000"),
        Quantity::from("10.000"),
        UnixNanos::from(1_000_000_000_u64),
        UnixNanos::from(1_000_000_000_u64),
    );
    sender.send(DataEvent::Data(Data::Instrument(Box::new(instrument))))?;
    sender.send(DataEvent::Data(Data::Quote(quote)))?;
    state.published_events.fetch_add(2, Ordering::SeqCst);
    Ok(())
}

#[derive(Debug)]
struct FixtureConfig;
impl ClientConfig for FixtureConfig {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

#[derive(Debug)]
struct FixtureFactory(Arc<FixtureState>);
impl DataClientFactory for FixtureFactory {
    fn create(
        &self,
        name: &str,
        _config: &dyn ClientConfig,
        _cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn DataClient>> {
        Ok(Box::new(FixtureDataClient {
            client_id: ClientId::from(name),
            sender: get_data_event_sender(),
            state: Arc::clone(&self.0),
            connected: false,
        }))
    }

    fn name(&self) -> &str {
        "MOUNTAINSEA-LOCAL-FIXTURE"
    }
    fn config_type(&self) -> &str {
        "FixtureConfig"
    }
}

struct FixtureDataClient {
    client_id: ClientId,
    sender: EventSender<DataEvent>,
    state: Arc<FixtureState>,
    connected: bool,
}

#[async_trait(?Send)]
impl DataClient for FixtureDataClient {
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
        self.connected = false;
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
        match self.state.fault {
            FixtureFault::ConnectError => {
                anyhow::bail!("simulated local fixture connect failure");
            }
            FixtureFault::ConnectHang => {
                tokio::time::sleep(Duration::from_secs(60)).await;
                Ok(())
            }
            FixtureFault::ConnectNeverMarksConnected => Ok(()),
            FixtureFault::None | FixtureFault::DisconnectDelay(_) => {
                self.connected = true;
                self.state.connected_clients.fetch_add(1, Ordering::SeqCst);
                let _ = self.state.data_sender.set(self.sender.clone());
                Ok(())
            }
        }
    }
    async fn disconnect(&mut self) -> anyhow::Result<()> {
        if let FixtureFault::DisconnectDelay(delay) = self.state.fault {
            tokio::time::sleep(delay).await;
        }
        self.connected = false;
        Ok(())
    }
    fn subscribe_instrument(&mut self, _command: SubscribeInstrument) -> anyhow::Result<()> {
        Ok(())
    }
    fn subscribe_quotes(&mut self, _command: SubscribeQuotes) -> anyhow::Result<()> {
        Ok(())
    }
}

#[derive(Debug)]
struct FillStrategy {
    core: StrategyCore,
    state: Arc<FixtureState>,
    readiness: StrategyReadinessReporter,
}
impl FillStrategy {
    fn new(state: Arc<FixtureState>, readiness: StrategyReadinessReporter) -> Self {
        Self {
            state,
            readiness,
            core: StrategyCore::new(StrategyConfig {
                strategy_id: Some(StrategyId::from("OFFLINE-ACCEPTANCE-001")),
                ..Default::default()
            }),
        }
    }
}
nautilus_strategy!(FillStrategy, {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.state.strategy_started.fetch_add(1, Ordering::SeqCst);
        self.readiness.on_strategy_started();
        self.subscribe_instrument(InstrumentId::from("ETHUSDT-PERP.BINANCE"), None, None);
        self.subscribe_quotes(InstrumentId::from("ETHUSDT-PERP.BINANCE"), None, None);
        self.state.strategy_started_notify.notify_one();
        Ok(())
    }
    fn on_order_filled(&mut self, _event: &nautilus_model::events::OrderFilled) {
        self.state.observed_fills.fetch_add(1, Ordering::SeqCst);
        self.state.fill_notify.notify_one();
    }
});
impl DataActor for FillStrategy {
    fn on_instrument(&mut self, instrument: &InstrumentAny) -> anyhow::Result<()> {
        self.state
            .observed_instruments
            .fetch_add(1, Ordering::SeqCst);
        self.readiness.on_instrument(&instrument.id());
        Ok(())
    }

    fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        self.readiness.on_quote(quote);
        if self.state.observed_quotes.fetch_add(1, Ordering::SeqCst) == 0 {
            let order = self.order().market(
                InstrumentId::from("ETHUSDT-PERP.BINANCE"),
                OrderSide::Buy,
                Quantity::from("0.100"),
                Some(TimeInForce::Gtc),
                None,
                None,
                None,
                None,
                None,
                Some(nautilus_model::identifiers::ClientOrderId::from(
                    "OFFLINE-ORDER-001",
                )),
            );
            self.submit_order(order, None, None, None)?;
            self.state.submitted_orders.fetch_add(1, Ordering::SeqCst);
        }
        Ok(())
    }
}

struct AcceptanceResult {
    local_data_events: usize,
    observed_instruments: usize,
    received_quotes: usize,
    connected_clients: usize,
    submitted_orders: usize,
    fills_delivered_to_strategy: usize,
    strategy_started: usize,
    reached_ready: bool,
    outcome: PaperRunOutcome,
}

fn build_fixture_coordinator(
    state: Arc<FixtureState>,
    shutdown_config: ShutdownConfig,
) -> anyhow::Result<PaperNodeCoordinator> {
    let data_observer = DataConnectionObserver::new(["LOCAL-FIXTURE".to_owned()]);
    let factory = ObservedDataClientFactory::wrap(
        Box::new(FixtureFactory(Arc::clone(&state))),
        data_observer.clone(),
    );
    let mut builder =
        LiveNode::builder(TraderId::from("MOUNTAINSEA-ACCEPTANCE"), Environment::Live)?
            .with_reconciliation(false)
            .with_timeout_connection_secs(1)
            .with_timeout_disconnection_secs(2)
            .with_delay_post_stop_secs(0)
            .add_data_client(
                Some("LOCAL-FIXTURE".into()),
                Box::new(factory),
                Box::new(FixtureConfig),
            )?;
    let sandbox_config = SandboxExecutionClientConfig {
        venue: Venue::from("BINANCE"),
        starting_balances: vec![Money::new(10_000.0, Currency::USDT())],
        fill_model: Some(FillModelAny::Default(DefaultFillModel::default())),
        fee_model: Some(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero())),
        ..Default::default()
    };
    builder = builder.add_simulated_exec_client(
        Some("LOCAL-SANDBOX".into()),
        Box::new(SandboxExecutionClientFactory),
        Box::new(sandbox_config),
    )?;
    PaperNodeCoordinator::build_hosted(
        builder,
        data_observer,
        vec!["LOCAL-FIXTURE".into()],
        vec!["ETHUSDT-PERP.BINANCE".into()],
        shutdown_config,
        move |node, reporter| node.add_strategy(FillStrategy::new(state, reporter)),
    )
}

async fn run_local_sandbox_fixture() -> anyhow::Result<AcceptanceResult> {
    let state = Arc::new(FixtureState::new(FixtureFault::None));
    let coordinator = build_fixture_coordinator(
        Arc::clone(&state),
        ShutdownConfig {
            stop_deadline: Duration::from_secs(2),
            finalization_grace: Duration::from_secs(1),
        },
    )?;
    let readiness = coordinator.readiness();
    let shutdown = coordinator.shutdown_handle();
    assert_eq!(readiness.phase(), PaperPhase::NodeConstructed);

    let mut run = Box::pin(coordinator.run());

    let started = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::select! {
            outcome = &mut run => Err(anyhow::anyhow!("node exited before startup barrier: {outcome:?}")),
            () = state.strategy_started_notify.notified() => Ok(()),
        }
    })
    .await;
    if !matches!(started, Ok(Ok(()))) {
        shutdown.request_stop();
        let _ = run.await;
        anyhow::bail!("strategy start callback timed out");
    }

    // Before instrument & quote arrive, node cannot claim Ready.
    assert_ne!(readiness.phase(), PaperPhase::Ready);

    publish_fixture_market_data(&state)?;

    let ready_report = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::select! {
            outcome = &mut run => Err(anyhow::anyhow!("node exited before Ready: {outcome:?}")),
            report = readiness.wait_for_ready_or_terminal() => Ok(report),
        }
    })
    .await
    .map_err(|_| anyhow::anyhow!("readiness wait timed out"))??;

    let filled = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::select! {
            outcome = &mut run => Err(anyhow::anyhow!("node exited before fill barrier: {outcome:?}")),
            () = state.fill_notify.notified() => Ok(()),
        }
    })
    .await;

    // Request shutdown twice to verify idempotency on a real LiveNode.
    shutdown.request_stop();
    shutdown.request_stop();
    let outcome = tokio::time::timeout(Duration::from_secs(4), &mut run)
        .await
        .map_err(|_| anyhow::anyhow!("coordinator shutdown timed out"))?;
    if !matches!(filled, Ok(Ok(()))) {
        anyhow::bail!("sandbox fill callback timed out");
    }

    Ok(AcceptanceResult {
        local_data_events: state.published_events.load(Ordering::SeqCst),
        observed_instruments: state.observed_instruments.load(Ordering::SeqCst),
        received_quotes: state.observed_quotes.load(Ordering::SeqCst),
        connected_clients: state.connected_clients.load(Ordering::SeqCst),
        submitted_orders: state.submitted_orders.load(Ordering::SeqCst),
        fills_delivered_to_strategy: state.observed_fills.load(Ordering::SeqCst),
        strategy_started: state.strategy_started.load(Ordering::SeqCst),
        reached_ready: ready_report.is_ready(),
        outcome,
    })
}

#[tokio::test]
async fn paper_acceptance_uses_local_data_and_sandbox_fill() {
    let _guard = LIVE_NODE_SERIAL.lock().await;
    for result in [
        run_local_sandbox_fixture().await.unwrap(),
        run_local_sandbox_fixture().await.unwrap(),
    ] {
        assert_eq!(result.local_data_events, 2);
        assert_eq!(result.observed_instruments, 1);
        assert_eq!(result.submitted_orders, 1);
        assert_eq!(result.received_quotes, 1);
        assert_eq!(result.fills_delivered_to_strategy, 1);
        assert_eq!(result.connected_clients, 1);
        assert_eq!(result.strategy_started, 1);
        assert!(result.reached_ready);
        assert!(result.outcome.is_clean_stop());
        assert_eq!(result.outcome.report().phase, PaperPhase::Stopped);
        assert_eq!(
            result.outcome.report().connected_data_clients,
            ["LOCAL-FIXTURE"]
        );
        assert_eq!(
            result.outcome.report().ready_instruments,
            ["ETHUSDT-PERP.BINANCE"]
        );
    }
}

#[tokio::test]
async fn real_live_node_connect_failure_reports_data_connection_failure_and_disposes() {
    let _guard = LIVE_NODE_SERIAL.lock().await;
    let state = Arc::new(FixtureState::new(FixtureFault::ConnectError));
    let coordinator = build_fixture_coordinator(state, ShutdownConfig::default()).unwrap();
    let readiness = coordinator.readiness();

    let outcome = tokio::time::timeout(Duration::from_secs(3), coordinator.run())
        .await
        .expect("startup failure should terminate promptly");

    assert!(matches!(
        outcome,
        PaperRunOutcome::Failed {
            failure: ReadinessFailure::DataConnection,
            ..
        }
    ));
    assert_eq!(
        readiness.phase(),
        PaperPhase::Failed(ReadinessFailure::DataConnection)
    );
}

#[tokio::test]
async fn real_live_node_connect_timeout_reports_data_connection_failure_and_disposes() {
    let _guard = LIVE_NODE_SERIAL.lock().await;
    let state = Arc::new(FixtureState::new(FixtureFault::ConnectHang));
    let coordinator = build_fixture_coordinator(state, ShutdownConfig::default()).unwrap();
    let readiness = coordinator.readiness();

    let outcome = tokio::time::timeout(Duration::from_secs(4), coordinator.run())
        .await
        .expect("startup connect timeout should terminate promptly");

    assert!(matches!(
        outcome,
        PaperRunOutcome::Failed {
            failure: ReadinessFailure::DataConnection,
            ..
        }
    ));
    assert_eq!(
        readiness.phase(),
        PaperPhase::Failed(ReadinessFailure::DataConnection)
    );
    // Late waiter established after failure still observes terminal state immediately.
    let late = tokio::time::timeout(
        Duration::from_millis(200),
        readiness.wait_for_ready_or_terminal(),
    )
    .await
    .expect("late waiter must not hang");
    assert_eq!(
        late.phase,
        PaperPhase::Failed(ReadinessFailure::DataConnection)
    );
}

#[tokio::test]
async fn real_live_node_unconnected_client_never_claims_data_connected() {
    let _guard = LIVE_NODE_SERIAL.lock().await;
    let state = Arc::new(FixtureState::new(FixtureFault::ConnectNeverMarksConnected));
    let coordinator = build_fixture_coordinator(state, ShutdownConfig::default()).unwrap();
    let readiness = coordinator.readiness();

    let outcome = tokio::time::timeout(Duration::from_secs(4), coordinator.run())
        .await
        .expect("unconnected client timeout should terminate startup");

    assert!(matches!(
        outcome,
        PaperRunOutcome::Failed {
            failure: ReadinessFailure::DataConnection,
            ..
        }
    ));
    assert_eq!(
        readiness.phase(),
        PaperPhase::Failed(ReadinessFailure::DataConnection)
    );
}

#[tokio::test]
async fn real_live_node_stop_deadline_expiry_reports_stop_incomplete_and_completes_teardown() {
    let _guard = LIVE_NODE_SERIAL.lock().await;
    let state = Arc::new(FixtureState::new(FixtureFault::DisconnectDelay(
        Duration::from_millis(250),
    )));
    let coordinator = build_fixture_coordinator(
        Arc::clone(&state),
        ShutdownConfig {
            stop_deadline: Duration::from_millis(50),
            finalization_grace: Duration::from_secs(2),
        },
    )
    .unwrap();
    let readiness = coordinator.readiness();
    let shutdown = coordinator.shutdown_handle();

    let mut run = Box::pin(coordinator.run());
    tokio::time::timeout(Duration::from_secs(2), async {
        tokio::select! {
            outcome = &mut run => panic!("node exited early: {outcome:?}"),
            () = state.strategy_started_notify.notified() => {}
        }
    })
    .await
    .expect("strategy should start");

    shutdown.request_stop();
    let outcome = tokio::time::timeout(Duration::from_secs(3), &mut run)
        .await
        .expect("node teardown should finish during grace window");

    assert!(matches!(
        outcome,
        PaperRunOutcome::StopIncomplete {
            finalization_completed: true,
            ..
        }
    ));
    assert_eq!(readiness.phase(), PaperPhase::StopIncomplete);
}
