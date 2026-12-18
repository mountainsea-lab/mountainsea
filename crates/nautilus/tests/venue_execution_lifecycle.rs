#![cfg(feature = "paper-live-node")]

use std::{
    cell::RefCell,
    rc::Rc,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use mountainsea_core::ExecutionOmsMode;
use mountainsea_nautilus::{
    DataConnectionObserver, ExecutionLifecycleObserver, ObservedDataClientFactory,
    ObservedExecutionClientFactory, PaperNodeCoordinator, PaperPhase, PaperRunOutcome,
    PositionModeProbe, ReadinessFailure, ShutdownConfig, StrategyReadinessReporter,
};
use nautilus_common::{
    actor::DataActor,
    cache::CacheView,
    clients::{DataClient, ExecutionClient},
    clock::Clock,
    enums::Environment,
    factories::{ClientConfig, DataClientFactory, ExecutionClientFactory},
    live::{runner::get_data_event_sender, sender::EventSender},
    messages::{
        DataEvent,
        data::{SubscribeInstrument, SubscribeQuotes},
    },
};
use nautilus_core::{Params, UnixNanos};
use nautilus_live::node::LiveNode;
use nautilus_model::{
    accounts::AccountAny,
    data::{Data, QuoteTick},
    enums::OmsType,
    identifiers::{AccountId, ClientId, InstrumentId, StrategyId, TraderId, Venue},
    instruments::{Instrument, InstrumentAny, stubs::crypto_perpetual_ethusdt},
    reports::ExecutionMassStatus,
    types::{AccountBalance, MarginBalance, Price, Quantity},
};
use nautilus_trading::{
    nautilus_strategy,
    strategy::{StrategyConfig, StrategyCore},
};

static LIVE_NODE_SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Clone, Copy, Debug)]
enum ExecFault {
    None,
    ConnectError,
    ReconcileError,
    PositionModeMismatch,
    PositionModeProbeError,
    PositionModeAligned,
}

#[derive(Debug)]
struct FixtureState {
    fault: ExecFault,
    data_sender: OnceLock<EventSender<DataEvent>>,
    strategy_started_notify: tokio::sync::Notify,
    strategy_started_count: AtomicUsize,
    disconnect_calls: AtomicUsize,
    mass_status_calls: AtomicUsize,
}

impl FixtureState {
    fn new(fault: ExecFault) -> Self {
        Self {
            fault,
            data_sender: OnceLock::new(),
            strategy_started_notify: tokio::sync::Notify::new(),
            strategy_started_count: AtomicUsize::new(0),
            disconnect_calls: AtomicUsize::new(0),
            mass_status_calls: AtomicUsize::new(0),
        }
    }
}

#[derive(Debug)]
struct DummyConfig;
impl ClientConfig for DummyConfig {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

#[derive(Debug)]
struct FixtureDataFactory {
    state: Arc<FixtureState>,
}

impl DataClientFactory for FixtureDataFactory {
    fn create(
        &self,
        name: &str,
        _config: &dyn ClientConfig,
        _cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn DataClient>> {
        Ok(Box::new(FixtureDataClient {
            client_id: ClientId::from(name),
            connected: AtomicBool::new(false),
            state: Arc::clone(&self.state),
        }))
    }
    fn name(&self) -> &'static str {
        "FIXTURE-DATA"
    }
    fn config_type(&self) -> &'static str {
        "DummyConfig"
    }
}

struct FixtureDataClient {
    client_id: ClientId,
    connected: AtomicBool,
    state: Arc<FixtureState>,
}

#[async_trait(?Send)]
impl DataClient for FixtureDataClient {
    fn client_id(&self) -> ClientId {
        self.client_id
    }
    fn venue(&self) -> Option<Venue> {
        Some(Venue::new("BINANCE"))
    }
    fn start(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
    fn stop(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
    fn reset(&mut self) -> anyhow::Result<()> {
        self.connected.store(false, Ordering::SeqCst);
        Ok(())
    }
    fn dispose(&mut self) -> anyhow::Result<()> {
        self.connected.store(false, Ordering::SeqCst);
        Ok(())
    }
    fn is_connected(&self) -> bool {
        self.connected.load(Ordering::SeqCst)
    }
    fn is_disconnected(&self) -> bool {
        !self.is_connected()
    }
    async fn connect(&mut self) -> anyhow::Result<()> {
        let sender = get_data_event_sender();
        let _ = self.state.data_sender.set(sender);
        self.connected.store(true, Ordering::SeqCst);
        Ok(())
    }
    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.state.disconnect_calls.fetch_add(1, Ordering::SeqCst);
        self.connected.store(false, Ordering::SeqCst);
        Ok(())
    }
    fn subscribe_instrument(&mut self, _cmd: SubscribeInstrument) -> anyhow::Result<()> {
        Ok(())
    }
    fn subscribe_quotes(&mut self, _cmd: SubscribeQuotes) -> anyhow::Result<()> {
        Ok(())
    }
}

#[derive(Debug)]
struct FixtureExecFactory {
    state: Arc<FixtureState>,
}

impl ExecutionClientFactory for FixtureExecFactory {
    fn create(
        &self,
        _trader_id: TraderId,
        name: &str,
        _config: &dyn ClientConfig,
        _cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn ExecutionClient>> {
        Ok(Box::new(FixtureExecClient {
            client_id: ClientId::from(name),
            account_id: AccountId::from("BINANCE-TESTNET_FIXTURE"),
            connected: AtomicBool::new(false),
            state: Arc::clone(&self.state),
        }))
    }
    fn name(&self) -> &'static str {
        "FIXTURE-EXEC"
    }
    fn config_type(&self) -> &'static str {
        "DummyConfig"
    }
}

struct FixtureExecClient {
    client_id: ClientId,
    account_id: AccountId,
    connected: AtomicBool,
    state: Arc<FixtureState>,
}

#[async_trait(?Send)]
impl ExecutionClient for FixtureExecClient {
    fn is_connected(&self) -> bool {
        self.connected.load(Ordering::SeqCst)
    }
    fn client_id(&self) -> ClientId {
        self.client_id
    }
    fn account_id(&self) -> AccountId {
        self.account_id
    }
    fn venue(&self) -> Venue {
        Venue::new("BINANCE")
    }
    fn oms_type(&self) -> OmsType {
        OmsType::Netting
    }
    fn get_account(&self) -> Option<AccountAny> {
        None
    }
    fn generate_account_state(
        &self,
        _balances: Vec<AccountBalance>,
        _margins: Vec<MarginBalance>,
        _reported: bool,
        _ts_event: UnixNanos,
        _info: Option<Params>,
    ) -> anyhow::Result<()> {
        Ok(())
    }
    fn start(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
    fn stop(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
    async fn connect(&mut self) -> anyhow::Result<()> {
        if matches!(self.state.fault, ExecFault::ConnectError) {
            anyhow::bail!("simulated venue execution connect failure");
        }
        self.connected.store(true, Ordering::SeqCst);
        Ok(())
    }
    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.state.disconnect_calls.fetch_add(1, Ordering::SeqCst);
        self.connected.store(false, Ordering::SeqCst);
        Ok(())
    }
    async fn generate_mass_status(
        &self,
        _lookback_mins: Option<u64>,
    ) -> anyhow::Result<Option<ExecutionMassStatus>> {
        self.state.mass_status_calls.fetch_add(1, Ordering::SeqCst);
        if matches!(self.state.fault, ExecFault::ReconcileError) {
            anyhow::bail!("simulated venue reconciliation failure");
        }
        Ok(Some(ExecutionMassStatus::new(
            self.client_id,
            self.account_id,
            Venue::new("BINANCE"),
            UnixNanos::from(1_000_000_000_u64),
            None,
        )))
    }
}

#[derive(Debug)]
struct VenueLifecycleStrategy {
    core: StrategyCore,
    instrument_id: InstrumentId,
    data_client_id: ClientId,
    state: Arc<FixtureState>,
    reporter: StrategyReadinessReporter,
}

nautilus_strategy!(VenueLifecycleStrategy);

impl DataActor for VenueLifecycleStrategy {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.state
            .strategy_started_count
            .fetch_add(1, Ordering::SeqCst);
        self.subscribe_instrument(self.instrument_id, Some(self.data_client_id), None);
        self.subscribe_quotes(self.instrument_id, Some(self.data_client_id), None);
        self.reporter.on_strategy_started();
        self.state.strategy_started_notify.notify_one();
        Ok(())
    }
    fn on_instrument(&mut self, instrument: &InstrumentAny) -> anyhow::Result<()> {
        self.reporter.on_instrument(&instrument.id());
        Ok(())
    }
    fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        self.reporter.on_quote(quote);
        Ok(())
    }
}

async fn run_venue_fixture(fault: ExecFault) -> (PaperRunOutcome, Arc<FixtureState>) {
    let state = Arc::new(FixtureState::new(fault));
    let data_client_name = "fixture-data".to_owned();
    let exec_client_name = "fixture-exec".to_owned();
    let instrument_id = InstrumentId::from("ETHUSDT-PERP.BINANCE");

    let data_observer = DataConnectionObserver::new([data_client_name.clone()]);
    let exec_observer = ExecutionLifecycleObserver::new([exec_client_name.clone()]);
    let base_exec_factory = ObservedExecutionClientFactory::wrap(
        Box::new(FixtureExecFactory {
            state: Arc::clone(&state),
        }),
        exec_observer.clone(),
    );
    let exec_factory = match fault {
        ExecFault::PositionModeMismatch => {
            let probe: PositionModeProbe = Arc::new(|| Box::pin(async { Ok(true) }));
            base_exec_factory.with_position_mode_guard(ExecutionOmsMode::Netting, probe)
        }
        ExecFault::PositionModeProbeError => {
            let probe: PositionModeProbe = Arc::new(|| {
                Box::pin(async {
                    Err(anyhow::anyhow!(
                        "simulated Binance positionSide/dual API failure"
                    ))
                })
            });
            base_exec_factory.with_position_mode_guard(ExecutionOmsMode::Netting, probe)
        }
        ExecFault::PositionModeAligned => {
            let probe: PositionModeProbe = Arc::new(|| Box::pin(async { Ok(false) }));
            base_exec_factory.with_position_mode_guard(ExecutionOmsMode::Netting, probe)
        }
        _ => base_exec_factory,
    };

    let builder = LiveNode::builder(TraderId::from("MOUNTAINSEA-VENUE-TEST"), Environment::Live)
        .unwrap()
        .with_reconciliation(true)
        .with_timeout_connection_secs(5)
        .with_timeout_reconciliation_secs(5)
        .with_delay_post_stop_secs(1)
        .with_timeout_disconnection_secs(2)
        .add_data_client(
            Some(data_client_name.clone()),
            Box::new(ObservedDataClientFactory::wrap(
                Box::new(FixtureDataFactory {
                    state: Arc::clone(&state),
                }),
                data_observer.clone(),
            )),
            Box::new(DummyConfig),
        )
        .unwrap()
        .add_exec_client(
            Some(exec_client_name.clone()),
            Box::new(exec_factory),
            Box::new(DummyConfig),
        )
        .unwrap();

    let state_for_strategy = Arc::clone(&state);
    let data_client_id = ClientId::from(data_client_name.as_str());
    let coordinator = PaperNodeCoordinator::build_hosted_with_execution(
        builder,
        data_observer,
        Some(exec_observer),
        vec![data_client_name],
        vec![exec_client_name],
        vec![instrument_id.to_string()],
        ShutdownConfig {
            stop_deadline: Duration::from_secs(5),
            finalization_grace: Duration::from_secs(1),
        },
        move |node, reporter| {
            let config = StrategyConfig {
                strategy_id: Some(StrategyId::from("VENUE-LIFECYCLE-001")),
                ..Default::default()
            };
            let strategy = VenueLifecycleStrategy {
                core: StrategyCore::new(config),
                instrument_id,
                data_client_id,
                state: state_for_strategy,
                reporter,
            };
            node.add_strategy(strategy)
        },
    )
    .unwrap();

    let readiness = coordinator.readiness();
    let shutdown = coordinator.shutdown_handle();
    let state_for_driver = Arc::clone(&state);

    let driver = async move {
        if matches!(fault, ExecFault::None | ExecFault::PositionModeAligned) {
            tokio::time::timeout(
                Duration::from_secs(5),
                state_for_driver.strategy_started_notify.notified(),
            )
            .await
            .expect("venue fixture strategy should start within 5s");
            let sender = state_for_driver.data_sender.get().unwrap();
            let instrument = InstrumentAny::CryptoPerpetual(crypto_perpetual_ethusdt());
            let quote = QuoteTick::new(
                instrument_id,
                Price::from("2000.00"),
                Price::from("2000.10"),
                Quantity::from("1.000"),
                Quantity::from("1.000"),
                UnixNanos::from(1_000_000_000_u64),
                UnixNanos::from(1_000_000_000_u64),
            );
            sender
                .send(DataEvent::Data(Data::Instrument(Box::new(instrument))))
                .unwrap();
            sender.send(DataEvent::Data(Data::Quote(quote))).unwrap();

            let report = tokio::time::timeout(
                Duration::from_secs(5),
                readiness.wait_for_ready_or_terminal(),
            )
            .await
            .expect("venue fixture should reach Ready");
            assert_eq!(report.phase, PaperPhase::Ready);
            assert_eq!(report.connected_execution_clients, ["fixture-exec"]);
            assert_eq!(report.reconciled_execution_clients, ["fixture-exec"]);
            shutdown.request_stop();
        }
    };

    let (outcome, ()) = tokio::time::timeout(Duration::from_secs(12), async move {
        tokio::join!(coordinator.run(), driver)
    })
    .await
    .expect("venue fixture must terminate within 12s");
    (outcome, state)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn venue_execution_happy_path_connects_reconciles_reaches_ready_and_stops_cleanly() {
    let _serial = LIVE_NODE_SERIAL.lock().await;
    let (outcome, state) = run_venue_fixture(ExecFault::None).await;
    assert!(
        matches!(outcome, PaperRunOutcome::Stopped { .. }),
        "expected clean Stopped outcome, got {outcome:?}"
    );
    assert_eq!(state.mass_status_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        outcome.report().connected_execution_clients,
        ["fixture-exec"]
    );
    assert_eq!(
        outcome.report().reconciled_execution_clients,
        ["fixture-exec"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn venue_execution_connect_failure_aborts_startup_with_execution_connection_failure() {
    let _serial = LIVE_NODE_SERIAL.lock().await;
    let (outcome, state) = run_venue_fixture(ExecFault::ConnectError).await;
    assert!(
        matches!(
            outcome,
            PaperRunOutcome::Failed {
                failure: ReadinessFailure::ExecutionConnection,
                ..
            }
        ),
        "expected ExecutionConnection failure, got {outcome:?}"
    );
    assert_eq!(state.mass_status_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn venue_execution_reconciliation_failure_aborts_startup_with_reconciliation_failure() {
    let _serial = LIVE_NODE_SERIAL.lock().await;
    let (outcome, state) = run_venue_fixture(ExecFault::ReconcileError).await;
    assert!(
        matches!(
            outcome,
            PaperRunOutcome::Failed {
                failure: ReadinessFailure::Reconciliation,
                ..
            }
        ),
        "expected Reconciliation failure, got {outcome:?}"
    );
    assert_eq!(state.mass_status_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_position_mode_mismatch_aborts_startup_before_strategy_starts_and_disconnects() {
    let _serial = LIVE_NODE_SERIAL.lock().await;
    let (outcome, state) = run_venue_fixture(ExecFault::PositionModeMismatch).await;
    assert!(
        matches!(
            outcome,
            PaperRunOutcome::Failed {
                failure: ReadinessFailure::PositionModeMismatch,
                ..
            }
        ),
        "expected PositionModeMismatch failure, got {outcome:?}"
    );
    assert_eq!(
        state.strategy_started_count.load(Ordering::SeqCst),
        0,
        "strategy must NEVER start when account position mode mismatches"
    );
    assert_eq!(
        state.mass_status_calls.load(Ordering::SeqCst),
        0,
        "reconciliation must not proceed after position-mode mismatch abort"
    );
    assert!(
        state.disconnect_calls.load(Ordering::SeqCst) >= 1,
        "execution client must disconnect immediately on position-mode mismatch"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_position_mode_probe_error_aborts_startup_with_execution_connection_failure() {
    let _serial = LIVE_NODE_SERIAL.lock().await;
    let (outcome, state) = run_venue_fixture(ExecFault::PositionModeProbeError).await;
    assert!(
        matches!(
            outcome,
            PaperRunOutcome::Failed {
                failure: ReadinessFailure::ExecutionConnection,
                ..
            }
        ),
        "expected ExecutionConnection failure on probe error, got {outcome:?}"
    );
    assert_eq!(state.strategy_started_count.load(Ordering::SeqCst), 0);
    assert!(state.disconnect_calls.load(Ordering::SeqCst) >= 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_position_mode_aligned_reconciles_and_supports_idempotent_second_generation_restart() {
    let _serial = LIVE_NODE_SERIAL.lock().await;
    for generation in 1..=2 {
        let (outcome, state) = run_venue_fixture(ExecFault::PositionModeAligned).await;
        assert!(
            matches!(outcome, PaperRunOutcome::Stopped { .. }),
            "generation {generation} expected clean Stopped outcome, got {outcome:?}"
        );
        assert_eq!(state.strategy_started_count.load(Ordering::SeqCst), 1);
        assert_eq!(state.mass_status_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            outcome.report().connected_execution_clients,
            ["fixture-exec"]
        );
        assert_eq!(
            outcome.report().reconciled_execution_clients,
            ["fixture-exec"]
        );
    }
}
