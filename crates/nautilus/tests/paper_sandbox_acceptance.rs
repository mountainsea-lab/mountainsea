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
use nautilus_common::actor::DataActor;
use nautilus_common::{
    cache::CacheView,
    clients::DataClient,
    clock::Clock,
    enums::Environment,
    factories::{ClientConfig, DataClientFactory},
    live::{runner::get_data_event_sender, sender::EventSender},
    messages::{DataEvent, data::SubscribeQuotes},
};
use nautilus_core::UnixNanos;
use nautilus_execution::models::{
    fee::{FeeModelAny, MakerTakerFeeModel},
    fill::{DefaultFillModel, FillModelAny},
};
use nautilus_live::node::{LiveNode, NodeRunMode};
use nautilus_model::{
    data::{Data, QuoteTick},
    enums::{OrderSide, TimeInForce},
    identifiers::{ClientId, InstrumentId, StrategyId, TraderId, Venue},
    instruments::{InstrumentAny, stubs::crypto_perpetual_ethusdt},
    types::{Currency, Money, Price, Quantity},
};
use nautilus_sandbox::{SandboxExecutionClientConfig, SandboxExecutionClientFactory};
use nautilus_trading::{
    nautilus_strategy,
    strategy::{Strategy, StrategyConfig, StrategyCore},
};

#[derive(Debug, Default)]
struct FixtureState {
    connected_clients: AtomicUsize,
    published_events: AtomicUsize,
    observed_quotes: AtomicUsize,
    submitted_orders: AtomicUsize,
    observed_fills: AtomicUsize,
    strategy_started: AtomicUsize,
    data_sender: OnceLock<EventSender<DataEvent>>,
    strategy_started_notify: tokio::sync::Notify,
    fill_notify: tokio::sync::Notify,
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
        self.connected = true;
        self.state.connected_clients.fetch_add(1, Ordering::SeqCst);
        let _ = self.state.data_sender.set(self.sender.clone());
        Ok(())
    }
    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.connected = false;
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
}
impl FillStrategy {
    fn new(state: Arc<FixtureState>) -> Self {
        Self {
            state,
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
        self.state.strategy_started_notify.notify_one();
        self.subscribe_quotes(InstrumentId::from("ETHUSDT-PERP.BINANCE"), None, None);
        Ok(())
    }
    fn on_order_filled(&mut self, _event: &nautilus_model::events::OrderFilled) {
        self.state.observed_fills.fetch_add(1, Ordering::SeqCst);
        self.state.fill_notify.notify_one();
    }
});
impl nautilus_common::actor::DataActor for FillStrategy {
    fn on_quote(&mut self, _quote: &QuoteTick) -> anyhow::Result<()> {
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
    received_quotes: usize,
    connected_clients: usize,
    submitted_orders: usize,
    fills_delivered_to_strategy: usize,
    strategy_started: usize,
    node_stopped: bool,
}

async fn run_local_sandbox_fixture() -> anyhow::Result<AcceptanceResult> {
    let state = Arc::new(FixtureState::default());

    let mut builder =
        LiveNode::builder(TraderId::from("MOUNTAINSEA-ACCEPTANCE"), Environment::Live)?
            .with_reconciliation(false)
            .with_timeout_connection_secs(1)
            .with_delay_post_stop_secs(0)
            .add_data_client(
                Some("LOCAL-FIXTURE".into()),
                Box::new(FixtureFactory(Arc::clone(&state))),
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
    let mut node = builder.build()?;
    node.add_strategy(FillStrategy::new(Arc::clone(&state)))?;
    let handle = node.handle();
    let mut run = Box::pin(node.run_with_mode(NodeRunMode::Hosted));
    let started = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::select! {
            result = &mut run => Err(result.err().unwrap_or_else(|| anyhow::anyhow!("node exited before startup barrier"))),
            () = state.strategy_started_notify.notified() => Ok(()),
        }
    }).await;
    if !matches!(started, Ok(Ok(()))) {
        handle.stop();
        let _ = tokio::time::timeout(Duration::from_secs(2), &mut run).await;
        drop(run);
        node.dispose();
        anyhow::bail!("strategy start callback timed out");
    }
    publish_fixture_market_data(&state)?;
    let filled = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::select! {
            result = &mut run => Err(result.err().unwrap_or_else(|| anyhow::anyhow!("node exited before fill barrier"))),
            () = state.fill_notify.notified() => Ok(()),
        }
    }).await;
    handle.stop();
    let stop_result = tokio::time::timeout(Duration::from_secs(2), &mut run).await;
    let stop_succeeded = stop_result.is_ok_and(|result| result.is_ok());
    drop(run);
    let node_stopped = stop_succeeded && !node.is_running();
    node.dispose();
    if !matches!(filled, Ok(Ok(()))) {
        anyhow::bail!("sandbox fill callback timed out");
    }
    Ok(AcceptanceResult {
        local_data_events: state.published_events.load(Ordering::SeqCst),
        received_quotes: state.observed_quotes.load(Ordering::SeqCst),
        connected_clients: state.connected_clients.load(Ordering::SeqCst),
        submitted_orders: state.submitted_orders.load(Ordering::SeqCst),
        fills_delivered_to_strategy: state.observed_fills.load(Ordering::SeqCst),
        strategy_started: state.strategy_started.load(Ordering::SeqCst),
        node_stopped,
    })
}

#[tokio::test]
async fn paper_acceptance_uses_local_data_and_sandbox_fill() {
    for result in [
        run_local_sandbox_fixture().await.unwrap(),
        run_local_sandbox_fixture().await.unwrap(),
    ] {
        assert_eq!(result.local_data_events, 2);
        assert_eq!(result.submitted_orders, 1);
        assert_eq!(result.received_quotes, 1);
        assert_eq!(result.fills_delivered_to_strategy, 1);
        assert_eq!(result.connected_clients, 1);
        assert_eq!(result.strategy_started, 1);
        assert!(result.node_stopped);
    }
}
