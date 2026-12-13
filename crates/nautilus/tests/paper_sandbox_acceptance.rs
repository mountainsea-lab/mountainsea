#![cfg(feature = "paper-live-node")]

use std::{
    cell::RefCell,
    rc::Rc,
    sync::atomic::{AtomicUsize, Ordering},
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

static CONNECTED_CLIENTS: AtomicUsize = AtomicUsize::new(0);
static PUBLISHED_EVENTS: AtomicUsize = AtomicUsize::new(0);
static OBSERVED_QUOTES: AtomicUsize = AtomicUsize::new(0);
static SUBMITTED_ORDERS: AtomicUsize = AtomicUsize::new(0);
static OBSERVED_FILLS: AtomicUsize = AtomicUsize::new(0);
static FIXTURE_DATA_SENDER: std::sync::OnceLock<EventSender<DataEvent>> =
    std::sync::OnceLock::new();

fn publish_fixture_market_data() -> anyhow::Result<()> {
    let sender = FIXTURE_DATA_SENDER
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
    PUBLISHED_EVENTS.fetch_add(2, Ordering::SeqCst);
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
struct FixtureFactory;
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
        CONNECTED_CLIENTS.fetch_add(1, Ordering::SeqCst);
        FIXTURE_DATA_SENDER.get_or_init(|| self.sender.clone());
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
}
impl FillStrategy {
    fn new() -> Self {
        Self {
            core: StrategyCore::new(StrategyConfig {
                strategy_id: Some(StrategyId::from("OFFLINE-ACCEPTANCE-001")),
                ..Default::default()
            }),
        }
    }
}
nautilus_strategy!(FillStrategy, {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.subscribe_quotes(InstrumentId::from("ETHUSDT-PERP.BINANCE"), None, None);
        Ok(())
    }
    fn on_order_filled(&mut self, _event: &nautilus_model::events::OrderFilled) {
        OBSERVED_FILLS.fetch_add(1, Ordering::SeqCst);
    }
});
impl nautilus_common::actor::DataActor for FillStrategy {
    fn on_quote(&mut self, _quote: &QuoteTick) -> anyhow::Result<()> {
        if OBSERVED_QUOTES.fetch_add(1, Ordering::SeqCst) == 0 {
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
            SUBMITTED_ORDERS.fetch_add(1, Ordering::SeqCst);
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
    node_stopped: bool,
}

async fn run_local_sandbox_fixture() -> anyhow::Result<AcceptanceResult> {
    CONNECTED_CLIENTS.store(0, Ordering::SeqCst);
    PUBLISHED_EVENTS.store(0, Ordering::SeqCst);
    OBSERVED_QUOTES.store(0, Ordering::SeqCst);
    SUBMITTED_ORDERS.store(0, Ordering::SeqCst);
    OBSERVED_FILLS.store(0, Ordering::SeqCst);

    let mut builder =
        LiveNode::builder(TraderId::from("MOUNTAINSEA-ACCEPTANCE"), Environment::Live)?
            .with_reconciliation(false)
            .with_timeout_connection_secs(1)
            .with_delay_post_stop_secs(0)
            .add_data_client(
                Some("LOCAL-FIXTURE".into()),
                Box::new(FixtureFactory),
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
    node.add_strategy(FillStrategy::new())?;
    let handle = node.handle();
    let mut run = Box::pin(node.run_with_mode(NodeRunMode::Hosted));
    tokio::select! {
        result = &mut run => return Err(result.err().unwrap_or_else(|| anyhow::anyhow!("node exited before test shutdown"))),
        () = tokio::time::sleep(Duration::from_millis(20)) => {}
    }
    publish_fixture_market_data()?;
    tokio::time::sleep(Duration::from_millis(20)).await;
    handle.stop();
    let stop_result = tokio::time::timeout(Duration::from_secs(2), &mut run).await;
    let stop_succeeded = stop_result.is_ok_and(|result| result.is_ok());
    drop(run);
    let node_stopped = stop_succeeded && !node.is_running();
    node.dispose();
    Ok(AcceptanceResult {
        local_data_events: PUBLISHED_EVENTS.load(Ordering::SeqCst),
        received_quotes: OBSERVED_QUOTES.load(Ordering::SeqCst),
        connected_clients: CONNECTED_CLIENTS.load(Ordering::SeqCst),
        submitted_orders: SUBMITTED_ORDERS.load(Ordering::SeqCst),
        fills_delivered_to_strategy: OBSERVED_FILLS.load(Ordering::SeqCst),
        node_stopped,
    })
}

#[tokio::test]
async fn paper_acceptance_uses_local_data_and_sandbox_fill() {
    let result = run_local_sandbox_fixture().await.unwrap();
    assert_eq!(result.local_data_events, 2);
    assert_eq!(result.submitted_orders, 1);
    assert_eq!(result.received_quotes, 1);
    assert_eq!(result.fills_delivered_to_strategy, 1);
    assert_eq!(result.connected_clients, 1);
    assert!(result.node_stopped);
}
