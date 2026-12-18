//! Pure-MountainSea `DataClientFactory` / `DataClient` decorator that observes real startup
//! client connection outcomes without patching upstream `nautilus_trader`.

use std::{
    cell::RefCell,
    collections::BTreeSet,
    future::Future,
    pin::Pin,
    rc::Rc,
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use mountainsea_core::ExecutionOmsMode;
use nautilus_common::{
    cache::CacheView,
    clients::{DataClient, ExecutionClient, ExecutionReportTask},
    clock::Clock,
    factories::{ClientConfig, DataClientFactory, ExecutionClientFactory},
    messages::{
        data::{
            RequestBars, RequestBookDeltas, RequestBookDepth, RequestBookSnapshot,
            RequestCustomData, RequestFundingRates, RequestInstrument, RequestInstruments,
            RequestOptionChainReferencePrice, RequestQuotes, RequestTrades, SubscribeBars,
            SubscribeBookDeltas, SubscribeBookDepth, SubscribeCustomData, SubscribeFundingRates,
            SubscribeIndexPrices, SubscribeInstrument, SubscribeInstrumentClose,
            SubscribeInstrumentStatus, SubscribeInstruments, SubscribeMarkPrices,
            SubscribeOptionGreeks, SubscribeQuotes, SubscribeTrades, UnsubscribeBars,
            UnsubscribeBookDeltas, UnsubscribeBookDepth, UnsubscribeCustomData,
            UnsubscribeFundingRates, UnsubscribeIndexPrices, UnsubscribeInstrument,
            UnsubscribeInstrumentClose, UnsubscribeInstrumentStatus, UnsubscribeInstruments,
            UnsubscribeMarkPrices, UnsubscribeOptionGreeks, UnsubscribeQuotes, UnsubscribeTrades,
        },
        execution::{
            BatchCancelOrders, BatchModifyOrders, CancelAllOrders, CancelOrder,
            GenerateFillReports, GenerateOrderStatusReport, GenerateOrderStatusReports,
            GeneratePositionStatusReports, ModifyOrder, QueryAccount, QueryOrder, SubmitOrder,
            SubmitOrderList,
        },
    },
};
use nautilus_core::{Params, UnixNanos};
use nautilus_model::{
    accounts::AccountAny,
    enums::{LiquiditySide, OmsType},
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, StrategyId, TraderId, Venue, VenueOrderId,
    },
    instruments::InstrumentAny,
    orders::OrderAny,
    reports::{ExecutionMassStatus, FillReport, OrderStatusReport, PositionStatusReport},
    types::{AccountBalance, MarginBalance, Money, Price, Quantity},
};
use rust_decimal::Decimal;
use tokio::sync::watch;

/// Aggregate startup data-client connection outcome observed through MountainSea's `DataClient`
/// decorator without modifying upstream Nautilus.
///
/// Describes the startup connection barrier snapshot only; it does not promise continuous
/// disconnect/reconnect streaming after startup completes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum DataConnectionOutcome {
    /// Startup data-client connection has not completed yet.
    #[default]
    Pending,
    /// Every expected data client connected cleanly and reported `is_connected() == true`.
    Connected { connected_client_ids: Vec<String> },
    /// One or more data clients failed, timed out, or aborted before connecting.
    Failed { failed_client_ids: Vec<String> },
}

#[derive(Debug)]
struct ObserverState {
    expected_clients: BTreeSet<String>,
    connected_clients: BTreeSet<String>,
    failed_clients: BTreeSet<String>,
}

#[derive(Debug)]
struct ObserverInner {
    state: Mutex<ObserverState>,
    tx: watch::Sender<DataConnectionOutcome>,
}

/// Shared observer linking decorated `DataClient` instances to `PaperNodeCoordinator`.
#[derive(Clone, Debug)]
pub struct DataConnectionObserver {
    inner: Arc<ObserverInner>,
}

impl DataConnectionObserver {
    #[must_use]
    pub fn new(expected_client_ids: impl IntoIterator<Item = String>) -> Self {
        let expected_clients: BTreeSet<String> = expected_client_ids.into_iter().collect();
        let (tx, _rx) = watch::channel(DataConnectionOutcome::Pending);
        Self {
            inner: Arc::new(ObserverInner {
                state: Mutex::new(ObserverState {
                    expected_clients,
                    connected_clients: BTreeSet::new(),
                    failed_clients: BTreeSet::new(),
                }),
                tx,
            }),
        }
    }

    #[must_use]
    pub fn outcome(&self) -> DataConnectionOutcome {
        self.inner.tx.borrow().clone()
    }

    /// Waits until the startup connection outcome transitions away from `Pending`.
    ///
    /// If the outcome was already published before calling this method, returns it immediately.
    pub async fn wait(&self) -> DataConnectionOutcome {
        let mut rx = self.inner.tx.subscribe();
        if let Ok(outcome) = rx
            .wait_for(|outcome| !matches!(outcome, DataConnectionOutcome::Pending))
            .await
        {
            return outcome.clone();
        }
        self.outcome()
    }

    pub(crate) fn record_connected(&self, client_id: String) {
        let next = {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !state.failed_clients.is_empty() {
                return;
            }
            if !state.expected_clients.contains(&client_id) {
                return;
            }
            state.connected_clients.insert(client_id);
            if !state.expected_clients.is_empty()
                && state.connected_clients.len() == state.expected_clients.len()
            {
                Some(DataConnectionOutcome::Connected {
                    connected_client_ids: state.connected_clients.iter().cloned().collect(),
                })
            } else {
                None
            }
        };
        if let Some(outcome) = next {
            let _ = self.inner.tx.send_replace(outcome);
        }
    }

    pub(crate) fn record_failed(&self, client_id: String) {
        let outcome = {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.connected_clients.remove(&client_id);
            state.failed_clients.insert(client_id);
            DataConnectionOutcome::Failed {
                failed_client_ids: state.failed_clients.iter().cloned().collect(),
            }
        };
        let _ = self.inner.tx.send_replace(outcome);
    }

    pub(crate) fn record_aborted_if_pending(&self) {
        let outcome = {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !matches!(*self.inner.tx.borrow(), DataConnectionOutcome::Pending) {
                return;
            }
            let remaining: Vec<String> = state
                .expected_clients
                .difference(&state.connected_clients)
                .cloned()
                .collect();
            for id in &remaining {
                state.failed_clients.insert(id.clone());
            }
            DataConnectionOutcome::Failed {
                failed_client_ids: state.failed_clients.iter().cloned().collect(),
            }
        };
        let _ = self.inner.tx.send_replace(outcome);
    }
}

/// Wraps any Nautilus `DataClientFactory` so the created `DataClient` reports real `connect()`
/// and `is_connected()` outcomes into a [`DataConnectionObserver`].
#[derive(Debug)]
pub struct ObservedDataClientFactory {
    inner: Box<dyn DataClientFactory>,
    observer: DataConnectionObserver,
}

impl ObservedDataClientFactory {
    #[must_use]
    pub fn wrap(inner: Box<dyn DataClientFactory>, observer: DataConnectionObserver) -> Self {
        Self { inner, observer }
    }
}

impl DataClientFactory for ObservedDataClientFactory {
    fn create(
        &self,
        name: &str,
        config: &dyn ClientConfig,
        cache: CacheView,
        clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn DataClient>> {
        let inner = self.inner.create(name, config, cache, clock)?;
        Ok(Box::new(ObservedDataClient {
            inner,
            observer: self.observer.clone(),
            connect_attempted: false,
        }))
    }

    fn name(&self) -> &str {
        self.inner.name()
    }

    fn config_type(&self) -> &str {
        self.inner.config_type()
    }
}

struct ConnectCancelGuard<'a> {
    observer: &'a DataConnectionObserver,
    client_id: String,
    completed: bool,
}

impl Drop for ConnectCancelGuard<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.observer.record_failed(self.client_id.clone());
        }
    }
}

struct ObservedDataClient {
    inner: Box<dyn DataClient>,
    observer: DataConnectionObserver,
    connect_attempted: bool,
}

#[async_trait(?Send)]
impl DataClient for ObservedDataClient {
    fn client_id(&self) -> ClientId {
        self.inner.client_id()
    }

    fn venue(&self) -> Option<Venue> {
        self.inner.venue()
    }

    fn start(&mut self) -> anyhow::Result<()> {
        self.inner.start()
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        self.inner.stop()
    }

    fn reset(&mut self) -> anyhow::Result<()> {
        self.connect_attempted = false;
        self.inner.reset()
    }

    fn dispose(&mut self) -> anyhow::Result<()> {
        self.inner.dispose()
    }

    fn is_connected(&self) -> bool {
        let connected = self.inner.is_connected();
        if connected && self.connect_attempted {
            self.observer
                .record_connected(self.inner.client_id().to_string());
        }
        connected
    }

    fn is_disconnected(&self) -> bool {
        self.inner.is_disconnected()
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        self.connect_attempted = true;
        let client_id = self.inner.client_id().to_string();
        let mut cancel_guard = ConnectCancelGuard {
            observer: &self.observer,
            client_id: client_id.clone(),
            completed: false,
        };
        let result = self.inner.connect().await;
        cancel_guard.completed = true;
        match &result {
            Ok(()) => {
                if self.inner.is_connected() {
                    self.observer.record_connected(client_id);
                }
            }
            Err(_) => {
                self.observer.record_failed(client_id);
            }
        }
        result
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.inner.disconnect().await
    }

    fn subscribe(&mut self, cmd: SubscribeCustomData) -> anyhow::Result<()> {
        self.inner.subscribe(cmd)
    }

    fn subscribe_instruments(&mut self, cmd: SubscribeInstruments) -> anyhow::Result<()> {
        self.inner.subscribe_instruments(cmd)
    }

    fn subscribe_instrument(&mut self, cmd: SubscribeInstrument) -> anyhow::Result<()> {
        self.inner.subscribe_instrument(cmd)
    }

    fn subscribe_book_deltas(&mut self, cmd: SubscribeBookDeltas) -> anyhow::Result<()> {
        self.inner.subscribe_book_deltas(cmd)
    }

    fn subscribe_book_depth(&mut self, cmd: SubscribeBookDepth) -> anyhow::Result<()> {
        self.inner.subscribe_book_depth(cmd)
    }

    fn subscribe_quotes(&mut self, cmd: SubscribeQuotes) -> anyhow::Result<()> {
        self.inner.subscribe_quotes(cmd)
    }

    fn subscribe_trades(&mut self, cmd: SubscribeTrades) -> anyhow::Result<()> {
        self.inner.subscribe_trades(cmd)
    }

    fn subscribe_mark_prices(&mut self, cmd: SubscribeMarkPrices) -> anyhow::Result<()> {
        self.inner.subscribe_mark_prices(cmd)
    }

    fn subscribe_index_prices(&mut self, cmd: SubscribeIndexPrices) -> anyhow::Result<()> {
        self.inner.subscribe_index_prices(cmd)
    }

    fn subscribe_funding_rates(&mut self, cmd: SubscribeFundingRates) -> anyhow::Result<()> {
        self.inner.subscribe_funding_rates(cmd)
    }

    fn subscribe_bars(&mut self, cmd: SubscribeBars) -> anyhow::Result<()> {
        self.inner.subscribe_bars(cmd)
    }

    fn subscribe_instrument_status(
        &mut self,
        cmd: SubscribeInstrumentStatus,
    ) -> anyhow::Result<()> {
        self.inner.subscribe_instrument_status(cmd)
    }

    fn subscribe_instrument_close(&mut self, cmd: SubscribeInstrumentClose) -> anyhow::Result<()> {
        self.inner.subscribe_instrument_close(cmd)
    }

    fn subscribe_option_greeks(&mut self, cmd: SubscribeOptionGreeks) -> anyhow::Result<()> {
        self.inner.subscribe_option_greeks(cmd)
    }

    fn unsubscribe(&mut self, cmd: &UnsubscribeCustomData) -> anyhow::Result<()> {
        self.inner.unsubscribe(cmd)
    }

    fn unsubscribe_instruments(&mut self, cmd: &UnsubscribeInstruments) -> anyhow::Result<()> {
        self.inner.unsubscribe_instruments(cmd)
    }

    fn unsubscribe_instrument(&mut self, cmd: &UnsubscribeInstrument) -> anyhow::Result<()> {
        self.inner.unsubscribe_instrument(cmd)
    }

    fn unsubscribe_book_deltas(&mut self, cmd: &UnsubscribeBookDeltas) -> anyhow::Result<()> {
        self.inner.unsubscribe_book_deltas(cmd)
    }

    fn unsubscribe_book_depth(&mut self, cmd: &UnsubscribeBookDepth) -> anyhow::Result<()> {
        self.inner.unsubscribe_book_depth(cmd)
    }

    fn unsubscribe_quotes(&mut self, cmd: &UnsubscribeQuotes) -> anyhow::Result<()> {
        self.inner.unsubscribe_quotes(cmd)
    }

    fn unsubscribe_trades(&mut self, cmd: &UnsubscribeTrades) -> anyhow::Result<()> {
        self.inner.unsubscribe_trades(cmd)
    }

    fn unsubscribe_mark_prices(&mut self, cmd: &UnsubscribeMarkPrices) -> anyhow::Result<()> {
        self.inner.unsubscribe_mark_prices(cmd)
    }

    fn unsubscribe_index_prices(&mut self, cmd: &UnsubscribeIndexPrices) -> anyhow::Result<()> {
        self.inner.unsubscribe_index_prices(cmd)
    }

    fn unsubscribe_funding_rates(&mut self, cmd: &UnsubscribeFundingRates) -> anyhow::Result<()> {
        self.inner.unsubscribe_funding_rates(cmd)
    }

    fn unsubscribe_bars(&mut self, cmd: &UnsubscribeBars) -> anyhow::Result<()> {
        self.inner.unsubscribe_bars(cmd)
    }

    fn unsubscribe_instrument_status(
        &mut self,
        cmd: &UnsubscribeInstrumentStatus,
    ) -> anyhow::Result<()> {
        self.inner.unsubscribe_instrument_status(cmd)
    }

    fn unsubscribe_instrument_close(
        &mut self,
        cmd: &UnsubscribeInstrumentClose,
    ) -> anyhow::Result<()> {
        self.inner.unsubscribe_instrument_close(cmd)
    }

    fn unsubscribe_option_greeks(&mut self, cmd: &UnsubscribeOptionGreeks) -> anyhow::Result<()> {
        self.inner.unsubscribe_option_greeks(cmd)
    }

    fn request_data(&self, request: RequestCustomData) -> anyhow::Result<()> {
        self.inner.request_data(request)
    }

    fn request_instruments(&self, request: RequestInstruments) -> anyhow::Result<()> {
        self.inner.request_instruments(request)
    }

    fn request_instrument(&self, request: RequestInstrument) -> anyhow::Result<()> {
        self.inner.request_instrument(request)
    }

    fn request_book_snapshot(&self, request: RequestBookSnapshot) -> anyhow::Result<()> {
        self.inner.request_book_snapshot(request)
    }

    fn request_quotes(&self, request: RequestQuotes) -> anyhow::Result<()> {
        self.inner.request_quotes(request)
    }

    fn request_trades(&self, request: RequestTrades) -> anyhow::Result<()> {
        self.inner.request_trades(request)
    }

    fn request_funding_rates(&self, request: RequestFundingRates) -> anyhow::Result<()> {
        self.inner.request_funding_rates(request)
    }

    fn request_option_chain_reference_price(
        &self,
        request: RequestOptionChainReferencePrice,
    ) -> anyhow::Result<()> {
        self.inner.request_option_chain_reference_price(request)
    }

    fn request_bars(&self, request: RequestBars) -> anyhow::Result<()> {
        self.inner.request_bars(request)
    }

    fn request_book_depth(&self, request: RequestBookDepth) -> anyhow::Result<()> {
        self.inner.request_book_depth(request)
    }

    fn request_book_deltas(&self, request: RequestBookDeltas) -> anyhow::Result<()> {
        self.inner.request_book_deltas(request)
    }
}

/// Error returned when a Binance Futures account's `dual_side_position` (Hedge vs One-way) does
/// not match the configured [`ExecutionOmsMode`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error(
    "Binance Futures account position mode mismatch: dual_side_position={actual_dual_side_position} conflicts with configured oms_mode={expected_oms_mode:?}"
)]
pub struct PositionModeMismatchError {
    pub expected_oms_mode: ExecutionOmsMode,
    pub actual_dual_side_position: bool,
}

/// Verifies strict alignment between MountainSea's configured [`ExecutionOmsMode`] and the
/// venue account's `dual_side_position` setting (`Netting` => `false`, `Hedging` => `true`).
pub const fn verify_binance_position_mode_alignment(
    expected_oms_mode: ExecutionOmsMode,
    actual_dual_side_position: bool,
) -> Result<(), PositionModeMismatchError> {
    let expected_hedge = matches!(expected_oms_mode, ExecutionOmsMode::Hedging);
    if actual_dual_side_position == expected_hedge {
        Ok(())
    } else {
        Err(PositionModeMismatchError {
            expected_oms_mode,
            actual_dual_side_position,
        })
    }
}

/// Async probe invoked immediately after `ExecutionClient::connect()` succeeds to verify the
/// venue account's `dual_side_position` mode before allowing trader startup.
pub type PositionModeProbe =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = anyhow::Result<bool>> + Send>> + Send + Sync>;

/// Aggregate startup execution-client connection outcome observed through MountainSea's
/// `ExecutionClient` decorator without patching upstream Nautilus.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum ExecutionConnectionOutcome {
    #[default]
    Pending,
    Connected {
        connected_client_ids: Vec<String>,
    },
    PositionModeMismatch {
        client_id: String,
        expected_hedge_mode: bool,
        actual_hedge_mode: bool,
    },
    Failed {
        failed_client_ids: Vec<String>,
    },
}

/// Aggregate startup reconciliation outcome observed through MountainSea's `ExecutionClient`
/// decorator (`generate_mass_status`) without patching upstream Nautilus.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum ReconciliationOutcome {
    #[default]
    Pending,
    Completed {
        reconciled_client_ids: Vec<String>,
    },
    Failed {
        failed_client_ids: Vec<String>,
    },
}

#[derive(Debug)]
struct ExecObserverState {
    expected_clients: BTreeSet<String>,
    connected_clients: BTreeSet<String>,
    failed_connection_clients: BTreeSet<String>,
    reconciled_clients: BTreeSet<String>,
    failed_reconciliation_clients: BTreeSet<String>,
}

#[derive(Debug)]
struct ExecObserverInner {
    state: Mutex<ExecObserverState>,
    conn_tx: watch::Sender<ExecutionConnectionOutcome>,
    recon_tx: watch::Sender<ReconciliationOutcome>,
}

/// Shared observer linking decorated `ExecutionClient` instances to `PaperNodeCoordinator`.
#[derive(Clone, Debug)]
pub struct ExecutionLifecycleObserver {
    inner: Arc<ExecObserverInner>,
}

impl ExecutionLifecycleObserver {
    #[must_use]
    pub fn new(expected_client_ids: impl IntoIterator<Item = String>) -> Self {
        let expected_clients: BTreeSet<String> = expected_client_ids.into_iter().collect();
        let (conn_tx, _conn_rx) = watch::channel(ExecutionConnectionOutcome::Pending);
        let (recon_tx, _recon_rx) = watch::channel(ReconciliationOutcome::Pending);
        Self {
            inner: Arc::new(ExecObserverInner {
                state: Mutex::new(ExecObserverState {
                    expected_clients,
                    connected_clients: BTreeSet::new(),
                    failed_connection_clients: BTreeSet::new(),
                    reconciled_clients: BTreeSet::new(),
                    failed_reconciliation_clients: BTreeSet::new(),
                }),
                conn_tx,
                recon_tx,
            }),
        }
    }

    #[must_use]
    pub fn connection_outcome(&self) -> ExecutionConnectionOutcome {
        self.inner.conn_tx.borrow().clone()
    }

    #[must_use]
    pub fn reconciliation_outcome(&self) -> ReconciliationOutcome {
        self.inner.recon_tx.borrow().clone()
    }

    pub async fn wait_connection(&self) -> ExecutionConnectionOutcome {
        let mut rx = self.inner.conn_tx.subscribe();
        if let Ok(outcome) = rx
            .wait_for(|outcome| !matches!(outcome, ExecutionConnectionOutcome::Pending))
            .await
        {
            return outcome.clone();
        }
        self.connection_outcome()
    }

    pub async fn wait_reconciliation(&self) -> ReconciliationOutcome {
        let mut rx = self.inner.recon_tx.subscribe();
        if let Ok(outcome) = rx
            .wait_for(|outcome| !matches!(outcome, ReconciliationOutcome::Pending))
            .await
        {
            return outcome.clone();
        }
        self.reconciliation_outcome()
    }

    pub(crate) fn record_connected(&self, client_id: String) {
        let next = {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !state.failed_connection_clients.is_empty()
                || !state.expected_clients.contains(&client_id)
            {
                return;
            }
            state.connected_clients.insert(client_id);
            if !state.expected_clients.is_empty()
                && state.connected_clients.len() == state.expected_clients.len()
            {
                Some(ExecutionConnectionOutcome::Connected {
                    connected_client_ids: state.connected_clients.iter().cloned().collect(),
                })
            } else {
                None
            }
        };
        if let Some(outcome) = next {
            let _ = self.inner.conn_tx.send_replace(outcome);
        }
    }

    pub(crate) fn record_connection_failed(&self, client_id: String) {
        let outcome = {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.connected_clients.remove(&client_id);
            state.failed_connection_clients.insert(client_id);
            ExecutionConnectionOutcome::Failed {
                failed_client_ids: state.failed_connection_clients.iter().cloned().collect(),
            }
        };
        let _ = self.inner.conn_tx.send_replace(outcome);
    }

    pub(crate) fn record_position_mode_mismatch(
        &self,
        client_id: String,
        expected_hedge_mode: bool,
        actual_hedge_mode: bool,
    ) {
        {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.connected_clients.remove(&client_id);
            state.failed_connection_clients.insert(client_id.clone());
        }
        let _ = self
            .inner
            .conn_tx
            .send_replace(ExecutionConnectionOutcome::PositionModeMismatch {
                client_id,
                expected_hedge_mode,
                actual_hedge_mode,
            });
    }

    pub(crate) fn record_reconciled(&self, client_id: String) {
        let next = {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !state.failed_reconciliation_clients.is_empty()
                || !state.expected_clients.contains(&client_id)
            {
                return;
            }
            state.reconciled_clients.insert(client_id);
            if !state.expected_clients.is_empty()
                && state.reconciled_clients.len() == state.expected_clients.len()
            {
                Some(ReconciliationOutcome::Completed {
                    reconciled_client_ids: state.reconciled_clients.iter().cloned().collect(),
                })
            } else {
                None
            }
        };
        if let Some(outcome) = next {
            let _ = self.inner.recon_tx.send_replace(outcome);
        }
    }

    pub(crate) fn record_reconciliation_failed(&self, client_id: String) {
        let outcome = {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.reconciled_clients.remove(&client_id);
            state.failed_reconciliation_clients.insert(client_id);
            ReconciliationOutcome::Failed {
                failed_client_ids: state
                    .failed_reconciliation_clients
                    .iter()
                    .cloned()
                    .collect(),
            }
        };
        let _ = self.inner.recon_tx.send_replace(outcome);
    }

    pub(crate) fn record_aborted_if_pending(&self) {
        let (conn_next, recon_next) = {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let conn_next = if matches!(
                *self.inner.conn_tx.borrow(),
                ExecutionConnectionOutcome::Pending
            ) {
                let remaining: Vec<String> = state
                    .expected_clients
                    .difference(&state.connected_clients)
                    .cloned()
                    .collect();
                for id in &remaining {
                    state.failed_connection_clients.insert(id.clone());
                }
                Some(ExecutionConnectionOutcome::Failed {
                    failed_client_ids: state.failed_connection_clients.iter().cloned().collect(),
                })
            } else {
                None
            };
            let recon_next = if matches!(
                *self.inner.conn_tx.borrow(),
                ExecutionConnectionOutcome::Connected { .. }
            ) && matches!(
                *self.inner.recon_tx.borrow(),
                ReconciliationOutcome::Pending
            ) {
                let remaining: Vec<String> = state
                    .expected_clients
                    .difference(&state.reconciled_clients)
                    .cloned()
                    .collect();
                for id in &remaining {
                    state.failed_reconciliation_clients.insert(id.clone());
                }
                Some(ReconciliationOutcome::Failed {
                    failed_client_ids: state
                        .failed_reconciliation_clients
                        .iter()
                        .cloned()
                        .collect(),
                })
            } else {
                None
            };
            (conn_next, recon_next)
        };
        if let Some(outcome) = conn_next {
            let _ = self.inner.conn_tx.send_replace(outcome);
        }
        if let Some(outcome) = recon_next {
            let _ = self.inner.recon_tx.send_replace(outcome);
        }
    }
}

/// Wraps any Nautilus `ExecutionClientFactory` so the created `ExecutionClient` reports real
/// `connect()` and startup `generate_mass_status()` reconciliation outcomes into an
/// [`ExecutionLifecycleObserver`] without modifying upstream `nautilus_trader`.
pub struct ObservedExecutionClientFactory {
    inner: Box<dyn ExecutionClientFactory>,
    observer: ExecutionLifecycleObserver,
    position_mode_guard: Option<(ExecutionOmsMode, PositionModeProbe)>,
}

impl std::fmt::Debug for ObservedExecutionClientFactory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObservedExecutionClientFactory")
            .field("inner", &self.inner)
            .field("observer", &self.observer)
            .field(
                "position_mode_guard",
                &self.position_mode_guard.as_ref().map(|(mode, _)| mode),
            )
            .finish()
    }
}

impl ObservedExecutionClientFactory {
    #[must_use]
    pub fn wrap(
        inner: Box<dyn ExecutionClientFactory>,
        observer: ExecutionLifecycleObserver,
    ) -> Self {
        Self {
            inner,
            observer,
            position_mode_guard: None,
        }
    }

    /// Attaches a post-connect account position-mode alignment guard that aborts Live startup
    /// before trader activation whenever `dual_side_position` conflicts with `expected_oms_mode`.
    #[must_use]
    pub fn with_position_mode_guard(
        mut self,
        expected_oms_mode: ExecutionOmsMode,
        probe: PositionModeProbe,
    ) -> Self {
        self.position_mode_guard = Some((expected_oms_mode, probe));
        self
    }
}

impl ExecutionClientFactory for ObservedExecutionClientFactory {
    fn create(
        &self,
        trader_id: TraderId,
        name: &str,
        config: &dyn ClientConfig,
        cache: CacheView,
        clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn ExecutionClient>> {
        let inner = self.inner.create(trader_id, name, config, cache, clock)?;
        Ok(Box::new(ObservedExecutionClient {
            inner,
            observer: self.observer.clone(),
            connect_attempted: false,
            position_mode_guard: self.position_mode_guard.clone(),
            position_mode_verified: self.position_mode_guard.is_none(),
        }))
    }

    fn name(&self) -> &str {
        self.inner.name()
    }

    fn config_type(&self) -> &str {
        self.inner.config_type()
    }
}

struct ExecConnectCancelGuard<'a> {
    observer: &'a ExecutionLifecycleObserver,
    client_id: String,
    completed: bool,
}

impl Drop for ExecConnectCancelGuard<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.observer
                .record_connection_failed(self.client_id.clone());
        }
    }
}

struct ExecReconcileCancelGuard<'a> {
    observer: &'a ExecutionLifecycleObserver,
    client_id: String,
    completed: bool,
}

impl Drop for ExecReconcileCancelGuard<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.observer
                .record_reconciliation_failed(self.client_id.clone());
        }
    }
}

struct ObservedExecutionClient {
    inner: Box<dyn ExecutionClient>,
    observer: ExecutionLifecycleObserver,
    connect_attempted: bool,
    position_mode_guard: Option<(ExecutionOmsMode, PositionModeProbe)>,
    position_mode_verified: bool,
}

#[async_trait(?Send)]
impl ExecutionClient for ObservedExecutionClient {
    fn is_connected(&self) -> bool {
        let connected = self.inner.is_connected();
        if connected && self.connect_attempted && self.position_mode_verified {
            self.observer
                .record_connected(self.inner.client_id().to_string());
        }
        connected
    }

    fn client_id(&self) -> ClientId {
        self.inner.client_id()
    }

    fn account_id(&self) -> AccountId {
        self.inner.account_id()
    }

    fn venue(&self) -> Venue {
        self.inner.venue()
    }

    fn oms_type(&self) -> OmsType {
        self.inner.oms_type()
    }

    fn get_account(&self) -> Option<AccountAny> {
        self.inner.get_account()
    }

    fn retain_unresolved_submissions(&self) -> bool {
        self.inner.retain_unresolved_submissions()
    }

    fn position_reconciliation_tolerance(&self) -> Decimal {
        self.inner.position_reconciliation_tolerance()
    }

    fn allows_reconciliation_overfill(&self, order: &OrderAny, report: &FillReport) -> bool {
        self.inner.allows_reconciliation_overfill(order, report)
    }

    fn requires_authoritative_fills(&self) -> bool {
        self.inner.requires_authoritative_fills()
    }

    fn handles_order_venue(&self, venue: Venue) -> bool {
        self.inner.handles_order_venue(venue)
    }

    fn provides_bulk_position_coverage(&self, instrument_id: InstrumentId) -> bool {
        self.inner.provides_bulk_position_coverage(instrument_id)
    }

    fn settles_contract_expirations(&self) -> bool {
        self.inner.settles_contract_expirations()
    }

    fn generate_account_state(
        &self,
        balances: Vec<AccountBalance>,
        margins: Vec<MarginBalance>,
        reported: bool,
        ts_event: UnixNanos,
        info: Option<Params>,
    ) -> anyhow::Result<()> {
        self.inner
            .generate_account_state(balances, margins, reported, ts_event, info)
    }

    fn start(&mut self) -> anyhow::Result<()> {
        self.inner.start()
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        self.inner.stop()
    }

    fn reset(&mut self) -> anyhow::Result<()> {
        self.connect_attempted = false;
        self.inner.reset()
    }

    fn dispose(&mut self) -> anyhow::Result<()> {
        self.inner.dispose()
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        self.connect_attempted = true;
        self.position_mode_verified = self.position_mode_guard.is_none();
        let client_id = self.inner.client_id().to_string();
        let mut cancel_guard = ExecConnectCancelGuard {
            observer: &self.observer,
            client_id: client_id.clone(),
            completed: false,
        };
        let result = self.inner.connect().await;
        if result.is_err() {
            cancel_guard.completed = true;
            self.observer.record_connection_failed(client_id);
            return result;
        }
        if let Some((expected_oms_mode, ref probe)) = self.position_mode_guard {
            match (probe)().await {
                Ok(actual_dual_side_position) => {
                    if let Err(mismatch) = verify_binance_position_mode_alignment(
                        expected_oms_mode,
                        actual_dual_side_position,
                    ) {
                        cancel_guard.completed = true;
                        self.observer.record_position_mode_mismatch(
                            client_id,
                            matches!(expected_oms_mode, ExecutionOmsMode::Hedging),
                            actual_dual_side_position,
                        );
                        let _ = self.inner.disconnect().await;
                        return Err(anyhow::anyhow!("{mismatch}"));
                    }
                    self.position_mode_verified = true;
                }
                Err(error) => {
                    cancel_guard.completed = true;
                    self.observer.record_connection_failed(client_id);
                    let _ = self.inner.disconnect().await;
                    return Err(anyhow::anyhow!(
                        "failed to verify Binance Futures position mode alignment: {error}"
                    ));
                }
            }
        }
        cancel_guard.completed = true;
        if self.inner.is_connected() {
            self.observer.record_connected(client_id);
        }
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.inner.disconnect().await
    }

    fn submit_order(&self, cmd: SubmitOrder) -> anyhow::Result<()> {
        self.inner.submit_order(cmd)
    }

    fn submit_order_list(&self, cmd: SubmitOrderList) -> anyhow::Result<()> {
        self.inner.submit_order_list(cmd)
    }

    fn modify_order(&self, cmd: ModifyOrder) -> anyhow::Result<()> {
        self.inner.modify_order(cmd)
    }

    fn batch_modify_orders(&self, cmd: BatchModifyOrders) -> anyhow::Result<()> {
        self.inner.batch_modify_orders(cmd)
    }

    fn cancel_order(&self, cmd: CancelOrder) -> anyhow::Result<()> {
        self.inner.cancel_order(cmd)
    }

    fn cancel_all_orders(&self, cmd: CancelAllOrders) -> anyhow::Result<()> {
        self.inner.cancel_all_orders(cmd)
    }

    fn batch_cancel_orders(&self, cmd: BatchCancelOrders) -> anyhow::Result<()> {
        self.inner.batch_cancel_orders(cmd)
    }

    fn query_account(&self, cmd: QueryAccount) -> anyhow::Result<()> {
        self.inner.query_account(cmd)
    }

    fn query_order(&self, cmd: QueryOrder) -> anyhow::Result<()> {
        self.inner.query_order(cmd)
    }

    fn generate_order_status_report_task(
        &self,
        cmd: &GenerateOrderStatusReport,
    ) -> Option<ExecutionReportTask<Option<OrderStatusReport>>> {
        self.inner.generate_order_status_report_task(cmd)
    }

    async fn generate_order_status_report(
        &self,
        cmd: &GenerateOrderStatusReport,
    ) -> anyhow::Result<Option<OrderStatusReport>> {
        self.inner.generate_order_status_report(cmd).await
    }

    fn generate_order_status_reports_task(
        &self,
        cmd: &GenerateOrderStatusReports,
    ) -> Option<ExecutionReportTask<Vec<OrderStatusReport>>> {
        self.inner.generate_order_status_reports_task(cmd)
    }

    async fn generate_order_status_reports(
        &self,
        cmd: &GenerateOrderStatusReports,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        self.inner.generate_order_status_reports(cmd).await
    }

    fn generate_fill_reports_task(
        &self,
        cmd: &GenerateFillReports,
    ) -> Option<ExecutionReportTask<Vec<FillReport>>> {
        self.inner.generate_fill_reports_task(cmd)
    }

    async fn generate_fill_reports(
        &self,
        cmd: GenerateFillReports,
    ) -> anyhow::Result<Vec<FillReport>> {
        self.inner.generate_fill_reports(cmd).await
    }

    fn generate_position_status_reports_task(
        &self,
        cmd: &GeneratePositionStatusReports,
    ) -> Option<ExecutionReportTask<Vec<PositionStatusReport>>> {
        self.inner.generate_position_status_reports_task(cmd)
    }

    async fn generate_position_status_reports(
        &self,
        cmd: &GeneratePositionStatusReports,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        self.inner.generate_position_status_reports(cmd).await
    }

    async fn generate_mass_status(
        &self,
        lookback_mins: Option<u64>,
    ) -> anyhow::Result<Option<ExecutionMassStatus>> {
        let client_id = self.inner.client_id().to_string();
        let mut cancel_guard = ExecReconcileCancelGuard {
            observer: &self.observer,
            client_id: client_id.clone(),
            completed: false,
        };
        let result = self.inner.generate_mass_status(lookback_mins).await;
        cancel_guard.completed = true;
        match &result {
            Ok(Some(_)) => {
                self.observer.record_reconciled(client_id);
            }
            Ok(None) | Err(_) => {
                self.observer.record_reconciliation_failed(client_id);
            }
        }
        result
    }

    fn register_external_order(
        &self,
        client_order_id: ClientOrderId,
        venue_order_id: VenueOrderId,
        instrument_id: InstrumentId,
        strategy_id: StrategyId,
        ts_init: UnixNanos,
    ) {
        self.inner.register_external_order(
            client_order_id,
            venue_order_id,
            instrument_id,
            strategy_id,
            ts_init,
        );
    }

    fn on_instrument(&mut self, instrument: InstrumentAny) {
        self.inner.on_instrument(instrument);
    }

    fn calculate_commission(
        &self,
        instrument: &InstrumentAny,
        last_qty: Quantity,
        last_px: Price,
        liquidity_side: LiquiditySide,
    ) -> anyhow::Result<Option<Money>> {
        self.inner
            .calculate_commission(instrument, last_qty, last_px, liquidity_side)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn observer_notifies_late_waiters_and_ignores_unrequested_clients() {
        let observer = DataConnectionObserver::new(["binance-usdm-md".to_owned()]);
        assert_eq!(observer.outcome(), DataConnectionOutcome::Pending);

        // Unrequested client ID must not mark Connected.
        observer.record_connected("other-client".into());
        assert_eq!(observer.outcome(), DataConnectionOutcome::Pending);

        observer.record_connected("binance-usdm-md".into());
        let expected = DataConnectionOutcome::Connected {
            connected_client_ids: vec!["binance-usdm-md".into()],
        };
        assert_eq!(observer.outcome(), expected);
        assert_eq!(observer.wait().await, expected);
    }

    #[tokio::test]
    async fn observer_publishes_failure_and_blocks_later_connected_transition() {
        let observer = DataConnectionObserver::new(["binance-usdm-md".to_owned()]);
        observer.record_failed("binance-usdm-md".into());
        observer.record_connected("binance-usdm-md".into());
        assert_eq!(
            observer.wait().await,
            DataConnectionOutcome::Failed {
                failed_client_ids: vec!["binance-usdm-md".into()],
            }
        );
    }

    #[tokio::test]
    async fn connect_cancel_guard_records_failure_when_connect_future_is_dropped() {
        let observer = DataConnectionObserver::new(["binance-usdm-md".to_owned()]);
        {
            let _guard = ConnectCancelGuard {
                observer: &observer,
                client_id: "binance-usdm-md".into(),
                completed: false,
            };
        }
        assert_eq!(
            observer.outcome(),
            DataConnectionOutcome::Failed {
                failed_client_ids: vec!["binance-usdm-md".into()],
            }
        );
    }

    #[tokio::test]
    async fn execution_observer_tracks_connect_reconcile_and_cancel_guards() {
        let observer = ExecutionLifecycleObserver::new(["binance-testnet-exec".to_owned()]);
        assert_eq!(
            observer.connection_outcome(),
            ExecutionConnectionOutcome::Pending
        );
        assert_eq!(
            observer.reconciliation_outcome(),
            ReconciliationOutcome::Pending
        );

        observer.record_connected("binance-testnet-exec".into());
        assert_eq!(
            observer.wait_connection().await,
            ExecutionConnectionOutcome::Connected {
                connected_client_ids: vec!["binance-testnet-exec".into()],
            }
        );

        observer.record_reconciled("binance-testnet-exec".into());
        assert_eq!(
            observer.wait_reconciliation().await,
            ReconciliationOutcome::Completed {
                reconciled_client_ids: vec!["binance-testnet-exec".into()],
            }
        );

        let aborted = ExecutionLifecycleObserver::new(["binance-testnet-exec".to_owned()]);
        {
            let _guard = ExecConnectCancelGuard {
                observer: &aborted,
                client_id: "binance-testnet-exec".into(),
                completed: false,
            };
        }
        assert_eq!(
            aborted.connection_outcome(),
            ExecutionConnectionOutcome::Failed {
                failed_client_ids: vec!["binance-testnet-exec".into()],
            }
        );
    }
}
