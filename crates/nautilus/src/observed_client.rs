//! Pure-MountainSea `DataClientFactory` / `DataClient` decorator that observes real startup
//! client connection outcomes without patching upstream `nautilus_trader`.

use std::{
    cell::RefCell,
    collections::BTreeSet,
    rc::Rc,
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use nautilus_common::{
    cache::CacheView,
    clients::DataClient,
    clock::Clock,
    factories::{ClientConfig, DataClientFactory},
    messages::data::{
        RequestBars, RequestBookDeltas, RequestBookDepth, RequestBookSnapshot, RequestCustomData,
        RequestFundingRates, RequestInstrument, RequestInstruments,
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
};
use nautilus_model::identifiers::{ClientId, Venue};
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
}
