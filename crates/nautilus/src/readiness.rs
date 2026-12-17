use std::sync::{Arc, Mutex};

use nautilus_model::{
    data::{Bar, QuoteTick, TradeTick},
    identifiers::InstrumentId,
};
use tokio::sync::watch;

use crate::observed_client::DataConnectionOutcome;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PaperPhase {
    Prepared,
    NodeConstructed,
    DataConnected,
    InstrumentReady,
    StrategyStarted,
    FirstMarketData,
    Ready,
    Failed(ReadinessFailure),
    Stopping,
    Stopped,
    StopIncomplete,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PaperObservation {
    NodeConstructed,
    DataConnected,
    InstrumentReady,
    StrategyStarted,
    FirstMarketData,
    Ready,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadinessFailure {
    NodeConstruction,
    DataConnection,
    InstrumentAvailability,
    StrategyStartup,
    MarketData,
    Shutdown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadinessError;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PaperReadiness {
    phase: PaperPhase,
}

/// Caches independently arriving lifecycle observations and advances the strict phase model only
/// when the next required observation is actually present.
#[derive(Clone, Debug)]
pub struct ReadinessTracker {
    readiness: PaperReadiness,
    observed: [bool; 5],
    next_index: usize,
}

impl ReadinessTracker {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            readiness: PaperReadiness::new(),
            observed: [false; 5],
            next_index: 0,
        }
    }

    #[must_use]
    pub const fn phase(&self) -> PaperPhase {
        self.readiness.phase()
    }

    pub fn observe(&mut self, observation: PaperObservation) -> Result<(), ReadinessError> {
        if matches!(
            self.readiness.phase(),
            PaperPhase::Failed(_)
                | PaperPhase::Stopping
                | PaperPhase::Stopped
                | PaperPhase::StopIncomplete
        ) {
            return Err(ReadinessError);
        }
        let index = match observation {
            PaperObservation::NodeConstructed => 0,
            PaperObservation::DataConnected => 1,
            PaperObservation::InstrumentReady => 2,
            PaperObservation::StrategyStarted => 3,
            PaperObservation::FirstMarketData => 4,
            PaperObservation::Ready => return Err(ReadinessError),
        };
        if self.observed[index] {
            return Ok(());
        }
        self.observed[index] = true;
        let sequence = [
            PaperObservation::NodeConstructed,
            PaperObservation::DataConnected,
            PaperObservation::InstrumentReady,
            PaperObservation::StrategyStarted,
            PaperObservation::FirstMarketData,
        ];
        while self.next_index < sequence.len() && self.observed[self.next_index] {
            self.readiness.observe(sequence[self.next_index])?;
            self.next_index += 1;
        }
        if self.next_index == sequence.len() {
            self.readiness.observe(PaperObservation::Ready)?;
        }
        Ok(())
    }

    pub fn fail(&mut self, failure: ReadinessFailure) -> Result<(), ReadinessError> {
        self.readiness.fail(failure)
    }

    pub fn begin_stop(&mut self) -> Result<(), ReadinessError> {
        self.readiness.begin_stop()
    }

    pub fn stopped(&mut self) -> Result<(), ReadinessError> {
        self.readiness.stopped()
    }

    pub fn stop_incomplete(&mut self) -> Result<(), ReadinessError> {
        self.readiness.stop_incomplete()
    }
}

impl Default for ReadinessTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl PaperReadiness {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            phase: PaperPhase::Prepared,
        }
    }

    #[must_use]
    pub const fn phase(&self) -> PaperPhase {
        self.phase
    }

    pub fn observe(&mut self, observation: PaperObservation) -> Result<(), ReadinessError> {
        let next = match (self.phase, observation) {
            (PaperPhase::Prepared, PaperObservation::NodeConstructed) => {
                PaperPhase::NodeConstructed
            }
            (PaperPhase::NodeConstructed, PaperObservation::DataConnected) => {
                PaperPhase::DataConnected
            }
            (PaperPhase::DataConnected, PaperObservation::InstrumentReady) => {
                PaperPhase::InstrumentReady
            }
            (PaperPhase::InstrumentReady, PaperObservation::StrategyStarted) => {
                PaperPhase::StrategyStarted
            }
            (PaperPhase::StrategyStarted, PaperObservation::FirstMarketData) => {
                PaperPhase::FirstMarketData
            }
            (PaperPhase::FirstMarketData, PaperObservation::Ready) => PaperPhase::Ready,
            _ => return Err(ReadinessError),
        };
        self.phase = next;
        Ok(())
    }

    pub fn fail(&mut self, failure: ReadinessFailure) -> Result<(), ReadinessError> {
        if matches!(self.phase, PaperPhase::Stopped | PaperPhase::StopIncomplete) {
            return Err(ReadinessError);
        }
        self.phase = PaperPhase::Failed(failure);
        Ok(())
    }

    pub fn begin_stop(&mut self) -> Result<(), ReadinessError> {
        if matches!(self.phase, PaperPhase::Stopped | PaperPhase::StopIncomplete) {
            return Err(ReadinessError);
        }
        self.phase = PaperPhase::Stopping;
        Ok(())
    }

    pub fn stopped(&mut self) -> Result<(), ReadinessError> {
        if self.phase != PaperPhase::Stopping {
            return Err(ReadinessError);
        }
        self.phase = PaperPhase::Stopped;
        Ok(())
    }

    pub fn stop_incomplete(&mut self) -> Result<(), ReadinessError> {
        if self.phase != PaperPhase::Stopping {
            return Err(ReadinessError);
        }
        self.phase = PaperPhase::StopIncomplete;
        Ok(())
    }
}

impl Default for PaperReadiness {
    fn default() -> Self {
        Self::new()
    }
}

/// Snapshot of runtime-observed Paper readiness facts and current strict lifecycle phase.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadinessReport {
    pub phase: PaperPhase,
    pub expected_data_clients: Vec<String>,
    pub connected_data_clients: Vec<String>,
    pub expected_instruments: Vec<String>,
    pub ready_instruments: Vec<String>,
    pub strategy_started: bool,
    pub first_market_data_observed: bool,
}

impl ReadinessReport {
    #[must_use]
    pub const fn is_ready(&self) -> bool {
        matches!(self.phase, PaperPhase::Ready)
    }

    #[must_use]
    pub const fn is_terminal(&self) -> bool {
        matches!(
            self.phase,
            PaperPhase::Failed(_) | PaperPhase::Stopped | PaperPhase::StopIncomplete
        )
    }
}

#[derive(Debug)]
struct ReadinessSharedState {
    tracker: ReadinessTracker,
    expected_data_clients: Vec<String>,
    connected_data_clients: Vec<String>,
    expected_instruments: Vec<String>,
    ready_instruments: Vec<String>,
    strategy_started: bool,
    first_market_data_observed: bool,
}

impl ReadinessSharedState {
    fn snapshot(&self) -> ReadinessReport {
        ReadinessReport {
            phase: self.tracker.phase(),
            expected_data_clients: self.expected_data_clients.clone(),
            connected_data_clients: self.connected_data_clients.clone(),
            expected_instruments: self.expected_instruments.clone(),
            ready_instruments: self.ready_instruments.clone(),
            strategy_started: self.strategy_started,
            first_market_data_observed: self.first_market_data_observed,
        }
    }
}

#[derive(Debug)]
struct ReadinessInner {
    state: Mutex<ReadinessSharedState>,
    tx: watch::Sender<ReadinessReport>,
}

impl ReadinessInner {
    fn update(&self, mutate: impl FnOnce(&mut ReadinessSharedState)) {
        let report = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            mutate(&mut state);
            state.snapshot()
        };
        let _ = self.tx.send_replace(report);
    }

    fn snapshot(&self) -> ReadinessReport {
        self.tx.borrow().clone()
    }
}

/// Read-only readiness observer exposed to the worker/supervisor.
#[derive(Clone, Debug)]
pub struct PaperReadinessHandle {
    inner: Arc<ReadinessInner>,
}

impl PaperReadinessHandle {
    #[must_use]
    pub fn snapshot(&self) -> ReadinessReport {
        self.inner.snapshot()
    }

    #[must_use]
    pub fn phase(&self) -> PaperPhase {
        self.snapshot().phase
    }

    /// Waits until readiness reaches `Ready` or any terminal state (`Failed`, `Stopped`, `StopIncomplete`).
    ///
    /// If already in one of those states, returns immediately without losing state.
    pub async fn wait_for_ready_or_terminal(&self) -> ReadinessReport {
        let mut rx = self.inner.tx.subscribe();
        if let Ok(report) = rx
            .wait_for(|report| report.is_ready() || report.is_terminal())
            .await
        {
            return report.clone();
        }
        self.snapshot()
    }

    /// Waits until readiness reaches any terminal state (`Failed`, `Stopped`, `StopIncomplete`).
    pub async fn wait_for_terminal(&self) -> ReadinessReport {
        let mut rx = self.inner.tx.subscribe();
        if let Ok(report) = rx.wait_for(|report| report.is_terminal()).await {
            return report.clone();
        }
        self.snapshot()
    }
}

/// Narrow strategy-side callback reporter owned by the Paper runtime.
///
/// Only accepts typed strategy callbacks (`on_start`, `on_instrument`, `on_quote`, `on_trade`,
/// and callback failure). It cannot advance `NodeConstructed`, `DataConnected`, or `Ready`
/// directly.
#[derive(Clone, Debug)]
pub struct StrategyReadinessReporter {
    inner: Arc<ReadinessInner>,
}

impl StrategyReadinessReporter {
    pub fn on_strategy_started(&self) {
        self.inner.update(|state| {
            if state
                .tracker
                .observe(PaperObservation::StrategyStarted)
                .is_ok()
            {
                state.strategy_started = true;
            }
        });
    }

    pub fn on_instrument(&self, instrument_id: &InstrumentId) {
        let observed = instrument_id.to_string();
        self.inner.update(|state| {
            if !state.expected_instruments.contains(&observed) {
                return;
            }
            if !state.ready_instruments.contains(&observed) {
                state.ready_instruments.push(observed);
                state.ready_instruments.sort();
            }
            if !state.expected_instruments.is_empty()
                && state.ready_instruments.len() == state.expected_instruments.len()
            {
                let _ = state.tracker.observe(PaperObservation::InstrumentReady);
            }
        });
    }

    pub fn on_quote(&self, quote: &QuoteTick) {
        self.record_market_data(&quote.instrument_id);
    }

    pub fn on_trade(&self, trade: &TradeTick) {
        self.record_market_data(&trade.instrument_id);
    }

    pub fn on_bar(&self, bar: &Bar) {
        self.record_market_data(&bar.bar_type.instrument_id());
    }

    pub fn on_callback_failure(&self, failure: ReadinessFailure) {
        self.inner.update(|state| {
            let _ = state.tracker.fail(failure);
        });
    }

    fn record_market_data(&self, instrument_id: &InstrumentId) {
        let observed = instrument_id.to_string();
        self.inner.update(|state| {
            if !state.expected_instruments.contains(&observed) {
                return;
            }
            if state
                .tracker
                .observe(PaperObservation::FirstMarketData)
                .is_ok()
            {
                state.first_market_data_observed = true;
            }
        });
    }
}

/// Runtime-internal readiness coordinator sink.
#[derive(Clone, Debug)]
pub(crate) struct PaperReadinessSink {
    inner: Arc<ReadinessInner>,
}

impl PaperReadinessSink {
    pub(crate) fn new(
        mut expected_data_clients: Vec<String>,
        mut expected_instruments: Vec<String>,
    ) -> (Self, PaperReadinessHandle) {
        expected_data_clients.sort();
        expected_data_clients.dedup();
        expected_instruments.sort();
        expected_instruments.dedup();
        let shared = ReadinessSharedState {
            tracker: ReadinessTracker::new(),
            expected_data_clients,
            connected_data_clients: Vec::new(),
            expected_instruments,
            ready_instruments: Vec::new(),
            strategy_started: false,
            first_market_data_observed: false,
        };
        let initial = shared.snapshot();
        let (tx, _rx) = watch::channel(initial);
        let inner = Arc::new(ReadinessInner {
            state: Mutex::new(shared),
            tx,
        });
        (
            Self {
                inner: Arc::clone(&inner),
            },
            PaperReadinessHandle { inner },
        )
    }

    pub(crate) fn strategy_reporter(&self) -> StrategyReadinessReporter {
        StrategyReadinessReporter {
            inner: Arc::clone(&self.inner),
        }
    }

    pub(crate) fn snapshot(&self) -> ReadinessReport {
        self.inner.snapshot()
    }

    pub(crate) fn phase(&self) -> PaperPhase {
        self.snapshot().phase
    }

    pub(crate) fn record_node_constructed(&self) {
        self.inner.update(|state| {
            let _ = state.tracker.observe(PaperObservation::NodeConstructed);
        });
    }

    pub(crate) fn record_data_connection_outcome(&self, outcome: &DataConnectionOutcome) {
        self.inner.update(|state| match outcome {
            DataConnectionOutcome::Pending => {}
            DataConnectionOutcome::Failed { .. } => {
                let _ = state.tracker.fail(ReadinessFailure::DataConnection);
            }
            DataConnectionOutcome::Connected {
                connected_client_ids,
            } => {
                let all_expected_connected = !state.expected_data_clients.is_empty()
                    && state
                        .expected_data_clients
                        .iter()
                        .all(|expected| connected_client_ids.contains(expected));
                if all_expected_connected {
                    state.connected_data_clients = state.expected_data_clients.clone();
                    let _ = state.tracker.observe(PaperObservation::DataConnected);
                } else {
                    let _ = state.tracker.fail(ReadinessFailure::DataConnection);
                }
            }
        });
    }

    pub(crate) fn record_failure(&self, failure: ReadinessFailure) {
        self.inner.update(|state| {
            let _ = state.tracker.fail(failure);
        });
    }

    pub(crate) fn begin_stop(&self) {
        self.inner.update(|state| {
            if state.tracker.phase() != PaperPhase::Stopping {
                let _ = state.tracker.begin_stop();
            }
        });
    }

    pub(crate) fn stopped(&self) {
        self.inner.update(|state| {
            let _ = state.tracker.stopped();
        });
    }

    pub(crate) fn stop_incomplete(&self) {
        self.inner.update(|state| {
            let _ = state.tracker.stop_incomplete();
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_core::UnixNanos;
    use nautilus_model::types::{Price, Quantity};

    fn quote(instrument: &str) -> QuoteTick {
        QuoteTick::new(
            InstrumentId::from(instrument),
            Price::from("100.00"),
            Price::from("100.01"),
            Quantity::from("1.0"),
            Quantity::from("1.0"),
            UnixNanos::from(1_000_u64),
            UnixNanos::from(1_000_u64),
        )
    }

    #[test]
    fn lifecycle_events_can_arrive_out_of_order_without_skipping_readiness_gates() {
        let mut readiness = ReadinessTracker::new();
        readiness
            .observe(PaperObservation::NodeConstructed)
            .unwrap();
        readiness
            .observe(PaperObservation::InstrumentReady)
            .unwrap();
        readiness
            .observe(PaperObservation::StrategyStarted)
            .unwrap();
        readiness
            .observe(PaperObservation::FirstMarketData)
            .unwrap();
        assert_ne!(readiness.phase(), PaperPhase::Ready);

        readiness.observe(PaperObservation::DataConnected).unwrap();
        assert_eq!(readiness.phase(), PaperPhase::Ready);
    }

    #[test]
    fn readiness_advances_only_through_ordered_observations() {
        let mut readiness = PaperReadiness::new();
        for observation in [
            PaperObservation::NodeConstructed,
            PaperObservation::DataConnected,
            PaperObservation::InstrumentReady,
            PaperObservation::StrategyStarted,
            PaperObservation::FirstMarketData,
            PaperObservation::Ready,
        ] {
            readiness.observe(observation).unwrap();
        }
        assert_eq!(readiness.phase(), PaperPhase::Ready);
    }

    #[test]
    fn readiness_rejects_skipped_or_repeated_phases() {
        let mut readiness = PaperReadiness::new();
        assert!(
            readiness
                .observe(PaperObservation::InstrumentReady)
                .is_err()
        );
        assert_eq!(readiness.phase(), PaperPhase::Prepared);
    }

    #[test]
    fn repeated_market_data_is_not_a_ready_transition() {
        let mut readiness = PaperReadiness::new();
        for observation in [
            PaperObservation::NodeConstructed,
            PaperObservation::DataConnected,
            PaperObservation::InstrumentReady,
            PaperObservation::StrategyStarted,
            PaperObservation::FirstMarketData,
        ] {
            readiness.observe(observation).unwrap();
        }
        assert!(
            readiness
                .observe(PaperObservation::FirstMarketData)
                .is_err()
        );
        assert_eq!(readiness.phase(), PaperPhase::FirstMarketData);
    }

    #[test]
    fn readiness_marks_fatal_failure_and_rejects_later_progress() {
        let mut readiness = PaperReadiness::new();
        readiness.fail(ReadinessFailure::DataConnection).unwrap();
        assert_eq!(
            readiness.phase(),
            PaperPhase::Failed(ReadinessFailure::DataConnection)
        );
        assert!(
            readiness
                .observe(PaperObservation::NodeConstructed)
                .is_err()
        );
    }

    #[test]
    fn shutdown_timeout_never_reports_stopped() {
        let mut readiness = PaperReadiness::new();
        readiness.begin_stop().unwrap();
        readiness.stop_incomplete().unwrap();
        assert_eq!(readiness.phase(), PaperPhase::StopIncomplete);
    }

    #[test]
    fn orchestrator_buffers_out_of_order_facts_filters_unrequested_ids_and_ignores_duplicates() {
        let (sink, handle) = PaperReadinessSink::new(
            vec!["binance-usdm-md".into()],
            vec!["BTCUSDT-PERP.BINANCE".into()],
        );
        let strategy = sink.strategy_reporter();

        sink.record_node_constructed();
        assert_eq!(handle.phase(), PaperPhase::NodeConstructed);

        // Unrequested instrument and quote must never advance readiness.
        strategy.on_instrument(&InstrumentId::from("ETHUSDT-PERP.BINANCE"));
        strategy.on_quote(&quote("ETHUSDT-PERP.BINANCE"));
        assert_eq!(handle.phase(), PaperPhase::NodeConstructed);

        // Strategy callbacks arrive before DataConnected: cached without skipping gates.
        strategy.on_strategy_started();
        strategy.on_instrument(&InstrumentId::from("BTCUSDT-PERP.BINANCE"));
        strategy.on_quote(&quote("BTCUSDT-PERP.BINANCE"));
        assert_eq!(handle.phase(), PaperPhase::NodeConstructed);

        // Real aggregate DataConnected unlocks all buffered facts to Ready.
        sink.record_data_connection_outcome(&DataConnectionOutcome::Connected {
            connected_client_ids: vec!["binance-usdm-md".into()],
        });
        assert_eq!(handle.phase(), PaperPhase::Ready);

        // Repeated quotes keep Ready intact without errors.
        strategy.on_quote(&quote("BTCUSDT-PERP.BINANCE"));
        assert_eq!(handle.phase(), PaperPhase::Ready);
        let report = handle.snapshot();
        assert_eq!(report.connected_data_clients, ["binance-usdm-md"]);
        assert_eq!(report.ready_instruments, ["BTCUSDT-PERP.BINANCE"]);
        assert!(report.strategy_started);
        assert!(report.first_market_data_observed);
    }

    #[test]
    fn orchestrator_rejects_mismatched_client_id_and_blocks_progress_after_failure() {
        let (sink, handle) = PaperReadinessSink::new(
            vec!["binance-usdm-md".into()],
            vec!["BTCUSDT-PERP.BINANCE".into()],
        );
        let strategy = sink.strategy_reporter();
        sink.record_node_constructed();

        sink.record_data_connection_outcome(&DataConnectionOutcome::Connected {
            connected_client_ids: vec!["other-client".into()],
        });
        assert_eq!(
            handle.phase(),
            PaperPhase::Failed(ReadinessFailure::DataConnection)
        );

        strategy.on_strategy_started();
        strategy.on_instrument(&InstrumentId::from("BTCUSDT-PERP.BINANCE"));
        strategy.on_quote(&quote("BTCUSDT-PERP.BINANCE"));
        assert_eq!(
            handle.phase(),
            PaperPhase::Failed(ReadinessFailure::DataConnection)
        );
    }
}
