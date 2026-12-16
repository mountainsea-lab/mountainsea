//! Shared Nautilus strategy adapter bridging `mountainsea-strategy`'s runtime-independent
//! [`SignalStrategy`] into both `BacktestEngine` and `LiveNode` (Paper/Sandbox).

use std::{
    str::FromStr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use mountainsea_core::InstrumentId as DomainInstrumentId;
use mountainsea_strategy::{
    OrderSide as DomainOrderSide, QuoteSnapshot, SignalStrategy, StrategyIntent,
};
use nautilus_common::actor::DataActor;
#[cfg(feature = "paper-live-node")]
use nautilus_model::instruments::Instrument;
use nautilus_model::{
    data::QuoteTick,
    enums::{OrderSide as NautilusOrderSide, TimeInForce},
    events::OrderFilled,
    identifiers::{ClientId as NautilusClientId, InstrumentId, StrategyId},
    instruments::InstrumentAny,
    types::Quantity,
};
use nautilus_trading::{
    nautilus_strategy,
    strategy::{Strategy, StrategyConfig, StrategyCore},
};

#[cfg(feature = "paper-live-node")]
use crate::readiness::StrategyReadinessReporter;

/// Deterministic execution fill fact captured from Nautilus `OrderFilled` callbacks without
/// host- or run-specific UUID noise.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordedFill {
    pub instrument_id: String,
    pub side: DomainOrderSide,
    pub quantity: String,
    pub price: String,
    pub commission: String,
    pub liquidity_side: String,
    pub ts_event_ns: u64,
}

/// Thread-safe observation counters shared with callers/tests without mutating Nautilus state.
#[derive(Debug, Default)]
pub struct SharedStrategyMetrics {
    quotes_received: AtomicUsize,
    orders_submitted: AtomicUsize,
    fills_observed: AtomicUsize,
    filled_sides: Mutex<Vec<DomainOrderSide>>,
    fills: Mutex<Vec<RecordedFill>>,
}

impl SharedStrategyMetrics {
    #[must_use]
    pub fn quotes_received(&self) -> usize {
        self.quotes_received.load(Ordering::SeqCst)
    }

    #[must_use]
    pub fn orders_submitted(&self) -> usize {
        self.orders_submitted.load(Ordering::SeqCst)
    }

    #[must_use]
    pub fn fills_observed(&self) -> usize {
        self.fills_observed.load(Ordering::SeqCst)
    }

    #[must_use]
    pub fn filled_sides(&self) -> Vec<DomainOrderSide> {
        self.filled_sides
            .lock()
            .map(|sides| sides.clone())
            .unwrap_or_default()
    }

    #[must_use]
    pub fn fills(&self) -> Vec<RecordedFill> {
        self.fills
            .lock()
            .map(|fills| fills.clone())
            .unwrap_or_default()
    }

    fn record_quote(&self) {
        self.quotes_received.fetch_add(1, Ordering::SeqCst);
    }

    fn record_order_submitted(&self) {
        self.orders_submitted.fetch_add(1, Ordering::SeqCst);
    }

    fn record_fill(&self, fill: RecordedFill) {
        let side = fill.side;
        self.fills_observed.fetch_add(1, Ordering::SeqCst);
        if let Ok(mut sides) = self.filled_sides.lock() {
            sides.push(side);
        }
        if let Ok(mut fills) = self.fills.lock() {
            fills.push(fill);
        }
    }
}

/// Thin Nautilus strategy bridge executing any [`SignalStrategy`] from `mountainsea-strategy`.
///
/// Identical decision logic runs across `BacktestEngine` and Paper/Sandbox `LiveNode`.
#[derive(Debug)]
pub struct NautilusSharedStrategy {
    core: StrategyCore,
    instrument_id: InstrumentId,
    client_id: Option<NautilusClientId>,
    strategy: Box<dyn SignalStrategy>,
    metrics: Arc<SharedStrategyMetrics>,
    #[cfg(feature = "paper-live-node")]
    readiness: Option<StrategyReadinessReporter>,
}

impl NautilusSharedStrategy {
    pub fn new(
        strategy_id: StrategyId,
        instrument_id: InstrumentId,
        client_id: Option<NautilusClientId>,
        strategy: Box<dyn SignalStrategy>,
        metrics: Arc<SharedStrategyMetrics>,
    ) -> Self {
        Self {
            core: StrategyCore::new(StrategyConfig {
                strategy_id: Some(strategy_id),
                manage_stop: false,
                ..Default::default()
            }),
            instrument_id,
            client_id,
            strategy,
            metrics,
            #[cfg(feature = "paper-live-node")]
            readiness: None,
        }
    }

    #[cfg(feature = "paper-live-node")]
    #[must_use]
    pub fn with_readiness(mut self, readiness: StrategyReadinessReporter) -> Self {
        self.readiness = Some(readiness);
        self
    }

    fn execute_intent(&mut self, intent: StrategyIntent) -> anyhow::Result<()> {
        match intent {
            StrategyIntent::SubmitMarketOrder {
                instrument_id,
                side,
                quantity,
            } => {
                let target_id = InstrumentId::from_str(&instrument_id.0).map_err(|_| {
                    anyhow::anyhow!("shared strategy emitted invalid instrument ID")
                })?;
                let qty = Quantity::from_str(&quantity)
                    .map_err(|_| anyhow::anyhow!("shared strategy emitted invalid quantity"))?;
                let order_side = match side {
                    DomainOrderSide::Buy => NautilusOrderSide::Buy,
                    DomainOrderSide::Sell => NautilusOrderSide::Sell,
                };
                let order = self.order().market(
                    target_id,
                    order_side,
                    qty,
                    Some(TimeInForce::Gtc),
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                );
                self.submit_order(order, None, None, None)?;
                self.metrics.record_order_submitted();
                Ok(())
            }
        }
    }
}

nautilus_strategy!(NautilusSharedStrategy, {
    fn on_order_filled(&mut self, event: &OrderFilled) {
        let side = match event.order_side {
            NautilusOrderSide::Buy => DomainOrderSide::Buy,
            NautilusOrderSide::Sell => DomainOrderSide::Sell,
        };
        let commission = event
            .commission
            .map_or_else(|| "0".to_owned(), |money| money.to_string());
        self.metrics.record_fill(RecordedFill {
            instrument_id: event.instrument_id.to_string(),
            side,
            quantity: event.last_qty.to_string(),
            price: event.last_px.to_string(),
            commission,
            liquidity_side: event.liquidity_side.to_string(),
            ts_event_ns: event.ts_event.as_u64(),
        });
    }
});

impl DataActor for NautilusSharedStrategy {
    fn on_start(&mut self) -> anyhow::Result<()> {
        #[cfg(feature = "paper-live-node")]
        if let Some(readiness) = &self.readiness {
            readiness.on_strategy_started();
            if self.cache().instrument(&self.instrument_id).is_some() {
                readiness.on_instrument(&self.instrument_id);
            }
        }
        if self.client_id.is_some() {
            self.subscribe_instrument(self.instrument_id, self.client_id, None);
        }
        self.subscribe_quotes(self.instrument_id, self.client_id, None);
        Ok(())
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        self.unsubscribe_quotes(self.instrument_id, self.client_id, None);
        Ok(())
    }

    fn on_instrument(&mut self, instrument: &InstrumentAny) -> anyhow::Result<()> {
        #[cfg(feature = "paper-live-node")]
        if let Some(readiness) = &self.readiness
            && instrument.id() == self.instrument_id
        {
            readiness.on_instrument(&instrument.id());
        }
        let _ = instrument;
        Ok(())
    }

    fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        if quote.instrument_id != self.instrument_id {
            return Ok(());
        }
        self.metrics.record_quote();
        #[cfg(feature = "paper-live-node")]
        if let Some(readiness) = &self.readiness {
            readiness.on_quote(quote);
        }
        let snapshot = QuoteSnapshot {
            instrument_id: DomainInstrumentId(quote.instrument_id.to_string()),
            bid: quote.bid_price.as_f64(),
            ask: quote.ask_price.as_f64(),
            ts_event_ns: quote.ts_event.as_u64(),
        };
        let intents = self.strategy.on_quote(&snapshot);
        for intent in intents {
            self.execute_intent(intent)?;
        }
        Ok(())
    }

    fn on_reset(&mut self) -> anyhow::Result<()> {
        self.strategy.reset();
        Ok(())
    }
}
