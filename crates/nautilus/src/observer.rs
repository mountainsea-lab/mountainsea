//! Platform-owned Nautilus runtime observer strategy for native custom strategies.
//!
//! Native custom strategies under `mountainsea-strategy/src/strategies/` register directly as
//! concrete Nautilus `Strategy` types with zero platform boilerplate. [`MountainSeaRuntimeObserver`]
//! runs alongside them as an order-free sibling `Strategy` (`MOUNTAINSEA-OBS`) to capture:
//! - Market-data readiness (`StrategyReadinessReporter`) and quote/trade/bar counters
//! - Order and fill lifecycle events via Nautilus's public `MessageBus` (`events.order.<id>`)
//! - Position and portfolio equity snapshots via `PortfolioApi` and `events.position.<id>`

use std::sync::Arc;

use mountainsea_core::DataSubscription;
use mountainsea_strategy::OrderSide as DomainOrderSide;
use nautilus_common::{
    actor::{Actor, DataActor, registry::try_get_actor_unchecked},
    msgbus::{
        self, MStr, Pattern, TypedHandler,
        switchboard::{get_event_order_topic, get_event_position_topic},
    },
};
#[cfg(feature = "paper-live-node")]
use nautilus_model::{data::TradeTick, instruments::Instrument};
use nautilus_model::{
    data::{Bar, QuoteTick},
    enums::OrderSide as NautilusOrderSide,
    events::{OrderEventAny, PositionEvent},
    identifiers::{ClientId as NautilusClientId, InstrumentId, StrategyId},
    instruments::InstrumentAny,
};
#[cfg(feature = "paper-live-node")]
use nautilus_trading::strategy::Strategy;
use nautilus_trading::{
    nautilus_strategy,
    strategy::{StrategyConfig, StrategyCore},
};

use crate::{
    builders::to_nautilus_bar_type,
    shared_strategy::{RecordedFill, SharedStrategyMetrics},
};

#[cfg(feature = "paper-live-node")]
use crate::{
    readiness::StrategyReadinessReporter,
    telemetry::{
        PaperAccountSnapshot, PaperFillEvent, PaperOrderEvent, PaperPositionSnapshot,
        PaperTelemetrySink,
    },
};

/// Strategy ID assigned to the platform-owned order-free observer sibling.
pub const OBSERVER_STRATEGY_ID: &str = "MOUNTAINSEA-OBS";
/// Default strategy ID assigned to the hosted native custom strategy.
pub const NATIVE_STRATEGY_ID: &str = "NATIVE-001";

/// Order-free sibling `Strategy` observing a native custom strategy's market data, order/fill
/// events, and portfolio state across both `BacktestEngine` and Paper/Sandbox `LiveNode`.
#[derive(Debug)]
pub struct MountainSeaRuntimeObserver {
    core: StrategyCore,
    target_strategy_id: StrategyId,
    instruments: Vec<InstrumentId>,
    subscriptions: Vec<DataSubscription>,
    client_id: Option<NautilusClientId>,
    metrics: Arc<SharedStrategyMetrics>,
    #[cfg(feature = "paper-live-node")]
    readiness: Option<StrategyReadinessReporter>,
    #[cfg(feature = "paper-live-node")]
    telemetry: Option<PaperTelemetrySink>,
    order_subscription: Option<(MStr<Pattern>, TypedHandler<OrderEventAny>)>,
    position_subscription: Option<(MStr<Pattern>, TypedHandler<PositionEvent>)>,
}

impl MountainSeaRuntimeObserver {
    pub fn new(
        target_strategy_id: StrategyId,
        instruments: Vec<InstrumentId>,
        subscriptions: Vec<DataSubscription>,
        client_id: Option<NautilusClientId>,
        metrics: Arc<SharedStrategyMetrics>,
    ) -> Self {
        Self {
            core: StrategyCore::new(StrategyConfig {
                strategy_id: Some(StrategyId::from(OBSERVER_STRATEGY_ID)),
                manage_stop: false,
                ..Default::default()
            }),
            target_strategy_id,
            instruments,
            subscriptions,
            client_id,
            metrics,
            #[cfg(feature = "paper-live-node")]
            readiness: None,
            #[cfg(feature = "paper-live-node")]
            telemetry: None,
            order_subscription: None,
            position_subscription: None,
        }
    }

    #[cfg(feature = "paper-live-node")]
    #[must_use]
    pub fn with_readiness(mut self, readiness: StrategyReadinessReporter) -> Self {
        self.readiness = Some(readiness);
        self
    }

    #[cfg(feature = "paper-live-node")]
    #[must_use]
    pub fn with_telemetry(mut self, telemetry: PaperTelemetrySink) -> Self {
        self.telemetry = Some(telemetry);
        self
    }

    fn subscribe_event_handlers(&mut self) {
        self.unsubscribe_event_handlers();
        let observer_id = Actor::id(self);

        let order_pattern: MStr<Pattern> = get_event_order_topic(self.target_strategy_id).into();
        let order_observer_id = observer_id;
        let order_handler = TypedHandler::from_with_id(
            format!(
                "mountainsea-observer-{observer_id}-orders-{}",
                self.target_strategy_id
            ),
            move |event: &OrderEventAny| {
                if let Some(observer) =
                    try_get_actor_unchecked::<MountainSeaRuntimeObserver>(&order_observer_id)
                {
                    observer.observe_order_event(event);
                }
            },
        );
        msgbus::subscribe_order_events(order_pattern, order_handler.clone(), None);
        self.order_subscription = Some((order_pattern, order_handler));

        let position_pattern: MStr<Pattern> =
            get_event_position_topic(self.target_strategy_id).into();
        let position_observer_id = observer_id;
        let position_handler = TypedHandler::from_with_id(
            format!(
                "mountainsea-observer-{observer_id}-positions-{}",
                self.target_strategy_id
            ),
            move |event: &PositionEvent| {
                if let Some(observer) =
                    try_get_actor_unchecked::<MountainSeaRuntimeObserver>(&position_observer_id)
                {
                    observer.observe_position_event(event);
                }
            },
        );
        msgbus::subscribe_position_events(position_pattern, position_handler.clone(), None);
        self.position_subscription = Some((position_pattern, position_handler));
    }

    fn unsubscribe_event_handlers(&mut self) {
        if let Some((pattern, handler)) = self.order_subscription.take() {
            msgbus::unsubscribe_order_events(pattern, &handler);
        }
        if let Some((pattern, handler)) = self.position_subscription.take() {
            msgbus::unsubscribe_position_events(pattern, &handler);
        }
    }

    fn observe_order_event(&self, event: &OrderEventAny) {
        match event {
            OrderEventAny::Submitted(ev) => {
                self.metrics.record_order_submitted();
                #[cfg(feature = "paper-live-node")]
                if let Some(ref telemetry) = self.telemetry {
                    telemetry.record_order_event(PaperOrderEvent {
                        client_order_id: ev.client_order_id.to_string(),
                        venue_order_id: None,
                        instrument_id: ev.instrument_id.to_string(),
                        status: "submitted".into(),
                        side: None,
                        quantity: None,
                        price: None,
                        reason: None,
                        ts_event_ns: ev.ts_event.as_u64(),
                    });
                }
                #[cfg(not(feature = "paper-live-node"))]
                let _ = ev;
            }
            OrderEventAny::Accepted(ev) => {
                #[cfg(feature = "paper-live-node")]
                if let Some(ref telemetry) = self.telemetry {
                    telemetry.record_order_event(PaperOrderEvent {
                        client_order_id: ev.client_order_id.to_string(),
                        venue_order_id: Some(ev.venue_order_id.to_string()),
                        instrument_id: ev.instrument_id.to_string(),
                        status: "accepted".into(),
                        side: None,
                        quantity: None,
                        price: None,
                        reason: None,
                        ts_event_ns: ev.ts_event.as_u64(),
                    });
                }
                #[cfg(not(feature = "paper-live-node"))]
                let _ = ev;
            }
            OrderEventAny::Denied(ev) => {
                #[cfg(feature = "paper-live-node")]
                if let Some(ref telemetry) = self.telemetry {
                    telemetry.record_order_event(PaperOrderEvent {
                        client_order_id: ev.client_order_id.to_string(),
                        venue_order_id: None,
                        instrument_id: ev.instrument_id.to_string(),
                        status: "denied".into(),
                        side: None,
                        quantity: None,
                        price: None,
                        reason: Some(ev.reason.to_string()),
                        ts_event_ns: ev.ts_event.as_u64(),
                    });
                }
                #[cfg(not(feature = "paper-live-node"))]
                let _ = ev;
            }
            OrderEventAny::Rejected(ev) => {
                #[cfg(feature = "paper-live-node")]
                if let Some(ref telemetry) = self.telemetry {
                    telemetry.record_order_event(PaperOrderEvent {
                        client_order_id: ev.client_order_id.to_string(),
                        venue_order_id: None,
                        instrument_id: ev.instrument_id.to_string(),
                        status: "rejected".into(),
                        side: None,
                        quantity: None,
                        price: None,
                        reason: Some(ev.reason.to_string()),
                        ts_event_ns: ev.ts_event.as_u64(),
                    });
                }
                #[cfg(not(feature = "paper-live-node"))]
                let _ = ev;
            }
            OrderEventAny::Canceled(ev) => {
                #[cfg(feature = "paper-live-node")]
                if let Some(ref telemetry) = self.telemetry {
                    telemetry.record_order_event(PaperOrderEvent {
                        client_order_id: ev.client_order_id.to_string(),
                        venue_order_id: ev.venue_order_id.map(|id| id.to_string()),
                        instrument_id: ev.instrument_id.to_string(),
                        status: "canceled".into(),
                        side: None,
                        quantity: None,
                        price: None,
                        reason: ev.reason.map(|reason| reason.to_string()),
                        ts_event_ns: ev.ts_event.as_u64(),
                    });
                }
                #[cfg(not(feature = "paper-live-node"))]
                let _ = ev;
            }
            OrderEventAny::Filled(ev) => {
                let side = match ev.order_side {
                    NautilusOrderSide::Buy => DomainOrderSide::Buy,
                    NautilusOrderSide::Sell => DomainOrderSide::Sell,
                };
                let commission = ev
                    .commission
                    .map_or_else(|| "0".to_owned(), |money| money.to_string());
                let instrument_id = ev.instrument_id.to_string();
                let quantity = ev.last_qty.to_string();
                let price = ev.last_px.to_string();
                let liquidity_side = ev.liquidity_side.to_string();
                let ts_event_ns = ev.ts_event.as_u64();

                self.metrics.record_fill(RecordedFill {
                    instrument_id: instrument_id.clone(),
                    side,
                    quantity: quantity.clone(),
                    price: price.clone(),
                    commission: commission.clone(),
                    liquidity_side: liquidity_side.clone(),
                    ts_event_ns,
                });

                #[cfg(feature = "paper-live-node")]
                {
                    if let Some(ref telemetry) = self.telemetry {
                        let side_label = match side {
                            DomainOrderSide::Buy => "buy",
                            DomainOrderSide::Sell => "sell",
                        };
                        telemetry.record_order_event(PaperOrderEvent {
                            client_order_id: ev.client_order_id.to_string(),
                            venue_order_id: Some(ev.venue_order_id.to_string()),
                            instrument_id: instrument_id.clone(),
                            status: "filled".into(),
                            side: Some(side_label.into()),
                            quantity: Some(quantity.clone()),
                            price: Some(price.clone()),
                            reason: None,
                            ts_event_ns,
                        });
                        telemetry.record_fill(PaperFillEvent {
                            client_order_id: ev.client_order_id.to_string(),
                            venue_order_id: Some(ev.venue_order_id.to_string()),
                            trade_id: Some(ev.trade_id.to_string()),
                            instrument_id,
                            side: side_label.into(),
                            quantity,
                            price,
                            commission,
                            liquidity_side,
                            ts_event_ns,
                        });
                    }
                    self.refresh_portfolio_telemetry();
                }
            }
            _ => {}
        }
    }

    fn observe_position_event(&self, _event: &PositionEvent) {
        #[cfg(feature = "paper-live-node")]
        self.refresh_portfolio_telemetry();
    }

    #[cfg(feature = "paper-live-node")]
    fn refresh_portfolio_telemetry(&self) {
        let Some(ref telemetry) = self.telemetry else {
            return;
        };
        let Some(first_instrument) = self.instruments.first().copied() else {
            return;
        };
        let portfolio = self.portfolio();
        let venue = first_instrument.venue;
        let equity = portfolio
            .equity(&venue, None)
            .into_iter()
            .map(|(currency, money)| (currency.to_string(), money.to_string()))
            .collect();
        let balances_locked = portfolio
            .balances_locked(&venue, None)
            .into_iter()
            .map(|(currency, money)| (currency.to_string(), money.to_string()))
            .collect();
        let unrealized_pnls = portfolio
            .unrealized_pnls(&venue, None)
            .unwrap_or_default()
            .into_iter()
            .map(|(currency, money)| (currency.to_string(), money.to_string()))
            .collect();
        let realized_pnls = portfolio
            .realized_pnls(&venue, None)
            .unwrap_or_default()
            .into_iter()
            .map(|(currency, money)| (currency.to_string(), money.to_string()))
            .collect();
        let total_pnls = portfolio
            .total_pnls(&venue, None)
            .unwrap_or_default()
            .into_iter()
            .map(|(currency, money)| (currency.to_string(), money.to_string()))
            .collect();

        let account = Some(PaperAccountSnapshot {
            venue: venue.to_string(),
            equity,
            balances_locked,
            unrealized_pnls,
            realized_pnls,
            total_pnls,
        });
        let mut sorted_instruments = self.instruments.clone();
        sorted_instruments.sort_by_key(|id| id.to_string());
        sorted_instruments.dedup();
        let positions = sorted_instruments
            .into_iter()
            .map(|instrument_id| PaperPositionSnapshot {
                instrument_id: instrument_id.to_string(),
                net_position: portfolio.net_position(&instrument_id).to_string(),
                net_exposure: portfolio
                    .net_exposure(&instrument_id, None)
                    .map(|money| money.to_string()),
                unrealized_pnl: portfolio
                    .unrealized_pnl(&instrument_id)
                    .map(|money| money.to_string()),
                realized_pnl: portfolio
                    .realized_pnl(&instrument_id)
                    .map(|money| money.to_string()),
                total_pnl: portfolio
                    .total_pnl(&instrument_id)
                    .map(|money| money.to_string()),
            })
            .collect();
        telemetry.update_portfolio(account, positions);
    }
}

nautilus_strategy!(MountainSeaRuntimeObserver, {});

impl DataActor for MountainSeaRuntimeObserver {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.subscribe_event_handlers();

        let instruments = self.instruments.clone();
        let subscriptions = self.subscriptions.clone();
        #[cfg(feature = "paper-live-node")]
        if let Some(readiness) = &self.readiness {
            readiness.on_strategy_started();
            for instrument_id in &instruments {
                if self.cache().instrument(instrument_id).is_some() {
                    readiness.on_instrument(instrument_id);
                }
            }
        }
        #[cfg(feature = "paper-live-node")]
        self.refresh_portfolio_telemetry();

        for instrument_id in instruments {
            if self.client_id.is_some() {
                self.subscribe_instrument(instrument_id, self.client_id, None);
            }
            for subscription in &subscriptions {
                match subscription {
                    DataSubscription::Quotes => {
                        self.subscribe_quotes(instrument_id, self.client_id, None);
                    }
                    DataSubscription::Trades => {
                        self.subscribe_trades(instrument_id, self.client_id, None);
                    }
                    DataSubscription::Bars(interval) => {
                        let bar_type = to_nautilus_bar_type(instrument_id, *interval);
                        self.subscribe_bars(bar_type, self.client_id, None);
                    }
                }
            }
        }
        Ok(())
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        #[cfg(feature = "paper-live-node")]
        self.refresh_portfolio_telemetry();
        let instruments = self.instruments.clone();
        let subscriptions = self.subscriptions.clone();
        for instrument_id in instruments {
            for subscription in &subscriptions {
                match subscription {
                    DataSubscription::Quotes => {
                        self.unsubscribe_quotes(instrument_id, self.client_id, None);
                    }
                    DataSubscription::Trades => {
                        self.unsubscribe_trades(instrument_id, self.client_id, None);
                    }
                    DataSubscription::Bars(interval) => {
                        let bar_type = to_nautilus_bar_type(instrument_id, *interval);
                        self.unsubscribe_bars(bar_type, self.client_id, None);
                    }
                }
            }
        }
        // Keep order/position msgbus subscriptions active through post-stop so any
        // `close_on_stop` fills emitted by the native strategy are still observed before
        // `on_dispose` cleans up the handlers.
        Ok(())
    }

    fn on_dispose(&mut self) -> anyhow::Result<()> {
        self.unsubscribe_event_handlers();
        Ok(())
    }

    fn on_reset(&mut self) -> anyhow::Result<()> {
        self.unsubscribe_event_handlers();
        Ok(())
    }

    fn on_instrument(&mut self, instrument: &InstrumentAny) -> anyhow::Result<()> {
        #[cfg(feature = "paper-live-node")]
        if let Some(readiness) = &self.readiness
            && self.instruments.contains(&instrument.id())
        {
            readiness.on_instrument(&instrument.id());
        }
        let _ = instrument;
        Ok(())
    }

    fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        if !self.instruments.contains(&quote.instrument_id) {
            return Ok(());
        }
        self.metrics.record_quote();
        #[cfg(feature = "paper-live-node")]
        {
            if let Some(readiness) = &self.readiness {
                readiness.on_quote(quote);
            }
            if let Some(ref telemetry) = self.telemetry {
                telemetry.record_quote(
                    quote.bid_price.to_string(),
                    quote.ask_price.to_string(),
                    quote.ts_event.as_u64(),
                );
            }
            let quote_count = self.metrics.quotes_received();
            if quote_count == 1 || quote_count % 10 == 0 {
                self.refresh_portfolio_telemetry();
            }
        }
        Ok(())
    }

    #[cfg(feature = "paper-live-node")]
    fn on_trade(&mut self, trade: &TradeTick) -> anyhow::Result<()> {
        if !self.instruments.contains(&trade.instrument_id) {
            return Ok(());
        }
        if let Some(readiness) = &self.readiness {
            readiness.on_trade(trade);
        }
        if let Some(ref telemetry) = self.telemetry {
            telemetry.record_trade(trade.price.to_string(), trade.ts_event.as_u64());
        }
        Ok(())
    }

    fn on_bar(&mut self, bar: &Bar) -> anyhow::Result<()> {
        let instrument_id = bar.bar_type.instrument_id();
        if !self.instruments.contains(&instrument_id) {
            return Ok(());
        }
        self.metrics.record_bar();
        #[cfg(feature = "paper-live-node")]
        {
            if let Some(readiness) = &self.readiness {
                readiness.on_bar(bar);
            }
            if let Some(ref telemetry) = self.telemetry {
                telemetry.record_bar(bar.close.to_string(), bar.ts_event.as_u64());
            }
            self.refresh_portfolio_telemetry();
        }
        Ok(())
    }
}
