//! Platform-owned Nautilus runtime observer strategy for native custom strategies.
//!
//! Native custom strategies under `mountainsea-strategy/src/strategies/` register directly as
//! concrete Nautilus `Strategy` types with zero platform boilerplate. [`MountainSeaRuntimeObserver`]
//! runs alongside them as an order-free sibling `Strategy` (`MOUNTAINSEA-OBS`) to capture:
//! - Market-data readiness (`StrategyReadinessReporter`) and quote/trade/bar counters
//! - Order and fill lifecycle events via Nautilus's public `MessageBus` (`events.order.<id>`)
//! - Position and portfolio equity snapshots via `PortfolioApi` and `events.position.<id>`

#[cfg(feature = "paper-live-node")]
use std::sync::atomic::{AtomicU64, Ordering};
use std::{str::FromStr, sync::Arc};

use mountainsea_core::DataSubscription;
use mountainsea_strategy::OrderSide as DomainOrderSide;
#[cfg(feature = "paper-live-node")]
use mountainsea_strategy::StrategyMetricsSink;
#[cfg(feature = "paper-live-node")]
use nautilus_common::timer::TimeEvent;
use nautilus_common::{
    actor::{Actor, DataActor, DataActorNative, registry::try_get_actor_unchecked},
    msgbus::{
        self, MStr, Pattern, TypedHandler,
        switchboard::{get_event_order_topic, get_event_position_topic},
    },
};
#[cfg(feature = "paper-live-node")]
use nautilus_core::DurationNanos;
#[cfg(feature = "paper-live-node")]
use nautilus_model::{data::TradeTick, instruments::Instrument, orders::Order};
use nautilus_model::{
    data::{Bar, OrderBookDeltas, QuoteTick},
    enums::{BookType, OrderSide as NautilusOrderSide},
    events::{OrderEventAny, PositionEvent},
    identifiers::{ClientId as NautilusClientId, InstrumentId, StrategyId, Venue},
    instruments::InstrumentAny,
};
#[cfg(feature = "paper-live-node")]
use nautilus_trading::strategy::Strategy;
use nautilus_trading::{
    nautilus_strategy,
    strategy::{StrategyConfig, StrategyCore, StrategyNative},
};
use rust_decimal::Decimal;

use crate::{
    builders::to_nautilus_bar_type,
    risk_guard::{
        SharedRiskGuard, extract_usd_total_pnl, install_risk_interceptor,
        restore_default_risk_endpoint,
    },
    shared_strategy::{RecordedFill, SharedStrategyMetrics},
};

#[cfg(feature = "paper-live-node")]
use crate::{
    readiness::StrategyReadinessReporter,
    risk_guard::{
        CompletedRuntimeCommand, RuntimeControlCommandKind, RuntimeControlHandle,
        TargetStrategyActions,
    },
    telemetry::{
        PaperAccountSnapshot, PaperFillEvent, PaperOrderEvent, PaperPositionSnapshot,
        PaperTelemetrySink,
    },
};

#[cfg(feature = "paper-live-node")]
const RUNTIME_CONTROL_TIMER_NAME: &str = "mountainsea-runtime-control";

/// Strategy ID assigned to the platform-owned order-free observer sibling.
pub const OBSERVER_STRATEGY_ID: &str = "MOUNTAINSEA-OBS";
/// Default strategy ID assigned to the hosted native custom strategy.
pub const NATIVE_STRATEGY_ID: &str = "NATIVE-001";

/// Extracts the canonical lowercase `<0x64hex>` condition ID from a Polymarket instrument ID
/// (`<0x64hex>-<decimal_token_id>.POLYMARKET`), returning `None` for non-Polymarket instruments.
#[cfg(feature = "paper-live-node")]
#[must_use]
pub(crate) fn extract_polymarket_condition_id(instrument_id: &InstrumentId) -> Option<String> {
    if instrument_id.venue.as_str() != "POLYMARKET" {
        return None;
    }
    let symbol = instrument_id.symbol.as_str();
    let (cond, token) = symbol.split_once('-')?;
    let hex = cond
        .strip_prefix("0x")
        .or_else(|| cond.strip_prefix("0X"))?;
    if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    if token.is_empty() || !token.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some(format!("0x{}", hex.to_ascii_lowercase()))
}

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
    #[cfg(feature = "paper-live-node")]
    strategy_metrics: Option<StrategyMetricsSink>,
    #[cfg(feature = "paper-live-node")]
    last_strategy_metrics_version: AtomicU64,
    #[cfg(feature = "paper-live-node")]
    book_deltas_received: AtomicU64,
    #[cfg(feature = "paper-live-node")]
    control_timer_ticks: u64,
    risk_guard: Option<SharedRiskGuard>,
    equity_tracking: Option<(f64, String)>,
    dynamic_instruments: bool,
    #[cfg(feature = "paper-live-node")]
    runtime_control: Option<RuntimeControlHandle>,
    #[cfg(feature = "paper-live-node")]
    target_actions: Option<TargetStrategyActions>,
    #[cfg(feature = "paper-live-node")]
    control_timer_armed: bool,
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
            #[cfg(feature = "paper-live-node")]
            strategy_metrics: None,
            #[cfg(feature = "paper-live-node")]
            last_strategy_metrics_version: AtomicU64::new(0),
            #[cfg(feature = "paper-live-node")]
            book_deltas_received: AtomicU64::new(0),
            #[cfg(feature = "paper-live-node")]
            control_timer_ticks: 0,
            risk_guard: None,
            equity_tracking: None,
            dynamic_instruments: false,
            #[cfg(feature = "paper-live-node")]
            runtime_control: None,
            #[cfg(feature = "paper-live-node")]
            target_actions: None,
            #[cfg(feature = "paper-live-node")]
            control_timer_armed: false,
            order_subscription: None,
            position_subscription: None,
        }
    }

    #[must_use]
    pub fn with_risk_guard(mut self, risk_guard: SharedRiskGuard) -> Self {
        self.risk_guard = Some(risk_guard);
        self
    }

    #[must_use]
    pub fn with_equity_tracking(mut self, starting_balance: f64, base_currency: String) -> Self {
        self.equity_tracking = Some((starting_balance, base_currency));
        self
    }

    #[must_use]
    pub const fn with_dynamic_instruments(mut self, enabled: bool) -> Self {
        self.dynamic_instruments = enabled;
        self
    }

    #[cfg(feature = "paper-live-node")]
    #[must_use]
    pub fn with_runtime_control(
        mut self,
        runtime_control: RuntimeControlHandle,
        target_actions: TargetStrategyActions,
    ) -> Self {
        self.risk_guard = Some(runtime_control.risk_guard().clone());
        self.runtime_control = Some(runtime_control);
        self.target_actions = Some(target_actions);
        self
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

    #[cfg(feature = "paper-live-node")]
    #[must_use]
    pub fn with_strategy_metrics(mut self, strategy_metrics: StrategyMetricsSink) -> Self {
        self.strategy_metrics = Some(strategy_metrics);
        self
    }

    #[cfg(feature = "paper-live-node")]
    fn sync_strategy_metrics(&self) {
        if let (Some(telemetry), Some(sink)) = (&self.telemetry, &self.strategy_metrics) {
            let mut last_seen = self.last_strategy_metrics_version.load(Ordering::Relaxed);
            if let Some(latest) = sink.snapshot_if_changed(&mut last_seen) {
                self.last_strategy_metrics_version
                    .store(last_seen, Ordering::Relaxed);
                telemetry.update_strategy_metrics(latest);
            }
        }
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
                {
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
                    self.sync_risk_telemetry();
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
                self.sample_equity(ts_event_ns);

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
                    self.sync_risk_telemetry();
                }
            }
            _ => {}
        }
    }

    fn observe_position_event(&self, _event: &PositionEvent) {
        self.evaluate_risk_pnl();
        #[cfg(feature = "paper-live-node")]
        {
            self.refresh_portfolio_telemetry();
            self.sync_risk_telemetry();
        }
    }

    fn evaluate_risk_pnl(&self) {
        let Some(ref risk_guard) = self.risk_guard else {
            return;
        };
        let Some(first_instrument) = self.instruments.first().copied() else {
            return;
        };
        let portfolio_rc = self.portfolio_rc();
        if let Ok(mut pf) = portfolio_rc.try_borrow_mut()
            && let Some(total_pnl) = extract_usd_total_pnl(&mut pf, first_instrument.venue)
        {
            let _ = risk_guard.evaluate_daily_pnl(total_pnl);
        }
    }

    fn sample_equity(&self, ts_ns: u64) {
        let Some((starting_balance, ref currency_code)) = self.equity_tracking else {
            return;
        };
        let Some(first_instrument) = self.instruments.first().copied() else {
            return;
        };
        let mut total_pnl = 0.0_f64;
        let portfolio_rc = self.portfolio_rc();
        if let Ok(mut pf) = portfolio_rc.try_borrow_mut()
            && let Some(pnls) = pf.total_pnls(&first_instrument.venue, None, None)
        {
            for (currency, money) in pnls {
                if currency.code.as_str() == currency_code {
                    total_pnl = money.as_f64();
                    break;
                }
            }
        }
        self.metrics
            .record_equity_point(ts_ns, starting_balance + total_pnl);
    }

    #[cfg(feature = "paper-live-node")]
    fn sync_risk_telemetry(&self) {
        self.evaluate_risk_pnl();
        if let (Some(telemetry), Some(risk_guard)) = (&self.telemetry, &self.risk_guard) {
            let snap = risk_guard.snapshot();
            telemetry.update_risk_state(
                snap.strategy_paused,
                snap.kill_switch_tripped,
                snap.denials_count,
            );
        }
    }

    /// Returns the union of statically configured instruments plus any dynamically traded
    /// instruments currently holding open positions or active orders for the target strategy.
    #[cfg(feature = "paper-live-node")]
    fn effective_instruments(&self) -> Vec<InstrumentId> {
        let mut combined = self.instruments.clone();
        let cache = self.cache();
        for pos in cache.positions_open(None, None, Some(&self.target_strategy_id), None, None) {
            combined.push(pos.instrument_id);
        }
        for order in cache
            .orders_open(None, None, Some(&self.target_strategy_id), None, None)
            .into_iter()
            .chain(cache.orders_inflight(None, None, Some(&self.target_strategy_id), None, None))
        {
            combined.push(order.instrument_id());
        }
        combined.sort_by_key(|id| id.to_string());
        combined.dedup();
        combined
    }

    #[cfg(feature = "paper-live-node")]
    fn process_runtime_control_commands(&mut self) {
        let Some(control) = self.runtime_control.clone() else {
            return;
        };
        let pending = control.drain_pending();
        if pending.is_empty() {
            return;
        }
        let instruments = self.effective_instruments();
        for cmd in pending {
            let (succeeded, detail) = match cmd.kind {
                RuntimeControlCommandKind::PauseStrategy => {
                    control.risk_guard().set_paused(true);
                    (true, "strategy paused by runtime control".to_owned())
                }
                RuntimeControlCommandKind::ResumeStrategy => {
                    match control.risk_guard().try_resume() {
                        Ok(()) => (true, "strategy resumed by runtime control".to_owned()),
                        Err(reason) => (false, reason.to_owned()),
                    }
                }
                RuntimeControlCommandKind::CancelOpenOrders => match &self.target_actions {
                    Some(actions) => match actions.cancel_open_orders(&instruments) {
                        Ok(count) => (
                            true,
                            format!("dispatched cancel_all_orders across {count} instrument(s)"),
                        ),
                        Err(err) => (false, err.to_string()),
                    },
                    None => (
                        false,
                        "target strategy cancel action is unavailable".to_owned(),
                    ),
                },
                RuntimeControlCommandKind::FlattenPositions => match &self.target_actions {
                    Some(actions) => match actions.flatten_positions(&instruments) {
                        Ok(count) => (
                            true,
                            format!("submitted reduce_only flatten for {count} open instrument(s)"),
                        ),
                        Err(err) => (false, err.to_string()),
                    },
                    None => (
                        false,
                        "target strategy flatten action is unavailable".to_owned(),
                    ),
                },
                RuntimeControlCommandKind::FlattenUnhedged => match &self.target_actions {
                    Some(actions) => match actions.flatten_unhedged(&instruments) {
                        Ok(count) => (
                            true,
                            format!(
                                "submitted unhedged-excess flatten for {count} instrument(s) (matched pairs preserved)"
                            ),
                        ),
                        Err(err) => (false, err.to_string()),
                    },
                    None => (
                        false,
                        "target strategy flatten_unhedged action is unavailable".to_owned(),
                    ),
                },
            };
            control.record_outcome(CompletedRuntimeCommand {
                command_id: cmd.command_id,
                kind: cmd.kind,
                succeeded,
                detail,
            });
        }
        self.refresh_portfolio_telemetry();
        self.sync_risk_telemetry();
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
        let sorted_instruments = self.effective_instruments();
        let cache = self.cache();
        let positions = sorted_instruments
            .into_iter()
            .filter_map(|instrument_id| {
                let net_pos = portfolio.net_position(&instrument_id);
                let cached_instrument = cache.instrument(&instrument_id);
                if cached_instrument.is_none() && net_pos.is_zero() {
                    return None;
                }
                let condition_id = extract_polymarket_condition_id(&instrument_id);
                let has_cached_instrument = cached_instrument.is_some();
                let (outcome, expiration_ns) = match cached_instrument {
                    Some(InstrumentAny::BinaryOption(opt)) => (
                        opt.outcome.map(|u| u.to_string()),
                        Some(opt.expiration_ns.as_u64()),
                    ),
                    Some(other) => (None, other.expiration_ns().map(|ts| ts.as_u64())),
                    None => (None, None),
                };
                let (best_bid, best_ask) = cache
                    .order_book(&instrument_id)
                    .and_then(|book| {
                        let bid = book.best_bid_price().map(|p| p.to_string());
                        let ask = book.best_ask_price().map(|p| p.to_string());
                        if bid.is_some() || ask.is_some() {
                            Some((bid, ask))
                        } else {
                            None
                        }
                    })
                    .or_else(|| {
                        cache
                            .quote(&instrument_id)
                            .map(|q| (Some(q.bid_price.to_string()), Some(q.ask_price.to_string())))
                    })
                    .unwrap_or((None, None));
                let (net_exposure, unrealized_pnl, realized_pnl, total_pnl) =
                    if has_cached_instrument {
                        (
                            portfolio
                                .net_exposure(&instrument_id, None)
                                .map(|money| money.to_string()),
                            portfolio
                                .unrealized_pnl(&instrument_id)
                                .map(|money| money.to_string()),
                            portfolio
                                .realized_pnl(&instrument_id)
                                .map(|money| money.to_string()),
                            portfolio
                                .total_pnl(&instrument_id)
                                .map(|money| money.to_string()),
                        )
                    } else {
                        (None, None, None, None)
                    };
                Some(PaperPositionSnapshot {
                    instrument_id: instrument_id.to_string(),
                    net_position: net_pos.to_string(),
                    net_exposure,
                    unrealized_pnl,
                    realized_pnl,
                    total_pnl,
                    condition_id,
                    outcome,
                    expiration_ns,
                    best_bid,
                    best_ask,
                })
            })
            .collect();
        telemetry.update_portfolio(account, positions);
        self.sync_strategy_metrics();
    }
}

nautilus_strategy!(MountainSeaRuntimeObserver, {});

impl DataActor for MountainSeaRuntimeObserver {
    fn on_start(&mut self) -> anyhow::Result<()> {
        if let Some(ref risk_guard) = self.risk_guard {
            install_risk_interceptor(
                risk_guard.clone(),
                self.cache_rc(),
                self.portfolio_rc(),
                self.clock_rc(),
            );
        }
        self.subscribe_event_handlers();

        #[cfg(feature = "paper-live-node")]
        if self.runtime_control.is_some() {
            self.clock_mut().set_timer_ns(
                RUNTIME_CONTROL_TIMER_NAME,
                DurationNanos::from_millis(100),
                None,
                None,
                None,
                None,
                None,
            )?;
            self.control_timer_armed = true;
        }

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
        {
            self.refresh_portfolio_telemetry();
            self.sync_risk_telemetry();
        }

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
                    DataSubscription::BookDeltas => {
                        self.subscribe_book_deltas(
                            instrument_id,
                            BookType::L2_MBP,
                            None,
                            self.client_id,
                            true,
                            None,
                        );
                    }
                    DataSubscription::Bars(interval) => {
                        let bar_type = to_nautilus_bar_type(instrument_id, *interval);
                        self.subscribe_bars(bar_type, self.client_id, None);
                    }
                }
            }
        }
        if self.dynamic_instruments && self.client_id.is_some() {
            self.subscribe_instruments(Venue::new("POLYMARKET"), self.client_id, None);
        }
        Ok(())
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        #[cfg(feature = "paper-live-node")]
        {
            if self.control_timer_armed {
                self.clock_mut().cancel_timer(RUNTIME_CONTROL_TIMER_NAME);
                self.control_timer_armed = false;
            }
            self.refresh_portfolio_telemetry();
            self.sync_risk_telemetry();
        }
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
                    DataSubscription::BookDeltas => {
                        self.unsubscribe_book_deltas(instrument_id, self.client_id, None);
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
        if self.risk_guard.is_some() {
            restore_default_risk_endpoint();
        }
        self.unsubscribe_event_handlers();
        Ok(())
    }

    #[cfg(feature = "paper-live-node")]
    fn on_time_event(&mut self, event: &TimeEvent) -> anyhow::Result<()> {
        if event.name.as_str() == RUNTIME_CONTROL_TIMER_NAME {
            self.process_runtime_control_commands();
            self.sync_strategy_metrics();
            self.control_timer_ticks = self.control_timer_ticks.saturating_add(1);
            if self.control_timer_ticks % 10 == 0 {
                self.refresh_portfolio_telemetry();
                self.sync_risk_telemetry();
            }
        }
        Ok(())
    }

    fn on_reset(&mut self) -> anyhow::Result<()> {
        self.unsubscribe_event_handlers();
        Ok(())
    }

    fn on_instrument(&mut self, instrument: &InstrumentAny) -> anyhow::Result<()> {
        #[cfg(feature = "paper-live-node")]
        let instrument_id = instrument.id();
        #[cfg(not(feature = "paper-live-node"))]
        let _ = instrument;
        #[cfg(feature = "paper-live-node")]
        {
            if self.dynamic_instruments
                && instrument_id.venue.as_str() == "POLYMARKET"
                && !self.instruments.contains(&instrument_id)
            {
                self.instruments.push(instrument_id);
                let subscriptions = self.subscriptions.clone();
                for subscription in subscriptions {
                    match subscription {
                        DataSubscription::Quotes => {
                            self.subscribe_quotes(instrument_id, self.client_id, None);
                        }
                        DataSubscription::Trades => {
                            self.subscribe_trades(instrument_id, self.client_id, None);
                        }
                        DataSubscription::BookDeltas => {
                            self.subscribe_book_deltas(
                                instrument_id,
                                BookType::L2_MBP,
                                None,
                                self.client_id,
                                true,
                                None,
                            );
                        }
                        DataSubscription::Bars(interval) => {
                            let bar_type = to_nautilus_bar_type(instrument_id, interval);
                            self.subscribe_bars(bar_type, self.client_id, None);
                        }
                    }
                }
            }
            if let Some(readiness) = &self.readiness
                && self.instruments.contains(&instrument_id)
            {
                readiness.on_instrument(&instrument_id);
            }
        }
        Ok(())
    }

    fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        if !self.instruments.contains(&quote.instrument_id) {
            return Ok(());
        }
        if let Some(ref risk_guard) = self.risk_guard
            && let (Ok(bid), Ok(ask)) = (
                Decimal::from_str(&quote.bid_price.to_string()),
                Decimal::from_str(&quote.ask_price.to_string()),
            )
        {
            risk_guard.record_market_price(
                &quote.instrument_id.to_string(),
                (bid + ask) / Decimal::from(2),
            );
        }
        self.evaluate_risk_pnl();
        self.sample_equity(quote.ts_event.as_u64());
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
                self.sync_risk_telemetry();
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

    fn on_book_deltas(&mut self, deltas: &OrderBookDeltas) -> anyhow::Result<()> {
        if !self.instruments.contains(&deltas.instrument_id) {
            return Ok(());
        }
        let top = {
            let cache = self.cache();
            cache
                .order_book(&deltas.instrument_id)
                .and_then(|book| Some((book.best_bid_price()?, book.best_ask_price()?)))
        };
        if let Some((bid_px, ask_px)) = top
            && let Some(ref risk_guard) = self.risk_guard
            && let (Ok(bid), Ok(ask)) = (
                Decimal::from_str(&bid_px.to_string()),
                Decimal::from_str(&ask_px.to_string()),
            )
        {
            risk_guard.record_market_price(
                &deltas.instrument_id.to_string(),
                (bid + ask) / Decimal::from(2),
            );
        }
        self.evaluate_risk_pnl();
        self.sample_equity(deltas.ts_event.as_u64());
        #[cfg(feature = "paper-live-node")]
        {
            if let Some(readiness) = &self.readiness {
                readiness.on_book_deltas(deltas);
            }
            if let Some(ref telemetry) = self.telemetry {
                let (bid, ask) = top
                    .map(|(b, a)| (Some(b.to_string()), Some(a.to_string())))
                    .unwrap_or((None, None));
                telemetry.record_book_top(bid, ask, deltas.ts_event.as_u64());
            }
            let count = self.book_deltas_received.fetch_add(1, Ordering::Relaxed) + 1;
            if count == 1 || count % 10 == 0 {
                self.refresh_portfolio_telemetry();
                self.sync_risk_telemetry();
            } else {
                self.sync_strategy_metrics();
            }
        }
        Ok(())
    }

    fn on_bar(&mut self, bar: &Bar) -> anyhow::Result<()> {
        let instrument_id = bar.bar_type.instrument_id();
        if !self.instruments.contains(&instrument_id) {
            return Ok(());
        }
        if let Some(ref risk_guard) = self.risk_guard
            && let Ok(close) = Decimal::from_str(&bar.close.to_string())
        {
            risk_guard.record_market_price(&instrument_id.to_string(), close);
        }
        self.evaluate_risk_pnl();
        self.sample_equity(bar.ts_event.as_u64());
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
            self.sync_risk_telemetry();
        }
        Ok(())
    }
}
