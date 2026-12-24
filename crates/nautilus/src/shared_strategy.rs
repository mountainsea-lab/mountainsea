//! Shared Nautilus strategy adapter bridging `mountainsea-strategy`'s runtime-independent
//! [`SignalStrategy`] into both `BacktestEngine` and `LiveNode` (Paper/Sandbox).

use std::{
    str::FromStr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use mountainsea_core::{DataSubscription, InstrumentId as DomainInstrumentId};
use mountainsea_strategy::{
    BarSnapshot, OrderSide as DomainOrderSide, QuoteSnapshot, SignalStrategy, StrategyIntent,
};
#[cfg(feature = "paper-live-node")]
use nautilus_common::timer::TimeEvent;
use nautilus_common::{
    actor::DataActor,
    actor::DataActorNative,
    msgbus::{self, MStr, Pattern, TypedHandler, switchboard::get_event_position_topic},
};
#[cfg(feature = "paper-live-node")]
use nautilus_core::DurationNanos;
#[cfg(feature = "paper-live-node")]
use nautilus_model::data::{OrderBookDeltas, TradeTick};
use nautilus_model::instruments::Instrument;
use nautilus_model::{
    data::{Bar, QuoteTick},
    enums::{BookType, OrderSide as NautilusOrderSide, PositionAdjustmentType, TimeInForce},
    events::{
        OrderAccepted, OrderCanceled, OrderDenied, OrderFilled, OrderRejected, OrderSubmitted,
        PositionChanged, PositionClosed, PositionEvent, PositionOpened,
    },
    identifiers::{ClientId as NautilusClientId, InstrumentId, StrategyId},
    instruments::InstrumentAny,
    types::Quantity,
};
use nautilus_trading::{
    nautilus_strategy,
    strategy::{Strategy, StrategyConfig, StrategyCore, StrategyNative},
};
use rust_decimal::Decimal;

use crate::{
    builders::{from_nautilus_bar_specification, to_nautilus_bar_type},
    risk_guard::{
        SharedRiskGuard, extract_usd_total_pnl, install_risk_interceptor,
        restore_default_risk_endpoint,
    },
};

#[cfg(feature = "paper-live-node")]
use crate::{
    readiness::StrategyReadinessReporter,
    risk_guard::{CompletedRuntimeCommand, RuntimeControlCommandKind, RuntimeControlHandle},
    telemetry::{
        PaperAccountSnapshot, PaperFillEvent, PaperOrderEvent, PaperPositionSnapshot,
        PaperTelemetrySink,
    },
};

#[cfg(feature = "paper-live-node")]
const SHARED_RUNTIME_CONTROL_TIMER_NAME: &str = "mountainsea-shared-runtime-control";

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

/// Deterministic mark-to-market account equity point captured during backtest execution.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RecordedEquityPoint {
    pub ts_ns: u64,
    pub equity: f64,
}

/// Deterministic closed-position realized PnL record extracted from Nautilus `PortfolioAnalyzer`.
#[derive(Clone, Debug, PartialEq)]
pub struct RecordedTradePnl {
    pub position_id: String,
    pub ts_event_ns: u64,
    pub realized_pnl: f64,
}

/// Thread-safe observation counters shared with callers/tests without mutating Nautilus state.
#[derive(Debug, Default)]
pub struct SharedStrategyMetrics {
    quotes_received: AtomicUsize,
    bars_received: AtomicUsize,
    orders_submitted: AtomicUsize,
    orders_denied: AtomicUsize,
    orders_rejected: AtomicUsize,
    fills_observed: AtomicUsize,
    funding_settlements: AtomicUsize,
    net_funding_pnl_usdt: Mutex<f64>,
    last_rejection_reason: Mutex<Option<String>>,
    filled_sides: Mutex<Vec<DomainOrderSide>>,
    fills: Mutex<Vec<RecordedFill>>,
    equity_points: Mutex<Vec<RecordedEquityPoint>>,
}

impl SharedStrategyMetrics {
    #[must_use]
    pub fn quotes_received(&self) -> usize {
        self.quotes_received.load(Ordering::SeqCst)
    }

    #[must_use]
    pub fn bars_received(&self) -> usize {
        self.bars_received.load(Ordering::SeqCst)
    }

    #[must_use]
    pub fn orders_submitted(&self) -> usize {
        self.orders_submitted.load(Ordering::SeqCst)
    }

    #[must_use]
    pub fn orders_denied(&self) -> usize {
        self.orders_denied.load(Ordering::SeqCst)
    }

    #[must_use]
    pub fn orders_rejected(&self) -> usize {
        self.orders_rejected.load(Ordering::SeqCst)
    }

    #[must_use]
    pub fn last_rejection_reason(&self) -> Option<String> {
        self.last_rejection_reason
            .lock()
            .ok()
            .and_then(|g| g.clone())
    }

    #[must_use]
    pub fn fills_observed(&self) -> usize {
        self.fills_observed.load(Ordering::SeqCst)
    }

    #[must_use]
    pub fn funding_settlements(&self) -> usize {
        self.funding_settlements.load(Ordering::SeqCst)
    }

    #[must_use]
    pub fn net_funding_pnl_usdt(&self) -> f64 {
        self.net_funding_pnl_usdt.lock().map(|v| *v).unwrap_or(0.0)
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

    #[must_use]
    pub fn equity_points(&self) -> Vec<RecordedEquityPoint> {
        self.equity_points
            .lock()
            .map(|points| points.clone())
            .unwrap_or_default()
    }

    pub(crate) fn record_equity_point(&self, ts_ns: u64, equity: f64) {
        if !equity.is_finite() {
            return;
        }
        if let Ok(mut points) = self.equity_points.lock() {
            if let Some(last) = points.last_mut()
                && last.ts_ns == ts_ns
            {
                last.equity = equity;
                return;
            }
            points.push(RecordedEquityPoint { ts_ns, equity });
        }
    }

    pub(crate) fn record_quote(&self) {
        self.quotes_received.fetch_add(1, Ordering::SeqCst);
    }

    pub(crate) fn record_bar(&self) {
        self.bars_received.fetch_add(1, Ordering::SeqCst);
    }

    pub(crate) fn record_order_submitted(&self) {
        self.orders_submitted.fetch_add(1, Ordering::SeqCst);
    }

    pub(crate) fn record_order_denied(&self, reason: String) {
        self.orders_denied.fetch_add(1, Ordering::SeqCst);
        if let Ok(mut slot) = self.last_rejection_reason.lock() {
            *slot = Some(format!("denied: {reason}"));
        }
    }

    pub(crate) fn record_order_rejected(&self, reason: String) {
        self.orders_rejected.fetch_add(1, Ordering::SeqCst);
        if let Ok(mut slot) = self.last_rejection_reason.lock() {
            *slot = Some(format!("rejected: {reason}"));
        }
    }

    pub(crate) fn record_fill(&self, fill: RecordedFill) {
        let side = fill.side;
        self.fills_observed.fetch_add(1, Ordering::SeqCst);
        if let Ok(mut sides) = self.filled_sides.lock() {
            sides.push(side);
        }
        if let Ok(mut fills) = self.fills.lock() {
            fills.push(fill);
        }
    }

    pub(crate) fn record_funding_settlement(&self, pnl_usdt: f64) {
        self.funding_settlements.fetch_add(1, Ordering::SeqCst);
        if pnl_usdt.is_finite()
            && let Ok(mut total) = self.net_funding_pnl_usdt.lock()
        {
            *total += pnl_usdt;
        }
    }
}

/// Thin Nautilus strategy bridge executing any [`SignalStrategy`] from `mountainsea-strategy`.
///
/// Identical decision logic runs across `BacktestEngine` and Paper/Sandbox `LiveNode`.
#[derive(Debug)]
pub struct NautilusSharedStrategy {
    core: StrategyCore,
    instruments: Vec<InstrumentId>,
    subscriptions: Vec<DataSubscription>,
    client_id: Option<NautilusClientId>,
    strategy: Box<dyn SignalStrategy>,
    metrics: Arc<SharedStrategyMetrics>,
    #[cfg(feature = "paper-live-node")]
    readiness: Option<StrategyReadinessReporter>,
    #[cfg(feature = "paper-live-node")]
    telemetry: Option<PaperTelemetrySink>,
    risk_guard: Option<SharedRiskGuard>,
    equity_tracking: Option<(f64, String)>,
    funding_subscription: Option<(MStr<Pattern>, TypedHandler<PositionEvent>)>,
    #[cfg(feature = "paper-live-node")]
    runtime_control: Option<RuntimeControlHandle>,
    #[cfg(feature = "paper-live-node")]
    control_timer_armed: bool,
}

impl NautilusSharedStrategy {
    pub fn new(
        strategy_id: StrategyId,
        instrument_id: InstrumentId,
        client_id: Option<NautilusClientId>,
        strategy: Box<dyn SignalStrategy>,
        metrics: Arc<SharedStrategyMetrics>,
    ) -> Self {
        Self::new_multi(
            strategy_id,
            vec![instrument_id],
            vec![DataSubscription::Quotes],
            client_id,
            strategy,
            metrics,
        )
    }

    pub fn new_multi(
        strategy_id: StrategyId,
        instruments: Vec<InstrumentId>,
        subscriptions: Vec<DataSubscription>,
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
            instruments,
            subscriptions,
            client_id,
            strategy,
            metrics,
            #[cfg(feature = "paper-live-node")]
            readiness: None,
            #[cfg(feature = "paper-live-node")]
            telemetry: None,
            risk_guard: None,
            equity_tracking: None,
            funding_subscription: None,
            #[cfg(feature = "paper-live-node")]
            runtime_control: None,
            #[cfg(feature = "paper-live-node")]
            control_timer_armed: false,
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

    #[cfg(feature = "paper-live-node")]
    #[must_use]
    pub fn with_runtime_control(mut self, runtime_control: RuntimeControlHandle) -> Self {
        self.risk_guard = Some(runtime_control.risk_guard().clone());
        self.runtime_control = Some(runtime_control);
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
                condition_id: crate::observer::extract_polymarket_condition_id(&instrument_id),
                outcome: None,
                expiration_ns: None,
                best_bid: None,
                best_ask: None,
            })
            .collect();
        telemetry.update_portfolio(account, positions);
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

    #[cfg(feature = "paper-live-node")]
    fn process_runtime_control_commands(&mut self) {
        let Some(control) = self.runtime_control.clone() else {
            return;
        };
        let pending = control.drain_pending();
        if pending.is_empty() {
            return;
        }
        let instruments = self.instruments.clone();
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
                RuntimeControlCommandKind::CancelOpenOrders => {
                    let mut canceled = 0usize;
                    let mut error: Option<String> = None;
                    for &instrument_id in &instruments {
                        if let Err(err) =
                            self.cancel_all_orders(instrument_id, None, None, true, None)
                        {
                            error = Some(err.to_string());
                            break;
                        }
                        canceled += 1;
                    }
                    match error {
                        Some(msg) => (false, msg),
                        None => (
                            true,
                            format!("dispatched cancel_all_orders across {canceled} instrument(s)"),
                        ),
                    }
                }
                RuntimeControlCommandKind::FlattenPositions => {
                    let mut flattened = 0usize;
                    let mut error: Option<String> = None;
                    for &instrument_id in &instruments {
                        let net_pos = self.portfolio().net_position(&instrument_id);
                        if !net_pos.is_zero() {
                            let (tif, reduce_only) = if instrument_id.venue.as_str() == "POLYMARKET"
                            {
                                (Some(TimeInForce::Ioc), Some(false))
                            } else {
                                (Some(TimeInForce::Gtc), Some(true))
                            };
                            if let Err(err) = self.close_all_positions(
                                instrument_id,
                                None,
                                None,
                                None,
                                tif,
                                reduce_only,
                                None,
                                None,
                            ) {
                                error = Some(err.to_string());
                                break;
                            }
                            flattened += 1;
                        }
                    }
                    match error {
                        Some(msg) => (false, msg),
                        None => (
                            true,
                            format!(
                                "submitted reduce_only flatten for {flattened} open instrument(s)"
                            ),
                        ),
                    }
                }
                RuntimeControlCommandKind::FlattenUnhedged => {
                    match crate::runtime::flatten_unhedged_on_strategy(self, &instruments) {
                        Ok(flattened) => (
                            true,
                            format!(
                                "submitted unhedged-excess flatten for {flattened} instrument(s) (matched pairs preserved)"
                            ),
                        ),
                        Err(err) => (false, err.to_string()),
                    }
                }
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
                let raw_qty = Quantity::from_str(&quantity)
                    .map_err(|_| anyhow::anyhow!("shared strategy emitted invalid quantity"))?;
                let qty = {
                    let cache = self.cache();
                    if let Some(inst) = cache.instrument(&target_id)
                        && raw_qty.precision > inst.size_precision()
                    {
                        let quantized =
                            inst.try_make_qty(raw_qty.as_f64(), Some(true))
                                .map_err(|err| {
                                    anyhow::anyhow!(
                                        "shared strategy quantity quantization failed: {err}"
                                    )
                                })?;
                        if quantized.is_zero() {
                            return Ok(());
                        }
                        quantized
                    } else {
                        raw_qty
                    }
                };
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
                Ok(())
            }
            StrategyIntent::ClosePosition { instrument_id } => {
                let target_id = InstrumentId::from_str(&instrument_id.0).map_err(|_| {
                    anyhow::anyhow!("shared strategy emitted invalid instrument ID")
                })?;
                let net_pos = self.portfolio().net_position(&target_id);
                if net_pos.is_zero() {
                    return Ok(());
                }
                let closing_side = if net_pos > Decimal::ZERO {
                    NautilusOrderSide::Sell
                } else {
                    NautilusOrderSide::Buy
                };
                let abs_pos = net_pos.abs();
                let abs_str = abs_pos.normalize().to_string();
                let close_qty = {
                    let cache = self.cache();
                    if let Some(inst) = cache.instrument(&target_id) {
                        let parsed_f64 = abs_str.parse::<f64>().unwrap_or(0.0);
                        let q = inst
                            .try_make_qty(parsed_f64, Some(false))
                            .or_else(|_| Quantity::from_str(&abs_str))
                            .map_err(|err| {
                                anyhow::anyhow!(
                                    "shared strategy close_qty resolution failed: {err}"
                                )
                            })?;
                        if q.is_zero() {
                            return Ok(());
                        }
                        q
                    } else {
                        Quantity::from_str(&abs_str).map_err(|_| {
                            anyhow::anyhow!("shared strategy failed to parse close_qty")
                        })?
                    }
                };
                let (tif, reduce_only) = if target_id.venue.as_str() == "POLYMARKET" {
                    (Some(TimeInForce::Ioc), Some(false))
                } else {
                    (Some(TimeInForce::Gtc), Some(true))
                };
                let order = self.order().market(
                    target_id,
                    closing_side,
                    close_qty,
                    tif,
                    reduce_only,
                    None,
                    None,
                    None,
                    None,
                    None,
                );
                self.submit_order(order, None, None, None)?;
                Ok(())
            }
        }
    }
}

nautilus_strategy!(NautilusSharedStrategy, {
    fn on_order_submitted(&mut self, event: OrderSubmitted) {
        self.metrics.record_order_submitted();
        #[cfg(feature = "paper-live-node")]
        if let Some(ref telemetry) = self.telemetry {
            telemetry.record_order_event(PaperOrderEvent {
                client_order_id: event.client_order_id.to_string(),
                venue_order_id: None,
                instrument_id: event.instrument_id.to_string(),
                status: "submitted".into(),
                side: None,
                quantity: None,
                price: None,
                reason: None,
                ts_event_ns: event.ts_event.as_u64(),
            });
        }
        #[cfg(not(feature = "paper-live-node"))]
        let _ = event;
    }

    fn on_order_accepted(&mut self, event: OrderAccepted) {
        #[cfg(feature = "paper-live-node")]
        if let Some(ref telemetry) = self.telemetry {
            telemetry.record_order_event(PaperOrderEvent {
                client_order_id: event.client_order_id.to_string(),
                venue_order_id: Some(event.venue_order_id.to_string()),
                instrument_id: event.instrument_id.to_string(),
                status: "accepted".into(),
                side: None,
                quantity: None,
                price: None,
                reason: None,
                ts_event_ns: event.ts_event.as_u64(),
            });
        }
        #[cfg(not(feature = "paper-live-node"))]
        let _ = event;
    }

    fn on_order_denied(&mut self, event: OrderDenied) {
        self.metrics.record_order_denied(event.reason.to_string());
        #[cfg(feature = "paper-live-node")]
        {
            if let Some(ref telemetry) = self.telemetry {
                telemetry.record_order_event(PaperOrderEvent {
                    client_order_id: event.client_order_id.to_string(),
                    venue_order_id: None,
                    instrument_id: event.instrument_id.to_string(),
                    status: "denied".into(),
                    side: None,
                    quantity: None,
                    price: None,
                    reason: Some(event.reason.to_string()),
                    ts_event_ns: event.ts_event.as_u64(),
                });
            }
            self.sync_risk_telemetry();
        }
    }

    fn on_order_rejected(&mut self, event: OrderRejected) {
        self.metrics.record_order_rejected(event.reason.to_string());
        #[cfg(feature = "paper-live-node")]
        if let Some(ref telemetry) = self.telemetry {
            telemetry.record_order_event(PaperOrderEvent {
                client_order_id: event.client_order_id.to_string(),
                venue_order_id: None,
                instrument_id: event.instrument_id.to_string(),
                status: "rejected".into(),
                side: None,
                quantity: None,
                price: None,
                reason: Some(event.reason.to_string()),
                ts_event_ns: event.ts_event.as_u64(),
            });
        }
    }

    fn on_order_canceled(&mut self, event: &OrderCanceled) {
        #[cfg(feature = "paper-live-node")]
        if let Some(ref telemetry) = self.telemetry {
            telemetry.record_order_event(PaperOrderEvent {
                client_order_id: event.client_order_id.to_string(),
                venue_order_id: event.venue_order_id.map(|id| id.to_string()),
                instrument_id: event.instrument_id.to_string(),
                status: "canceled".into(),
                side: None,
                quantity: None,
                price: None,
                reason: event.reason.map(|reason| reason.to_string()),
                ts_event_ns: event.ts_event.as_u64(),
            });
        }
        #[cfg(not(feature = "paper-live-node"))]
        let _ = event;
    }

    fn on_order_filled(&mut self, event: &OrderFilled) {
        let side = match event.order_side {
            NautilusOrderSide::Buy => DomainOrderSide::Buy,
            NautilusOrderSide::Sell => DomainOrderSide::Sell,
        };
        let commission = event
            .commission
            .map_or_else(|| "0".to_owned(), |money| money.to_string());
        let instrument_id = event.instrument_id.to_string();
        let quantity = event.last_qty.to_string();
        let price = event.last_px.to_string();
        let liquidity_side = event.liquidity_side.to_string();
        let ts_event_ns = event.ts_event.as_u64();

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
                    client_order_id: event.client_order_id.to_string(),
                    venue_order_id: Some(event.venue_order_id.to_string()),
                    instrument_id: instrument_id.clone(),
                    status: "filled".into(),
                    side: Some(side_label.into()),
                    quantity: Some(quantity.clone()),
                    price: Some(price.clone()),
                    reason: None,
                    ts_event_ns,
                });
                telemetry.record_fill(PaperFillEvent {
                    client_order_id: event.client_order_id.to_string(),
                    venue_order_id: Some(event.venue_order_id.to_string()),
                    trade_id: Some(event.trade_id.to_string()),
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

    fn on_position_opened(&mut self, event: PositionOpened) {
        let _ = event;
        #[cfg(feature = "paper-live-node")]
        self.refresh_portfolio_telemetry();
    }

    fn on_position_changed(&mut self, event: PositionChanged) {
        let _ = event;
        #[cfg(feature = "paper-live-node")]
        self.refresh_portfolio_telemetry();
    }

    fn on_position_closed(&mut self, event: PositionClosed) {
        let _ = event;
        #[cfg(feature = "paper-live-node")]
        self.refresh_portfolio_telemetry();
    }
});

impl DataActor for NautilusSharedStrategy {
    fn on_start(&mut self) -> anyhow::Result<()> {
        if let Some(ref risk_guard) = self.risk_guard {
            install_risk_interceptor(
                risk_guard.clone(),
                self.cache_rc(),
                self.portfolio_rc(),
                self.clock_rc(),
            );
        }
        if self.funding_subscription.is_none()
            && let Some(strategy_id) = self.core.strategy_id()
        {
            let pattern: MStr<Pattern> = get_event_position_topic(strategy_id).into();
            let metrics_ref = Arc::clone(&self.metrics);
            let handler = TypedHandler::from_with_id(
                format!("mountainsea-shared-{strategy_id}-funding"),
                move |event: &PositionEvent| {
                    if let PositionEvent::PositionAdjusted(adj) = event
                        && adj.adjustment_type == PositionAdjustmentType::Funding
                        && let Some(pnl) = adj.pnl_change
                    {
                        metrics_ref.record_funding_settlement(pnl.as_f64());
                    }
                },
            );
            msgbus::subscribe_position_events(pattern, handler.clone(), None);
            self.funding_subscription = Some((pattern, handler));
        }
        #[cfg(feature = "paper-live-node")]
        if self.runtime_control.is_some() {
            self.clock_mut().set_timer_ns(
                SHARED_RUNTIME_CONTROL_TIMER_NAME,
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
        Ok(())
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        #[cfg(feature = "paper-live-node")]
        {
            if self.control_timer_armed {
                self.clock_mut()
                    .cancel_timer(SHARED_RUNTIME_CONTROL_TIMER_NAME);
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

    #[cfg(feature = "paper-live-node")]
    fn on_book_deltas(&mut self, deltas: &OrderBookDeltas) -> anyhow::Result<()> {
        if !self.instruments.contains(&deltas.instrument_id) {
            return Ok(());
        }
        if let Some(readiness) = &self.readiness {
            readiness.on_book_deltas(deltas);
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
        if let Some(interval) = from_nautilus_bar_specification(bar.bar_type.spec()) {
            let snapshot = BarSnapshot {
                instrument_id: DomainInstrumentId(instrument_id.to_string()),
                interval,
                open: bar.open.as_f64(),
                high: bar.high.as_f64(),
                low: bar.low.as_f64(),
                close: bar.close.as_f64(),
                volume: bar.volume.as_f64(),
                ts_event_ns: bar.ts_event.as_u64(),
            };
            let intents = self.strategy.on_bar(&snapshot);
            for intent in intents {
                self.execute_intent(intent)?;
            }
        }
        Ok(())
    }

    fn on_reset(&mut self) -> anyhow::Result<()> {
        self.strategy.reset();
        Ok(())
    }

    fn on_dispose(&mut self) -> anyhow::Result<()> {
        if let Some((pattern, handler)) = self.funding_subscription.take() {
            msgbus::unsubscribe_position_events(pattern, &handler);
        }
        if self.risk_guard.is_some() {
            restore_default_risk_endpoint();
        }
        Ok(())
    }

    #[cfg(feature = "paper-live-node")]
    fn on_time_event(&mut self, event: &TimeEvent) -> anyhow::Result<()> {
        if event.name.as_str() == SHARED_RUNTIME_CONTROL_TIMER_NAME {
            self.process_runtime_control_commands();
        }
        Ok(())
    }
}
