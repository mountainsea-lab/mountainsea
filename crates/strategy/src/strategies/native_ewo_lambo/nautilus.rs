//! Native Nautilus Rust adapter for `native.ewo-lambo@1.0.0`.
//!
//! Runs identically in `BacktestEngine`, `BacktestNode`, Paper/Sandbox `LiveNode`,
//! Binance Testnet/Demo `LiveNode`, and Binance Mainnet Live `LiveNode`.

use std::{collections::BTreeMap, num::NonZeroUsize, str::FromStr};

use mountainsea_core::{BarInterval, DataSubscription};
use nautilus_common::actor::DataActor;
use nautilus_model::{
    accounts::Account,
    data::{Bar, BarSpecification, BarType},
    enums::{AggregationSource, BarAggregation, OrderSide, PositionSide, PriceType, TimeInForce},
    events::{
        OrderCanceled, OrderDenied, OrderExpired, OrderFilled, OrderRejected, PositionClosed,
    },
    identifiers::{ClientId, ClientOrderId, InstrumentId, Venue},
    instruments::Instrument,
    orders::Order,
    types::{Currency, Quantity},
};
use nautilus_trading::{
    nautilus_strategy,
    strategy::{Strategy as NautilusStrategy, StrategyConfig, StrategyCore},
};
use rust_decimal::{Decimal, prelude::ToPrimitive};

use crate::{
    StrategyError,
    indicators::{OhlcvBar, transform::bar_interval_fixed_nanos},
    native::NativeStrategyLaunchContext,
};

use super::{
    engine::{
        EwoLamboAction, InstrumentEngine, InstrumentPositionSnapshot, InstrumentStatusSnapshot,
        PortfolioContext, TrackedSide,
    },
    params::EwoLamboParameters,
};

/// Emit a live strategy heartbeat summary every 12 closed base bars (~1 hour on 5m candles).
const LIVE_HEARTBEAT_BAR_INTERVAL: u64 = 12;

/// Native Nautilus implementation of the unified `native.ewo-lambo@1.0.0` strategy.
#[derive(Debug)]
pub struct NativeEwoLamboStrategy {
    core: StrategyCore,
    instruments: Vec<InstrumentId>,
    base_bar_types: Vec<BarType>,
    higher_bar_types: Vec<BarType>,
    /// Optional read-only higher-timeframe bar types requested once on live startup when
    /// `use_internal_bar_aggregation = true` and `short.enabled = true`, so 4h MACD is warm
    /// immediately without subscribing to live higher-TF WebSocket streams.
    higher_warmup_bar_types: Vec<BarType>,
    client_id: Option<ClientId>,
    params: EwoLamboParameters,
    engines: BTreeMap<InstrumentId, InstrumentEngine>,
    last_counted_entry_orders: BTreeMap<InstrumentId, ClientOrderId>,
    live_bars_seen: BTreeMap<InstrumentId, u64>,
    ready_logged: BTreeMap<InstrumentId, bool>,
    fills_seen: u64,
}

impl NativeEwoLamboStrategy {
    pub fn from_launch_context(ctx: NativeStrategyLaunchContext) -> Result<Self, StrategyError> {
        let params = EwoLamboParameters::parse_and_validate(&ctx.parameters)?;
        if ctx.instruments.is_empty() {
            return Err(StrategyError::IncompatibleRun(
                "native.ewo-lambo requires at least one instrument".into(),
            ));
        }
        if !ctx
            .subscriptions
            .contains(&DataSubscription::Bars(params.base_timeframe))
        {
            return Err(StrategyError::IncompatibleRun(format!(
                "native.ewo-lambo requires bars:{} subscription",
                params.base_timeframe.as_str()
            )));
        }
        if !params.use_internal_bar_aggregation
            && !ctx
                .subscriptions
                .contains(&DataSubscription::Bars(params.higher_timeframe))
        {
            return Err(StrategyError::IncompatibleRun(format!(
                "native.ewo-lambo with use_internal_bar_aggregation=false requires bars:{} subscription",
                params.higher_timeframe.as_str()
            )));
        }

        let base_spec_nanos = bar_interval_fixed_nanos(params.base_timeframe);
        let higher_spec_nanos = bar_interval_fixed_nanos(params.higher_timeframe);

        let mut base_bar_types = Vec::new();
        let mut higher_bar_types = Vec::new();
        for bar_type in &ctx.bar_types {
            let spec = bar_type.spec();
            let bar_nanos = bar_spec_to_nanos(&spec);
            if bar_nanos.is_some() && bar_nanos == base_spec_nanos {
                base_bar_types.push(*bar_type);
            } else if !params.use_internal_bar_aggregation
                && bar_nanos.is_some()
                && bar_nanos == higher_spec_nanos
            {
                higher_bar_types.push(*bar_type);
            }
        }
        if base_bar_types.is_empty() {
            return Err(StrategyError::IncompatibleRun(format!(
                "native.ewo-lambo could not resolve base bar_type for bars:{}",
                params.base_timeframe.as_str()
            )));
        }

        let higher_warmup_bar_types = if params.use_internal_bar_aggregation
            && params.short.enabled
            && params.request_history_on_start
        {
            ctx.instruments
                .iter()
                .map(|&inst| bar_interval_to_nautilus_bar_type(inst, params.higher_timeframe))
                .collect()
        } else {
            Vec::new()
        };

        Ok(Self {
            core: StrategyCore::new(StrategyConfig {
                strategy_id: Some(ctx.strategy_id),
                manage_stop: false,
                ..Default::default()
            }),
            instruments: ctx.instruments,
            base_bar_types,
            higher_bar_types,
            higher_warmup_bar_types,
            client_id: ctx.client_id,
            params,
            engines: BTreeMap::new(),
            last_counted_entry_orders: BTreeMap::new(),
            live_bars_seen: BTreeMap::new(),
            ready_logged: BTreeMap::new(),
            fills_seen: 0,
        })
    }

    fn build_portfolio_context(
        &self,
        instrument_id: InstrumentId,
        current_price: f64,
    ) -> PortfolioContext {
        let strategy_id = self.core.strategy_id();
        let cache = self.cache();

        let venue = Venue::new(instrument_id.venue.as_str());
        let total_equity_usdt = cache
            .account_for_venue(&venue)
            .and_then(|acct| acct.balance_total(Some(Currency::USDT())))
            .map(|money| money.as_f64())
            .filter(|v| v.is_finite() && *v > 0.0)
            .unwrap_or(self.params.sizing.fallback_equity_usdt);

        let open_positions = cache.positions_open(None, None, strategy_id.as_ref(), None, None);
        let mut open_long_count = 0_usize;
        let mut open_short_count = 0_usize;
        let mut total_open_unrealized_pnl_usdt = 0.0_f64;
        let mut current_pos: Option<InstrumentPositionSnapshot> = None;

        for pos in &open_positions {
            let side = match pos.side {
                PositionSide::Long => {
                    open_long_count += 1;
                    TrackedSide::Long
                }
                PositionSide::Short => {
                    open_short_count += 1;
                    TrackedSide::Short
                }
                _ => continue,
            };
            let avg_entry_price = pos.avg_px_open.to_f64().unwrap_or(0.0);
            let px = if pos.instrument_id == instrument_id {
                current_price
            } else {
                cache
                    .bar(&self.base_bar_type_for(pos.instrument_id))
                    .map(|b| b.close.as_f64())
                    .unwrap_or(avg_entry_price)
            };
            let snap = InstrumentPositionSnapshot {
                side,
                avg_entry_price,
                quantity: pos.quantity.as_f64(),
            };
            total_open_unrealized_pnl_usdt += snap.unrealized_pnl_usdt(px);
            if pos.instrument_id == instrument_id {
                current_pos = Some(snap);
            }
        }

        PortfolioContext {
            total_equity_usdt,
            total_open_unrealized_pnl_usdt,
            open_long_count,
            open_short_count,
            position: current_pos,
        }
    }

    fn base_bar_type_for(&self, instrument_id: InstrumentId) -> BarType {
        self.base_bar_types
            .iter()
            .copied()
            .find(|bt| bt.instrument_id() == instrument_id)
            .unwrap_or(self.base_bar_types[0])
    }

    fn size_order_quantity(
        &self,
        instrument_id: InstrumentId,
        notional_usdt: f64,
        price: f64,
    ) -> Result<Quantity, String> {
        if !notional_usdt.is_finite() || notional_usdt <= 0.0 || !price.is_finite() || price <= 0.0
        {
            return Err(format!(
                "invalid sizing inputs (notional={notional_usdt}, price={price})"
            ));
        }
        let raw_qty = notional_usdt / price;
        let cache = self.cache();
        if let Some(inst) = cache.instrument(&instrument_id) {
            let qty = inst
                .try_make_qty(raw_qty, Some(true))
                .map_err(|err| format!("try_make_qty({raw_qty:.8}) failed: {err}"))?;
            if qty.is_zero() {
                return Err(format!(
                    "raw_qty={raw_qty:.8} rounded to zero at size_precision={}",
                    inst.size_precision()
                ));
            }
            if let Some(min_qty) = inst.min_quantity()
                && qty < min_qty
            {
                return Err(format!("qty={qty} below instrument min_qty={min_qty}"));
            }
            return Ok(qty);
        }
        // Fallback when instrument metadata is not yet cached (e.g. unit harness).
        Quantity::from_str(&format!("{raw_qty:.3}"))
            .ok()
            .filter(|q| !q.is_zero())
            .ok_or_else(|| format!("fallback qty rounding produced zero for raw_qty={raw_qty:.8}"))
    }

    fn emit_live_heartbeat(
        &mut self,
        instrument_id: InstrumentId,
        snap: InstrumentStatusSnapshot,
        position: Option<InstrumentPositionSnapshot>,
    ) {
        if self.client_id.is_none() {
            return;
        }
        let live_count = self
            .live_bars_seen
            .entry(instrument_id)
            .and_modify(|count| *count = count.saturating_add(1))
            .or_insert(1);
        let live_count = *live_count;

        let just_became_ready = snap.bars_seen >= self.params.startup_bars
            && !self
                .ready_logged
                .get(&instrument_id)
                .copied()
                .unwrap_or(false);
        if just_became_ready {
            self.ready_logged.insert(instrument_id, true);
        }

        if !just_became_ready && live_count % LIVE_HEARTBEAT_BAR_INTERVAL != 0 {
            return;
        }

        let phase = if just_became_ready {
            "live-ready"
        } else {
            "heartbeat"
        };
        let pos_summary = match position {
            None => "FLAT".to_owned(),
            Some(pos) => {
                let side_label = match pos.side {
                    TrackedSide::Long => "LONG",
                    TrackedSide::Short => "SHORT",
                };
                let pnl_pct = pos.profit_ratio(snap.close) * 100.0;
                match snap.trailing_stop_price {
                    Some(tss) => format!(
                        "{side_label}(qty={:.4},entries={},pnl={pnl_pct:+.2}%,tss={tss:.4})",
                        pos.quantity, snap.entries_count
                    ),
                    None => format!(
                        "{side_label}(qty={:.4},entries={},pnl={pnl_pct:+.2}%)",
                        pos.quantity, snap.entries_count
                    ),
                }
            }
        };

        log::info!(
            "native.ewo-lambo {phase}: instrument={} bars={}/{} close={:.4} close/ema14={} rsi4={} rsi14={} ewo={} higher_macd={:.4}(hist={:.4},ready={}) pos={} pending={}",
            instrument_id,
            snap.bars_seen,
            self.params.startup_bars,
            snap.close,
            format_opt_f64(snap.close_to_ema14_ratio, 5),
            format_opt_f64(snap.rsi_fast, 1),
            format_opt_f64(snap.rsi_mid, 1),
            format_opt_f64(snap.ewo, 3),
            snap.higher_tf_macd,
            snap.higher_tf_macd_hist,
            snap.higher_tf_macd_ready,
            pos_summary,
            snap.pending_order,
        );
    }

    fn execute_action(
        &mut self,
        instrument_id: InstrumentId,
        close_price: f64,
        action: EwoLamboAction,
    ) -> anyhow::Result<()> {
        match action {
            EwoLamboAction::EnterLong { notional_usdt, tag } => {
                let qty = match self.size_order_quantity(instrument_id, notional_usdt, close_price)
                {
                    Ok(qty) => qty,
                    Err(reason) => {
                        log::warn!(
                            "native.ewo-lambo skipped EnterLong ({tag}): instrument={} close={:.4} notional={:.2} reason={}",
                            instrument_id,
                            close_price,
                            notional_usdt,
                            reason
                        );
                        if let Some(eng) = self.engines.get_mut(&instrument_id) {
                            eng.on_order_rejected_or_canceled();
                        }
                        return Ok(());
                    }
                };
                log::info!(
                    "native.ewo-lambo entering LONG: instrument={} tag={} qty={} notional={:.2}",
                    instrument_id,
                    tag,
                    qty,
                    notional_usdt
                );
                let order = self.order().market(
                    instrument_id,
                    OrderSide::Buy,
                    qty,
                    Some(TimeInForce::Gtc),
                    Some(false),
                    None,
                    None,
                    None,
                    None,
                    None,
                );
                self.submit_order(order, None, None, None)
            }
            EwoLamboAction::AddLongDca {
                notional_usdt,
                safety_order_index,
            } => {
                let qty = match self.size_order_quantity(instrument_id, notional_usdt, close_price)
                {
                    Ok(qty) => qty,
                    Err(reason) => {
                        log::warn!(
                            "native.ewo-lambo skipped AddLongDca #{safety_order_index}: instrument={} close={:.4} notional={:.2} reason={}",
                            instrument_id,
                            close_price,
                            notional_usdt,
                            reason
                        );
                        if let Some(eng) = self.engines.get_mut(&instrument_id) {
                            eng.on_order_rejected_or_canceled();
                        }
                        return Ok(());
                    }
                };
                log::info!(
                    "native.ewo-lambo adding LONG DCA #{}: instrument={} qty={} notional={:.2}",
                    safety_order_index,
                    instrument_id,
                    qty,
                    notional_usdt
                );
                let order = self.order().market(
                    instrument_id,
                    OrderSide::Buy,
                    qty,
                    Some(TimeInForce::Gtc),
                    Some(false),
                    None,
                    None,
                    None,
                    None,
                    None,
                );
                self.submit_order(order, None, None, None)
            }
            EwoLamboAction::ExitLong { reason } => {
                let net_pos = self.portfolio().net_position(&instrument_id);
                if net_pos <= Decimal::ZERO {
                    log::warn!(
                        "native.ewo-lambo skipped ExitLong ({reason}): instrument={} net_pos={} (expected > 0)",
                        instrument_id,
                        net_pos
                    );
                    if let Some(eng) = self.engines.get_mut(&instrument_id) {
                        eng.on_position_closed();
                    }
                    return Ok(());
                }
                let qty_str = net_pos.abs().normalize().to_string();
                let Ok(close_qty) = Quantity::from_str(&qty_str) else {
                    log::warn!(
                        "native.ewo-lambo skipped ExitLong ({reason}): instrument={} failed to parse close_qty from net_pos={}",
                        instrument_id,
                        qty_str
                    );
                    if let Some(eng) = self.engines.get_mut(&instrument_id) {
                        eng.on_order_rejected_or_canceled();
                    }
                    return Ok(());
                };
                log::info!(
                    "native.ewo-lambo exiting LONG: instrument={} reason={} qty={}",
                    instrument_id,
                    reason,
                    close_qty
                );
                let order = self.order().market(
                    instrument_id,
                    OrderSide::Sell,
                    close_qty,
                    Some(TimeInForce::Gtc),
                    Some(true),
                    None,
                    None,
                    None,
                    None,
                    None,
                );
                self.submit_order(order, None, None, None)
            }
            EwoLamboAction::EnterShort { notional_usdt, tag } => {
                let qty = match self.size_order_quantity(instrument_id, notional_usdt, close_price)
                {
                    Ok(qty) => qty,
                    Err(reason) => {
                        log::warn!(
                            "native.ewo-lambo skipped EnterShort ({tag}): instrument={} close={:.4} notional={:.2} reason={}",
                            instrument_id,
                            close_price,
                            notional_usdt,
                            reason
                        );
                        if let Some(eng) = self.engines.get_mut(&instrument_id) {
                            eng.on_order_rejected_or_canceled();
                        }
                        return Ok(());
                    }
                };
                log::info!(
                    "native.ewo-lambo entering SHORT: instrument={} tag={} qty={} notional={:.2}",
                    instrument_id,
                    tag,
                    qty,
                    notional_usdt
                );
                let order = self.order().market(
                    instrument_id,
                    OrderSide::Sell,
                    qty,
                    Some(TimeInForce::Gtc),
                    Some(false),
                    None,
                    None,
                    None,
                    None,
                    None,
                );
                self.submit_order(order, None, None, None)
            }
            EwoLamboAction::ExitShort { reason } => {
                let net_pos = self.portfolio().net_position(&instrument_id);
                if net_pos >= Decimal::ZERO {
                    log::warn!(
                        "native.ewo-lambo skipped ExitShort ({reason}): instrument={} net_pos={} (expected < 0)",
                        instrument_id,
                        net_pos
                    );
                    if let Some(eng) = self.engines.get_mut(&instrument_id) {
                        eng.on_position_closed();
                    }
                    return Ok(());
                }
                let qty_str = net_pos.abs().normalize().to_string();
                let Ok(close_qty) = Quantity::from_str(&qty_str) else {
                    log::warn!(
                        "native.ewo-lambo skipped ExitShort ({reason}): instrument={} failed to parse close_qty from net_pos={}",
                        instrument_id,
                        qty_str
                    );
                    if let Some(eng) = self.engines.get_mut(&instrument_id) {
                        eng.on_order_rejected_or_canceled();
                    }
                    return Ok(());
                };
                log::info!(
                    "native.ewo-lambo exiting SHORT: instrument={} reason={} qty={}",
                    instrument_id,
                    reason,
                    close_qty
                );
                let order = self.order().market(
                    instrument_id,
                    OrderSide::Buy,
                    close_qty,
                    Some(TimeInForce::Gtc),
                    Some(true),
                    None,
                    None,
                    None,
                    None,
                    None,
                );
                self.submit_order(order, None, None, None)
            }
        }
    }
}

nautilus_strategy!(NativeEwoLamboStrategy, {
    fn on_order_filled(&mut self, event: &OrderFilled) {
        self.fills_seen = self.fills_seen.saturating_add(1);
        let instrument_id = event.instrument_id;
        let net_pos = self.portfolio().net_position(&instrument_id);
        let order_closed = self
            .cache()
            .order(&event.client_order_id)
            .is_none_or(|o| o.is_closed());
        let is_increasing_fill = (event.order_side == OrderSide::Buy && net_pos > Decimal::ZERO)
            || (event.order_side == OrderSide::Sell && net_pos < Decimal::ZERO);

        if let Some(engine) = self.engines.get_mut(&instrument_id) {
            if net_pos.is_zero() {
                self.last_counted_entry_orders.remove(&instrument_id);
                engine.on_position_closed();
            } else if is_increasing_fill {
                let already_counted = self
                    .last_counted_entry_orders
                    .get(&instrument_id)
                    .is_some_and(|id| *id == event.client_order_id);
                if !already_counted {
                    self.last_counted_entry_orders
                        .insert(instrument_id, event.client_order_id);
                    engine.on_entry_filled(event.ts_event.as_u64());
                } else if order_closed {
                    engine.on_order_rejected_or_canceled();
                }
            } else if order_closed {
                engine.on_order_rejected_or_canceled();
            }
        }
        log::info!(
            "native.ewo-lambo order FILLED #{}: instrument={} client_order_id={} side={:?} qty={} px={} net_pos={}",
            self.fills_seen,
            instrument_id,
            event.client_order_id,
            event.order_side,
            event.last_qty,
            event.last_px,
            net_pos
        );
    }

    fn on_order_denied(&mut self, event: OrderDenied) {
        log::warn!(
            "native.ewo-lambo order DENIED: instrument={} client_order_id={} reason={}",
            event.instrument_id,
            event.client_order_id,
            event.reason
        );
        if let Some(engine) = self.engines.get_mut(&event.instrument_id) {
            engine.on_order_rejected_or_canceled();
        }
    }

    fn on_order_rejected(&mut self, event: OrderRejected) {
        log::warn!(
            "native.ewo-lambo order REJECTED: instrument={} client_order_id={} reason={}",
            event.instrument_id,
            event.client_order_id,
            event.reason
        );
        if let Some(engine) = self.engines.get_mut(&event.instrument_id) {
            engine.on_order_rejected_or_canceled();
        }
    }

    fn on_order_expired(&mut self, event: OrderExpired) {
        log::warn!(
            "native.ewo-lambo order EXPIRED: instrument={} client_order_id={}",
            event.instrument_id,
            event.client_order_id
        );
        if let Some(engine) = self.engines.get_mut(&event.instrument_id) {
            engine.on_order_rejected_or_canceled();
        }
    }

    fn on_order_canceled(&mut self, event: &OrderCanceled) {
        log::warn!(
            "native.ewo-lambo order CANCELED: instrument={} client_order_id={}",
            event.instrument_id,
            event.client_order_id
        );
        if let Some(engine) = self.engines.get_mut(&event.instrument_id) {
            engine.on_order_rejected_or_canceled();
        }
    }

    fn on_position_closed(&mut self, event: PositionClosed) {
        log::info!(
            "native.ewo-lambo position CLOSED: instrument={} position_id={} realized_pnl={:?} realized_return={:+.4}",
            event.instrument_id,
            event.position_id,
            event.realized_pnl,
            event.realized_return
        );
        self.last_counted_entry_orders.remove(&event.instrument_id);
        if let Some(engine) = self.engines.get_mut(&event.instrument_id) {
            engine.on_position_closed();
        }
    }
});

impl DataActor for NativeEwoLamboStrategy {
    fn on_start(&mut self) -> anyhow::Result<()> {
        let instruments = self.instruments.clone();
        let base_bar_types = self.base_bar_types.clone();
        let higher_bar_types = self.higher_bar_types.clone();
        let higher_warmup_bar_types = self.higher_warmup_bar_types.clone();
        let higher_warmup_limit =
            (self.params.short.macd_slow + self.params.short.macd_signal + 30).max(64);

        for &instrument_id in &instruments {
            self.engines
                .entry(instrument_id)
                .or_insert_with(|| InstrumentEngine::new(&self.params));
        }

        if self.client_id.is_some() {
            for instrument_id in instruments {
                self.subscribe_instrument(instrument_id, self.client_id, None);
            }
        }

        for bar_type in &base_bar_types {
            if self.client_id.is_some()
                && self.params.request_history_on_start
                && self.params.startup_bars > 0
            {
                if let Some(limit) = NonZeroUsize::new(self.params.startup_bars) {
                    let _ =
                        self.request_bars(*bar_type, None, None, Some(limit), self.client_id, None);
                }
            }
            self.subscribe_bars(*bar_type, self.client_id, None);
        }
        for bar_type in &higher_bar_types {
            if self.client_id.is_some() && self.params.request_history_on_start {
                if let Some(limit) = NonZeroUsize::new(higher_warmup_limit) {
                    let _ =
                        self.request_bars(*bar_type, None, None, Some(limit), self.client_id, None);
                }
            }
            self.subscribe_bars(*bar_type, self.client_id, None);
        }
        // Internal-aggregation mode with short enabled: request historical higher-TF bars once
        // for instant MACD warmup without subscribing to live higher-TF streams.
        for bar_type in &higher_warmup_bar_types {
            if self.client_id.is_some() {
                if let Some(limit) = NonZeroUsize::new(higher_warmup_limit) {
                    let _ =
                        self.request_bars(*bar_type, None, None, Some(limit), self.client_id, None);
                }
            }
        }
        Ok(())
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        let instruments = self.instruments.clone();
        if self.params.close_on_stop {
            for instrument_id in &instruments {
                let net_pos = self.portfolio().net_position(instrument_id);
                if !net_pos.is_zero() {
                    let _ = self.close_all_positions(
                        *instrument_id,
                        None,
                        None,
                        None,
                        Some(TimeInForce::Gtc),
                        Some(true),
                        None,
                        None,
                    );
                }
            }
        }
        for bar_type in self
            .base_bar_types
            .clone()
            .into_iter()
            .chain(self.higher_bar_types.clone())
        {
            self.unsubscribe_bars(bar_type, self.client_id, None);
        }
        Ok(())
    }

    fn on_historical_bars(&mut self, bars: &[Bar]) -> anyhow::Result<()> {
        if bars.is_empty() {
            return Ok(());
        }
        let mut grouped: BTreeMap<(InstrumentId, BarType), Vec<OhlcvBar>> = BTreeMap::new();
        for bar in bars {
            let instrument_id = bar.bar_type.instrument_id();
            if !self.instruments.contains(&instrument_id) {
                continue;
            }
            grouped
                .entry((instrument_id, bar.bar_type))
                .or_default()
                .push(OhlcvBar::from(bar));
        }

        let params = self.params.clone();
        for ((instrument_id, bar_type), batch) in grouped {
            let is_base = self.base_bar_types.contains(&bar_type);
            let is_higher = self.higher_bar_types.contains(&bar_type)
                || self.higher_warmup_bar_types.contains(&bar_type);
            if !is_base && !is_higher {
                continue;
            }
            let received = batch.len();
            let engine = self
                .engines
                .entry(instrument_id)
                .or_insert_with(|| InstrumentEngine::new(&params));
            if is_base {
                for ohlcv in &batch {
                    engine.warmup_base_bar(ohlcv, &params);
                }
            } else {
                engine.warmup_higher_bars(&batch);
            }
            log::info!(
                "native.ewo-lambo historical warmup: instrument={} bar_type={} received={} bars_seen={}/{} higher_tf_macd_ready={}",
                instrument_id,
                bar_type,
                received,
                engine.bars_seen(),
                params.startup_bars,
                engine.higher_tf_macd_initialized(),
            );
        }
        Ok(())
    }

    fn on_bar(&mut self, bar: &Bar) -> anyhow::Result<()> {
        let instrument_id = bar.bar_type.instrument_id();
        if !self.instruments.contains(&instrument_id) {
            return Ok(());
        }
        let ohlcv = OhlcvBar::from(bar);

        if self.higher_bar_types.contains(&bar.bar_type) {
            let params = self.params.clone();
            let engine = self
                .engines
                .entry(instrument_id)
                .or_insert_with(|| InstrumentEngine::new(&params));
            engine.on_higher_bar(&ohlcv);
            return Ok(());
        }

        if !self.base_bar_types.contains(&bar.bar_type) {
            return Ok(());
        }

        let portfolio_ctx = self.build_portfolio_context(instrument_id, ohlcv.close);
        let params = self.params.clone();
        let (action, snap) = {
            let engine = self
                .engines
                .entry(instrument_id)
                .or_insert_with(|| InstrumentEngine::new(&params));
            let action = engine.on_base_bar(&ohlcv, &params, &portfolio_ctx);
            let snap = engine.status_snapshot(ohlcv.close);
            (action, snap)
        };

        self.emit_live_heartbeat(instrument_id, snap, portfolio_ctx.position);

        if let Some(action) = action {
            self.execute_action(instrument_id, ohlcv.close, action)?;
        }
        Ok(())
    }

    fn on_reset(&mut self) -> anyhow::Result<()> {
        for engine in self.engines.values_mut() {
            engine.reset();
        }
        self.last_counted_entry_orders.clear();
        self.live_bars_seen.clear();
        self.ready_logged.clear();
        self.fills_seen = 0;
        Ok(())
    }
}

fn format_opt_f64(value: Option<f64>, decimals: usize) -> String {
    match value {
        Some(v) if v.is_finite() => format!("{v:.decimals$}"),
        _ => "n/a".to_owned(),
    }
}

fn bar_interval_to_nautilus_bar_type(
    instrument_id: InstrumentId,
    interval: BarInterval,
) -> BarType {
    let (step, aggregation) = match interval {
        BarInterval::Minute1 => (1, BarAggregation::Minute),
        BarInterval::Minute3 => (3, BarAggregation::Minute),
        BarInterval::Minute5 => (5, BarAggregation::Minute),
        BarInterval::Minute15 => (15, BarAggregation::Minute),
        BarInterval::Minute30 => (30, BarAggregation::Minute),
        BarInterval::Hour1 => (1, BarAggregation::Hour),
        BarInterval::Hour2 => (2, BarAggregation::Hour),
        BarInterval::Hour4 => (4, BarAggregation::Hour),
        BarInterval::Hour6 => (6, BarAggregation::Hour),
        BarInterval::Hour8 => (8, BarAggregation::Hour),
        BarInterval::Hour12 => (12, BarAggregation::Hour),
        BarInterval::Day1 => (1, BarAggregation::Day),
        BarInterval::Day3 => (3, BarAggregation::Day),
        BarInterval::Week1 => (1, BarAggregation::Week),
        BarInterval::Month1 => (1, BarAggregation::Month),
    };
    BarType::new(
        instrument_id,
        BarSpecification::new(step, aggregation, PriceType::Last),
        AggregationSource::External,
    )
}

fn bar_spec_to_nanos(spec: &BarSpecification) -> Option<u64> {
    let step = u64::try_from(spec.step.get()).ok()?;
    let unit_ns = match spec.aggregation {
        BarAggregation::Minute => 60_000_000_000_u64,
        BarAggregation::Hour => 3_600_000_000_000_u64,
        BarAggregation::Day => 86_400_000_000_000_u64,
        BarAggregation::Week => 604_800_000_000_000_u64,
        _ => return None,
    };
    step.checked_mul(unit_ns)
}
