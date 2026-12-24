//! Platform-level deterministic hard risk guard, MessageBus order interceptor, and
//! Paper runtime control command channel.
//!
//! Enforced uniformly across BOTH Backtest (`BacktestEngine`) and Paper/Sandbox (`LiveNode`)
//! and across BOTH legacy `NautilusSharedStrategy` and native custom Nautilus strategies by
//! intercepting `MessagingSwitchboard::risk_engine_queue_execute()` via public Nautilus APIs
//! (zero upstream modifications).

use std::{
    cell::RefCell,
    collections::{BTreeMap, HashSet, VecDeque},
    fmt,
    rc::Rc,
    str::FromStr,
    sync::{Arc, Mutex},
};

use mountainsea_core::{AllowedSides, RiskLimitsSpec, resolve_risk_limits};
use nautilus_common::{
    cache::Cache,
    clock::Clock,
    messages::execution::{SubmitOrder, SubmitOrderList, TradingCommand},
    msgbus::{self, MessagingSwitchboard, TypedIntoHandler},
    runner::{TradingCommandMessage, try_get_trading_cmd_sender},
};
use nautilus_core::UUID4;
use nautilus_model::{
    enums::OrderSide,
    events::{OrderDenied, OrderEventAny},
    identifiers::{ClientOrderId, InstrumentId, StrategyId, TraderId},
    orders::{Order, OrderAny},
};
use nautilus_portfolio::portfolio::Portfolio;
use rust_decimal::Decimal;

const RATE_LIMIT_WINDOW_NS: u64 = 60_000_000_000;

/// Parsed, validated platform hard risk limits.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PlatformRiskLimits {
    pub max_order_notional_usdt: Option<Decimal>,
    pub max_position_notional_usdt: Option<Decimal>,
    pub max_daily_loss_usdt: Option<Decimal>,
    pub max_orders_per_minute: Option<u32>,
    pub allowed_sides: AllowedSides,
}

impl PlatformRiskLimits {
    /// Parses a [`RiskLimitsSpec`] into typed [`Decimal`] limits.
    pub fn from_spec(spec: &RiskLimitsSpec) -> Result<Self, String> {
        let parse_pos = |opt: &Option<String>, field: &str| -> Result<Option<Decimal>, String> {
            match opt {
                None => Ok(None),
                Some(raw) => {
                    let dec = Decimal::from_str(raw.trim())
                        .map_err(|_| format!("invalid decimal for {field}"))?;
                    if dec <= Decimal::ZERO {
                        return Err(format!("{field} must be strictly positive"));
                    }
                    Ok(Some(dec))
                }
            }
        };
        if matches!(spec.max_orders_per_minute, Some(0)) {
            return Err("max_orders_per_minute must be >= 1".into());
        }
        Ok(Self {
            max_order_notional_usdt: parse_pos(
                &spec.max_order_notional_usdt,
                "max_order_notional_usdt",
            )?,
            max_position_notional_usdt: parse_pos(
                &spec.max_position_notional_usdt,
                "max_position_notional_usdt",
            )?,
            max_daily_loss_usdt: parse_pos(&spec.max_daily_loss_usdt, "max_daily_loss_usdt")?,
            max_orders_per_minute: spec.max_orders_per_minute,
            allowed_sides: spec.effective_allowed_sides(),
        })
    }

    /// Resolves effective limits from `risk_profile` preset + optional run overrides.
    pub fn from_profile(profile: &str, overrides: Option<&RiskLimitsSpec>) -> Result<Self, String> {
        let resolved = resolve_risk_limits(profile, overrides);
        Self::from_spec(&resolved)
    }
}

/// Structured, deterministic platform risk rejection cause.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RiskDenial {
    StrategyPaused,
    DailyLossKillSwitch,
    SideNotAllowed,
    MaxOrderNotionalExceeded,
    MaxPositionNotionalExceeded,
    RateLimitExceeded,
}

impl RiskDenial {
    #[must_use]
    pub const fn reason_code(self) -> &'static str {
        match self {
            Self::StrategyPaused => "platform_risk:strategy_paused",
            Self::DailyLossKillSwitch => "platform_risk:daily_loss_kill_switch",
            Self::SideNotAllowed => "platform_risk:side_not_allowed",
            Self::MaxOrderNotionalExceeded => "platform_risk:max_order_notional_exceeded",
            Self::MaxPositionNotionalExceeded => "platform_risk:max_position_notional_exceeded",
            Self::RateLimitExceeded => "platform_risk:rate_limit_exceeded",
        }
    }
}

impl fmt::Display for RiskDenial {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.reason_code())
    }
}

/// Inputs evaluated by [`PlatformRiskGuard::check_order`].
#[derive(Clone, Debug)]
pub struct RiskOrderCheck {
    pub side: OrderSide,
    pub quantity: Decimal,
    pub reference_price: Option<Decimal>,
    pub current_net_position: Decimal,
    pub is_reduce_only: bool,
    /// `true` when `quantity` is denominated in quote currency (e.g. Polymarket `pUSD` market
    /// buys) rather than base asset / outcome shares.
    pub is_quote_quantity: bool,
    pub ts_now_ns: u64,
    pub total_pnl_usdt: Option<Decimal>,
}

/// Point-in-time snapshot of platform risk guard state.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PlatformRiskSnapshot {
    pub strategy_paused: bool,
    pub kill_switch_tripped: bool,
    pub denials_count: u64,
    pub last_denial_reason: Option<String>,
}

/// Pure, deterministic platform hard risk guard state machine.
#[derive(Clone, Debug)]
pub struct PlatformRiskGuard {
    limits: PlatformRiskLimits,
    paused: bool,
    kill_switch_tripped: bool,
    order_timestamps_ns: VecDeque<u64>,
    last_prices: BTreeMap<String, Decimal>,
    denied_order_ids: HashSet<ClientOrderId>,
    denials_count: u64,
    last_denial_reason: Option<String>,
}

impl PlatformRiskGuard {
    #[must_use]
    pub fn new(limits: PlatformRiskLimits) -> Self {
        Self {
            limits,
            paused: false,
            kill_switch_tripped: false,
            order_timestamps_ns: VecDeque::new(),
            last_prices: BTreeMap::new(),
            denied_order_ids: HashSet::new(),
            denials_count: 0,
            last_denial_reason: None,
        }
    }

    pub fn set_paused(&mut self, paused: bool) {
        self.paused = paused;
    }

    /// Resumes new order submission unless the daily-loss kill switch is latched.
    pub fn try_resume(&mut self) -> Result<(), &'static str> {
        if self.kill_switch_tripped {
            return Err(
                "cannot resume while daily-loss kill switch is active; start a new run generation",
            );
        }
        self.paused = false;
        Ok(())
    }

    /// Records the latest positive reference price for `instrument_id` (from quote mid / bar close
    /// / trade) so market orders always have a deterministic notional estimate.
    pub fn record_market_price(&mut self, instrument_id: &str, price: Decimal) {
        if price > Decimal::ZERO {
            self.last_prices.insert(instrument_id.to_owned(), price);
        }
    }

    #[must_use]
    pub fn last_price(&self, instrument_id: &str) -> Option<Decimal> {
        self.last_prices.get(instrument_id).copied()
    }

    /// Evaluates current cumulative daily PnL (realized + unrealized in USDT) against
    /// `max_daily_loss_usdt`. Latches the soft kill switch when `total_pnl_usdt <= -limit`.
    pub fn evaluate_daily_pnl(&mut self, total_pnl_usdt: Decimal) -> bool {
        if let Some(limit) = self.limits.max_daily_loss_usdt
            && total_pnl_usdt <= -limit
        {
            self.kill_switch_tripped = true;
        }
        self.kill_switch_tripped
    }

    /// Evaluates a candidate order submission against all configured platform hard risk rules.
    ///
    /// Explicit `reduce_only` orders are unconditionally exempt. Orders that strictly reduce an
    /// existing net position without crossing zero (including Polymarket Cash sells where
    /// `reduce_only = true` is disallowed by the venue) are also exempt from Pause, Daily-Loss
    /// Kill Switch, direction, and opening notional caps so stop-losses and expiry flattens are
    /// never trapped; during normal operation they still count against `max_orders_per_minute`.
    pub fn check_order(&mut self, check: RiskOrderCheck) -> Result<(), RiskDenial> {
        if let Some(total_pnl) = check.total_pnl_usdt {
            let _ = self.evaluate_daily_pnl(total_pnl);
        }

        if check.is_reduce_only {
            return Ok(());
        }

        let abs_qty = check.quantity.abs();
        let ref_px = check.reference_price.filter(|&px| px > Decimal::ZERO);
        let base_qty = if check.is_quote_quantity {
            ref_px.map(|px| abs_qty / px)
        } else {
            Some(abs_qty)
        };
        let order_notional = if check.is_quote_quantity {
            Some(abs_qty)
        } else {
            ref_px.map(|px| abs_qty * px)
        };

        let is_position_reducing = match base_qty {
            Some(qty) if qty > Decimal::ZERO => match check.side {
                OrderSide::Sell => {
                    check.current_net_position > Decimal::ZERO && qty <= check.current_net_position
                }
                OrderSide::Buy => {
                    check.current_net_position < Decimal::ZERO
                        && qty <= check.current_net_position.abs()
                }
            },
            _ => false,
        };

        if is_position_reducing {
            if self.paused || self.kill_switch_tripped {
                return Ok(());
            }
            return self.check_rate_limit(check.ts_now_ns);
        }

        if self.paused {
            return self.deny(RiskDenial::StrategyPaused);
        }

        if self.kill_switch_tripped {
            return self.deny(RiskDenial::DailyLossKillSwitch);
        }

        let projected_net = base_qty.map(|qty| {
            let signed_qty = match check.side {
                OrderSide::Buy => qty,
                OrderSide::Sell => -qty,
            };
            check.current_net_position + signed_qty
        });

        match self.limits.allowed_sides {
            AllowedSides::Both => {}
            AllowedSides::LongOnly => {
                let violates = match projected_net {
                    Some(net) => net < Decimal::ZERO,
                    None => check.side == OrderSide::Sell,
                };
                if violates {
                    return self.deny(RiskDenial::SideNotAllowed);
                }
            }
            AllowedSides::ShortOnly => {
                let violates = match projected_net {
                    Some(net) => net > Decimal::ZERO,
                    None => check.side == OrderSide::Buy,
                };
                if violates {
                    return self.deny(RiskDenial::SideNotAllowed);
                }
            }
        }

        if let Some(max_order_notional) = self.limits.max_order_notional_usdt
            && let Some(notional) = order_notional
            && notional > max_order_notional
        {
            return self.deny(RiskDenial::MaxOrderNotionalExceeded);
        }

        if let Some(max_pos_notional) = self.limits.max_position_notional_usdt {
            if let (Some(px), Some(net)) = (ref_px, projected_net) {
                if net.abs() > check.current_net_position.abs() {
                    let projected_notional = net.abs() * px;
                    if projected_notional > max_pos_notional {
                        return self.deny(RiskDenial::MaxPositionNotionalExceeded);
                    }
                }
            } else if check.is_quote_quantity && abs_qty > max_pos_notional {
                return self.deny(RiskDenial::MaxPositionNotionalExceeded);
            }
        }

        self.check_rate_limit(check.ts_now_ns)
    }

    fn check_rate_limit(&mut self, ts_now_ns: u64) -> Result<(), RiskDenial> {
        if let Some(max_per_min) = self.limits.max_orders_per_minute {
            let cutoff = ts_now_ns.saturating_sub(RATE_LIMIT_WINDOW_NS);
            while self
                .order_timestamps_ns
                .front()
                .is_some_and(|&ts| ts < cutoff)
            {
                self.order_timestamps_ns.pop_front();
            }
            if self.order_timestamps_ns.len() >= max_per_min as usize {
                return self.deny(RiskDenial::RateLimitExceeded);
            }
            self.order_timestamps_ns.push_back(ts_now_ns);
        }
        Ok(())
    }

    #[must_use]
    pub fn snapshot(&self) -> PlatformRiskSnapshot {
        PlatformRiskSnapshot {
            strategy_paused: self.paused,
            kill_switch_tripped: self.kill_switch_tripped,
            denials_count: self.denials_count,
            last_denial_reason: self.last_denial_reason.clone(),
        }
    }

    fn deny(&mut self, denial: RiskDenial) -> Result<(), RiskDenial> {
        self.denials_count = self.denials_count.saturating_add(1);
        self.last_denial_reason = Some(denial.reason_code().to_owned());
        Err(denial)
    }
}

/// Thread-safe handle sharing one [`PlatformRiskGuard`] across the Nautilus event loop and
/// runtime/telemetry observers.
#[derive(Clone, Debug)]
pub struct SharedRiskGuard {
    inner: Arc<Mutex<PlatformRiskGuard>>,
}

impl SharedRiskGuard {
    #[must_use]
    pub fn new(limits: PlatformRiskLimits) -> Self {
        Self {
            inner: Arc::new(Mutex::new(PlatformRiskGuard::new(limits))),
        }
    }

    #[must_use]
    pub fn unrestricted() -> Self {
        Self::new(PlatformRiskLimits::default())
    }

    pub fn set_paused(&self, paused: bool) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.set_paused(paused);
        }
    }

    pub fn try_resume(&self) -> Result<(), &'static str> {
        self.inner
            .lock()
            .map_err(|_| "risk guard lock poisoned")?
            .try_resume()
    }

    pub fn record_market_price(&self, instrument_id: &str, price: Decimal) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.record_market_price(instrument_id, price);
        }
    }

    #[must_use]
    pub fn last_price(&self, instrument_id: &str) -> Option<Decimal> {
        self.inner
            .lock()
            .ok()
            .and_then(|guard| guard.last_price(instrument_id))
    }

    pub fn evaluate_daily_pnl(&self, total_pnl_usdt: Decimal) -> bool {
        self.inner
            .lock()
            .map(|mut guard| guard.evaluate_daily_pnl(total_pnl_usdt))
            .unwrap_or(false)
    }

    pub fn mark_order_denied(&self, client_order_id: ClientOrderId) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.denied_order_ids.insert(client_order_id);
        }
    }

    #[must_use]
    pub fn is_order_denied(&self, client_order_id: &ClientOrderId) -> bool {
        self.inner
            .lock()
            .map(|guard| guard.denied_order_ids.contains(client_order_id))
            .unwrap_or(false)
    }

    pub fn check_order(&self, check: RiskOrderCheck) -> Result<(), RiskDenial> {
        self.inner
            .lock()
            .map_err(|_| RiskDenial::StrategyPaused)?
            .check_order(check)
    }

    #[must_use]
    pub fn snapshot(&self) -> PlatformRiskSnapshot {
        self.inner
            .lock()
            .map(|guard| guard.snapshot())
            .unwrap_or_default()
    }
}

/// Installs MountainSea's platform hard risk interceptor at
/// `MessagingSwitchboard::risk_engine_queue_execute()`.
///
/// Every strategy (`NautilusSharedStrategy` and all native custom strategies) routes `SubmitOrder`
/// and `SubmitOrderList` through this endpoint before reaching Nautilus's `RiskEngine`. Allowed
/// commands forward unchanged; denied orders emit native `OrderEventAny::Denied` without
/// re-entrant strategy borrows.
pub(crate) fn install_risk_interceptor(
    guard: SharedRiskGuard,
    cache: Rc<RefCell<Cache>>,
    portfolio: Rc<RefCell<Portfolio>>,
    clock: Rc<RefCell<dyn Clock>>,
) {
    msgbus::register_trading_command_endpoint(
        MessagingSwitchboard::risk_engine_queue_execute(),
        TypedIntoHandler::from(move |cmd: TradingCommand| match cmd {
            TradingCommand::SubmitOrder(submit) => {
                if let Some(denial) =
                    evaluate_submit_order(&guard, &cache, &portfolio, &clock, &submit)
                {
                    guard.mark_order_denied(submit.client_order_id);
                    log::warn!(
                        "PlatformRiskGuard denied SubmitOrder {} ({}): {}",
                        submit.client_order_id,
                        submit.instrument_id,
                        denial
                    );
                    dispatch_order_denied(
                        submit.trader_id,
                        submit.strategy_id,
                        submit.instrument_id,
                        submit.client_order_id,
                        denial.reason_code(),
                        &clock,
                    );
                } else {
                    forward_to_risk_engine(TradingCommand::SubmitOrder(submit));
                }
            }
            TradingCommand::SubmitOrderList(submit_list) => {
                if let Some(denial) =
                    evaluate_submit_order_list(&guard, &cache, &portfolio, &clock, &submit_list)
                {
                    log::warn!(
                        "PlatformRiskGuard denied SubmitOrderList {} ({}): {}",
                        submit_list.order_list.id,
                        submit_list.instrument_id,
                        denial
                    );
                    for client_order_id in &submit_list.order_list.client_order_ids {
                        guard.mark_order_denied(*client_order_id);
                        dispatch_order_denied(
                            submit_list.trader_id,
                            submit_list.strategy_id,
                            submit_list.instrument_id,
                            *client_order_id,
                            denial.reason_code(),
                            &clock,
                        );
                    }
                } else {
                    forward_to_risk_engine(TradingCommand::SubmitOrderList(submit_list));
                }
            }
            other => forward_to_risk_engine(other),
        }),
    );
}

/// Restores Nautilus's default forwarding handler at
/// `MessagingSwitchboard::risk_engine_queue_execute()` during strategy disposal.
pub(crate) fn restore_default_risk_endpoint() {
    msgbus::register_trading_command_endpoint(
        MessagingSwitchboard::risk_engine_queue_execute(),
        TypedIntoHandler::from(forward_to_risk_engine),
    );
}

fn forward_to_risk_engine(cmd: TradingCommand) {
    if let Some(sender) = try_get_trading_cmd_sender() {
        sender.execute(TradingCommandMessage::new(
            MessagingSwitchboard::risk_engine_execute(),
            cmd,
        ));
    } else {
        msgbus::send_trading_command(MessagingSwitchboard::risk_engine_execute(), cmd);
    }
}

fn dispatch_order_denied(
    trader_id: TraderId,
    strategy_id: StrategyId,
    instrument_id: InstrumentId,
    client_order_id: ClientOrderId,
    reason: &str,
    clock: &Rc<RefCell<dyn Clock>>,
) {
    let ts_now = clock.borrow().timestamp_ns();
    let denied = OrderEventAny::Denied(OrderDenied::new(
        trader_id,
        strategy_id,
        instrument_id,
        client_order_id,
        reason.into(),
        UUID4::new(),
        ts_now,
        ts_now,
    ));

    #[cfg(feature = "paper-live-node")]
    if let Some(sender) = nautilus_common::live::runner::try_get_exec_event_sender() {
        let _ = sender.send(nautilus_common::messages::ExecutionEvent::Order(denied));
        return;
    }

    msgbus::send_order_event(MessagingSwitchboard::exec_engine_process(), denied);
}

fn evaluate_submit_order(
    guard: &SharedRiskGuard,
    cache: &Rc<RefCell<Cache>>,
    portfolio: &Rc<RefCell<Portfolio>>,
    clock: &Rc<RefCell<dyn Clock>>,
    submit: &SubmitOrder,
) -> Option<RiskDenial> {
    let order = {
        let cache_ref = cache.borrow();
        cache_ref
            .order(&submit.client_order_id)
            .map(|order| (*order).clone())
    }?;
    evaluate_order_against_guard(guard, cache, portfolio, clock, &order)
}

fn evaluate_submit_order_list(
    guard: &SharedRiskGuard,
    cache: &Rc<RefCell<Cache>>,
    portfolio: &Rc<RefCell<Portfolio>>,
    clock: &Rc<RefCell<dyn Clock>>,
    submit_list: &SubmitOrderList,
) -> Option<RiskDenial> {
    let orders: Vec<OrderAny> = {
        let cache_ref = cache.borrow();
        submit_list
            .order_list
            .client_order_ids
            .iter()
            .filter_map(|id| cache_ref.order(id).map(|order| (*order).clone()))
            .collect()
    };
    for order in &orders {
        if let Some(denial) = evaluate_order_against_guard(guard, cache, portfolio, clock, order) {
            return Some(denial);
        }
    }
    None
}

fn evaluate_order_against_guard(
    guard: &SharedRiskGuard,
    cache: &Rc<RefCell<Cache>>,
    portfolio: &Rc<RefCell<Portfolio>>,
    clock: &Rc<RefCell<dyn Clock>>,
    order: &OrderAny,
) -> Option<RiskDenial> {
    let instrument_id = order.instrument_id();
    let side = order.order_side();
    let quantity = Decimal::from_str(&order.quantity().to_string()).unwrap_or(Decimal::ZERO);
    let reference_price = resolve_reference_price(guard, cache, order);
    let (net_pos, total_pnl_usdt) = {
        let mut pf = portfolio.borrow_mut();
        let net_pos = pf.net_position(&instrument_id);
        let total_pnl = extract_usd_total_pnl(&mut pf, instrument_id.venue);
        (net_pos, total_pnl)
    };
    let same_side_pending = active_same_side_leaves_qty(
        cache,
        guard,
        &instrument_id,
        side,
        order.client_order_id(),
        reference_price,
    );
    let effective_net_position = match side {
        OrderSide::Buy => net_pos + same_side_pending,
        OrderSide::Sell => net_pos - same_side_pending,
    };
    let ts_now_ns = clock.borrow().timestamp_ns().as_u64();

    guard
        .check_order(RiskOrderCheck {
            side,
            quantity,
            reference_price,
            current_net_position: effective_net_position,
            is_reduce_only: order.is_reduce_only(),
            is_quote_quantity: order.is_quote_quantity(),
            ts_now_ns,
            total_pnl_usdt,
        })
        .err()
}

fn active_same_side_leaves_qty(
    cache: &Rc<RefCell<Cache>>,
    guard: &SharedRiskGuard,
    instrument_id: &InstrumentId,
    side: OrderSide,
    exclude_order_id: ClientOrderId,
    reference_price: Option<Decimal>,
) -> Decimal {
    let cache_ref = cache.borrow();
    let mut seen = HashSet::new();
    let mut total = Decimal::ZERO;
    for candidate in cache_ref
        .orders_open_refs(None, Some(instrument_id), None, None, Some(side))
        .into_iter()
        .chain(cache_ref.orders_inflight_refs(None, Some(instrument_id), None, None, Some(side)))
        .chain(cache_ref.orders_active_local_refs(
            None,
            Some(instrument_id),
            None,
            None,
            Some(side),
        ))
    {
        let cid = candidate.client_order_id();
        if cid == exclude_order_id || !seen.insert(cid) {
            continue;
        }
        if candidate.is_closed() || guard.is_order_denied(&cid) {
            continue;
        }
        let raw_leaves =
            Decimal::from_str(&candidate.leaves_qty().to_string()).unwrap_or(Decimal::ZERO);
        let leaves = if candidate.is_quote_quantity() {
            match reference_price {
                Some(px) if px > Decimal::ZERO => raw_leaves / px,
                _ => raw_leaves,
            }
        } else {
            raw_leaves
        };
        if leaves > Decimal::ZERO {
            total += leaves;
        }
    }
    total
}

fn resolve_reference_price(
    guard: &SharedRiskGuard,
    cache: &Rc<RefCell<Cache>>,
    order: &OrderAny,
) -> Option<Decimal> {
    if let Some(px) = order.price()
        && let Ok(dec) = Decimal::from_str(&px.to_string())
        && dec > Decimal::ZERO
    {
        return Some(dec);
    }
    if let Some(px) = order.trigger_price()
        && let Ok(dec) = Decimal::from_str(&px.to_string())
        && dec > Decimal::ZERO
    {
        return Some(dec);
    }
    let instrument_id = order.instrument_id();
    if let Some(quote) = cache.borrow().quote(&instrument_id) {
        let bid = Decimal::from_str(&quote.bid_price.to_string()).ok();
        let ask = Decimal::from_str(&quote.ask_price.to_string()).ok();
        if let (Some(b), Some(a)) = (bid, ask) {
            let mid = (b + a) / Decimal::from(2);
            if mid > Decimal::ZERO {
                return Some(mid);
            }
        }
    }
    guard.last_price(&instrument_id.to_string())
}

pub(crate) fn extract_usd_total_pnl(
    portfolio: &mut Portfolio,
    venue: nautilus_model::identifiers::Venue,
) -> Option<Decimal> {
    let pnls = portfolio.total_pnls(&venue, None, None)?;
    for (currency, money) in pnls {
        if matches!(currency.code.as_str(), "USDT" | "pUSD" | "USDC" | "USD") {
            return Some(money.as_decimal());
        }
    }
    None
}

// =================================================================================================
// Paper Runtime Control Channel (`Pause` / `Resume` / `CancelOpenOrders` / `FlattenPositions`)
// =================================================================================================

#[cfg(feature = "paper-live-node")]
mod runtime_control {
    use std::{
        cell::RefCell,
        collections::{HashSet, VecDeque},
        fmt,
        rc::Rc,
        sync::{Arc, Mutex},
    };

    use nautilus_model::identifiers::InstrumentId;

    use super::{PlatformRiskSnapshot, SharedRiskGuard};

    /// Runtime control command kinds executable against an active Paper strategy.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum RuntimeControlCommandKind {
        PauseStrategy,
        ResumeStrategy,
        CancelOpenOrders,
        FlattenPositions,
        FlattenUnhedged,
    }

    impl RuntimeControlCommandKind {
        #[must_use]
        pub const fn as_str(self) -> &'static str {
            match self {
                Self::PauseStrategy => "pause_strategy",
                Self::ResumeStrategy => "resume_strategy",
                Self::CancelOpenOrders => "cancel_open_orders",
                Self::FlattenPositions => "flatten_positions",
                Self::FlattenUnhedged => "flatten_unhedged",
            }
        }
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    pub struct QueuedRuntimeCommand {
        pub command_id: String,
        pub kind: RuntimeControlCommandKind,
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    pub struct CompletedRuntimeCommand {
        pub command_id: String,
        pub kind: RuntimeControlCommandKind,
        pub succeeded: bool,
        pub detail: String,
    }

    #[derive(Debug, Default)]
    struct RuntimeControlQueue {
        seen_ids: HashSet<String>,
        pending: VecDeque<QueuedRuntimeCommand>,
        completed: VecDeque<CompletedRuntimeCommand>,
    }

    /// Thread-safe handle bridging external control-plane pollers/tests with the single-threaded
    /// Nautilus `LiveNode` event loop.
    #[derive(Clone, Debug)]
    pub struct RuntimeControlHandle {
        risk_guard: SharedRiskGuard,
        queue: Arc<Mutex<RuntimeControlQueue>>,
    }

    impl RuntimeControlHandle {
        #[must_use]
        pub fn new(risk_guard: SharedRiskGuard) -> Self {
            Self {
                risk_guard,
                queue: Arc::new(Mutex::new(RuntimeControlQueue::default())),
            }
        }

        /// Enqueues a runtime control command by unique `command_id`. Duplicate IDs are ignored.
        pub fn enqueue(&self, command_id: String, kind: RuntimeControlCommandKind) -> bool {
            let Ok(mut guard) = self.queue.lock() else {
                return false;
            };
            if !guard.seen_ids.insert(command_id.clone()) {
                return false;
            }
            guard
                .pending
                .push_back(QueuedRuntimeCommand { command_id, kind });
            true
        }

        /// Drains all pending commands for synchronous execution on the Nautilus event-loop thread.
        #[must_use]
        pub fn drain_pending(&self) -> Vec<QueuedRuntimeCommand> {
            self.queue
                .lock()
                .map(|mut guard| guard.pending.drain(..).collect())
                .unwrap_or_default()
        }

        /// Records a completed command outcome from the Nautilus event-loop thread.
        pub fn record_outcome(&self, outcome: CompletedRuntimeCommand) {
            if let Ok(mut guard) = self.queue.lock() {
                guard.completed.push_back(outcome);
            }
        }

        /// Drains completed outcomes for acknowledgement back to the control plane.
        #[must_use]
        pub fn drain_outcomes(&self) -> Vec<CompletedRuntimeCommand> {
            self.queue
                .lock()
                .map(|mut guard| guard.completed.drain(..).collect())
                .unwrap_or_default()
        }

        #[must_use]
        pub fn risk_guard(&self) -> &SharedRiskGuard {
            &self.risk_guard
        }

        #[must_use]
        pub fn risk_snapshot(&self) -> PlatformRiskSnapshot {
            self.risk_guard.snapshot()
        }
    }

    pub(crate) type StrategyActionFn = Box<dyn Fn(&[InstrumentId]) -> anyhow::Result<usize>>;

    /// Type-erased native strategy cancel/flatten closures populated at concrete registration time
    /// inside `LiveNodeStrategyRegistrar::register_strategy<T>` so `MountainSeaRuntimeObserver`
    /// can invoke `T::cancel_all_orders`, `T::close_all_positions`, and paired-safe unhedged
    /// flatten directly on the target concrete strategy without any strategy-side boilerplate.
    #[derive(Clone, Default)]
    pub struct TargetStrategyActions {
        cancel_fn: Rc<RefCell<Option<StrategyActionFn>>>,
        flatten_fn: Rc<RefCell<Option<StrategyActionFn>>>,
        flatten_unhedged_fn: Rc<RefCell<Option<StrategyActionFn>>>,
    }

    impl fmt::Debug for TargetStrategyActions {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct(stringify!(TargetStrategyActions))
                .field("cancel_installed", &self.cancel_fn.borrow().is_some())
                .field("flatten_installed", &self.flatten_fn.borrow().is_some())
                .field(
                    "flatten_unhedged_installed",
                    &self.flatten_unhedged_fn.borrow().is_some(),
                )
                .finish()
        }
    }

    impl TargetStrategyActions {
        #[must_use]
        pub fn new() -> Self {
            Self::default()
        }

        pub fn install(
            &self,
            cancel_fn: StrategyActionFn,
            flatten_fn: StrategyActionFn,
            flatten_unhedged_fn: StrategyActionFn,
        ) {
            *self.cancel_fn.borrow_mut() = Some(cancel_fn);
            *self.flatten_fn.borrow_mut() = Some(flatten_fn);
            *self.flatten_unhedged_fn.borrow_mut() = Some(flatten_unhedged_fn);
        }

        pub fn cancel_open_orders(&self, instruments: &[InstrumentId]) -> anyhow::Result<usize> {
            let guard = self.cancel_fn.borrow();
            let Some(ref func) = *guard else {
                anyhow::bail!("target strategy cancel action is not installed");
            };
            func(instruments)
        }

        pub fn flatten_positions(&self, instruments: &[InstrumentId]) -> anyhow::Result<usize> {
            let guard = self.flatten_fn.borrow();
            let Some(ref func) = *guard else {
                anyhow::bail!("target strategy flatten action is not installed");
            };
            func(instruments)
        }

        pub fn flatten_unhedged(&self, instruments: &[InstrumentId]) -> anyhow::Result<usize> {
            let guard = self.flatten_unhedged_fn.borrow();
            let Some(ref func) = *guard else {
                anyhow::bail!("target strategy flatten_unhedged action is not installed");
            };
            func(instruments)
        }
    }
}

#[cfg(feature = "paper-live-node")]
pub use runtime_control::{
    CompletedRuntimeCommand, QueuedRuntimeCommand, RuntimeControlCommandKind, RuntimeControlHandle,
    TargetStrategyActions,
};

#[cfg(test)]
mod tests {
    use super::*;

    fn dec(s: &str) -> Decimal {
        Decimal::from_str(s).unwrap()
    }

    fn base_check(
        side: OrderSide,
        qty: &str,
        px: &str,
        net_pos: &str,
        ts_sec: u64,
    ) -> RiskOrderCheck {
        RiskOrderCheck {
            side,
            quantity: dec(qty),
            reference_price: Some(dec(px)),
            current_net_position: dec(net_pos),
            is_reduce_only: false,
            is_quote_quantity: false,
            ts_now_ns: ts_sec * 1_000_000_000,
            total_pnl_usdt: Some(Decimal::ZERO),
        }
    }

    #[test]
    fn enforces_max_order_notional_and_max_position_notional() {
        let mut guard = PlatformRiskGuard::new(PlatformRiskLimits {
            max_order_notional_usdt: Some(dec("600.00")),
            max_position_notional_usdt: Some(dec("900.00")),
            ..Default::default()
        });

        // 0.010 * 50_000 = 500 <= 600 -> allowed.
        assert_eq!(
            guard.check_order(base_check(OrderSide::Buy, "0.010", "50000", "0", 1)),
            Ok(())
        );
        // 0.020 * 50_000 = 1000 > 600 -> denied (order notional).
        assert_eq!(
            guard.check_order(base_check(OrderSide::Buy, "0.020", "50000", "0", 2)),
            Err(RiskDenial::MaxOrderNotionalExceeded)
        );
        // Holding +0.010, adding +0.010 -> projected 0.020 * 50_000 = 1000 > 900 -> denied (position notional).
        assert_eq!(
            guard.check_order(base_check(OrderSide::Buy, "0.010", "50000", "0.010", 3)),
            Err(RiskDenial::MaxPositionNotionalExceeded)
        );
        // Holding +0.010, selling 0.010 reduces exposure to 0 -> allowed!
        assert_eq!(
            guard.check_order(base_check(OrderSide::Sell, "0.010", "50000", "0.010", 4)),
            Ok(())
        );
    }

    #[test]
    fn enforces_allowed_sides_and_rate_limit_rolling_window() {
        let mut guard = PlatformRiskGuard::new(PlatformRiskLimits {
            allowed_sides: AllowedSides::LongOnly,
            max_orders_per_minute: Some(2),
            ..Default::default()
        });

        // Short open from flat denied under long_only.
        assert_eq!(
            guard.check_order(base_check(OrderSide::Sell, "0.010", "50000", "0", 10)),
            Err(RiskDenial::SideNotAllowed)
        );
        // Long open allowed (#1 in window).
        assert_eq!(
            guard.check_order(base_check(OrderSide::Buy, "0.010", "50000", "0", 11)),
            Ok(())
        );
        // Selling 0.010 from +0.010 (to flat 0) is allowed under long_only (#2 in window).
        assert_eq!(
            guard.check_order(base_check(OrderSide::Sell, "0.010", "50000", "0.010", 20)),
            Ok(())
        );
        // Third order within 60s window -> rate limit denied!
        assert_eq!(
            guard.check_order(base_check(OrderSide::Buy, "0.010", "50000", "0", 30)),
            Err(RiskDenial::RateLimitExceeded)
        );
        // After 60s elapses past t=11 (t=72 -> cutoff=12), #1 expires -> allowed!
        assert_eq!(
            guard.check_order(base_check(OrderSide::Buy, "0.010", "50000", "0", 72)),
            Ok(())
        );
    }

    #[test]
    fn enforces_pause_daily_loss_kill_switch_and_reduce_only_exemption() {
        let mut guard = PlatformRiskGuard::new(PlatformRiskLimits {
            max_daily_loss_usdt: Some(dec("100.00")),
            allowed_sides: AllowedSides::LongOnly,
            ..Default::default()
        });

        // Pause blocks new opening orders, allows reduce_only exits.
        guard.set_paused(true);
        assert_eq!(
            guard.check_order(base_check(OrderSide::Buy, "0.010", "50000", "0", 1)),
            Err(RiskDenial::StrategyPaused)
        );
        let mut reduce_close = base_check(OrderSide::Sell, "0.010", "50000", "0.010", 2);
        reduce_close.is_reduce_only = true;
        assert_eq!(guard.check_order(reduce_close.clone()), Ok(()));

        // Resume succeeds while kill switch is not tripped.
        assert_eq!(guard.try_resume(), Ok(()));
        assert_eq!(
            guard.check_order(base_check(OrderSide::Buy, "0.010", "50000", "0", 3)),
            Ok(())
        );

        // Daily PnL drops to -100.00 -> trips soft kill switch!
        let mut loss_check = base_check(OrderSide::Buy, "0.010", "50000", "0", 4);
        loss_check.total_pnl_usdt = Some(dec("-100.00"));
        assert_eq!(
            guard.check_order(loss_check),
            Err(RiskDenial::DailyLossKillSwitch)
        );
        assert!(guard.snapshot().kill_switch_tripped);

        // Resume is refused once daily-loss kill switch has latched.
        assert!(guard.try_resume().is_err());

        // Even after PnL recovers, kill switch stays latched for this generation; reduce_only
        // closing orders still pass!
        assert_eq!(
            guard.check_order(base_check(OrderSide::Buy, "0.010", "50000", "0", 5)),
            Err(RiskDenial::DailyLossKillSwitch)
        );
        assert_eq!(guard.check_order(reduce_close), Ok(()));
        assert_eq!(guard.snapshot().denials_count, 3);
    }

    #[test]
    fn polymarket_non_reduce_only_sells_bypass_pause_kill_switch_and_order_cap_without_flipping_short()
     {
        let mut guard = PlatformRiskGuard::new(PlatformRiskLimits {
            max_order_notional_usdt: Some(dec("25.00")),
            max_position_notional_usdt: Some(dec("100.00")),
            max_daily_loss_usdt: Some(dec("20.00")),
            max_orders_per_minute: Some(2),
            allowed_sides: AllowedSides::LongOnly,
        });

        // During normal running, flattening 200 shares @ 0.50 ($100 > $25 order cap) with
        // `reduce_only = false` (Polymarket Cash rule) is allowed because it strictly reduces long.
        assert_eq!(
            guard.check_order(base_check(OrderSide::Sell, "200", "0.50", "200", 1)),
            Ok(())
        );

        // Overselling 205 shares from +200 would flip short -> must NOT get exit exemption.
        assert_eq!(
            guard.check_order(base_check(OrderSide::Sell, "205", "0.50", "200", 2)),
            Err(RiskDenial::SideNotAllowed)
        );

        // Under Pause, strictly risk-reducing sell passes even with `reduce_only = false`, while
        // overselling or new buys remain blocked.
        guard.set_paused(true);
        assert_eq!(
            guard.check_order(base_check(OrderSide::Sell, "50", "0.40", "100", 3)),
            Ok(())
        );
        assert_eq!(
            guard.check_order(base_check(OrderSide::Sell, "101", "0.40", "100", 4)),
            Err(RiskDenial::StrategyPaused)
        );
        assert_eq!(
            guard.check_order(base_check(OrderSide::Buy, "10", "0.40", "100", 5)),
            Err(RiskDenial::StrategyPaused)
        );

        // Under Daily-Loss Kill-Switch (even after rate-limit window filled), risk-reducing sell
        // still passes while new buys are denied.
        assert_eq!(guard.try_resume(), Ok(()));
        let mut trip = base_check(OrderSide::Buy, "10", "0.40", "0", 6);
        trip.total_pnl_usdt = Some(dec("-25.00"));
        assert_eq!(
            guard.check_order(trip),
            Err(RiskDenial::DailyLossKillSwitch)
        );
        assert!(guard.snapshot().kill_switch_tripped);
        assert_eq!(
            guard.check_order(base_check(OrderSide::Sell, "100", "0.35", "100", 7)),
            Ok(())
        );
        assert_eq!(
            guard.check_order(base_check(OrderSide::Sell, "105", "0.35", "100", 8)),
            Err(RiskDenial::DailyLossKillSwitch)
        );
    }

    #[test]
    fn quote_quantity_orders_enforce_exact_usd_order_and_position_notional_limits() {
        let mut guard = PlatformRiskGuard::new(PlatformRiskLimits {
            max_order_notional_usdt: Some(dec("25.00")),
            max_position_notional_usdt: Some(dec("60.00")),
            allowed_sides: AllowedSides::LongOnly,
            ..Default::default()
        });

        let quote_buy = |usd: &str, px: Option<&str>, net_shares: &str, ts: u64| RiskOrderCheck {
            side: OrderSide::Buy,
            quantity: dec(usd),
            reference_price: px.map(dec),
            current_net_position: dec(net_shares),
            is_reduce_only: false,
            is_quote_quantity: true,
            ts_now_ns: ts * 1_000_000_000,
            total_pnl_usdt: Some(Decimal::ZERO),
        };

        // $30 pUSD market buy @ 0.40 must NOT be underestimated as 30 * 0.40 = $12; denied > $25!
        assert_eq!(
            guard.check_order(quote_buy("30.00", Some("0.40"), "0", 1)),
            Err(RiskDenial::MaxOrderNotionalExceeded)
        );
        // Even without reference price, $30 quote_quantity order exceeds $25 order cap.
        assert_eq!(
            guard.check_order(quote_buy("30.00", None, "0", 2)),
            Err(RiskDenial::MaxOrderNotionalExceeded)
        );
        // Holding 100 shares @ 0.40 ($40 notional) + $25 pUSD buy = $65 > $60 position cap!
        assert_eq!(
            guard.check_order(quote_buy("25.00", Some("0.40"), "100", 3)),
            Err(RiskDenial::MaxPositionNotionalExceeded)
        );
        // Holding 100 shares @ 0.40 ($40 notional) + $20 pUSD buy = $60 <= $60 -> allowed!
        assert_eq!(
            guard.check_order(quote_buy("20.00", Some("0.40"), "100", 4)),
            Ok(())
        );
    }
}
