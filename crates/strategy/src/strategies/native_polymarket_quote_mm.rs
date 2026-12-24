//! Native Nautilus Polymarket prediction-market strategy template (`native.polymarket-quote-mm@1.0.0`).
//!
//! Designed specifically for Polymarket binary-outcome (`BinaryOption`, Cash `pUSD`) markets:
//! - Trades probability-priced shares strictly within `(0.001..=0.999)` with configurable
//!   spread filter, entry probability band, take-profit, and stop-loss thresholds.
//! - Enforces Polymarket's minimum share size (default `5` shares), Cash-account long-only
//!   inventory bounds (never naked-shorts), and never emits `reduce_only = true` (which upstream
//!   `PolymarketOrderBuilder` rejects).
//! - Supports `LimitGtc` / `LimitIoc` / `MarketIoc` entry orders (with optional `quote_quantity`
//!   pUSD budget for Live Polymarket market buys) and `TimeInForce::Ioc` exits.
//! - Supports near-expiry automatic order cancellation and inventory flattening
//!   (`expiry_guard_secs`), plus optional dynamic discovery (`allow_dynamic_instruments = true`)
//!   for rolling short-duration Up/Down markets via `on_instrument`.
//! - Consumes `QuoteTick` and/or `OrderBookDeltas` (`BookType::L2_MBP`) seamlessly across
//!   `BacktestEngine`, `BacktestNode`, Paper/Sandbox `LiveNode`, and Mainnet Live `LiveNode`.

use std::str::FromStr;

use mountainsea_core::{Product, RunId, RunSpec, StrategyRef, TradingProfile, Venue};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{Strategy, StrategyDescriptor, StrategyError};

pub const NATIVE_POLYMARKET_QUOTE_MM_KEY: &str = "native.polymarket-quote-mm";
pub const NATIVE_POLYMARKET_QUOTE_MM_VERSION: &str = "1.0.0";

/// Order execution style for opening/adding Polymarket binary-outcome share inventory.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolymarketEntryOrderType {
    /// Limit BUY at best ask with `TimeInForce::Gtc` (deterministic across Backtest, Sandbox, and Live).
    #[default]
    LimitGtc,
    /// Limit BUY at best ask with `TimeInForce::Ioc`.
    LimitIoc,
    /// Market BUY with `TimeInForce::Ioc` (optionally using `quote_quantity = true` pUSD budget).
    MarketIoc,
}

fn default_min_order_shares() -> String {
    "5".to_owned()
}

fn default_max_spread() -> String {
    "0.05".to_owned()
}

const fn default_expiry_guard_secs() -> u64 {
    300
}

const fn default_true() -> bool {
    true
}

/// Version 1 parameter schema for `native.polymarket-quote-mm@1.0.0` (zero Nautilus dependencies).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolymarketQuoteMmParameters {
    /// Minimum ask probability required to enter (strictly in `(stop_loss, entry_max)`).
    pub entry_min_probability: String,
    /// Maximum ask probability allowed to enter (strictly in `(entry_min, take_profit)`).
    pub entry_max_probability: String,
    /// Bid probability threshold at which held shares are sold for take-profit.
    pub take_profit_probability: String,
    /// Bid probability threshold at which held shares are sold for stop-loss.
    pub stop_loss_probability: String,
    /// Maximum allowed top-of-book `ask - bid` spread for new entries (default `"0.05"`).
    #[serde(default = "default_max_spread")]
    pub max_spread: String,
    /// Share quantity per entry order (must be `>= min_order_shares`).
    pub order_shares: String,
    /// Minimum allowed share quantity per order (default `"5"`, matching Polymarket's 5-share floor).
    #[serde(default = "default_min_order_shares")]
    pub min_order_shares: String,
    /// Maximum cumulative share inventory per outcome token (must be `>= order_shares`).
    pub max_position_shares: String,
    /// Entry order type (`limit_gtc` default, `limit_ioc`, or `market_ioc`).
    #[serde(default)]
    pub entry_order_type: PolymarketEntryOrderType,
    /// When `entry_order_type = "market_ioc"`, submit BUY quantity as pUSD quote budget
    /// (`quote_quantity = true`), matching Polymarket Mainnet CLOB market-buy rules.
    #[serde(default)]
    pub use_quote_quantity_market_buy: bool,
    /// Cancel resting orders and flatten open inventory this many seconds before `expiration_ns`
    /// (`0` disables expiry guard).
    #[serde(default = "default_expiry_guard_secs")]
    pub expiry_guard_secs: u64,
    /// Subscribe to `Venue("POLYMARKET")` instrument updates and trade dynamically discovered
    /// contracts (e.g. rolling Up/Down markets in Paper/Sandbox). Must be `false` in Live V1.
    #[serde(default)]
    pub allow_dynamic_instruments: bool,
    /// Cancel open orders and exit remaining positive share inventory on `on_stop` (IOC, `reduce_only=false`).
    #[serde(default = "default_true")]
    pub close_on_stop: bool,
}

/// Pre-parsed decimal thresholds derived from [`PolymarketQuoteMmParameters`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ValidatedPolymarketQuoteMmConfig {
    pub entry_min_probability: Decimal,
    pub entry_max_probability: Decimal,
    pub take_profit_probability: Decimal,
    pub stop_loss_probability: Decimal,
    pub max_spread: Decimal,
    pub order_shares: Decimal,
    pub min_order_shares: Decimal,
    pub max_position_shares: Decimal,
    pub entry_order_type: PolymarketEntryOrderType,
    pub use_quote_quantity_market_buy: bool,
    pub expiry_guard_secs: u64,
    pub allow_dynamic_instruments: bool,
    pub close_on_stop: bool,
}

fn parse_strict_decimal(raw: &str, field: &'static str) -> Result<Decimal, StrategyError> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.starts_with('+')
        || trimmed.bytes().any(|b| !matches!(b, b'0'..=b'9' | b'.'))
    {
        return Err(StrategyError::InvalidParameters(format!(
            "{field} must be a non-negative plain decimal string"
        )));
    }
    Decimal::from_str(trimmed)
        .map_err(|_| StrategyError::InvalidParameters(format!("{field} is not a valid decimal")))
}

fn parse_probability(raw: &str, field: &'static str) -> Result<Decimal, StrategyError> {
    let value = parse_strict_decimal(raw, field)?;
    let min_prob = Decimal::new(1, 3); // 0.001
    let max_prob = Decimal::new(999, 3); // 0.999
    if value < min_prob || value > max_prob {
        return Err(StrategyError::InvalidParameters(format!(
            "{field} must be within 0.001..=0.999"
        )));
    }
    Ok(value)
}

impl PolymarketQuoteMmParameters {
    pub fn parse_and_validate(
        parameters: &Value,
    ) -> Result<(Self, ValidatedPolymarketQuoteMmConfig), StrategyError> {
        let parsed: Self = serde_json::from_value(parameters.clone()).map_err(|_| {
            StrategyError::InvalidParameters(
                "invalid native.polymarket-quote-mm v1 parameters".into(),
            )
        })?;

        let stop_loss = parse_probability(&parsed.stop_loss_probability, "stop_loss_probability")?;
        let entry_min = parse_probability(&parsed.entry_min_probability, "entry_min_probability")?;
        let entry_max = parse_probability(&parsed.entry_max_probability, "entry_max_probability")?;
        let take_profit =
            parse_probability(&parsed.take_profit_probability, "take_profit_probability")?;

        if !(stop_loss < entry_min && entry_min < entry_max && entry_max < take_profit) {
            return Err(StrategyError::InvalidParameters(
                "probabilities must satisfy stop_loss < entry_min < entry_max < take_profit".into(),
            ));
        }

        let max_spread = parse_strict_decimal(&parsed.max_spread, "max_spread")?;
        if max_spread <= Decimal::ZERO || max_spread >= Decimal::new(5, 1) {
            return Err(StrategyError::InvalidParameters(
                "max_spread must be strictly between 0 and 0.5".into(),
            ));
        }

        let min_order_shares = parse_strict_decimal(&parsed.min_order_shares, "min_order_shares")?;
        if min_order_shares <= Decimal::ZERO {
            return Err(StrategyError::InvalidParameters(
                "min_order_shares must be strictly positive".into(),
            ));
        }

        let order_shares = parse_strict_decimal(&parsed.order_shares, "order_shares")?;
        if order_shares < min_order_shares {
            return Err(StrategyError::InvalidParameters(
                "order_shares must be >= min_order_shares".into(),
            ));
        }

        let max_position_shares =
            parse_strict_decimal(&parsed.max_position_shares, "max_position_shares")?;
        if max_position_shares < order_shares {
            return Err(StrategyError::InvalidParameters(
                "max_position_shares must be >= order_shares".into(),
            ));
        }

        if parsed.use_quote_quantity_market_buy
            && parsed.entry_order_type != PolymarketEntryOrderType::MarketIoc
        {
            return Err(StrategyError::InvalidParameters(
                "use_quote_quantity_market_buy requires entry_order_type = market_ioc".into(),
            ));
        }

        let config = ValidatedPolymarketQuoteMmConfig {
            entry_min_probability: entry_min,
            entry_max_probability: entry_max,
            take_profit_probability: take_profit,
            stop_loss_probability: stop_loss,
            max_spread,
            order_shares,
            min_order_shares,
            max_position_shares,
            entry_order_type: parsed.entry_order_type,
            use_quote_quantity_market_buy: parsed.use_quote_quantity_market_buy,
            expiry_guard_secs: parsed.expiry_guard_secs,
            allow_dynamic_instruments: parsed.allow_dynamic_instruments,
            close_on_stop: parsed.close_on_stop,
        };
        Ok((parsed, config))
    }
}

/// Pure, runtime-independent trading action evaluated on each Polymarket quote or L2 top-of-book
/// update.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PolymarketQuoteDecision {
    Hold,
    EnterBuy {
        shares: Decimal,
        limit_price: Decimal,
    },
    ExitSell {
        shares: Decimal,
        limit_price: Decimal,
        reason: &'static str,
    },
    ExpiryCancelAndFlatten {
        close_shares: Decimal,
    },
}

/// Evaluates the deterministic Polymarket binary-outcome quote decision without touching Nautilus.
#[must_use]
pub fn evaluate_polymarket_quote(
    bid: Decimal,
    ask: Decimal,
    now_ns: u64,
    expiration_ns: u64,
    net_position_shares: Decimal,
    has_pending_or_open_orders: bool,
    cfg: &ValidatedPolymarketQuoteMmConfig,
) -> PolymarketQuoteDecision {
    // 1. Near-expiry guard takes highest priority: cancel resting orders and flatten positive shares.
    if cfg.expiry_guard_secs > 0 && expiration_ns > 0 {
        let guard_ns = cfg.expiry_guard_secs.saturating_mul(1_000_000_000);
        if now_ns.saturating_add(guard_ns) >= expiration_ns {
            if has_pending_or_open_orders || net_position_shares > Decimal::ZERO {
                return PolymarketQuoteDecision::ExpiryCancelAndFlatten {
                    close_shares: net_position_shares.max(Decimal::ZERO),
                };
            }
            return PolymarketQuoteDecision::Hold;
        }
    }

    if has_pending_or_open_orders {
        return PolymarketQuoteDecision::Hold;
    }

    if bid <= Decimal::ZERO || ask <= Decimal::ZERO || bid > ask || ask >= Decimal::ONE {
        return PolymarketQuoteDecision::Hold;
    }

    // 2. Exit positive share inventory on take-profit or stop-loss (never naked-short).
    if net_position_shares > Decimal::ZERO {
        if bid >= cfg.take_profit_probability {
            return PolymarketQuoteDecision::ExitSell {
                shares: net_position_shares,
                limit_price: bid,
                reason: "take_profit",
            };
        }
        if bid <= cfg.stop_loss_probability {
            return PolymarketQuoteDecision::ExitSell {
                shares: net_position_shares,
                limit_price: bid,
                reason: "stop_loss",
            };
        }
    }

    // 3. Entry check within probability band, spread cap, and inventory cap.
    let spread = ask - bid;
    if spread <= cfg.max_spread
        && ask >= cfg.entry_min_probability
        && ask <= cfg.entry_max_probability
        && net_position_shares >= Decimal::ZERO
        && net_position_shares + cfg.order_shares <= cfg.max_position_shares
    {
        return PolymarketQuoteDecision::EnterBuy {
            shares: cfg.order_shares,
            limit_price: ask,
        };
    }

    PolymarketQuoteDecision::Hold
}

/// Zero-Nautilus metadata and parameter validation facade for `native.polymarket-quote-mm@1.0.0`.
#[derive(Debug, Default)]
pub struct NativePolymarketQuoteMmSpec {
    configured_for: Option<RunId>,
}

impl Strategy for NativePolymarketQuoteMmSpec {
    fn descriptor(&self) -> StrategyDescriptor {
        StrategyDescriptor {
            reference: StrategyRef {
                key: NATIVE_POLYMARKET_QUOTE_MM_KEY.into(),
                version: NATIVE_POLYMARKET_QUOTE_MM_VERSION.into(),
            },
            parameter_schema_version: 1,
        }
    }

    fn validate_parameters(&self, parameters: &Value) -> Result<(), StrategyError> {
        let _ = PolymarketQuoteMmParameters::parse_and_validate(parameters)?;
        Ok(())
    }

    fn configure(&mut self, run: &RunSpec, parameters: Value) -> Result<(), StrategyError> {
        if run.strategy != self.descriptor().reference
            || !matches!(
                run.trading_profile,
                TradingProfile::Backtest | TradingProfile::Paper | TradingProfile::Live
            )
        {
            return Err(StrategyError::IncompatibleRun(
                "native.polymarket-quote-mm 1.0.0 supports Backtest, Paper, and Live runs".into(),
            ));
        }
        if run.execution.venue != Venue::Polymarket || run.execution.product != Product::Prediction
        {
            return Err(StrategyError::IncompatibleRun(
                "native.polymarket-quote-mm 1.0.0 supports Polymarket Prediction runs only".into(),
            ));
        }
        let (_, cfg) = PolymarketQuoteMmParameters::parse_and_validate(&parameters)?;
        if run.trading_profile == TradingProfile::Live && cfg.allow_dynamic_instruments {
            return Err(StrategyError::IncompatibleRun(
                "allow_dynamic_instruments must be false for Live Polymarket runs".into(),
            ));
        }
        self.configured_for = Some(run.run_id.clone());
        Ok(())
    }
}

#[cfg(feature = "nautilus")]
mod nautilus_impl {
    use std::{
        collections::{BTreeMap, BTreeSet},
        str::FromStr,
    };

    use mountainsea_core::DataSubscription;
    use nautilus_common::actor::DataActor;
    use nautilus_model::{
        data::{OrderBookDeltas, QuoteTick},
        enums::{BookType, OrderSide, TimeInForce},
        events::{OrderCanceled, OrderDenied, OrderExpired, OrderFilled, OrderRejected},
        identifiers::{ClientId, InstrumentId, Venue},
        instruments::{Instrument, InstrumentAny},
        types::{Price, Quantity},
    };
    use nautilus_trading::{
        nautilus_strategy,
        strategy::{Strategy as NautilusStrategy, StrategyConfig, StrategyCore},
    };
    use rust_decimal::Decimal;

    use crate::{
        StrategyError,
        native::NativeStrategyLaunchContext,
        strategies::native_polymarket_quote_mm::{
            PolymarketEntryOrderType, PolymarketQuoteDecision, PolymarketQuoteMmParameters,
            ValidatedPolymarketQuoteMmConfig, evaluate_polymarket_quote,
        },
    };

    /// Native Nautilus implementation of `native.polymarket-quote-mm@1.0.0`.
    ///
    /// Runs identically across `BacktestEngine`, `BacktestNode`, Paper/Sandbox `LiveNode`, and
    /// Mainnet Live `LiveNode`.
    #[derive(Debug)]
    pub struct NativePolymarketQuoteMmStrategy {
        core: StrategyCore,
        instruments: Vec<InstrumentId>,
        tracked_instruments: BTreeSet<InstrumentId>,
        subscriptions: Vec<DataSubscription>,
        client_id: Option<ClientId>,
        cfg: ValidatedPolymarketQuoteMmConfig,
        in_flight: BTreeMap<InstrumentId, bool>,
        fills_seen: u64,
    }

    impl NativePolymarketQuoteMmStrategy {
        pub fn from_launch_context(
            ctx: NativeStrategyLaunchContext,
        ) -> Result<Self, StrategyError> {
            let (_, cfg) = PolymarketQuoteMmParameters::parse_and_validate(&ctx.parameters)?;
            if ctx.instruments.is_empty() && !cfg.allow_dynamic_instruments {
                return Err(StrategyError::IncompatibleRun(
                    "native.polymarket-quote-mm requires at least one instrument or allow_dynamic_instruments=true".into(),
                ));
            }
            let has_quote_or_book = ctx
                .subscriptions
                .iter()
                .any(|sub| matches!(sub, DataSubscription::Quotes | DataSubscription::BookDeltas));
            if !has_quote_or_book {
                return Err(StrategyError::IncompatibleRun(
                    "native.polymarket-quote-mm requires quotes or book_deltas subscription".into(),
                ));
            }
            let tracked_instruments = ctx.instruments.iter().copied().collect();
            Ok(Self {
                core: StrategyCore::new(StrategyConfig {
                    strategy_id: Some(ctx.strategy_id),
                    manage_stop: false,
                    ..Default::default()
                }),
                instruments: ctx.instruments,
                tracked_instruments,
                subscriptions: ctx.subscriptions,
                client_id: ctx.client_id,
                cfg,
                in_flight: BTreeMap::new(),
                fills_seen: 0,
            })
        }

        fn subscribe_instrument_feeds(&mut self, instrument_id: InstrumentId) {
            if self.client_id.is_some() {
                self.subscribe_instrument(instrument_id, self.client_id, None);
            }
            let subscriptions = self.subscriptions.clone();
            for subscription in subscriptions {
                match subscription {
                    DataSubscription::Quotes => {
                        self.subscribe_quotes(instrument_id, self.client_id, None);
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
                    DataSubscription::Trades | DataSubscription::Bars(_) => {}
                }
            }
        }

        fn unsubscribe_instrument_feeds(&mut self, instrument_id: InstrumentId) {
            let subscriptions = self.subscriptions.clone();
            for subscription in subscriptions {
                match subscription {
                    DataSubscription::Quotes => {
                        self.unsubscribe_quotes(instrument_id, self.client_id, None);
                    }
                    DataSubscription::BookDeltas => {
                        self.unsubscribe_book_deltas(instrument_id, self.client_id, None);
                    }
                    DataSubscription::Trades | DataSubscription::Bars(_) => {}
                }
            }
        }

        fn expiration_ns_for(&self, instrument_id: &InstrumentId) -> u64 {
            self.cache()
                .instrument(instrument_id)
                .and_then(|inst| inst.expiration_ns())
                .map_or(0, |ts| ts.as_u64())
        }

        fn quantize_quantity(
            &self,
            instrument_id: &InstrumentId,
            raw: Decimal,
        ) -> Option<Quantity> {
            let size_prec = self
                .cache()
                .instrument(instrument_id)
                .map_or(6, |inst| inst.size_precision());
            let rounded = raw.round_dp(u32::from(size_prec));
            if rounded <= Decimal::ZERO {
                return None;
            }
            Quantity::from_decimal_dp(rounded, size_prec)
                .ok()
                .filter(|q| !q.is_zero())
        }

        fn quantize_price(&self, instrument_id: &InstrumentId, raw: Decimal) -> Option<Price> {
            let price_prec = self
                .cache()
                .instrument(instrument_id)
                .map_or(4, |inst| inst.price_precision());
            let rounded = raw.round_dp(u32::from(price_prec));
            if rounded <= Decimal::ZERO || rounded >= Decimal::ONE {
                return None;
            }
            Price::from_decimal_dp(rounded, price_prec).ok()
        }

        fn has_open_or_in_flight(&self, instrument_id: &InstrumentId) -> bool {
            if self.in_flight.get(instrument_id).copied().unwrap_or(false) {
                return true;
            }
            let strategy_id = self.core.strategy_id();
            let cache = self.cache();
            !cache
                .orders_open(None, Some(instrument_id), strategy_id.as_ref(), None, None)
                .is_empty()
                || !cache
                    .orders_inflight(None, Some(instrument_id), strategy_id.as_ref(), None, None)
                    .is_empty()
        }

        fn process_top_of_book(
            &mut self,
            instrument_id: InstrumentId,
            bid: Decimal,
            ask: Decimal,
            now_ns: u64,
        ) -> anyhow::Result<()> {
            if !self.tracked_instruments.contains(&instrument_id) {
                return Ok(());
            }
            let net_pos = self.portfolio().net_position(&instrument_id);
            let expiration_ns = self.expiration_ns_for(&instrument_id);
            let has_open = self.has_open_or_in_flight(&instrument_id);

            let decision = evaluate_polymarket_quote(
                bid,
                ask,
                now_ns,
                expiration_ns,
                net_pos,
                has_open,
                &self.cfg,
            );

            match decision {
                PolymarketQuoteDecision::Hold => Ok(()),
                PolymarketQuoteDecision::EnterBuy {
                    shares,
                    limit_price,
                } => {
                    let Some(price) = self.quantize_price(&instrument_id, limit_price) else {
                        return Ok(());
                    };
                    let order = match self.cfg.entry_order_type {
                        PolymarketEntryOrderType::LimitGtc => {
                            let Some(qty) = self.quantize_quantity(&instrument_id, shares) else {
                                return Ok(());
                            };
                            self.order().limit(
                                instrument_id,
                                OrderSide::Buy,
                                qty,
                                price,
                                Some(TimeInForce::Gtc),
                                None,
                                Some(false),
                                Some(false),
                                Some(false),
                                None,
                                None,
                                None,
                                None,
                                None,
                                None,
                                None,
                            )
                        }
                        PolymarketEntryOrderType::LimitIoc => {
                            let Some(qty) = self.quantize_quantity(&instrument_id, shares) else {
                                return Ok(());
                            };
                            self.order().limit(
                                instrument_id,
                                OrderSide::Buy,
                                qty,
                                price,
                                Some(TimeInForce::Ioc),
                                None,
                                Some(false),
                                Some(false),
                                Some(false),
                                None,
                                None,
                                None,
                                None,
                                None,
                                None,
                                None,
                            )
                        }
                        PolymarketEntryOrderType::MarketIoc => {
                            let (raw_qty, quote_qty_flag) =
                                if self.cfg.use_quote_quantity_market_buy {
                                    (shares * limit_price, true)
                                } else {
                                    (shares, false)
                                };
                            let Some(qty) = self.quantize_quantity(&instrument_id, raw_qty) else {
                                return Ok(());
                            };
                            self.order().market(
                                instrument_id,
                                OrderSide::Buy,
                                qty,
                                Some(TimeInForce::Ioc),
                                Some(false),
                                Some(quote_qty_flag),
                                None,
                                None,
                                None,
                                None,
                            )
                        }
                    };
                    self.in_flight.insert(instrument_id, true);
                    if let Err(err) = self.submit_order(order, None, None, None) {
                        self.in_flight.insert(instrument_id, false);
                        return Err(err);
                    }
                    Ok(())
                }
                PolymarketQuoteDecision::ExitSell {
                    shares,
                    limit_price,
                    reason,
                } => {
                    let Some(qty) = self.quantize_quantity(&instrument_id, shares) else {
                        return Ok(());
                    };
                    let Some(price) = self.quantize_price(&instrument_id, limit_price) else {
                        return Ok(());
                    };
                    log::info!(
                        "native.polymarket-quote-mm exiting ({reason}): instrument={} qty={} bid={}",
                        instrument_id,
                        qty,
                        price
                    );
                    let order = self.order().limit(
                        instrument_id,
                        OrderSide::Sell,
                        qty,
                        price,
                        Some(TimeInForce::Ioc),
                        None,
                        Some(false),
                        Some(false),
                        Some(false),
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                    );
                    self.in_flight.insert(instrument_id, true);
                    if let Err(err) = self.submit_order(order, None, None, None) {
                        self.in_flight.insert(instrument_id, false);
                        return Err(err);
                    }
                    Ok(())
                }
                PolymarketQuoteDecision::ExpiryCancelAndFlatten { close_shares } => {
                    let _ = self.cancel_all_orders(instrument_id, None, None, true, None);
                    if close_shares > Decimal::ZERO
                        && let Some(qty) = self.quantize_quantity(&instrument_id, close_shares)
                    {
                        log::info!(
                            "native.polymarket-quote-mm expiry guard flatten: instrument={} qty={}",
                            instrument_id,
                            qty
                        );
                        let order = self.order().market(
                            instrument_id,
                            OrderSide::Sell,
                            qty,
                            Some(TimeInForce::Ioc),
                            Some(false),
                            Some(false),
                            None,
                            None,
                            None,
                            None,
                        );
                        self.in_flight.insert(instrument_id, true);
                        if let Err(err) = self.submit_order(order, None, None, None) {
                            self.in_flight.insert(instrument_id, false);
                            return Err(err);
                        }
                    }
                    Ok(())
                }
            }
        }
    }

    nautilus_strategy!(NativePolymarketQuoteMmStrategy, {
        fn on_order_filled(&mut self, event: &OrderFilled) {
            self.fills_seen = self.fills_seen.saturating_add(1);
            self.in_flight.insert(event.instrument_id, false);
            log::debug!(
                "native.polymarket-quote-mm observed fill #{}: instrument={} side={:?} qty={} px={}",
                self.fills_seen,
                event.instrument_id,
                event.order_side,
                event.last_qty,
                event.last_px
            );
        }

        fn on_order_canceled(&mut self, event: &OrderCanceled) {
            self.in_flight.insert(event.instrument_id, false);
        }

        fn on_order_rejected(&mut self, event: OrderRejected) {
            self.in_flight.insert(event.instrument_id, false);
            log::warn!(
                "native.polymarket-quote-mm order rejected: instrument={} reason={}",
                event.instrument_id,
                event.reason
            );
        }

        fn on_order_denied(&mut self, event: OrderDenied) {
            self.in_flight.insert(event.instrument_id, false);
            log::warn!(
                "native.polymarket-quote-mm order denied: instrument={} reason={}",
                event.instrument_id,
                event.reason
            );
        }

        fn on_order_expired(&mut self, event: OrderExpired) {
            self.in_flight.insert(event.instrument_id, false);
        }
    });

    impl DataActor for NativePolymarketQuoteMmStrategy {
        fn on_start(&mut self) -> anyhow::Result<()> {
            let initial = self.instruments.clone();
            for instrument_id in initial {
                self.subscribe_instrument_feeds(instrument_id);
            }
            if self.cfg.allow_dynamic_instruments && self.client_id.is_some() {
                self.subscribe_instruments(Venue::new("POLYMARKET"), self.client_id, None);
            }
            Ok(())
        }

        fn on_stop(&mut self) -> anyhow::Result<()> {
            let tracked: Vec<InstrumentId> = self.tracked_instruments.iter().copied().collect();
            if self.cfg.close_on_stop {
                for &instrument_id in &tracked {
                    let _ = self.cancel_all_orders(instrument_id, None, None, true, None);
                    let net_pos = self.portfolio().net_position(&instrument_id);
                    if net_pos > Decimal::ZERO {
                        // Polymarket Cash accounts reject `reduce_only = true` and require IOC.
                        let _ = self.close_all_positions(
                            instrument_id,
                            None,
                            None,
                            None,
                            Some(TimeInForce::Ioc),
                            Some(false),
                            None,
                            None,
                        );
                    }
                }
            }
            for instrument_id in tracked {
                self.unsubscribe_instrument_feeds(instrument_id);
            }
            Ok(())
        }

        fn on_instrument(&mut self, instrument: &InstrumentAny) -> anyhow::Result<()> {
            if !self.cfg.allow_dynamic_instruments {
                return Ok(());
            }
            let instrument_id = instrument.id();
            if instrument_id.venue.as_str() != "POLYMARKET" {
                return Ok(());
            }
            if self.tracked_instruments.insert(instrument_id) {
                self.instruments.push(instrument_id);
                self.subscribe_instrument_feeds(instrument_id);
                log::info!(
                    "native.polymarket-quote-mm dynamically subscribed instrument={}",
                    instrument_id
                );
            }
            Ok(())
        }

        fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
            let (Ok(bid), Ok(ask)) = (
                Decimal::from_str(&quote.bid_price.to_string()),
                Decimal::from_str(&quote.ask_price.to_string()),
            ) else {
                return Ok(());
            };
            self.process_top_of_book(quote.instrument_id, bid, ask, quote.ts_event.as_u64())
        }

        fn on_book_deltas(&mut self, deltas: &OrderBookDeltas) -> anyhow::Result<()> {
            // Avoid double-evaluating when Quotes are already subscribed alongside BookDeltas.
            if self.subscriptions.contains(&DataSubscription::Quotes) {
                return Ok(());
            }
            let top = {
                let cache = self.cache();
                cache
                    .order_book(&deltas.instrument_id)
                    .and_then(|book| Some((book.best_bid_price()?, book.best_ask_price()?)))
            };
            let Some((bid_px, ask_px)) = top else {
                return Ok(());
            };
            let (Ok(bid), Ok(ask)) = (
                Decimal::from_str(&bid_px.to_string()),
                Decimal::from_str(&ask_px.to_string()),
            ) else {
                return Ok(());
            };
            self.process_top_of_book(deltas.instrument_id, bid, ask, deltas.ts_event.as_u64())
        }

        fn on_reset(&mut self) -> anyhow::Result<()> {
            self.in_flight.clear();
            self.fills_seen = 0;
            Ok(())
        }
    }
}

#[cfg(feature = "nautilus")]
pub use nautilus_impl::NativePolymarketQuoteMmStrategy;

#[cfg(test)]
mod tests {
    use super::*;
    use mountainsea_core::{
        AccountBinding, ClientId, DataClientSpec, DataEnvironment, DataSubscription, ExecutionSpec,
        InstrumentId, MarketDataProfile,
    };
    use serde_json::json;

    const SAMPLE_PM_ID: &str = "0x7ad403c3508f8e3912940fd1a913f227591145ca0614074208e0b962d5fcc422-16040015440196279900485035793550429453516625694844857319147506590755961451627.POLYMARKET";

    #[test]
    fn validates_polymarket_quote_mm_parameters_strictly() {
        let (_, cfg) = PolymarketQuoteMmParameters::parse_and_validate(&json!({
            "entry_min_probability": "0.25",
            "entry_max_probability": "0.45",
            "take_profit_probability": "0.60",
            "stop_loss_probability": "0.15",
            "max_spread": "0.05",
            "order_shares": "10",
            "max_position_shares": "20"
        }))
        .unwrap();
        assert_eq!(cfg.min_order_shares, Decimal::from(5));
        assert_eq!(cfg.entry_order_type, PolymarketEntryOrderType::LimitGtc);
        assert_eq!(cfg.expiry_guard_secs, 300);
        assert!(cfg.close_on_stop);
        assert!(!cfg.allow_dynamic_instruments);

        // Rejects below Polymarket 5-share minimum by default.
        assert!(
            PolymarketQuoteMmParameters::parse_and_validate(&json!({
                "entry_min_probability": "0.25",
                "entry_max_probability": "0.45",
                "take_profit_probability": "0.60",
                "stop_loss_probability": "0.15",
                "order_shares": "4",
                "max_position_shares": "20"
            }))
            .is_err()
        );

        // Rejects inverted probability thresholds.
        assert!(
            PolymarketQuoteMmParameters::parse_and_validate(&json!({
                "entry_min_probability": "0.45",
                "entry_max_probability": "0.25",
                "take_profit_probability": "0.60",
                "stop_loss_probability": "0.15",
                "order_shares": "10",
                "max_position_shares": "20"
            }))
            .is_err()
        );

        // Rejects out-of-range probability >= 1.
        assert!(
            PolymarketQuoteMmParameters::parse_and_validate(&json!({
                "entry_min_probability": "0.25",
                "entry_max_probability": "0.45",
                "take_profit_probability": "1.00",
                "stop_loss_probability": "0.15",
                "order_shares": "10",
                "max_position_shares": "20"
            }))
            .is_err()
        );

        // Rejects use_quote_quantity_market_buy with limit_gtc.
        assert!(
            PolymarketQuoteMmParameters::parse_and_validate(&json!({
                "entry_min_probability": "0.25",
                "entry_max_probability": "0.45",
                "take_profit_probability": "0.60",
                "stop_loss_probability": "0.15",
                "order_shares": "10",
                "max_position_shares": "20",
                "use_quote_quantity_market_buy": true
            }))
            .is_err()
        );
    }

    #[test]
    fn decision_engine_handles_entry_spread_take_profit_stop_loss_and_expiry_guard() {
        let (_, cfg) = PolymarketQuoteMmParameters::parse_and_validate(&json!({
            "entry_min_probability": "0.25",
            "entry_max_probability": "0.45",
            "take_profit_probability": "0.60",
            "stop_loss_probability": "0.15",
            "max_spread": "0.05",
            "order_shares": "10",
            "max_position_shares": "20",
            "expiry_guard_secs": 300
        }))
        .unwrap();
        let exp_ns = 10_000_000_000_000_u64;
        let safe_now = exp_ns - 600_000_000_000;

        // Wide spread (> 0.05) holds.
        assert_eq!(
            evaluate_polymarket_quote(
                Decimal::new(30, 2),
                Decimal::new(40, 2),
                safe_now,
                exp_ns,
                Decimal::ZERO,
                false,
                &cfg
            ),
            PolymarketQuoteDecision::Hold
        );

        // Clean ask inside band enters Buy.
        assert_eq!(
            evaluate_polymarket_quote(
                Decimal::new(38, 2),
                Decimal::new(40, 2),
                safe_now,
                exp_ns,
                Decimal::ZERO,
                false,
                &cfg
            ),
            PolymarketQuoteDecision::EnterBuy {
                shares: Decimal::from(10),
                limit_price: Decimal::new(40, 2),
            }
        );

        // Take profit exits positive inventory.
        assert_eq!(
            evaluate_polymarket_quote(
                Decimal::new(62, 2),
                Decimal::new(64, 2),
                safe_now,
                exp_ns,
                Decimal::from(10),
                false,
                &cfg
            ),
            PolymarketQuoteDecision::ExitSell {
                shares: Decimal::from(10),
                limit_price: Decimal::new(62, 2),
                reason: "take_profit",
            }
        );

        // Stop loss exits positive inventory.
        assert_eq!(
            evaluate_polymarket_quote(
                Decimal::new(14, 2),
                Decimal::new(16, 2),
                safe_now,
                exp_ns,
                Decimal::from(10),
                false,
                &cfg
            ),
            PolymarketQuoteDecision::ExitSell {
                shares: Decimal::from(10),
                limit_price: Decimal::new(14, 2),
                reason: "stop_loss",
            }
        );

        // Near-expiry cancels & flattens held shares, and refuses new entries when flat.
        let near_exp = exp_ns - 100_000_000_000;
        assert_eq!(
            evaluate_polymarket_quote(
                Decimal::new(40, 2),
                Decimal::new(42, 2),
                near_exp,
                exp_ns,
                Decimal::from(10),
                false,
                &cfg
            ),
            PolymarketQuoteDecision::ExpiryCancelAndFlatten {
                close_shares: Decimal::from(10),
            }
        );
        assert_eq!(
            evaluate_polymarket_quote(
                Decimal::new(40, 2),
                Decimal::new(42, 2),
                near_exp,
                exp_ns,
                Decimal::ZERO,
                false,
                &cfg
            ),
            PolymarketQuoteDecision::Hold
        );
    }

    #[test]
    fn configure_requires_polymarket_prediction_venue_and_rejects_dynamic_live() {
        let mut spec = RunSpec {
            schema_version: 1,
            run_id: RunId("pm-quote-mm-test".into()),
            kind: mountainsea_core::RunKind::Trading,
            trading_profile: TradingProfile::Paper,
            strategy: StrategyRef {
                key: NATIVE_POLYMARKET_QUOTE_MM_KEY.into(),
                version: NATIVE_POLYMARKET_QUOTE_MM_VERSION.into(),
            },
            strategy_parameters: json!({
                "entry_min_probability": "0.25",
                "entry_max_probability": "0.45",
                "take_profit_probability": "0.60",
                "stop_loss_probability": "0.15",
                "order_shares": "10",
                "max_position_shares": "20",
                "allow_dynamic_instruments": true
            }),
            data_clients: vec![DataClientSpec {
                id: ClientId("polymarket-md".into()),
                venue: Venue::Polymarket,
                product: Product::Prediction,
                environment: DataEnvironment::Live,
                market_data_profile: MarketDataProfile::PublicStream,
                instruments: vec![InstrumentId(SAMPLE_PM_ID.into())],
                subscriptions: vec![DataSubscription::Quotes],
                credential_ref: None,
                polymarket_discovery: None,
            }],
            execution: ExecutionSpec::sandbox(
                ClientId("polymarket-paper".into()),
                Venue::Polymarket,
                Product::Prediction,
                AccountBinding("paper:polymarket".into()),
            ),
            risk_profile: "paper-conservative".into(),
            risk_limits: None,
        };
        let mut strat = NativePolymarketQuoteMmSpec::default();
        assert!(
            strat
                .configure(&spec, spec.strategy_parameters.clone())
                .is_ok()
        );

        // Rejects Binance USD-M.
        let mut binance = spec.clone();
        binance.execution.venue = Venue::Binance;
        binance.execution.product = Product::UsdM;
        assert!(
            strat
                .configure(&binance, binance.strategy_parameters.clone())
                .is_err()
        );

        // Rejects allow_dynamic_instruments=true in Live profile.
        spec.trading_profile = TradingProfile::Live;
        assert!(
            strat
                .configure(&spec, spec.strategy_parameters.clone())
                .is_err()
        );
    }
}
