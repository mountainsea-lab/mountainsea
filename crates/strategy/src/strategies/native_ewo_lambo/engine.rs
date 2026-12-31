//! Pure-Rust, zero-Nautilus decision engine for `native.ewo-lambo@1.0.0`.
//!
//! All indicator updates, higher-timeframe aggregation, entry/exit/trailing/DCA/short decisions
//! live here so they are 100% unit-testable without Nautilus runtime overhead while the native
//! Nautilus strategy adapter remains a thin I/O & order bridge.

use crate::indicators::{
    CrossDetector, ElliottWaveOscillator, ExponentialMovingAverage, HullMovingAverage, Indicator,
    MovingAverageConvergenceDivergence, NormalizedAtr, OhlcvBar, RelativeStrengthIndex,
    RollingMean, RollingSum, TimeframeBarAggregator,
};

use super::params::{EntryOffsetMode, EwoLamboParameters, TrailingMode};

const NANOS_PER_MINUTE: u64 = 60_000_000_000;

/// Active position direction tracked per instrument.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TrackedSide {
    Long,
    Short,
}

/// Snapshot of live portfolio metrics supplied by the Nautilus adapter (or unit tests) when
/// evaluating a closed bar.
#[derive(Clone, Copy, Debug)]
pub struct PortfolioContext {
    /// Total USDT account equity (used for dynamic stake sizing & equity-based stops).
    pub total_equity_usdt: f64,
    /// Aggregate unrealized PnL across all open positions in USDT (for `-30%` account drawdown).
    pub total_open_unrealized_pnl_usdt: f64,
    /// Number of currently open long positions across all instruments.
    pub open_long_count: usize,
    /// Number of currently open short positions across all instruments.
    pub open_short_count: usize,
    /// Current instrument position snapshot (if open).
    pub position: Option<InstrumentPositionSnapshot>,
}

/// Current open position metrics for a single instrument.
#[derive(Clone, Copy, Debug)]
pub struct InstrumentPositionSnapshot {
    pub side: TrackedSide,
    pub avg_entry_price: f64,
    pub quantity: f64,
}

impl InstrumentPositionSnapshot {
    /// Unleveraged price-return ratio (`(price - entry) / entry` for Long, reversed for Short).
    #[must_use]
    pub fn profit_ratio(&self, current_price: f64) -> f64 {
        if self.avg_entry_price <= 0.0 || !current_price.is_finite() {
            return 0.0;
        }
        match self.side {
            TrackedSide::Long => (current_price - self.avg_entry_price) / self.avg_entry_price,
            TrackedSide::Short => (self.avg_entry_price - current_price) / self.avg_entry_price,
        }
    }

    /// Unrealized PnL in USDT (`(price - entry) * qty` for Long, reversed for Short).
    #[must_use]
    pub fn unrealized_pnl_usdt(&self, current_price: f64) -> f64 {
        match self.side {
            TrackedSide::Long => (current_price - self.avg_entry_price) * self.quantity,
            TrackedSide::Short => (self.avg_entry_price - current_price) * self.quantity,
        }
    }
}

/// Read-only point-in-time indicator and lifecycle snapshot for periodic strategy heartbeat logs.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct InstrumentStatusSnapshot {
    pub bars_seen: usize,
    pub close: f64,
    pub close_to_ema14_ratio: Option<f64>,
    pub rsi_fast: Option<f64>,
    pub rsi_mid: Option<f64>,
    pub ewo: Option<f64>,
    pub higher_tf_macd_ready: bool,
    pub higher_tf_macd: f64,
    pub higher_tf_macd_hist: f64,
    pub entries_count: usize,
    pub pending_order: bool,
    pub trailing_stop_price: Option<f64>,
}

/// Concrete trading action emitted by [`InstrumentEngine::on_base_bar`].
#[derive(Clone, Debug, PartialEq)]
pub enum EwoLamboAction {
    EnterLong {
        notional_usdt: f64,
        tag: &'static str,
    },
    AddLongDca {
        notional_usdt: f64,
        safety_order_index: usize,
    },
    ExitLong {
        reason: &'static str,
    },
    EnterShort {
        notional_usdt: f64,
        tag: &'static str,
    },
    ExitShort {
        reason: &'static str,
    },
}

/// Per-instrument indicator bundle and trailing/DCA state machine.
#[derive(Debug)]
pub struct InstrumentEngine {
    natr: NormalizedAtr,
    atr_mean: RollingMean,
    confirm_sma: RollingMean,
    ema_lambo: ExponentialMovingAverage,
    ma_buy: ExponentialMovingAverage,
    ma_sell: ExponentialMovingAverage,
    rsi_fast: RelativeStrengthIndex,
    rsi_mid: RelativeStrengthIndex,
    rsi_slow: RelativeStrengthIndex,
    ewo: ElliottWaveOscillator,
    hma: HullMovingAverage,
    lambo2_window: RollingSum,
    eworsi_window: RollingSum,
    higher_tf_aggregator: Option<TimeframeBarAggregator>,
    higher_tf_macd: MovingAverageConvergenceDivergence,
    higher_tf_macd_cross: CrossDetector,

    bars_seen: usize,
    prev_close: Option<f64>,
    last_higher_bar_ts_ns: Option<u64>,
    last_higher_macd_crossed_below: bool,

    // Position lifecycle tracking (synced with fill callbacks)
    entries_count: usize,
    last_entry_ts_ns: Option<u64>,
    trailing_stop_price: Option<f64>,
    pending_order: bool,
}

impl InstrumentEngine {
    pub fn new(params: &EwoLamboParameters) -> Self {
        let e = &params.entry;
        let aggregator = if params.use_internal_bar_aggregation {
            Some(TimeframeBarAggregator::new(
                params.base_timeframe,
                params.higher_timeframe,
            ))
        } else {
            None
        };
        Self {
            natr: NormalizedAtr::new(e.atr_period, Some(e.atr_ma_type)),
            atr_mean: RollingMean::new(e.atr_mean_period),
            confirm_sma: RollingMean::new(e.confirm_sma_period),
            ema_lambo: ExponentialMovingAverage::new(e.ema_lambo_period),
            ma_buy: ExponentialMovingAverage::new(e.ma_buy_period),
            ma_sell: ExponentialMovingAverage::new(e.ma_sell_period),
            rsi_fast: RelativeStrengthIndex::new(e.rsi_fast_period, None),
            rsi_mid: RelativeStrengthIndex::new(e.rsi_mid_period, None),
            rsi_slow: RelativeStrengthIndex::new(e.rsi_slow_period, None),
            ewo: ElliottWaveOscillator::new(e.fast_ewo, e.slow_ewo),
            hma: HullMovingAverage::new(params.signal_exit.hma_period),
            lambo2_window: RollingSum::new(e.signal_window_bars),
            eworsi_window: RollingSum::new(e.signal_window_bars),
            higher_tf_aggregator: aggregator,
            higher_tf_macd: MovingAverageConvergenceDivergence::new(
                params.short.macd_fast,
                params.short.macd_slow,
                Some(params.short.macd_signal),
                None,
            ),
            higher_tf_macd_cross: CrossDetector::new(),
            bars_seen: 0,
            prev_close: None,
            last_higher_bar_ts_ns: None,
            last_higher_macd_crossed_below: false,
            entries_count: 0,
            last_entry_ts_ns: None,
            trailing_stop_price: None,
            pending_order: false,
        }
    }

    #[must_use]
    pub const fn bars_seen(&self) -> usize {
        self.bars_seen
    }

    #[must_use]
    pub const fn entries_count(&self) -> usize {
        self.entries_count
    }

    #[must_use]
    pub const fn trailing_stop_price(&self) -> Option<f64> {
        self.trailing_stop_price
    }

    #[must_use]
    pub const fn higher_tf_macd_initialized(&self) -> bool {
        self.higher_tf_macd.initialized
    }

    /// Returns a read-only indicator and position-lifecycle snapshot for observability logs.
    #[must_use]
    pub fn status_snapshot(&self, close: f64) -> InstrumentStatusSnapshot {
        let close_to_ema14_ratio = if self.ema_lambo.initialized
            && self.ema_lambo.value.is_finite()
            && self.ema_lambo.value > 0.0
            && close.is_finite()
        {
            Some(close / self.ema_lambo.value)
        } else {
            None
        };
        InstrumentStatusSnapshot {
            bars_seen: self.bars_seen,
            close,
            close_to_ema14_ratio,
            rsi_fast: self.rsi_fast.initialized.then_some(self.rsi_fast.value),
            rsi_mid: self.rsi_mid.initialized.then_some(self.rsi_mid.value),
            ewo: self.ewo.initialized.then_some(self.ewo.value),
            higher_tf_macd_ready: self.higher_tf_macd.initialized,
            higher_tf_macd: self.higher_tf_macd.value,
            higher_tf_macd_hist: self.higher_tf_macd.histogram,
            entries_count: self.entries_count,
            pending_order: self.pending_order,
            trailing_stop_price: self.trailing_stop_price,
        }
    }

    /// Feeds a closed higher-timeframe bar directly (used when `use_internal_bar_aggregation = false`).
    pub fn on_higher_bar(&mut self, bar: &OhlcvBar) {
        self.apply_higher_bar_monotonic(bar, true);
    }

    /// Replays a chronological batch of historical higher-timeframe bars to pre-warm
    /// `higher_tf_macd` cleanly regardless of whether base-timeframe historical bars arrived
    /// before or after this batch. Never arms an edge-triggered entry crossover from history.
    pub fn warmup_higher_bars(&mut self, bars: &[OhlcvBar]) {
        let valid: Vec<OhlcvBar> = bars.iter().copied().filter(OhlcvBar::is_valid).collect();
        let Some(batch_last_ts) = valid.iter().map(|b| b.ts_event_ns).max() else {
            return;
        };
        if self.higher_tf_macd.initialized
            && self
                .last_higher_bar_ts_ns
                .is_some_and(|last| last >= batch_last_ts)
        {
            return;
        }

        let mut ordered = valid;
        ordered.sort_by_key(|b| b.ts_event_ns);

        self.higher_tf_macd.reset();
        self.higher_tf_macd_cross.reset();
        self.last_higher_bar_ts_ns = None;
        self.last_higher_macd_crossed_below = false;

        for hbar in &ordered {
            self.apply_higher_bar_monotonic(hbar, false);
        }
        self.last_higher_macd_crossed_below = false;
    }

    /// Feeds a historical base-timeframe bar purely to warm up indicators (never emits orders).
    pub fn warmup_base_bar(&mut self, bar: &OhlcvBar, params: &EwoLamboParameters) {
        let _ = self.update_base_indicators(bar, params);
        self.last_higher_macd_crossed_below = false;
    }

    fn apply_higher_bar_monotonic(&mut self, bar: &OhlcvBar, record_cross: bool) {
        if !bar.is_valid() {
            return;
        }
        if self
            .last_higher_bar_ts_ns
            .is_some_and(|last| bar.ts_event_ns <= last)
        {
            return;
        }
        self.last_higher_bar_ts_ns = Some(bar.ts_event_ns);
        self.higher_tf_macd.handle_ohlcv(bar);
        if self.higher_tf_macd.initialized {
            let dir = self
                .higher_tf_macd_cross
                .update_raw(self.higher_tf_macd.value, self.higher_tf_macd.signal);
            if record_cross {
                self.last_higher_macd_crossed_below =
                    matches!(dir, crate::indicators::CrossDirection::Below);
            }
        }
    }

    /// Updates indicators on a newly closed base-timeframe bar and evaluates trading actions.
    pub fn on_base_bar(
        &mut self,
        bar: &OhlcvBar,
        params: &EwoLamboParameters,
        portfolio: &PortfolioContext,
    ) -> Option<EwoLamboAction> {
        let prev_close = self.prev_close;
        let ready = self.update_base_indicators(bar, params);
        if !ready || self.bars_seen < params.startup_bars {
            return None;
        }
        if self.pending_order {
            return None;
        }

        // Sync stale state if position was closed externally or via flatten command.
        if portfolio.position.is_none()
            && (self.entries_count > 0 || self.trailing_stop_price.is_some())
        {
            self.clear_position_state();
        }

        if let Some(pos) = portfolio.position {
            // Ensure reconciled pre-existing positions have at least 1 tracked entry.
            if self.entries_count == 0 {
                self.entries_count = 1;
                self.last_entry_ts_ns = Some(bar.ts_event_ns);
            }
            return match pos.side {
                TrackedSide::Long => {
                    self.evaluate_open_long(bar, prev_close, params, portfolio, pos)
                }
                TrackedSide::Short => self.evaluate_open_short(bar, params, pos),
            };
        }

        // Flat: evaluate new entry signals (long first, then optional short).
        let max_per_side = params.max_positions_per_side();
        if portfolio.open_long_count < max_per_side {
            if let Some(tag) = self.evaluate_long_entry_signal(bar, params) {
                let notional_usdt = self.compute_entry_notional(
                    params,
                    portfolio.total_equity_usdt,
                    TrackedSide::Long,
                );
                if notional_usdt > 0.0 {
                    self.pending_order = true;
                    self.last_higher_macd_crossed_below = false;
                    return Some(EwoLamboAction::EnterLong { notional_usdt, tag });
                }
            }
        }

        let short_signal = params.short.enabled
            && portfolio.open_short_count < max_per_side
            && self.evaluate_short_entry_signal(bar);
        // Consume edge-triggered crossover consistently across both internal and external higher-TF modes.
        self.last_higher_macd_crossed_below = false;

        if short_signal {
            let notional_usdt = self.compute_entry_notional(
                params,
                portfolio.total_equity_usdt,
                TrackedSide::Short,
            );
            if notional_usdt > 0.0 {
                self.pending_order = true;
                return Some(EwoLamboAction::EnterShort {
                    notional_usdt,
                    tag: "enter_short_1",
                });
            }
        }

        None
    }

    /// Records a filled entry/DCA order on this instrument.
    pub fn on_entry_filled(&mut self, ts_event_ns: u64) {
        self.pending_order = false;
        self.entries_count = self.entries_count.saturating_add(1);
        self.last_entry_ts_ns = Some(ts_event_ns);
    }

    /// Records that the position on this instrument has been closed cleanly.
    pub fn on_position_closed(&mut self) {
        self.clear_position_state();
    }

    /// Clears pending flag if an order was rejected or canceled so the strategy is never wedged.
    pub fn on_order_rejected_or_canceled(&mut self) {
        self.pending_order = false;
    }

    pub fn reset(&mut self) {
        self.natr.reset();
        self.atr_mean.reset();
        self.confirm_sma.reset();
        self.ema_lambo.reset();
        self.ma_buy.reset();
        self.ma_sell.reset();
        self.rsi_fast.reset();
        self.rsi_mid.reset();
        self.rsi_slow.reset();
        self.ewo.reset();
        self.hma.reset();
        self.lambo2_window.reset();
        self.eworsi_window.reset();
        if let Some(ref mut agg) = self.higher_tf_aggregator {
            agg.reset();
        }
        self.higher_tf_macd.reset();
        self.higher_tf_macd_cross.reset();
        self.bars_seen = 0;
        self.prev_close = None;
        self.last_higher_bar_ts_ns = None;
        self.last_higher_macd_crossed_below = false;
        self.clear_position_state();
    }

    fn clear_position_state(&mut self) {
        self.entries_count = 0;
        self.last_entry_ts_ns = None;
        self.trailing_stop_price = None;
        self.pending_order = false;
    }

    fn update_base_indicators(&mut self, bar: &OhlcvBar, params: &EwoLamboParameters) -> bool {
        if !bar.is_valid() {
            return false;
        }
        self.bars_seen = self.bars_seen.saturating_add(1);

        // Internal aggregation of base_timeframe -> higher_timeframe (zero lookahead).
        if let Some(ref mut agg) = self.higher_tf_aggregator {
            let emitted = agg.update(bar);
            if !emitted.is_empty() {
                for hbar in emitted {
                    self.apply_higher_bar_monotonic(&hbar, true);
                }
            } else {
                // Crossover is strictly edge-triggered on the bar where the higher TF closed.
                self.last_higher_macd_crossed_below = false;
            }
        }

        self.natr.handle_ohlcv(bar);
        if self.natr.initialized {
            self.atr_mean.update_raw(self.natr.value);
        }
        self.confirm_sma.handle_ohlcv(bar);
        self.ema_lambo.handle_ohlcv(bar);
        self.ma_buy.handle_ohlcv(bar);
        self.ma_sell.handle_ohlcv(bar);
        self.rsi_fast.handle_ohlcv(bar);
        self.rsi_mid.handle_ohlcv(bar);
        self.rsi_slow.handle_ohlcv(bar);
        self.ewo.handle_ohlcv(bar);
        if params.signal_exit.enabled {
            self.hma.handle_ohlcv(bar);
        }

        let core_ready = self.natr.initialized
            && self.atr_mean.initialized
            && self.confirm_sma.initialized
            && self.ema_lambo.initialized
            && self.ma_buy.initialized
            && self.ma_sell.initialized
            && self.rsi_fast.initialized
            && self.rsi_mid.initialized
            && self.rsi_slow.initialized
            && self.ewo.initialized
            && (!params.signal_exit.enabled || self.hma.initialized);

        let (raw_lambo2, raw_eworsi) = if core_ready {
            self.evaluate_raw_long_triggers(bar, params)
        } else {
            (false, false)
        };
        self.lambo2_window.update_flag(raw_lambo2);
        self.eworsi_window.update_flag(raw_eworsi);
        self.prev_close = Some(bar.close);

        core_ready && self.lambo2_window.initialized && self.eworsi_window.initialized
    }

    fn evaluate_raw_long_triggers(
        &self,
        bar: &OhlcvBar,
        params: &EwoLamboParameters,
    ) -> (bool, bool) {
        if bar.volume <= 0.0 {
            return (false, false);
        }
        let e = &params.entry;
        let atr = self.natr.value;

        let (lambo2_threshold, buy_threshold, sell_threshold) = match e.offset_mode {
            EntryOffsetMode::AtrDynamic => (
                self.ema_lambo.value * (1.0 - atr * e.lambo2_ema_factor),
                self.ma_buy.value * (1.0 - atr * e.low_offset),
                self.ma_sell.value * (1.0 + atr * e.high_offset),
            ),
            EntryOffsetMode::FixedRatio => (
                self.ema_lambo.value * e.lambo2_ema_factor,
                self.ma_buy.value * e.low_offset,
                self.ma_sell.value * e.high_offset,
            ),
        };

        let raw_lambo2 = bar.close < lambo2_threshold
            && self.rsi_fast.value < e.lambo2_rsi_fast_limit
            && self.rsi_mid.value < e.lambo2_rsi_mid_limit;

        let raw_eworsi = self.ewo.value > e.ewo_high
            && self.rsi_mid.value < e.rsi_buy_limit
            && self.rsi_fast.value < e.rsi_fast_buy_limit
            && bar.close < buy_threshold
            && bar.close < sell_threshold;

        (raw_lambo2, raw_eworsi)
    }

    fn evaluate_long_entry_signal(
        &self,
        bar: &OhlcvBar,
        params: &EwoLamboParameters,
    ) -> Option<&'static str> {
        if bar.volume <= 0.0 {
            return None;
        }
        let e = &params.entry;
        if e.require_bullish_confirm
            && (bar.close <= self.confirm_sma.value || bar.close <= bar.open)
        {
            return None;
        }

        let atr_mean_ok = e.atr_mean_min.is_none_or(|min| self.atr_mean.value > min)
            && e.atr_mean_max.is_none_or(|max| self.atr_mean.value < max);

        if self.lambo2_window.value > 0.0 && atr_mean_ok {
            return Some("enter_long_1");
        }
        if self.eworsi_window.value > 0.0 {
            return Some("enter_long_2");
        }
        None
    }

    fn evaluate_short_entry_signal(&self, bar: &OhlcvBar) -> bool {
        bar.volume > 0.0
            && self.higher_tf_macd.initialized
            && self.higher_tf_macd.value < 0.0
            && self.last_higher_macd_crossed_below
            && self.higher_tf_macd.histogram < 0.0
    }

    fn evaluate_open_long(
        &mut self,
        bar: &OhlcvBar,
        prev_close: Option<f64>,
        params: &EwoLamboParameters,
        portfolio: &PortfolioContext,
        pos: InstrumentPositionSnapshot,
    ) -> Option<EwoLamboAction> {
        let rate = bar.close;
        let current_profit = pos.profit_ratio(rate);
        let atr_ratio = if rate > 0.0 {
            self.natr.atr_real / rate
        } else {
            0.0
        };

        // 1. Optional indicator-based signal exit (s2.py `populate_exit_trend`).
        if params.signal_exit.enabled && bar.volume > 0.0 {
            let se = &params.signal_exit;
            let exit_1 = rate > self.hma.value
                && rate > self.ma_sell.value * se.high_offset_above_hma
                && self.rsi_mid.value > se.rsi_above_hma_min
                && self.rsi_fast.value > self.rsi_slow.value;
            let exit_2 = rate < self.hma.value
                && rate > self.ma_sell.value * se.high_offset_below_hma
                && self.rsi_fast.value > self.rsi_slow.value;
            if exit_1 || exit_2 {
                self.pending_order = true;
                return Some(EwoLamboAction::ExitLong {
                    reason: if exit_1 { "exit_long_1" } else { "exit_long_2" },
                });
            }
        }

        // 2. Trailing take-profit (ATR-based for s1 / fixed-ratio for s2).
        let le = &params.long_exit;
        let (take_profit_trigger, trail_price) = match le.trailing_mode {
            TrailingMode::Atr => {
                let trigger =
                    (le.atr_trailing_trigger_mult * atr_ratio).max(le.atr_trailing_trigger_min);
                let offset =
                    (le.atr_trailing_offset_mult * atr_ratio).max(le.atr_trailing_offset_min);
                (trigger, rate * (1.0 - offset))
            }
            TrailingMode::Fixed => (
                le.fixed_trailing_trigger,
                rate * (1.0 - le.fixed_trailing_offset),
            ),
        };
        if current_profit > take_profit_trigger && self.trailing_stop_price.is_none() {
            self.trailing_stop_price = Some(trail_price);
        }
        if let Some(mut tss) = self.trailing_stop_price {
            if tss < trail_price {
                tss = trail_price;
            }
            if rate < tss {
                self.pending_order = true;
                return Some(EwoLamboAction::ExitLong {
                    reason: "custom_exit_long_tss",
                });
            }
            self.trailing_stop_price = Some(tss);
        }

        // 3. Single-position ATR stop-loss (s1.py).
        if le.atr_stop_loss_enabled {
            let take_loss = (le.atr_stop_loss_mult * atr_ratio)
                .min(le.atr_stop_loss_max)
                .max(le.atr_stop_loss_min);
            if current_profit < -take_loss {
                self.pending_order = true;
                return Some(EwoLamboAction::ExitLong {
                    reason: "custom_exit_long_loss",
                });
            }
        }

        // 4. Equity-relative DCA stop-loss (s2.py `custom_exit_loss_1`).
        let equity = self.effective_equity(params, portfolio.total_equity_usdt);
        if le.dca_equity_stop_enabled && equity > 0.0 {
            let pos_equity_pnl = pos.unrealized_pnl_usdt(rate) / equity;
            // Reconciled positions surviving a worker restart start with `entries_count == 0`
            // and `last_entry_ts_ns == None`; treat them as at least 1 active entry past entry
            // cooldown so per-position equity stops still protect them cleanly.
            let effective_entries = self.entries_count.max(1);
            let mins_since_last = if self.last_entry_ts_ns.is_some() {
                self.minutes_since_last_entry(bar.ts_event_ns)
            } else {
                u64::MAX
            };
            if mins_since_last > le.dca_stop_cooldown_mins
                && ((effective_entries > le.dca_stop_tier1_entries
                    && pos_equity_pnl < le.dca_stop_tier1_equity_loss)
                    || (effective_entries > le.dca_stop_tier2_entries
                        && pos_equity_pnl < le.dca_stop_tier2_equity_loss))
            {
                self.pending_order = true;
                return Some(EwoLamboAction::ExitLong {
                    reason: "custom_exit_loss_1",
                });
            }
        }

        // 5. Account-wide drawdown stop-loss (s2.py `custom_exit_loss_2`).
        if let Some(max_dd) = le.account_drawdown_stop {
            if equity > 0.0 && (portfolio.total_open_unrealized_pnl_usdt / equity) < max_dd {
                self.pending_order = true;
                return Some(EwoLamboAction::ExitLong {
                    reason: "custom_exit_loss_2",
                });
            }
        }

        // 6. Optional DCA safety-order addition (s2.py `adjust_trade_position`).
        if params.dca.enabled {
            return self.evaluate_long_dca(bar, prev_close, params, portfolio, current_profit);
        }

        None
    }

    fn evaluate_long_dca(
        &mut self,
        bar: &OhlcvBar,
        prev_close: Option<f64>,
        params: &EwoLamboParameters,
        portfolio: &PortfolioContext,
        current_profit: f64,
    ) -> Option<EwoLamboAction> {
        let d = &params.dca;
        if current_profit > d.initial_trigger {
            return None;
        }
        if d.require_rebound_close {
            if let Some(prev) = prev_close {
                if bar.close < prev {
                    return None;
                }
            }
        }

        let count = self.entries_count;
        if count == 0 || count > d.max_safety_orders {
            return None;
        }

        let mins_since_last = self.minutes_since_last_entry(bar.ts_event_ns);
        if (count > 1 && mins_since_last < d.cooldown_mins_after_entry[0])
            || (count > 2 && mins_since_last < d.cooldown_mins_after_entry[1])
            || (count > 3 && mins_since_last < d.cooldown_mins_after_entry[2])
        {
            return None;
        }

        let init = d.initial_trigger.abs();
        let trigger_depth = if (d.step_scale - 1.0).abs() < 1e-12 {
            init * count as f64
        } else {
            init + (init * d.step_scale * (d.step_scale.powi((count - 1) as i32) - 1.0)
                / (d.step_scale - 1.0))
        };

        if current_profit <= -trigger_depth {
            let base_notional =
                self.compute_entry_notional(params, portfolio.total_equity_usdt, TrackedSide::Long);
            let notional_usdt = base_notional
                * params.sizing.dca_base_multiplier
                * d.volume_scale.powi((count - 1) as i32);
            if notional_usdt > 0.0 {
                self.pending_order = true;
                return Some(EwoLamboAction::AddLongDca {
                    notional_usdt,
                    safety_order_index: count,
                });
            }
        }

        None
    }

    fn evaluate_open_short(
        &mut self,
        bar: &OhlcvBar,
        params: &EwoLamboParameters,
        pos: InstrumentPositionSnapshot,
    ) -> Option<EwoLamboAction> {
        let rate = bar.close;
        let current_profit = pos.profit_ratio(rate);
        let atr_ratio = if rate > 0.0 {
            self.natr.atr_real / rate
        } else {
            0.0
        };
        let s = &params.short;

        // 1. Higher-TF MACD histogram positive exit.
        if self.higher_tf_macd.initialized && self.higher_tf_macd.histogram > 0.0 {
            self.pending_order = true;
            return Some(EwoLamboAction::ExitShort {
                reason: "custom_exit_short_signal",
            });
        }

        // 2. Short ATR trailing take-profit.
        let trigger = (s.atr_trailing_trigger_mult * atr_ratio).max(s.atr_trailing_trigger_min);
        let offset = (s.atr_trailing_offset_mult * atr_ratio).max(s.atr_trailing_offset_min);
        let trail_price = rate * (1.0 + offset);
        if current_profit > trigger && self.trailing_stop_price.is_none() {
            self.trailing_stop_price = Some(trail_price);
        }
        if let Some(mut tss) = self.trailing_stop_price {
            if tss > trail_price {
                tss = trail_price;
            }
            if rate > tss {
                self.pending_order = true;
                return Some(EwoLamboAction::ExitShort {
                    reason: "custom_exit_short_tss",
                });
            }
            self.trailing_stop_price = Some(tss);
        }

        // 3. Short ATR fixed stop-loss.
        let take_loss = (s.atr_stop_loss_mult * atr_ratio).max(s.atr_stop_loss_min);
        if current_profit < -take_loss {
            self.pending_order = true;
            return Some(EwoLamboAction::ExitShort {
                reason: "custom_exit_short_loss",
            });
        }

        None
    }

    fn effective_equity(&self, params: &EwoLamboParameters, live_equity: f64) -> f64 {
        if live_equity.is_finite() && live_equity > 0.0 {
            live_equity
        } else {
            params.sizing.fallback_equity_usdt
        }
    }

    fn compute_entry_notional(
        &self,
        params: &EwoLamboParameters,
        live_equity: f64,
        side: TrackedSide,
    ) -> f64 {
        if let Some(ref fixed) = params.sizing.fixed_order_notional_usdt {
            if let Ok(parsed) = fixed.trim().parse::<f64>() {
                if parsed.is_finite() && parsed > 0.0 {
                    return parsed;
                }
            }
        }
        let equity = self.effective_equity(params, live_equity);
        let mult = match side {
            TrackedSide::Long => params.sizing.long_equity_multiplier,
            TrackedSide::Short => params.sizing.short_equity_multiplier,
        };
        (equity / params.max_open_trades as f64) * mult
    }

    fn minutes_since_last_entry(&self, now_ts_ns: u64) -> u64 {
        match self.last_entry_ts_ns {
            Some(last) => now_ts_ns.saturating_sub(last) / NANOS_PER_MINUTE,
            None => 0,
        }
    }
}
