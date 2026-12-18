//! Strongly-typed, preset-driven + overrideable parameter schema for `native.ewo-lambo@1.0.0`.
//!
//! Always compiled with zero Nautilus dependencies so `mountainsea-cli validate` and control-plane
//! `spec_hash` verification validate every field statically before any runtime starts.

use mountainsea_core::BarInterval;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    StrategyError,
    indicators::{MovingAverageType, TimeframeBarAggregator},
    validate_positive_quantity_str,
};

/// Built-in preset profiles matching the two Python reference strategies:
/// - `LsAtr` (`s1.py` / `ls`): dynamic ATR-offset entry with 24-bar confirmation window,
///   bullish candle filter, ATR trailing take-profit, and clamped ATR stop-loss (no DCA).
/// - `LsDca` (`s2.py` / `lsdca`): fixed-ratio immediate entry, HMA/RSI signal exit, fixed
///   trailing take-profit, 3-step DCA safety orders, and equity/account drawdown protection.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EwoLamboPreset {
    #[default]
    LsAtr,
    LsDca,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntryOffsetMode {
    /// Dynamic ATR offset (`ema * (1 - atr * factor)` / `ema * (1 + atr * factor)`), `s1.py`.
    AtrDynamic,
    /// Fixed multiplicative offset (`ema * factor`), `s2.py`.
    FixedRatio,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TrailingMode {
    /// ATR-scaled trigger and trailing distance (`s1.py`).
    Atr,
    /// Fixed percentage trigger and trailing distance (`s2.py` long leg).
    Fixed,
}

/// Fully resolved, validated configuration for `native.ewo-lambo@1.0.0`.
#[derive(Clone, Debug, PartialEq)]
pub struct EwoLamboParameters {
    pub preset: EwoLamboPreset,
    pub base_timeframe: BarInterval,
    pub higher_timeframe: BarInterval,
    pub use_internal_bar_aggregation: bool,
    pub startup_bars: usize,
    pub request_history_on_start: bool,
    pub max_open_trades: usize,
    pub close_on_stop: bool,
    pub entry: EwoLamboEntryParams,
    pub signal_exit: EwoLamboSignalExitParams,
    pub long_exit: EwoLamboLongExitParams,
    pub dca: EwoLamboDcaParams,
    pub short: EwoLamboShortParams,
    pub sizing: EwoLamboSizingParams,
}

#[derive(Clone, Debug, PartialEq)]
pub struct EwoLamboEntryParams {
    pub offset_mode: EntryOffsetMode,
    pub fast_ewo: usize,
    pub slow_ewo: usize,
    pub ewo_high: f64,
    pub atr_period: usize,
    pub atr_ma_type: MovingAverageType,
    pub ema_lambo_period: usize,
    pub rsi_fast_period: usize,
    pub rsi_mid_period: usize,
    pub rsi_slow_period: usize,
    pub ma_buy_period: usize,
    pub ma_sell_period: usize,
    pub lambo2_ema_factor: f64,
    pub lambo2_rsi_fast_limit: f64,
    pub lambo2_rsi_mid_limit: f64,
    pub rsi_buy_limit: f64,
    pub rsi_fast_buy_limit: f64,
    pub low_offset: f64,
    pub high_offset: f64,
    pub signal_window_bars: usize,
    pub require_bullish_confirm: bool,
    pub confirm_sma_period: usize,
    pub atr_mean_period: usize,
    pub atr_mean_min: Option<f64>,
    pub atr_mean_max: Option<f64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct EwoLamboSignalExitParams {
    pub enabled: bool,
    pub hma_period: usize,
    pub high_offset_above_hma: f64,
    pub high_offset_below_hma: f64,
    pub rsi_above_hma_min: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct EwoLamboLongExitParams {
    pub trailing_mode: TrailingMode,
    pub atr_trailing_trigger_mult: f64,
    pub atr_trailing_trigger_min: f64,
    pub atr_trailing_offset_mult: f64,
    pub atr_trailing_offset_min: f64,
    pub fixed_trailing_trigger: f64,
    pub fixed_trailing_offset: f64,
    pub atr_stop_loss_enabled: bool,
    pub atr_stop_loss_mult: f64,
    pub atr_stop_loss_min: f64,
    pub atr_stop_loss_max: f64,
    pub dca_equity_stop_enabled: bool,
    pub dca_stop_cooldown_mins: u64,
    pub dca_stop_tier1_entries: usize,
    pub dca_stop_tier1_equity_loss: f64,
    pub dca_stop_tier2_entries: usize,
    pub dca_stop_tier2_equity_loss: f64,
    pub account_drawdown_stop: Option<f64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct EwoLamboDcaParams {
    pub enabled: bool,
    pub max_safety_orders: usize,
    pub initial_trigger: f64,
    pub step_scale: f64,
    pub volume_scale: f64,
    pub require_rebound_close: bool,
    pub cooldown_mins_after_entry: [u64; 3],
}

#[derive(Clone, Debug, PartialEq)]
pub struct EwoLamboShortParams {
    pub enabled: bool,
    pub macd_fast: usize,
    pub macd_slow: usize,
    pub macd_signal: usize,
    pub atr_trailing_trigger_mult: f64,
    pub atr_trailing_trigger_min: f64,
    pub atr_trailing_offset_mult: f64,
    pub atr_trailing_offset_min: f64,
    pub atr_stop_loss_mult: f64,
    pub atr_stop_loss_min: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct EwoLamboSizingParams {
    pub fixed_order_notional_usdt: Option<String>,
    pub long_equity_multiplier: f64,
    pub short_equity_multiplier: f64,
    pub dca_base_multiplier: f64,
    pub fallback_equity_usdt: f64,
}

impl EwoLamboParameters {
    /// Returns the complete baseline parameter set for a preset (`LsAtr` or `LsDca`).
    #[must_use]
    pub fn for_preset(preset: EwoLamboPreset) -> Self {
        match preset {
            EwoLamboPreset::LsAtr => Self {
                preset,
                base_timeframe: BarInterval::Minute5,
                higher_timeframe: BarInterval::Hour4,
                use_internal_bar_aggregation: true,
                startup_bars: 288,
                request_history_on_start: true,
                max_open_trades: 4,
                close_on_stop: false,
                entry: EwoLamboEntryParams {
                    offset_mode: EntryOffsetMode::AtrDynamic,
                    fast_ewo: 50,
                    slow_ewo: 200,
                    ewo_high: 3.001,
                    atr_period: 14,
                    atr_ma_type: MovingAverageType::Simple,
                    ema_lambo_period: 14,
                    rsi_fast_period: 4,
                    rsi_mid_period: 14,
                    rsi_slow_period: 20,
                    ma_buy_period: 12,
                    ma_sell_period: 22,
                    lambo2_ema_factor: 2.0,
                    lambo2_rsi_fast_limit: 44.0,
                    lambo2_rsi_mid_limit: 39.0,
                    rsi_buy_limit: 58.0,
                    rsi_fast_buy_limit: 35.0,
                    low_offset: 2.0,
                    high_offset: 2.0,
                    signal_window_bars: 24,
                    require_bullish_confirm: true,
                    confirm_sma_period: 12,
                    atr_mean_period: 12,
                    atr_mean_min: Some(0.0099),
                    atr_mean_max: Some(0.0297),
                },
                signal_exit: EwoLamboSignalExitParams {
                    enabled: false,
                    hma_period: 50,
                    high_offset_above_hma: 1.01,
                    high_offset_below_hma: 1.014,
                    rsi_above_hma_min: 50.0,
                },
                long_exit: EwoLamboLongExitParams {
                    trailing_mode: TrailingMode::Atr,
                    atr_trailing_trigger_mult: 3.0,
                    atr_trailing_trigger_min: 0.01,
                    atr_trailing_offset_mult: 2.0,
                    atr_trailing_offset_min: 0.005,
                    fixed_trailing_trigger: 0.012,
                    fixed_trailing_offset: 0.001,
                    atr_stop_loss_enabled: true,
                    atr_stop_loss_mult: 3.0,
                    atr_stop_loss_min: 0.01,
                    atr_stop_loss_max: 0.038,
                    dca_equity_stop_enabled: false,
                    dca_stop_cooldown_mins: 15,
                    dca_stop_tier1_entries: 3,
                    dca_stop_tier1_equity_loss: -0.02,
                    dca_stop_tier2_entries: 2,
                    dca_stop_tier2_equity_loss: -0.06,
                    account_drawdown_stop: None,
                },
                dca: EwoLamboDcaParams {
                    enabled: false,
                    max_safety_orders: 3,
                    initial_trigger: -0.018,
                    step_scale: 1.2,
                    volume_scale: 1.4,
                    require_rebound_close: true,
                    cooldown_mins_after_entry: [10, 15, 25],
                },
                short: EwoLamboShortParams {
                    enabled: false,
                    macd_fast: 12,
                    macd_slow: 26,
                    macd_signal: 9,
                    atr_trailing_trigger_mult: 3.0,
                    atr_trailing_trigger_min: 0.01,
                    atr_trailing_offset_mult: 2.0,
                    atr_trailing_offset_min: 0.005,
                    atr_stop_loss_mult: 1.0,
                    atr_stop_loss_min: 0.01,
                },
                sizing: EwoLamboSizingParams {
                    fixed_order_notional_usdt: None,
                    long_equity_multiplier: 10.0,
                    short_equity_multiplier: 20.0,
                    dca_base_multiplier: 2.0,
                    fallback_equity_usdt: 10_000.0,
                },
            },
            EwoLamboPreset::LsDca => {
                let mut base = Self::for_preset(EwoLamboPreset::LsAtr);
                base.preset = EwoLamboPreset::LsDca;
                base.startup_bars = 888;
                base.entry.offset_mode = EntryOffsetMode::FixedRatio;
                base.entry.lambo2_ema_factor = 0.981;
                base.entry.low_offset = 0.987;
                base.entry.high_offset = 1.014;
                base.entry.signal_window_bars = 1;
                base.entry.require_bullish_confirm = false;
                base.entry.atr_mean_min = None;
                base.entry.atr_mean_max = None;
                base.signal_exit.enabled = true;
                base.long_exit.trailing_mode = TrailingMode::Fixed;
                base.long_exit.atr_stop_loss_enabled = false;
                base.long_exit.dca_equity_stop_enabled = true;
                base.long_exit.account_drawdown_stop = Some(-0.30);
                base.dca.enabled = true;
                base.sizing.long_equity_multiplier = 0.5;
                base.sizing.short_equity_multiplier = 0.5;
                base
            }
        }
    }

    /// Parses a JSON/TOML `[strategy.parameters]` object by resolving `preset` first and applying
    /// all explicit field overrides, rejecting unknown keys and invalid ranges statically.
    pub fn parse_and_validate(parameters: &Value) -> Result<Self, StrategyError> {
        let raw: RawEwoLamboParameters =
            serde_json::from_value(parameters.clone()).map_err(|e| {
                StrategyError::InvalidParameters(format!(
                    "invalid native.ewo-lambo v1 parameters: {e}"
                ))
            })?;
        let mut resolved = Self::for_preset(raw.preset.unwrap_or_default());

        if let Some(v) = raw.base_timeframe {
            resolved.base_timeframe = v;
        }
        if let Some(v) = raw.higher_timeframe {
            resolved.higher_timeframe = v;
        }
        if let Some(v) = raw.use_internal_bar_aggregation {
            resolved.use_internal_bar_aggregation = v;
        }
        if let Some(v) = raw.startup_bars {
            resolved.startup_bars = v;
        }
        if let Some(v) = raw.request_history_on_start {
            resolved.request_history_on_start = v;
        }
        if let Some(v) = raw.max_open_trades {
            resolved.max_open_trades = v;
        }
        if let Some(v) = raw.close_on_stop {
            resolved.close_on_stop = v;
        }

        if let Some(e) = raw.entry {
            if let Some(v) = e.offset_mode {
                resolved.entry.offset_mode = v;
            }
            if let Some(v) = e.fast_ewo {
                resolved.entry.fast_ewo = v;
            }
            if let Some(v) = e.slow_ewo {
                resolved.entry.slow_ewo = v;
            }
            if let Some(v) = e.ewo_high {
                resolved.entry.ewo_high = v;
            }
            if let Some(v) = e.atr_period {
                resolved.entry.atr_period = v;
            }
            if let Some(v) = e.atr_ma_type {
                resolved.entry.atr_ma_type = v;
            }
            if let Some(v) = e.ema_lambo_period {
                resolved.entry.ema_lambo_period = v;
            }
            if let Some(v) = e.rsi_fast_period {
                resolved.entry.rsi_fast_period = v;
            }
            if let Some(v) = e.rsi_mid_period {
                resolved.entry.rsi_mid_period = v;
            }
            if let Some(v) = e.rsi_slow_period {
                resolved.entry.rsi_slow_period = v;
            }
            if let Some(v) = e.ma_buy_period {
                resolved.entry.ma_buy_period = v;
            }
            if let Some(v) = e.ma_sell_period {
                resolved.entry.ma_sell_period = v;
            }
            if let Some(v) = e.lambo2_ema_factor {
                resolved.entry.lambo2_ema_factor = v;
            }
            if let Some(v) = e.lambo2_rsi_fast_limit {
                resolved.entry.lambo2_rsi_fast_limit = v;
            }
            if let Some(v) = e.lambo2_rsi_mid_limit {
                resolved.entry.lambo2_rsi_mid_limit = v;
            }
            if let Some(v) = e.rsi_buy_limit {
                resolved.entry.rsi_buy_limit = v;
            }
            if let Some(v) = e.rsi_fast_buy_limit {
                resolved.entry.rsi_fast_buy_limit = v;
            }
            if let Some(v) = e.low_offset {
                resolved.entry.low_offset = v;
            }
            if let Some(v) = e.high_offset {
                resolved.entry.high_offset = v;
            }
            if let Some(v) = e.signal_window_bars {
                resolved.entry.signal_window_bars = v;
            }
            if let Some(v) = e.require_bullish_confirm {
                resolved.entry.require_bullish_confirm = v;
            }
            if let Some(v) = e.confirm_sma_period {
                resolved.entry.confirm_sma_period = v;
            }
            if let Some(v) = e.atr_mean_period {
                resolved.entry.atr_mean_period = v;
            }
            if let Some(v) = e.atr_mean_min {
                resolved.entry.atr_mean_min = Some(v);
            }
            if let Some(v) = e.atr_mean_max {
                resolved.entry.atr_mean_max = Some(v);
            }
        }

        if let Some(se) = raw.signal_exit {
            if let Some(v) = se.enabled {
                resolved.signal_exit.enabled = v;
            }
            if let Some(v) = se.hma_period {
                resolved.signal_exit.hma_period = v;
            }
            if let Some(v) = se.high_offset_above_hma {
                resolved.signal_exit.high_offset_above_hma = v;
            }
            if let Some(v) = se.high_offset_below_hma {
                resolved.signal_exit.high_offset_below_hma = v;
            }
            if let Some(v) = se.rsi_above_hma_min {
                resolved.signal_exit.rsi_above_hma_min = v;
            }
        }

        if let Some(le) = raw.long_exit {
            if let Some(v) = le.trailing_mode {
                resolved.long_exit.trailing_mode = v;
            }
            if let Some(v) = le.atr_trailing_trigger_mult {
                resolved.long_exit.atr_trailing_trigger_mult = v;
            }
            if let Some(v) = le.atr_trailing_trigger_min {
                resolved.long_exit.atr_trailing_trigger_min = v;
            }
            if let Some(v) = le.atr_trailing_offset_mult {
                resolved.long_exit.atr_trailing_offset_mult = v;
            }
            if let Some(v) = le.atr_trailing_offset_min {
                resolved.long_exit.atr_trailing_offset_min = v;
            }
            if let Some(v) = le.fixed_trailing_trigger {
                resolved.long_exit.fixed_trailing_trigger = v;
            }
            if let Some(v) = le.fixed_trailing_offset {
                resolved.long_exit.fixed_trailing_offset = v;
            }
            if let Some(v) = le.atr_stop_loss_enabled {
                resolved.long_exit.atr_stop_loss_enabled = v;
            }
            if let Some(v) = le.atr_stop_loss_mult {
                resolved.long_exit.atr_stop_loss_mult = v;
            }
            if let Some(v) = le.atr_stop_loss_min {
                resolved.long_exit.atr_stop_loss_min = v;
            }
            if let Some(v) = le.atr_stop_loss_max {
                resolved.long_exit.atr_stop_loss_max = v;
            }
            if let Some(v) = le.dca_equity_stop_enabled {
                resolved.long_exit.dca_equity_stop_enabled = v;
            }
            if let Some(v) = le.dca_stop_cooldown_mins {
                resolved.long_exit.dca_stop_cooldown_mins = v;
            }
            if let Some(v) = le.dca_stop_tier1_entries {
                resolved.long_exit.dca_stop_tier1_entries = v;
            }
            if let Some(v) = le.dca_stop_tier1_equity_loss {
                resolved.long_exit.dca_stop_tier1_equity_loss = v;
            }
            if let Some(v) = le.dca_stop_tier2_entries {
                resolved.long_exit.dca_stop_tier2_entries = v;
            }
            if let Some(v) = le.dca_stop_tier2_equity_loss {
                resolved.long_exit.dca_stop_tier2_equity_loss = v;
            }
            if let Some(v) = le.account_drawdown_stop {
                resolved.long_exit.account_drawdown_stop = Some(v);
            }
        }

        if let Some(d) = raw.dca {
            if let Some(v) = d.enabled {
                resolved.dca.enabled = v;
            }
            if let Some(v) = d.max_safety_orders {
                resolved.dca.max_safety_orders = v;
            }
            if let Some(v) = d.initial_trigger {
                resolved.dca.initial_trigger = v;
            }
            if let Some(v) = d.step_scale {
                resolved.dca.step_scale = v;
            }
            if let Some(v) = d.volume_scale {
                resolved.dca.volume_scale = v;
            }
            if let Some(v) = d.require_rebound_close {
                resolved.dca.require_rebound_close = v;
            }
            if let Some(v) = d.cooldown_mins_after_entry {
                resolved.dca.cooldown_mins_after_entry = v;
            }
        }

        if let Some(s) = raw.short {
            if let Some(v) = s.enabled {
                resolved.short.enabled = v;
            }
            if let Some(v) = s.macd_fast {
                resolved.short.macd_fast = v;
            }
            if let Some(v) = s.macd_slow {
                resolved.short.macd_slow = v;
            }
            if let Some(v) = s.macd_signal {
                resolved.short.macd_signal = v;
            }
            if let Some(v) = s.atr_trailing_trigger_mult {
                resolved.short.atr_trailing_trigger_mult = v;
            }
            if let Some(v) = s.atr_trailing_trigger_min {
                resolved.short.atr_trailing_trigger_min = v;
            }
            if let Some(v) = s.atr_trailing_offset_mult {
                resolved.short.atr_trailing_offset_mult = v;
            }
            if let Some(v) = s.atr_trailing_offset_min {
                resolved.short.atr_trailing_offset_min = v;
            }
            if let Some(v) = s.atr_stop_loss_mult {
                resolved.short.atr_stop_loss_mult = v;
            }
            if let Some(v) = s.atr_stop_loss_min {
                resolved.short.atr_stop_loss_min = v;
            }
        }

        if let Some(sz) = raw.sizing {
            if let Some(v) = sz.fixed_order_notional_usdt {
                resolved.sizing.fixed_order_notional_usdt = Some(v);
            }
            if let Some(v) = sz.long_equity_multiplier {
                resolved.sizing.long_equity_multiplier = v;
            }
            if let Some(v) = sz.short_equity_multiplier {
                resolved.sizing.short_equity_multiplier = v;
            }
            if let Some(v) = sz.dca_base_multiplier {
                resolved.sizing.dca_base_multiplier = v;
            }
            if let Some(v) = sz.fallback_equity_usdt {
                resolved.sizing.fallback_equity_usdt = v;
            }
        }

        resolved.validate()?;
        Ok(resolved)
    }

    pub fn validate(&self) -> Result<(), StrategyError> {
        if self.use_internal_bar_aggregation {
            TimeframeBarAggregator::new_checked(self.base_timeframe, self.higher_timeframe)
                .map_err(|e| StrategyError::InvalidParameters(e.to_string()))?;
        }
        if self.max_open_trades == 0 {
            return Err(StrategyError::InvalidParameters(
                "max_open_trades must be >= 1".into(),
            ));
        }

        // Entry validation
        let e = &self.entry;
        if e.fast_ewo < 2 || e.slow_ewo <= e.fast_ewo {
            return Err(StrategyError::InvalidParameters(
                "entry.fast_ewo must be >= 2 and < entry.slow_ewo".into(),
            ));
        }
        for (name, p) in [
            ("entry.atr_period", e.atr_period),
            ("entry.ema_lambo_period", e.ema_lambo_period),
            ("entry.rsi_fast_period", e.rsi_fast_period),
            ("entry.rsi_mid_period", e.rsi_mid_period),
            ("entry.rsi_slow_period", e.rsi_slow_period),
            ("entry.ma_buy_period", e.ma_buy_period),
            ("entry.ma_sell_period", e.ma_sell_period),
            ("entry.signal_window_bars", e.signal_window_bars),
            ("entry.confirm_sma_period", e.confirm_sma_period),
            ("entry.atr_mean_period", e.atr_mean_period),
        ] {
            if p == 0 {
                return Err(StrategyError::InvalidParameters(format!(
                    "{name} must be >= 1"
                )));
            }
        }
        if !e.ewo_high.is_finite()
            || !e.lambo2_ema_factor.is_finite()
            || e.lambo2_ema_factor <= 0.0
            || !e.low_offset.is_finite()
            || e.low_offset <= 0.0
            || !e.high_offset.is_finite()
            || e.high_offset <= 0.0
        {
            return Err(StrategyError::InvalidParameters(
                "entry offset/factor parameters must be finite and positive".into(),
            ));
        }
        if let (Some(min), Some(max)) = (e.atr_mean_min, e.atr_mean_max) {
            if !min.is_finite() || !max.is_finite() || min < 0.0 || min >= max {
                return Err(StrategyError::InvalidParameters(
                    "entry.atr_mean_min must be >= 0 and < entry.atr_mean_max".into(),
                ));
            }
        }

        // Signal exit validation
        if self.signal_exit.hma_period < 2 {
            return Err(StrategyError::InvalidParameters(
                "signal_exit.hma_period must be >= 2".into(),
            ));
        }

        // Long exit validation
        let le = &self.long_exit;
        if le.atr_stop_loss_min <= 0.0
            || le.atr_stop_loss_max < le.atr_stop_loss_min
            || le.fixed_trailing_trigger <= 0.0
            || le.fixed_trailing_offset <= 0.0
        {
            return Err(StrategyError::InvalidParameters(
                "long_exit stop/trailing thresholds must be positive and ordered".into(),
            ));
        }
        if let Some(dd) = le.account_drawdown_stop {
            if !dd.is_finite() || dd >= 0.0 || dd <= -1.0 {
                return Err(StrategyError::InvalidParameters(
                    "long_exit.account_drawdown_stop must be in (-1.0, 0.0)".into(),
                ));
            }
        }

        // DCA validation
        let d = &self.dca;
        if d.enabled {
            if d.max_safety_orders == 0 || d.max_safety_orders > 10 {
                return Err(StrategyError::InvalidParameters(
                    "dca.max_safety_orders must be in 1..=10 when dca.enabled is true".into(),
                ));
            }
            if !d.initial_trigger.is_finite() || d.initial_trigger >= 0.0 {
                return Err(StrategyError::InvalidParameters(
                    "dca.initial_trigger must be strictly negative (e.g. -0.018)".into(),
                ));
            }
            if !d.step_scale.is_finite()
                || d.step_scale <= 0.0
                || !d.volume_scale.is_finite()
                || d.volume_scale <= 0.0
            {
                return Err(StrategyError::InvalidParameters(
                    "dca.step_scale and dca.volume_scale must be finite and positive".into(),
                ));
            }
        }

        // Short validation
        let s = &self.short;
        if s.macd_fast == 0 || s.macd_slow <= s.macd_fast || s.macd_signal == 0 {
            return Err(StrategyError::InvalidParameters(
                "short MACD periods must satisfy 0 < macd_fast < macd_slow and macd_signal > 0"
                    .into(),
            ));
        }

        // Sizing validation
        if let Some(ref fixed) = self.sizing.fixed_order_notional_usdt {
            validate_positive_quantity_str(fixed)?;
        }
        if !self.sizing.long_equity_multiplier.is_finite()
            || self.sizing.long_equity_multiplier <= 0.0
            || !self.sizing.short_equity_multiplier.is_finite()
            || self.sizing.short_equity_multiplier <= 0.0
            || !self.sizing.dca_base_multiplier.is_finite()
            || self.sizing.dca_base_multiplier <= 0.0
            || !self.sizing.fallback_equity_usdt.is_finite()
            || self.sizing.fallback_equity_usdt <= 0.0
        {
            return Err(StrategyError::InvalidParameters(
                "sizing multipliers and fallback_equity_usdt must be finite and positive".into(),
            ));
        }

        Ok(())
    }

    /// Maximum open positions allowed per direction (`max_open_trades / 2`, minimum 1).
    #[must_use]
    pub fn max_positions_per_side(&self) -> usize {
        (self.max_open_trades / 2).max(1)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawEwoLamboParameters {
    preset: Option<EwoLamboPreset>,
    base_timeframe: Option<BarInterval>,
    higher_timeframe: Option<BarInterval>,
    use_internal_bar_aggregation: Option<bool>,
    startup_bars: Option<usize>,
    request_history_on_start: Option<bool>,
    max_open_trades: Option<usize>,
    close_on_stop: Option<bool>,
    entry: Option<RawEntryParams>,
    signal_exit: Option<RawSignalExitParams>,
    long_exit: Option<RawLongExitParams>,
    dca: Option<RawDcaParams>,
    short: Option<RawShortParams>,
    sizing: Option<RawSizingParams>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawEntryParams {
    offset_mode: Option<EntryOffsetMode>,
    fast_ewo: Option<usize>,
    slow_ewo: Option<usize>,
    ewo_high: Option<f64>,
    atr_period: Option<usize>,
    atr_ma_type: Option<MovingAverageType>,
    ema_lambo_period: Option<usize>,
    rsi_fast_period: Option<usize>,
    rsi_mid_period: Option<usize>,
    rsi_slow_period: Option<usize>,
    ma_buy_period: Option<usize>,
    ma_sell_period: Option<usize>,
    lambo2_ema_factor: Option<f64>,
    lambo2_rsi_fast_limit: Option<f64>,
    lambo2_rsi_mid_limit: Option<f64>,
    rsi_buy_limit: Option<f64>,
    rsi_fast_buy_limit: Option<f64>,
    low_offset: Option<f64>,
    high_offset: Option<f64>,
    signal_window_bars: Option<usize>,
    require_bullish_confirm: Option<bool>,
    confirm_sma_period: Option<usize>,
    atr_mean_period: Option<usize>,
    atr_mean_min: Option<f64>,
    atr_mean_max: Option<f64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSignalExitParams {
    enabled: Option<bool>,
    hma_period: Option<usize>,
    high_offset_above_hma: Option<f64>,
    high_offset_below_hma: Option<f64>,
    rsi_above_hma_min: Option<f64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawLongExitParams {
    trailing_mode: Option<TrailingMode>,
    atr_trailing_trigger_mult: Option<f64>,
    atr_trailing_trigger_min: Option<f64>,
    atr_trailing_offset_mult: Option<f64>,
    atr_trailing_offset_min: Option<f64>,
    fixed_trailing_trigger: Option<f64>,
    fixed_trailing_offset: Option<f64>,
    atr_stop_loss_enabled: Option<bool>,
    atr_stop_loss_mult: Option<f64>,
    atr_stop_loss_min: Option<f64>,
    atr_stop_loss_max: Option<f64>,
    dca_equity_stop_enabled: Option<bool>,
    dca_stop_cooldown_mins: Option<u64>,
    dca_stop_tier1_entries: Option<usize>,
    dca_stop_tier1_equity_loss: Option<f64>,
    dca_stop_tier2_entries: Option<usize>,
    dca_stop_tier2_equity_loss: Option<f64>,
    account_drawdown_stop: Option<f64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDcaParams {
    enabled: Option<bool>,
    max_safety_orders: Option<usize>,
    initial_trigger: Option<f64>,
    step_scale: Option<f64>,
    volume_scale: Option<f64>,
    require_rebound_close: Option<bool>,
    cooldown_mins_after_entry: Option<[u64; 3]>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawShortParams {
    enabled: Option<bool>,
    macd_fast: Option<usize>,
    macd_slow: Option<usize>,
    macd_signal: Option<usize>,
    atr_trailing_trigger_mult: Option<f64>,
    atr_trailing_trigger_min: Option<f64>,
    atr_trailing_offset_mult: Option<f64>,
    atr_trailing_offset_min: Option<f64>,
    atr_stop_loss_mult: Option<f64>,
    atr_stop_loss_min: Option<f64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSizingParams {
    fixed_order_notional_usdt: Option<String>,
    long_equity_multiplier: Option<f64>,
    short_equity_multiplier: Option<f64>,
    dca_base_multiplier: Option<f64>,
    fallback_equity_usdt: Option<f64>,
}
