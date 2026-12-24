//! Stable platform strategy contract, independent of a specific runtime.
//!
//! Both Backtest and Trading (Paper/Live) runtimes resolve strategies through this crate so
//! signal generation and parameter validation remain a single shared source of truth.

use std::collections::BTreeMap;

use mountainsea_core::{BarInterval, InstrumentId, RunSpec, StrategyRef, TradingProfile};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub mod indicators;
pub mod metadata;
#[cfg(feature = "nautilus")]
pub mod native;
pub mod provider;
pub mod strategies;

pub use metadata::{
    STRATEGY_METADATA_SCHEMA_VERSION_V1, StrategyChartHints, StrategyMetadataV1,
    StrategyPresetMetadata, StrategyTimeframesMetadata, find_strategy_metadata,
    registered_strategy_catalog,
};
pub use provider::{ExternalStrategyProvider, external_provider, install_external_provider};

#[cfg(feature = "nautilus")]
pub use indicators::IndicatorCell;
pub use indicators::{Indicator, IndicatorError, MovingAverage, MovingAverageType, OhlcvBar};
#[cfg(feature = "nautilus")]
pub use native::{NativeStrategyLaunchContext, NativeStrategyRegistrar, StrategyMetricsSink};
pub use strategies::{
    EwoLamboParameters, EwoLamboPreset, NATIVE_BAR_EMA_KEY, NATIVE_BAR_EMA_VERSION,
    NATIVE_EWO_LAMBO_KEY, NATIVE_EWO_LAMBO_VERSION, NATIVE_POLYMARKET_QUOTE_MM_KEY,
    NATIVE_POLYMARKET_QUOTE_MM_VERSION, NativeBarEmaParameters, NativeBarEmaSpec,
    NativeEwoLamboSpec, NativePolymarketQuoteMmSpec, PolymarketEntryOrderType,
    PolymarketQuoteDecision, PolymarketQuoteMmParameters, ValidatedPolymarketQuoteMmConfig,
    evaluate_polymarket_quote, is_native_strategy, static_native_strategy,
    validate_native_strategy_parameters,
};
#[cfg(feature = "nautilus")]
pub use strategies::{
    NativeBarEmaStrategy, NativeEwoLamboStrategy, NativePolymarketQuoteMmStrategy,
    register_native_strategy,
};

pub const SMOKE_STRATEGY_KEY: &str = "smoke.exec-tester";
pub const SMOKE_STRATEGY_VERSION: &str = "1.0.0";
pub const EMA_CROSS_STRATEGY_KEY: &str = "trend.ema-cross";
pub const EMA_CROSS_STRATEGY_VERSION: &str = "1.0.0";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StrategyDescriptor {
    pub reference: StrategyRef,
    pub parameter_schema_version: u32,
}

/// Strategy implementations are registered statically by the worker.
/// Nautilus-specific strategy adaptation belongs in the runtime adapter.
pub trait Strategy: Send + Sync {
    fn descriptor(&self) -> StrategyDescriptor;

    fn validate_parameters(&self, parameters: &Value) -> Result<(), StrategyError>;

    fn configure(&mut self, run: &RunSpec, parameters: Value) -> Result<(), StrategyError>;
}

/// Runtime-independent order side produced by shared strategy logic.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderSide {
    Buy,
    Sell,
}

/// Runtime-independent top-of-book quote snapshot consumed by [`SignalStrategy`].
#[derive(Clone, Debug, PartialEq)]
pub struct QuoteSnapshot {
    pub instrument_id: InstrumentId,
    pub bid: f64,
    pub ask: f64,
    pub ts_event_ns: u64,
}

impl QuoteSnapshot {
    #[must_use]
    pub fn midpoint(&self) -> f64 {
        (self.bid + self.ask) * 0.5
    }
}

/// Runtime-independent closed K-line / bar snapshot consumed by [`SignalStrategy`].
#[derive(Clone, Debug, PartialEq)]
pub struct BarSnapshot {
    pub instrument_id: InstrumentId,
    pub interval: BarInterval,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
    pub ts_event_ns: u64,
}

/// Runtime-independent settled perpetual funding rate snapshot (e.g. Binance 8H funding).
#[derive(Clone, Debug, PartialEq)]
pub struct FundingRateSnapshot {
    pub instrument_id: InstrumentId,
    /// Decimal funding rate fraction (e.g. `0.0001` = `+0.01%`; longs pay when positive).
    pub funding_rate: f64,
    pub ts_event_ns: u64,
}

/// Runtime-independent trading intent emitted by shared strategy logic.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StrategyIntent {
    SubmitMarketOrder {
        instrument_id: InstrumentId,
        side: OrderSide,
        quantity: String,
    },
    /// Flattens the entire open position for `instrument_id` using the venue/portfolio's exact
    /// live net quantity with `reduce_only = true` (prevents lot-size rounding drift / zombie
    /// opposite micro-positions across DCA and rebalance exits).
    ClosePosition { instrument_id: InstrumentId },
}

/// Pure, deterministic, runtime-independent signal strategy contract shared identically between
/// Backtest and Paper/Live Nautilus adapters.
pub trait SignalStrategy: Send + Sync + std::fmt::Debug {
    fn descriptor(&self) -> StrategyDescriptor;

    fn on_quote(&mut self, quote: &QuoteSnapshot) -> Vec<StrategyIntent>;

    fn on_bar(&mut self, _bar: &BarSnapshot) -> Vec<StrategyIntent> {
        Vec::new()
    }

    fn reset(&mut self);
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum StrategyError {
    #[error("unsupported strategy parameters: {0}")]
    InvalidParameters(String),
    #[error("run specification is incompatible: {0}")]
    IncompatibleRun(String),
}

#[derive(Debug, Default)]
pub struct SmokeExecTester {
    configured_for: Option<mountainsea_core::RunId>,
}

impl Strategy for SmokeExecTester {
    fn descriptor(&self) -> StrategyDescriptor {
        StrategyDescriptor {
            reference: StrategyRef {
                key: SMOKE_STRATEGY_KEY.into(),
                version: SMOKE_STRATEGY_VERSION.into(),
            },
            parameter_schema_version: 1,
        }
    }

    fn validate_parameters(&self, parameters: &Value) -> Result<(), StrategyError> {
        if parameters == &json!({}) {
            Ok(())
        } else {
            Err(StrategyError::InvalidParameters(
                "schema v1 accepts no parameters".into(),
            ))
        }
    }

    fn configure(&mut self, run: &RunSpec, parameters: Value) -> Result<(), StrategyError> {
        if run.strategy != Strategy::descriptor(self).reference
            || !matches!(
                run.trading_profile,
                TradingProfile::Paper | TradingProfile::Live
            )
        {
            return Err(StrategyError::IncompatibleRun(
                "smoke.exec-tester 1.0.0 requires a matching Paper or Live trading run".into(),
            ));
        }
        self.validate_parameters(&parameters)?;
        self.configured_for = Some(run.run_id.clone());
        Ok(())
    }
}

impl SignalStrategy for SmokeExecTester {
    fn descriptor(&self) -> StrategyDescriptor {
        Strategy::descriptor(self)
    }

    fn on_quote(&mut self, _quote: &QuoteSnapshot) -> Vec<StrategyIntent> {
        // Order-free by contract: never emits orders in either Paper or Backtest.
        Vec::new()
    }

    fn reset(&mut self) {}
}

/// Market-data input source driving [`EmaCrossStrategy`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EmaPriceSource {
    /// Drive EMA updates from top-of-book quote midpoints (default, backward compatible).
    #[default]
    QuoteMid,
    /// Drive EMA updates strictly from closed K-line bar close prices, ignoring quote ticks.
    BarClose,
}

/// Version 1 parameter schema for [`EmaCrossStrategy`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EmaCrossParameters {
    pub fast_period: usize,
    pub slow_period: usize,
    pub trade_size: String,
    #[serde(default)]
    pub price_source: EmaPriceSource,
}

impl EmaCrossParameters {
    pub fn parse_and_validate(parameters: &Value) -> Result<Self, StrategyError> {
        let parsed: Self = serde_json::from_value(parameters.clone()).map_err(|_| {
            StrategyError::InvalidParameters("invalid trend.ema-cross v1 parameters".into())
        })?;
        if parsed.fast_period < 2 {
            return Err(StrategyError::InvalidParameters(
                "fast_period must be >= 2".into(),
            ));
        }
        if parsed.slow_period <= parsed.fast_period {
            return Err(StrategyError::InvalidParameters(
                "slow_period must be strictly greater than fast_period".into(),
            ));
        }
        validate_positive_quantity_str(&parsed.trade_size)?;
        Ok(parsed)
    }
}

pub(crate) fn validate_positive_quantity_str(raw: &str) -> Result<(), StrategyError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.bytes().any(|b| !matches!(b, b'0'..=b'9' | b'.')) {
        return Err(StrategyError::InvalidParameters(
            "trade_size must be a plain positive decimal string".into(),
        ));
    }
    let parsed: f64 = trimmed.parse().map_err(|_| {
        StrategyError::InvalidParameters("trade_size is not a valid decimal".into())
    })?;
    if !parsed.is_finite() || parsed <= 0.0 {
        return Err(StrategyError::InvalidParameters(
            "trade_size must be strictly positive".into(),
        ));
    }
    Ok(())
}

#[derive(Clone, Debug)]
struct EmaState {
    period: usize,
    alpha: f64,
    count: usize,
    value: Option<f64>,
}

impl EmaState {
    fn new(period: usize) -> Self {
        Self {
            period,
            alpha: 2.0 / (period as f64 + 1.0),
            count: 0,
            value: None,
        }
    }

    fn update(&mut self, sample: f64) {
        self.count += 1;
        let next = match self.value {
            None => sample,
            Some(prev) => self.alpha.mul_add(sample - prev, prev),
        };
        self.value = Some(next);
    }

    fn is_initialized(&self) -> bool {
        self.count >= self.period && self.value.is_some()
    }

    fn value(&self) -> f64 {
        self.value.unwrap_or(0.0)
    }
}

#[derive(Clone, Debug)]
struct InstrumentEmaState {
    fast_ema: EmaState,
    slow_ema: EmaState,
    prev_fast_above: Option<bool>,
}

impl InstrumentEmaState {
    fn new(fast_period: usize, slow_period: usize) -> Self {
        Self {
            fast_ema: EmaState::new(fast_period),
            slow_ema: EmaState::new(slow_period),
            prev_fast_above: None,
        }
    }
}

/// Deterministic dual-EMA crossover strategy shared identically across Backtest and Paper.
///
/// Tracks independent per-instrument indicator states so multi-instrument runs never mix prices
/// across symbols.
#[derive(Clone, Debug)]
pub struct EmaCrossStrategy {
    params: EmaCrossParameters,
    states: BTreeMap<InstrumentId, InstrumentEmaState>,
    configured_for: Option<mountainsea_core::RunId>,
}

impl Default for EmaCrossStrategy {
    fn default() -> Self {
        Self::new(EmaCrossParameters {
            fast_period: 5,
            slow_period: 15,
            trade_size: "0.010".into(),
            price_source: EmaPriceSource::QuoteMid,
        })
        .expect("default EmaCrossParameters must be valid")
    }
}

impl EmaCrossStrategy {
    pub fn new(params: EmaCrossParameters) -> Result<Self, StrategyError> {
        let validated =
            EmaCrossParameters::parse_and_validate(&serde_json::to_value(&params).map_err(
                |_| StrategyError::InvalidParameters("failed to encode parameters".into()),
            )?)?;
        Ok(Self {
            params: validated,
            states: BTreeMap::new(),
            configured_for: None,
        })
    }

    #[must_use]
    pub fn parameters(&self) -> &EmaCrossParameters {
        &self.params
    }

    fn process_sample(&mut self, instrument_id: &InstrumentId, sample: f64) -> Vec<StrategyIntent> {
        if !sample.is_finite() || sample <= 0.0 {
            return Vec::new();
        }
        let fast_period = self.params.fast_period;
        let slow_period = self.params.slow_period;
        let state = self
            .states
            .entry(instrument_id.clone())
            .or_insert_with(|| InstrumentEmaState::new(fast_period, slow_period));

        state.fast_ema.update(sample);
        state.slow_ema.update(sample);

        if !state.fast_ema.is_initialized() || !state.slow_ema.is_initialized() {
            return Vec::new();
        }

        let fast_above = state.fast_ema.value() > state.slow_ema.value();
        let mut intents = Vec::new();
        if let Some(prev) = state.prev_fast_above {
            if fast_above && !prev {
                intents.push(StrategyIntent::SubmitMarketOrder {
                    instrument_id: instrument_id.clone(),
                    side: OrderSide::Buy,
                    quantity: self.params.trade_size.clone(),
                });
            } else if !fast_above && prev {
                intents.push(StrategyIntent::SubmitMarketOrder {
                    instrument_id: instrument_id.clone(),
                    side: OrderSide::Sell,
                    quantity: self.params.trade_size.clone(),
                });
            }
        }
        state.prev_fast_above = Some(fast_above);
        intents
    }
}

impl Strategy for EmaCrossStrategy {
    fn descriptor(&self) -> StrategyDescriptor {
        StrategyDescriptor {
            reference: StrategyRef {
                key: EMA_CROSS_STRATEGY_KEY.into(),
                version: EMA_CROSS_STRATEGY_VERSION.into(),
            },
            parameter_schema_version: 1,
        }
    }

    fn validate_parameters(&self, parameters: &Value) -> Result<(), StrategyError> {
        let _ = EmaCrossParameters::parse_and_validate(parameters)?;
        Ok(())
    }

    fn configure(&mut self, run: &RunSpec, parameters: Value) -> Result<(), StrategyError> {
        if run.strategy != Strategy::descriptor(self).reference
            || !matches!(
                run.trading_profile,
                TradingProfile::Backtest | TradingProfile::Paper | TradingProfile::Live
            )
        {
            return Err(StrategyError::IncompatibleRun(
                "trend.ema-cross 1.0.0 supports Backtest, Paper, and Live runs".into(),
            ));
        }
        let validated = EmaCrossParameters::parse_and_validate(&parameters)?;
        self.states.clear();
        self.params = validated;
        self.configured_for = Some(run.run_id.clone());
        Ok(())
    }
}

impl SignalStrategy for EmaCrossStrategy {
    fn descriptor(&self) -> StrategyDescriptor {
        Strategy::descriptor(self)
    }

    fn on_quote(&mut self, quote: &QuoteSnapshot) -> Vec<StrategyIntent> {
        if self.params.price_source != EmaPriceSource::QuoteMid {
            return Vec::new();
        }
        if !quote.bid.is_finite() || !quote.ask.is_finite() || quote.bid <= 0.0 || quote.ask <= 0.0
        {
            return Vec::new();
        }
        self.process_sample(&quote.instrument_id, quote.midpoint())
    }

    fn on_bar(&mut self, bar: &BarSnapshot) -> Vec<StrategyIntent> {
        if self.params.price_source != EmaPriceSource::BarClose {
            return Vec::new();
        }
        self.process_sample(&bar.instrument_id, bar.close)
    }

    fn reset(&mut self) {
        self.states.clear();
    }
}

pub fn static_strategy(key: &str, version: &str) -> Result<Box<dyn Strategy>, StrategyError> {
    match (key, version) {
        (SMOKE_STRATEGY_KEY, SMOKE_STRATEGY_VERSION) => Ok(Box::<SmokeExecTester>::default()),
        (EMA_CROSS_STRATEGY_KEY, EMA_CROSS_STRATEGY_VERSION) => {
            Ok(Box::<EmaCrossStrategy>::default())
        }
        _ if is_native_strategy(key, version) => static_native_strategy(key, version),
        _ => {
            if let Some(provider) = external_provider()
                && let Some(strategy) = provider.static_strategy(key, version)?
            {
                return Ok(strategy);
            }
            Err(StrategyError::IncompatibleRun(
                "strategy key or version is not statically registered".into(),
            ))
        }
    }
}

/// Resolves and validates a shared runtime-independent [`SignalStrategy`] from the static
/// registry. Both Backtest and Paper adapters instantiate strategies exclusively through here.
pub fn static_signal_strategy(
    key: &str,
    version: &str,
    parameters: &Value,
) -> Result<Box<dyn SignalStrategy>, StrategyError> {
    match (key, version) {
        (SMOKE_STRATEGY_KEY, SMOKE_STRATEGY_VERSION) => {
            let smoke = SmokeExecTester::default();
            smoke.validate_parameters(parameters)?;
            Ok(Box::new(smoke))
        }
        (EMA_CROSS_STRATEGY_KEY, EMA_CROSS_STRATEGY_VERSION) => {
            let parsed = EmaCrossParameters::parse_and_validate(parameters)?;
            Ok(Box::new(EmaCrossStrategy::new(parsed)?))
        }
        _ => {
            if let Some(provider) = external_provider()
                && let Some(strategy) = provider.static_signal_strategy(key, version, parameters)?
            {
                return Ok(strategy);
            }
            Err(StrategyError::IncompatibleRun(
                "strategy key or version is not statically registered".into(),
            ))
        }
    }
}

#[cfg(test)]
mod task6_tests;

#[cfg(test)]
mod ema_cross_tests {
    use super::*;

    fn quote(mid: f64, ts_event_ns: u64) -> QuoteSnapshot {
        QuoteSnapshot {
            instrument_id: InstrumentId("BTCUSDT-PERP.BINANCE".into()),
            bid: mid - 0.5,
            ask: mid + 0.5,
            ts_event_ns,
        }
    }

    #[test]
    fn ema_cross_validates_parameters_strictly() {
        assert!(
            static_signal_strategy(
                EMA_CROSS_STRATEGY_KEY,
                EMA_CROSS_STRATEGY_VERSION,
                &json!({"fast_period": 5, "slow_period": 15, "trade_size": "0.010"})
            )
            .is_ok()
        );
        assert!(
            static_signal_strategy(
                EMA_CROSS_STRATEGY_KEY,
                EMA_CROSS_STRATEGY_VERSION,
                &json!({"fast_period": 1, "slow_period": 15, "trade_size": "0.010"})
            )
            .is_err()
        );
        assert!(
            static_signal_strategy(
                EMA_CROSS_STRATEGY_KEY,
                EMA_CROSS_STRATEGY_VERSION,
                &json!({"fast_period": 10, "slow_period": 10, "trade_size": "0.010"})
            )
            .is_err()
        );
        assert!(
            static_signal_strategy(
                EMA_CROSS_STRATEGY_KEY,
                EMA_CROSS_STRATEGY_VERSION,
                &json!({"fast_period": 5, "slow_period": 15, "trade_size": "0"})
            )
            .is_err()
        );
        assert!(
            static_signal_strategy(
                EMA_CROSS_STRATEGY_KEY,
                EMA_CROSS_STRATEGY_VERSION,
                &json!({"fast_period": 5, "slow_period": 15, "trade_size": "0.010", "extra": 1})
            )
            .is_err()
        );
    }

    #[test]
    fn ema_cross_emits_deterministic_buy_and_sell_crossovers_and_resets_cleanly() {
        let mut strategy = static_signal_strategy(
            EMA_CROSS_STRATEGY_KEY,
            EMA_CROSS_STRATEGY_VERSION,
            &json!({"fast_period": 3, "slow_period": 6, "trade_size": "0.010"}),
        )
        .unwrap();

        let mut prices = vec![50_000.0; 8];
        for i in 1..=12 {
            prices.push(50_000.0 + f64::from(i) * 50.0);
        }
        for i in 1..=16 {
            prices.push(50_600.0 - f64::from(i) * 50.0);
        }

        let run_once = |strat: &mut Box<dyn SignalStrategy>| -> Vec<OrderSide> {
            let mut sides = Vec::new();
            for (idx, mid) in prices.iter().enumerate() {
                for intent in strat.on_quote(&quote(*mid, (idx as u64 + 1) * 1_000_000_000)) {
                    match intent {
                        StrategyIntent::SubmitMarketOrder { side, quantity, .. } => {
                            assert_eq!(quantity, "0.010");
                            sides.push(side);
                        }
                        StrategyIntent::ClosePosition { .. } => {}
                    }
                }
            }
            sides
        };

        let first = run_once(&mut strategy);
        assert_eq!(first, vec![OrderSide::Buy, OrderSide::Sell]);

        strategy.reset();
        let second = run_once(&mut strategy);
        assert_eq!(first, second);
    }

    #[test]
    fn smoke_signal_strategy_never_emits_orders() {
        let mut smoke =
            static_signal_strategy(SMOKE_STRATEGY_KEY, SMOKE_STRATEGY_VERSION, &json!({})).unwrap();
        assert!(smoke.on_quote(&quote(50_000.0, 1_000_000_000)).is_empty());
        assert!(
            smoke
                .on_bar(&BarSnapshot {
                    instrument_id: InstrumentId("BTCUSDT-PERP.BINANCE".into()),
                    interval: BarInterval::Minute1,
                    open: 50_000.0,
                    high: 50_100.0,
                    low: 49_900.0,
                    close: 50_050.0,
                    volume: 10.0,
                    ts_event_ns: 60_000_000_000,
                })
                .is_empty()
        );
    }

    #[test]
    fn ema_cross_tracks_multiple_instruments_independently() {
        let mut strategy = static_signal_strategy(
            EMA_CROSS_STRATEGY_KEY,
            EMA_CROSS_STRATEGY_VERSION,
            &json!({"fast_period": 3, "slow_period": 6, "trade_size": "0.010"}),
        )
        .unwrap();

        let btc = InstrumentId("BTCUSDT-PERP.BINANCE".into());
        let eth = InstrumentId("ETHUSDT-PERP.BINANCE".into());

        let mut btc_sides = Vec::new();
        let mut eth_sides = Vec::new();
        for i in 0_u64..30 {
            let btc_mid = if i < 8 {
                50_000.0
            } else if i < 18 {
                50_000.0 + ((i - 7) as f64) * 50.0
            } else {
                50_500.0 - ((i - 17) as f64) * 60.0
            };
            // ETH moves strictly downward after warmup: should emit Sell only, never confused by BTC's $50k price.
            let eth_mid = if i < 8 {
                2_500.0
            } else {
                2_500.0 - ((i - 7) as f64) * 10.0
            };
            for (inst, mid, out) in [
                (&btc, btc_mid, &mut btc_sides),
                (&eth, eth_mid, &mut eth_sides),
            ] {
                let q = QuoteSnapshot {
                    instrument_id: inst.clone(),
                    bid: mid - 0.5,
                    ask: mid + 0.5,
                    ts_event_ns: (i + 1) * 1_000_000_000,
                };
                for intent in strategy.on_quote(&q) {
                    match intent {
                        StrategyIntent::SubmitMarketOrder {
                            instrument_id,
                            side,
                            ..
                        } => {
                            assert_eq!(&instrument_id, inst);
                            out.push(side);
                        }
                        StrategyIntent::ClosePosition { .. } => {}
                    }
                }
            }
        }
        assert_eq!(btc_sides, vec![OrderSide::Buy, OrderSide::Sell]);
        assert!(eth_sides.is_empty());
    }

    #[test]
    fn ema_cross_bar_close_mode_reacts_only_to_bars_and_ignores_quotes() {
        let mut strategy = static_signal_strategy(
            EMA_CROSS_STRATEGY_KEY,
            EMA_CROSS_STRATEGY_VERSION,
            &json!({
                "fast_period": 3,
                "slow_period": 6,
                "trade_size": "0.010",
                "price_source": "bar_close"
            }),
        )
        .unwrap();

        let mut closes = vec![50_000.0; 8];
        for i in 1..=12 {
            closes.push(50_000.0 + f64::from(i) * 50.0);
        }
        for i in 1..=16 {
            closes.push(50_600.0 - f64::from(i) * 50.0);
        }

        let mut sides = Vec::new();
        for (idx, close) in closes.iter().enumerate() {
            // Interleaved quote ticks must be ignored in bar_close mode.
            assert!(
                strategy
                    .on_quote(&quote(close + 5_000.0, (idx as u64 + 1) * 1_000_000_000))
                    .is_empty()
            );
            let bar = BarSnapshot {
                instrument_id: InstrumentId("BTCUSDT-PERP.BINANCE".into()),
                interval: BarInterval::Minute1,
                open: *close,
                high: *close + 10.0,
                low: *close - 10.0,
                close: *close,
                volume: 5.0,
                ts_event_ns: (idx as u64 + 1) * 60_000_000_000,
            };
            for intent in strategy.on_bar(&bar) {
                match intent {
                    StrategyIntent::SubmitMarketOrder { side, .. } => sides.push(side),
                    StrategyIntent::ClosePosition { .. } => {}
                }
            }
        }
        assert_eq!(sides, vec![OrderSide::Buy, OrderSide::Sell]);
    }
}
