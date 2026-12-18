//! Reference native Nautilus custom strategy template (`native.bar-ema@1.0.0`).
//!
//! Demonstrates how custom strategies live directly under `crates/strategy/src/strategies/` using
//! Nautilus's native `StrategyCore`, `nautilus_strategy!`, `DataActor`, `OrderApi`, and
//! `PortfolioApi`, while leaving Readiness, Telemetry, and Backtest metrics to MountainSea's
//! runtime observer with zero boilerplate inside strategy logic.

use mountainsea_core::{RunId, RunSpec, StrategyRef, TradingProfile};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{Strategy, StrategyDescriptor, StrategyError, validate_positive_quantity_str};

pub const NATIVE_BAR_EMA_KEY: &str = "native.bar-ema";
pub const NATIVE_BAR_EMA_VERSION: &str = "1.0.0";

/// Version 1 parameter schema for `native.bar-ema@1.0.0` (compiled unconditionally without
/// Nautilus dependencies so static CLI validation stays lightweight).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeBarEmaParameters {
    pub fast_period: usize,
    pub slow_period: usize,
    pub trade_size: String,
    /// When `true`, crossing against an open position first submits a `reduce_only` market close
    /// before opening the opposite side.
    #[serde(default)]
    pub reduce_only_exit: bool,
    /// When `true`, `on_stop` closes any open net position via native `close_all_positions`.
    #[serde(default)]
    pub close_on_stop: bool,
}

impl NativeBarEmaParameters {
    pub fn parse_and_validate(parameters: &Value) -> Result<Self, StrategyError> {
        let parsed: Self = serde_json::from_value(parameters.clone()).map_err(|_| {
            StrategyError::InvalidParameters("invalid native.bar-ema v1 parameters".into())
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

/// Zero-Nautilus metadata and parameter validation facade for `native.bar-ema@1.0.0`.
#[derive(Debug, Default)]
pub struct NativeBarEmaSpec {
    configured_for: Option<RunId>,
}

impl Strategy for NativeBarEmaSpec {
    fn descriptor(&self) -> StrategyDescriptor {
        StrategyDescriptor {
            reference: StrategyRef {
                key: NATIVE_BAR_EMA_KEY.into(),
                version: NATIVE_BAR_EMA_VERSION.into(),
            },
            parameter_schema_version: 1,
        }
    }

    fn validate_parameters(&self, parameters: &Value) -> Result<(), StrategyError> {
        let _ = NativeBarEmaParameters::parse_and_validate(parameters)?;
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
                "native.bar-ema 1.0.0 supports Backtest, Paper, and Live runs".into(),
            ));
        }
        let _ = NativeBarEmaParameters::parse_and_validate(&parameters)?;
        self.configured_for = Some(run.run_id.clone());
        Ok(())
    }
}

#[cfg(feature = "nautilus")]
mod nautilus_impl {
    use std::{collections::BTreeMap, str::FromStr};

    use nautilus_common::actor::DataActor;
    use nautilus_model::{
        data::{Bar, BarType},
        enums::{OrderSide, TimeInForce},
        events::OrderFilled,
        identifiers::{ClientId, InstrumentId},
        types::Quantity,
    };
    use nautilus_trading::{
        nautilus_strategy,
        strategy::{Strategy as NautilusStrategy, StrategyConfig, StrategyCore},
    };
    use rust_decimal::Decimal;

    use crate::{
        StrategyError, native::NativeStrategyLaunchContext,
        strategies::native_bar_ema::NativeBarEmaParameters,
    };

    #[derive(Clone, Debug)]
    struct EmaAccumulator {
        period: usize,
        alpha: f64,
        count: usize,
        value: Option<f64>,
    }

    impl EmaAccumulator {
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
    struct PerInstrumentState {
        fast: EmaAccumulator,
        slow: EmaAccumulator,
        prev_fast_above: Option<bool>,
    }

    impl PerInstrumentState {
        fn new(fast_period: usize, slow_period: usize) -> Self {
            Self {
                fast: EmaAccumulator::new(fast_period),
                slow: EmaAccumulator::new(slow_period),
                prev_fast_above: None,
            }
        }
    }

    /// Native Nautilus Rust implementation of `native.bar-ema@1.0.0`.
    ///
    /// Runs identically in `BacktestEngine` and Paper/Sandbox `LiveNode`. Uses native Nautilus
    /// `OrderApi`, `PortfolioApi`, `subscribe_bars`, and `on_bar` without any intermediate
    /// platform intent abstraction.
    #[derive(Debug)]
    pub struct NativeBarEmaStrategy {
        core: StrategyCore,
        instruments: Vec<InstrumentId>,
        bar_types: Vec<BarType>,
        client_id: Option<ClientId>,
        params: NativeBarEmaParameters,
        trade_size: Quantity,
        states: BTreeMap<InstrumentId, PerInstrumentState>,
        fills_seen: u64,
    }

    impl NativeBarEmaStrategy {
        pub fn from_launch_context(
            ctx: NativeStrategyLaunchContext,
        ) -> Result<Self, StrategyError> {
            let params = NativeBarEmaParameters::parse_and_validate(&ctx.parameters)?;
            if ctx.instruments.is_empty() {
                return Err(StrategyError::IncompatibleRun(
                    "native.bar-ema requires at least one instrument".into(),
                ));
            }
            if ctx.bar_types.is_empty() {
                return Err(StrategyError::IncompatibleRun(
                    "native.bar-ema requires at least one bar subscription (e.g. bars:1m)".into(),
                ));
            }
            let trade_size = Quantity::from_str(&params.trade_size).map_err(|_| {
                StrategyError::InvalidParameters("trade_size failed Nautilus Quantity parse".into())
            })?;
            Ok(Self {
                core: StrategyCore::new(StrategyConfig {
                    strategy_id: Some(ctx.strategy_id),
                    manage_stop: false,
                    ..Default::default()
                }),
                instruments: ctx.instruments,
                bar_types: ctx.bar_types,
                client_id: ctx.client_id,
                params,
                trade_size,
                states: BTreeMap::new(),
                fills_seen: 0,
            })
        }

        fn submit_signal_order(
            &mut self,
            instrument_id: InstrumentId,
            side: OrderSide,
        ) -> anyhow::Result<()> {
            if self.params.reduce_only_exit {
                let net_pos = self.portfolio().net_position(&instrument_id);
                let opposing = match side {
                    OrderSide::Buy => net_pos < Decimal::ZERO,
                    OrderSide::Sell => net_pos > Decimal::ZERO,
                };
                if opposing {
                    let close_qty_str = net_pos.abs().normalize().to_string();
                    if let Ok(close_qty) = Quantity::from_str(&close_qty_str) {
                        let close_order = self.order().market(
                            instrument_id,
                            side,
                            close_qty,
                            Some(TimeInForce::Gtc),
                            Some(true),
                            None,
                            None,
                            None,
                            None,
                            None,
                        );
                        self.submit_order(close_order, None, None, None)?;
                    }
                }
            }

            let order = self.order().market(
                instrument_id,
                side,
                self.trade_size,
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
    }

    nautilus_strategy!(NativeBarEmaStrategy, {
        fn on_order_filled(&mut self, event: &OrderFilled) {
            self.fills_seen = self.fills_seen.saturating_add(1);
            log::debug!(
                "native.bar-ema observed fill #{}: instrument={} side={:?} qty={} px={}",
                self.fills_seen,
                event.instrument_id,
                event.order_side,
                event.last_qty,
                event.last_px
            );
        }
    });

    impl DataActor for NativeBarEmaStrategy {
        fn on_start(&mut self) -> anyhow::Result<()> {
            let instruments = self.instruments.clone();
            let bar_types = self.bar_types.clone();
            if self.client_id.is_some() {
                for instrument_id in instruments {
                    self.subscribe_instrument(instrument_id, self.client_id, None);
                }
            }
            for bar_type in bar_types {
                self.subscribe_bars(bar_type, self.client_id, None);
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
            let bar_types = self.bar_types.clone();
            for bar_type in bar_types {
                self.unsubscribe_bars(bar_type, self.client_id, None);
            }
            Ok(())
        }

        fn on_bar(&mut self, bar: &Bar) -> anyhow::Result<()> {
            let instrument_id = bar.bar_type.instrument_id();
            if !self.instruments.contains(&instrument_id) {
                return Ok(());
            }
            let close = bar.close.as_f64();
            if !close.is_finite() || close <= 0.0 {
                return Ok(());
            }

            let fast_period = self.params.fast_period;
            let slow_period = self.params.slow_period;
            let state = self
                .states
                .entry(instrument_id)
                .or_insert_with(|| PerInstrumentState::new(fast_period, slow_period));

            state.fast.update(close);
            state.slow.update(close);
            if !state.fast.is_initialized() || !state.slow.is_initialized() {
                return Ok(());
            }

            let fast_above = state.fast.value() > state.slow.value();
            let signal = match state.prev_fast_above {
                Some(prev) if fast_above && !prev => Some(OrderSide::Buy),
                Some(prev) if !fast_above && prev => Some(OrderSide::Sell),
                _ => None,
            };
            state.prev_fast_above = Some(fast_above);

            if let Some(side) = signal {
                self.submit_signal_order(instrument_id, side)?;
            }
            Ok(())
        }

        fn on_reset(&mut self) -> anyhow::Result<()> {
            self.states.clear();
            self.fills_seen = 0;
            Ok(())
        }
    }
}

#[cfg(feature = "nautilus")]
pub use nautilus_impl::NativeBarEmaStrategy;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn validates_native_bar_ema_parameters_strictly() {
        let valid = NativeBarEmaParameters::parse_and_validate(&json!({
            "fast_period": 5,
            "slow_period": 15,
            "trade_size": "0.010",
            "reduce_only_exit": true,
            "close_on_stop": false
        }))
        .unwrap();
        assert_eq!(valid.fast_period, 5);
        assert_eq!(valid.slow_period, 15);
        assert!(valid.reduce_only_exit);
        assert!(!valid.close_on_stop);

        // Defaults for optional flags
        let minimal = NativeBarEmaParameters::parse_and_validate(&json!({
            "fast_period": 3,
            "slow_period": 6,
            "trade_size": "0.010"
        }))
        .unwrap();
        assert!(!minimal.reduce_only_exit);
        assert!(!minimal.close_on_stop);

        // Invalid cases
        assert!(
            NativeBarEmaParameters::parse_and_validate(&json!({
                "fast_period": 1,
                "slow_period": 6,
                "trade_size": "0.010"
            }))
            .is_err()
        );
        assert!(
            NativeBarEmaParameters::parse_and_validate(&json!({
                "fast_period": 10,
                "slow_period": 10,
                "trade_size": "0.010"
            }))
            .is_err()
        );
        assert!(
            NativeBarEmaParameters::parse_and_validate(&json!({
                "fast_period": 3,
                "slow_period": 6,
                "trade_size": "0.010",
                "unknown": 1
            }))
            .is_err()
        );
    }
}
