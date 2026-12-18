//! MountainSea custom technical indicators module.
//!
//! Designed to match `nautilus_indicators` conventions 1-to-1 while keeping default
//! `mountainsea-strategy` builds 100% zero-Nautilus and offline-clean:
//!
//! - Uniform [`Indicator`] and [`MovingAverage`] traits (`name`, `has_inputs`, `initialized`,
//!   `handle_ohlcv`, `reset`, `value`, `count`, `update_raw`);
//! - Validated `new_checked` constructors alongside ergonomic `new` panicking constructors with
//!   shared [`MAX_PERIOD`] (`1 << 24`) and non-finite input guards (`NaN` / `±inf` ignored);
//! - Under `#[cfg(feature = "nautilus")]`, [`IndicatorCell`] implements Nautilus's native
//!   `nautilus_common::actor::indicators::ActorIndicator` (`SharedActorIndicator`), so every
//!   custom indicator can be registered directly with `DataActor::register_indicator_for_bars` /
//!   `quotes` / `trades` and automatically receives both live events and `request_bars` warmup
//!   data.
//!
//! ## Adding a new custom indicator
//! 1. Create `<category>/<indicator_name>.rs` under the matching category directory (`average/`,
//!    `momentum/`, `volatility/`, `volume/`, `window/`, `transform/`, or a new category directory);
//! 2. Implement `Display`, `new_checked` / `new`, `update_raw`, and [`Indicator`];
//! 3. Export it from `<category>/mod.rs` and re-export from this `mod.rs`, then add deterministic
//!    numerical unit tests.

pub mod average;
pub mod momentum;
pub mod transform;
pub mod volatility;
pub mod volume;
pub mod window;

use std::fmt::{self, Debug, Display};

use thiserror::Error;

pub use average::{
    ExponentialMovingAverage, HullMovingAverage, MovingAverageFactory, MovingAverageType,
    SimpleMovingAverage, WeightedMovingAverage, WilderMovingAverage,
};
pub use momentum::{
    ElliottWaveOscillator, MovingAverageConvergenceDivergence, RelativeStrengthIndex,
};
pub use transform::{TimeframeBarAggregator, bar_interval_fixed_nanos};
pub use volatility::{AverageTrueRange, NormalizedAtr};
pub use volume::PumpDumpProtection;
pub use window::{CrossDetector, CrossDirection, RollingMean, RollingSum, ShiftedRollingMean};

/// Maximum lookback window accepted by windowed indicators (matches `nautilus_indicators::support::MAX_PERIOD`).
pub const MAX_PERIOD: usize = 1 << 24;

/// Reseed interval (in multiples of `period`) for O(1) running sums to eliminate floating-point
/// drift (matches `nautilus_indicators::support::SMA_RESEED_WINDOWS`).
pub(crate) const SMA_RESEED_WINDOWS: usize = 16;

/// Typed construction/configuration error for validated `new_checked` indicator constructors.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum IndicatorError {
    #[error("{indicator}: {field} must be in 1..={MAX_PERIOD} (received {value})")]
    InvalidPeriod {
        indicator: &'static str,
        field: &'static str,
        value: usize,
    },
    #[error("{indicator}: {reason}")]
    InvalidParameter {
        indicator: &'static str,
        reason: String,
    },
}

/// Pure, runtime-independent OHLCV candle bar input for indicators (zero Nautilus dependencies).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct OhlcvBar {
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
    pub ts_event_ns: u64,
}

impl OhlcvBar {
    #[must_use]
    pub const fn new(
        open: f64,
        high: f64,
        low: f64,
        close: f64,
        volume: f64,
        ts_event_ns: u64,
    ) -> Self {
        Self {
            open,
            high,
            low,
            close,
            volume,
            ts_event_ns,
        }
    }

    #[must_use]
    pub fn is_valid(&self) -> bool {
        self.open.is_finite()
            && self.high.is_finite()
            && self.low.is_finite()
            && self.close.is_finite()
            && self.volume.is_finite()
            && self.high >= self.low
            && self.open >= self.low
            && self.open <= self.high
            && self.close >= self.low
            && self.close <= self.high
            && self.volume >= 0.0
    }
}

/// Common indicator interface aligned with `nautilus_indicators::indicator::Indicator`.
#[allow(unused_variables)]
pub trait Indicator: Debug {
    fn name(&self) -> String;

    fn has_inputs(&self) -> bool;

    fn initialized(&self) -> bool;

    /// Feeds a runtime-independent OHLCV bar into this indicator.
    fn handle_ohlcv(&mut self, bar: &OhlcvBar);

    /// Feeds a scalar price observation (e.g., quote midpoint or trade price) when supported.
    fn handle_price(&mut self, price: f64) -> Result<(), IndicatorError> {
        Err(IndicatorError::InvalidParameter {
            indicator: "Indicator",
            reason: format!("`handle_price` is not supported by `{}`", self.name()),
        })
    }

    fn reset(&mut self);
}

/// Common moving-average interface aligned with `nautilus_indicators::indicator::MovingAverage`.
pub trait MovingAverage: Indicator {
    fn value(&self) -> f64;
    fn count(&self) -> usize;
    fn update_raw(&mut self, value: f64);
}

pub(crate) fn validate_period(
    indicator: &'static str,
    field: &'static str,
    period: usize,
) -> Result<(), IndicatorError> {
    if period == 0 || period > MAX_PERIOD {
        return Err(IndicatorError::InvalidPeriod {
            indicator,
            field,
            value: period,
        });
    }
    Ok(())
}

pub(crate) fn is_valid_hlc(high: f64, low: f64, close: f64) -> bool {
    high.is_finite()
        && low.is_finite()
        && close.is_finite()
        && high >= low
        && close >= low
        && close <= high
}

impl Display for OhlcvBar {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "OhlcvBar(o={},h={},l={},c={},v={},ts={})",
            self.open, self.high, self.low, self.close, self.volume, self.ts_event_ns
        )
    }
}

#[cfg(feature = "nautilus")]
mod nautilus_bridge {
    use std::{
        any::Any,
        cell::{Ref, RefCell, RefMut},
        rc::Rc,
    };

    use nautilus_common::actor::indicators::{ActorIndicator, SharedActorIndicator};
    use nautilus_model::{
        data::{Bar, QuoteTick, TradeTick},
        enums::PriceType,
    };

    use super::{Indicator, OhlcvBar};

    impl From<&Bar> for OhlcvBar {
        fn from(bar: &Bar) -> Self {
            Self {
                open: bar.open.as_f64(),
                high: bar.high.as_f64(),
                low: bar.low.as_f64(),
                close: bar.close.as_f64(),
                volume: bar.volume.as_f64(),
                ts_event_ns: bar.ts_event.as_u64(),
            }
        }
    }

    /// `Rc<IndicatorCell<T>>` bridge allowing any MountainSea custom [`Indicator`] to register
    /// directly with Nautilus `DataActor::register_indicator_for_bars` / `quotes` / `trades` as a
    /// native [`SharedActorIndicator`].
    #[derive(Debug)]
    pub struct IndicatorCell<T: Indicator + 'static> {
        inner: RefCell<T>,
        quote_price_type: PriceType,
    }

    impl<T: Indicator + 'static> IndicatorCell<T> {
        #[must_use]
        pub fn new(indicator: T) -> Rc<Self> {
            Self::with_quote_price_type(indicator, PriceType::Mid)
        }

        #[must_use]
        pub fn with_quote_price_type(indicator: T, quote_price_type: PriceType) -> Rc<Self> {
            Rc::new(Self {
                inner: RefCell::new(indicator),
                quote_price_type,
            })
        }

        #[must_use]
        pub fn borrow(&self) -> Ref<'_, T> {
            self.inner.borrow()
        }

        #[must_use]
        pub fn borrow_mut(&self) -> RefMut<'_, T> {
            self.inner.borrow_mut()
        }

        /// Converts an `Rc<IndicatorCell<T>>` into Nautilus's [`SharedActorIndicator`] handle.
        #[must_use]
        pub fn as_actor_indicator(self: &Rc<Self>) -> SharedActorIndicator {
            Rc::clone(self) as SharedActorIndicator
        }
    }

    impl<T: Indicator + 'static> ActorIndicator for IndicatorCell<T> {
        fn key(&self) -> usize {
            std::ptr::from_ref(self).cast::<()>() as usize
        }

        fn as_any(&self) -> &dyn Any {
            self
        }

        fn initialized(&self) -> anyhow::Result<bool> {
            Ok(self.inner.borrow().initialized())
        }

        fn handle_quote(&self, quote: &QuoteTick) -> anyhow::Result<()> {
            let price = quote.extract_price(self.quote_price_type)?.as_f64();
            self.inner
                .borrow_mut()
                .handle_price(price)
                .map_err(|err| anyhow::anyhow!("{err}"))
        }

        fn handle_trade(&self, trade: &TradeTick) -> anyhow::Result<()> {
            self.inner
                .borrow_mut()
                .handle_price(trade.price.as_f64())
                .map_err(|err| anyhow::anyhow!("{err}"))
        }

        fn handle_bar(&self, bar: &Bar) -> anyhow::Result<()> {
            let ohlcv = OhlcvBar::from(bar);
            self.inner.borrow_mut().handle_ohlcv(&ohlcv);
            Ok(())
        }
    }
}

#[cfg(feature = "nautilus")]
pub use nautilus_bridge::IndicatorCell;

#[cfg(test)]
mod tests;
