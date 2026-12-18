//! Wilder's Moving Average (RMA).

use std::fmt::{self, Display};

use crate::indicators::{Indicator, IndicatorError, MovingAverage, OhlcvBar, validate_period};

/// Wilder's Moving Average (RMA, `alpha = 1 / period`), SMA-seeded over the first `period` inputs
/// (matching both `nautilus_indicators::average::rma` and TA-Lib Wilder smoothing).
#[derive(Clone, Debug)]
pub struct WilderMovingAverage {
    pub period: usize,
    pub alpha: f64,
    pub value: f64,
    pub count: usize,
    pub initialized: bool,
    has_inputs: bool,
    seed_sum: f64,
}

impl Display for WilderMovingAverage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}({})", self.name(), self.period)
    }
}

impl WilderMovingAverage {
    #[must_use]
    pub fn new(period: usize) -> Self {
        Self::new_checked(period).expect("valid WilderMovingAverage period")
    }

    pub fn new_checked(period: usize) -> Result<Self, IndicatorError> {
        validate_period("WilderMovingAverage", "period", period)?;
        Ok(Self {
            period,
            alpha: 1.0 / period as f64,
            value: 0.0,
            count: 0,
            initialized: false,
            has_inputs: false,
            seed_sum: 0.0,
        })
    }
}

impl Indicator for WilderMovingAverage {
    fn name(&self) -> String {
        stringify!(WilderMovingAverage).to_owned()
    }

    fn has_inputs(&self) -> bool {
        self.has_inputs
    }

    fn initialized(&self) -> bool {
        self.initialized
    }

    fn handle_ohlcv(&mut self, bar: &OhlcvBar) {
        self.update_raw(bar.close);
    }

    fn handle_price(&mut self, price: f64) -> Result<(), IndicatorError> {
        self.update_raw(price);
        Ok(())
    }

    fn reset(&mut self) {
        self.value = 0.0;
        self.count = 0;
        self.has_inputs = false;
        self.initialized = false;
        self.seed_sum = 0.0;
    }
}

impl MovingAverage for WilderMovingAverage {
    fn value(&self) -> f64 {
        self.value
    }

    fn count(&self) -> usize {
        self.count
    }

    fn update_raw(&mut self, value: f64) {
        if !value.is_finite() {
            return;
        }
        self.has_inputs = true;
        self.count += 1;
        if self.count < self.period {
            self.seed_sum += value;
            return;
        }
        if self.count == self.period {
            self.seed_sum += value;
            self.value = self.seed_sum / self.period as f64;
            self.initialized = true;
            return;
        }
        self.value = self.alpha.mul_add(value, (1.0 - self.alpha) * self.value);
    }
}
