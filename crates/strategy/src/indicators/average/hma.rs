//! Hull Moving Average (HMA).

use std::fmt::{self, Display};

use crate::indicators::{
    Indicator, IndicatorError, MovingAverage, OhlcvBar, average::WeightedMovingAverage,
    validate_period,
};

/// Hull Moving Average (HMA), matching both `nautilus_indicators::average::hma` and
/// `qtpylib.hull_moving_average`: `WMA(2 * WMA(n/2) - WMA(n), floor(sqrt(n)))`.
#[derive(Clone, Debug)]
pub struct HullMovingAverage {
    pub period: usize,
    pub value: f64,
    pub count: usize,
    pub initialized: bool,
    has_inputs: bool,
    ma1: WeightedMovingAverage,
    ma2: WeightedMovingAverage,
    ma3: WeightedMovingAverage,
}

impl Display for HullMovingAverage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}({})", self.name(), self.period)
    }
}

impl HullMovingAverage {
    #[must_use]
    pub fn new(period: usize) -> Self {
        Self::new_checked(period).expect("valid HullMovingAverage period")
    }

    pub fn new_checked(period: usize) -> Result<Self, IndicatorError> {
        validate_period("HullMovingAverage", "period", period)?;
        let half = (period / 2).max(1);
        let root = ((period as f64).sqrt() as usize).max(1);
        Ok(Self {
            period,
            value: 0.0,
            count: 0,
            initialized: false,
            has_inputs: false,
            ma1: WeightedMovingAverage::new_checked(half)?,
            ma2: WeightedMovingAverage::new_checked(period)?,
            ma3: WeightedMovingAverage::new_checked(root)?,
        })
    }
}

impl Indicator for HullMovingAverage {
    fn name(&self) -> String {
        stringify!(HullMovingAverage).to_owned()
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
        self.ma1.reset();
        self.ma2.reset();
        self.ma3.reset();
    }
}

impl MovingAverage for HullMovingAverage {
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
        self.ma1.update_raw(value);
        self.ma2.update_raw(value);
        self.count += 1;
        if self.ma1.initialized && self.ma2.initialized {
            self.ma3.update_raw(2.0 * self.ma1.value - self.ma2.value);
            self.initialized = self.ma3.initialized;
            if self.initialized {
                self.value = self.ma3.value;
            }
        }
    }
}
