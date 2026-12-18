//! Linearly Weighted Moving Average (WMA).

use std::{
    collections::VecDeque,
    fmt::{self, Display},
};

use crate::indicators::{Indicator, IndicatorError, MovingAverage, OhlcvBar, validate_period};

/// Linearly Weighted Moving Average (WMA), matching `nautilus_indicators::average::wma`.
#[derive(Clone, Debug)]
pub struct WeightedMovingAverage {
    pub period: usize,
    pub value: f64,
    pub count: usize,
    pub initialized: bool,
    has_inputs: bool,
    inputs: VecDeque<f64>,
    weight_denom: f64,
}

impl Display for WeightedMovingAverage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}({})", self.name(), self.period)
    }
}

impl WeightedMovingAverage {
    #[must_use]
    pub fn new(period: usize) -> Self {
        Self::new_checked(period).expect("valid WeightedMovingAverage period")
    }

    pub fn new_checked(period: usize) -> Result<Self, IndicatorError> {
        validate_period("WeightedMovingAverage", "period", period)?;
        let weight_denom = (period as f64) * (period as f64 + 1.0) * 0.5;
        Ok(Self {
            period,
            value: 0.0,
            count: 0,
            initialized: false,
            has_inputs: false,
            inputs: VecDeque::with_capacity(period),
            weight_denom,
        })
    }
}

impl Indicator for WeightedMovingAverage {
    fn name(&self) -> String {
        stringify!(WeightedMovingAverage).to_owned()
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
        self.inputs.clear();
    }
}

impl MovingAverage for WeightedMovingAverage {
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
        if self.inputs.len() == self.period {
            let _ = self.inputs.pop_front();
        }
        self.inputs.push_back(value);
        if self.inputs.len() < self.period {
            return;
        }
        let weighted_sum: f64 = self
            .inputs
            .iter()
            .enumerate()
            .map(|(idx, &v)| (idx + 1) as f64 * v)
            .sum();
        self.value = weighted_sum / self.weight_denom;
        self.initialized = true;
    }
}
