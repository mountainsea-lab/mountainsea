//! Simple Moving Average (SMA).

use std::{
    collections::VecDeque,
    fmt::{self, Display},
};

use crate::indicators::{
    Indicator, IndicatorError, MovingAverage, OhlcvBar, SMA_RESEED_WINDOWS, validate_period,
};

/// Simple Moving Average (SMA) with bounded circular buffer and periodic sum reseed.
#[derive(Clone, Debug)]
pub struct SimpleMovingAverage {
    pub period: usize,
    pub value: f64,
    pub count: usize,
    pub initialized: bool,
    has_inputs: bool,
    inputs: VecDeque<f64>,
    running_sum: f64,
    updates_since_reseed: usize,
}

impl Display for SimpleMovingAverage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}({})", self.name(), self.period)
    }
}

impl SimpleMovingAverage {
    #[must_use]
    pub fn new(period: usize) -> Self {
        Self::new_checked(period).expect("valid SimpleMovingAverage period")
    }

    pub fn new_checked(period: usize) -> Result<Self, IndicatorError> {
        validate_period("SimpleMovingAverage", "period", period)?;
        Ok(Self {
            period,
            value: 0.0,
            count: 0,
            initialized: false,
            has_inputs: false,
            inputs: VecDeque::with_capacity(period),
            running_sum: 0.0,
            updates_since_reseed: 0,
        })
    }
}

impl Indicator for SimpleMovingAverage {
    fn name(&self) -> String {
        stringify!(SimpleMovingAverage).to_owned()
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
        self.running_sum = 0.0;
        self.updates_since_reseed = 0;
    }
}

impl MovingAverage for SimpleMovingAverage {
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
        if self.inputs.len() == self.period
            && let Some(evicted) = self.inputs.pop_front()
        {
            self.running_sum -= evicted;
        }
        self.inputs.push_back(value);
        self.running_sum += value;
        self.updates_since_reseed += 1;

        let reseed_every = self.period.saturating_mul(SMA_RESEED_WINDOWS).max(16);
        if self.updates_since_reseed >= reseed_every {
            self.running_sum = self.inputs.iter().copied().sum();
            self.updates_since_reseed = 0;
        }

        self.value = self.running_sum / self.inputs.len() as f64;
        if self.inputs.len() >= self.period {
            self.initialized = true;
        }
    }
}
