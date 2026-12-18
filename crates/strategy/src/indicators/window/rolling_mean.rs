//! Bounded-memory O(1) sliding window arithmetic mean (`RollingMean`).

use std::{
    collections::VecDeque,
    fmt::{self, Display},
};

use crate::indicators::{Indicator, IndicatorError, OhlcvBar, SMA_RESEED_WINDOWS, validate_period};

/// Sliding window arithmetic mean (`series.rolling(period).mean()`).
#[derive(Clone, Debug)]
pub struct RollingMean {
    pub period: usize,
    pub value: f64,
    pub count: usize,
    pub initialized: bool,
    has_inputs: bool,
    window: VecDeque<f64>,
    running_sum: f64,
    updates_since_reseed: usize,
}

impl Display for RollingMean {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}({})", self.name(), self.period)
    }
}

impl RollingMean {
    #[must_use]
    pub fn new(period: usize) -> Self {
        Self::new_checked(period).expect("valid RollingMean period")
    }

    pub fn new_checked(period: usize) -> Result<Self, IndicatorError> {
        validate_period("RollingMean", "period", period)?;
        Ok(Self {
            period,
            value: 0.0,
            count: 0,
            initialized: false,
            has_inputs: false,
            window: VecDeque::with_capacity(period),
            running_sum: 0.0,
            updates_since_reseed: 0,
        })
    }

    pub fn update_raw(&mut self, value: f64) {
        if !value.is_finite() {
            return;
        }
        self.has_inputs = true;
        self.count += 1;
        if self.window.len() == self.period
            && let Some(evicted) = self.window.pop_front()
        {
            self.running_sum -= evicted;
        }
        self.window.push_back(value);
        self.running_sum += value;
        self.updates_since_reseed += 1;

        let reseed_every = self.period.saturating_mul(SMA_RESEED_WINDOWS).max(16);
        if self.updates_since_reseed >= reseed_every {
            self.running_sum = self.window.iter().copied().sum();
            self.updates_since_reseed = 0;
        }

        if self.window.len() >= self.period {
            self.value = self.running_sum / self.period as f64;
            self.initialized = true;
        }
    }
}

impl Indicator for RollingMean {
    fn name(&self) -> String {
        stringify!(RollingMean).to_owned()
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
        self.window.clear();
        self.running_sum = 0.0;
        self.updates_since_reseed = 0;
    }
}
