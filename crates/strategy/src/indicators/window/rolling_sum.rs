//! Bounded-memory O(1) sliding window sum (`RollingSum`).

use std::{
    collections::VecDeque,
    fmt::{self, Display},
};

use crate::indicators::{Indicator, IndicatorError, OhlcvBar, SMA_RESEED_WINDOWS, validate_period};

/// Sliding window sum (`series.rolling(period).sum()`), ideal for signal-window counters such as
/// `lambo2_count` / `eworsi_count`.
#[derive(Clone, Debug)]
pub struct RollingSum {
    pub period: usize,
    pub value: f64,
    pub count: usize,
    pub initialized: bool,
    has_inputs: bool,
    window: VecDeque<f64>,
    running_sum: f64,
    updates_since_reseed: usize,
}

impl Display for RollingSum {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}({})", self.name(), self.period)
    }
}

impl RollingSum {
    #[must_use]
    pub fn new(period: usize) -> Self {
        Self::new_checked(period).expect("valid RollingSum period")
    }

    pub fn new_checked(period: usize) -> Result<Self, IndicatorError> {
        validate_period("RollingSum", "period", period)?;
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

        self.value = self.running_sum;
        if self.window.len() >= self.period {
            self.initialized = true;
        }
    }

    /// Convenience helper for boolean trigger counters (`true -> 1.0`, `false -> 0.0`).
    pub fn update_flag(&mut self, triggered: bool) {
        self.update_raw(if triggered { 1.0 } else { 0.0 });
    }
}

impl Indicator for RollingSum {
    fn name(&self) -> String {
        stringify!(RollingSum).to_owned()
    }

    fn has_inputs(&self) -> bool {
        self.has_inputs
    }

    fn initialized(&self) -> bool {
        self.initialized
    }

    fn handle_ohlcv(&mut self, bar: &OhlcvBar) {
        self.update_raw(bar.volume);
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
