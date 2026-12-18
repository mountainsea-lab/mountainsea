//! Shifted sliding window arithmetic mean (`ShiftedRollingMean`).

use std::{
    collections::VecDeque,
    fmt::{self, Display},
};

use crate::indicators::{Indicator, IndicatorError, MAX_PERIOD, OhlcvBar, window::RollingMean};

/// Delayed sliding window arithmetic mean (`series.shift(shift).rolling(period).mean()`).
///
/// Uses a bounded delay line of length `shift` feeding a [`RollingMean`] of length `period`,
/// reaching `initialized = true` after `shift + period` valid inputs.
#[derive(Clone, Debug)]
pub struct ShiftedRollingMean {
    pub shift: usize,
    pub period: usize,
    pub value: f64,
    pub count: usize,
    pub initialized: bool,
    has_inputs: bool,
    delay: VecDeque<f64>,
    mean: RollingMean,
}

impl Display for ShiftedRollingMean {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}({},{})", self.name(), self.shift, self.period)
    }
}

impl ShiftedRollingMean {
    #[must_use]
    pub fn new(shift: usize, period: usize) -> Self {
        Self::new_checked(shift, period).expect("valid ShiftedRollingMean parameters")
    }

    pub fn new_checked(shift: usize, period: usize) -> Result<Self, IndicatorError> {
        if shift > MAX_PERIOD {
            return Err(IndicatorError::InvalidPeriod {
                indicator: "ShiftedRollingMean",
                field: "shift",
                value: shift,
            });
        }
        let mean = RollingMean::new_checked(period)?;
        Ok(Self {
            shift,
            period,
            value: 0.0,
            count: 0,
            initialized: false,
            has_inputs: false,
            delay: VecDeque::with_capacity(shift),
            mean,
        })
    }

    pub fn update_raw(&mut self, value: f64) {
        if !value.is_finite() {
            return;
        }
        self.has_inputs = true;
        self.count += 1;

        if self.shift == 0 {
            self.mean.update_raw(value);
        } else if self.delay.len() < self.shift {
            self.delay.push_back(value);
            return;
        } else {
            let shifted_value = self.delay.pop_front().expect("delay buffer non-empty");
            self.delay.push_back(value);
            self.mean.update_raw(shifted_value);
        }

        if self.mean.initialized {
            self.value = self.mean.value;
            self.initialized = true;
        }
    }
}

impl Indicator for ShiftedRollingMean {
    fn name(&self) -> String {
        stringify!(ShiftedRollingMean).to_owned()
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
        self.delay.clear();
        self.mean.reset();
    }
}
