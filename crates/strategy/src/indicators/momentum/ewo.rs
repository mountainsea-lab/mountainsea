//! Elliott Wave Oscillator (EWO).

use std::fmt::{self, Display};

use crate::indicators::{
    Indicator, IndicatorError, MovingAverage, OhlcvBar, average::ExponentialMovingAverage,
    validate_period,
};

/// Elliott Wave Oscillator (EWO): `(EMA(fast_period) - EMA(slow_period)) / close * 100.0`.
#[derive(Clone, Debug)]
pub struct ElliottWaveOscillator {
    pub fast_period: usize,
    pub slow_period: usize,
    pub value: f64,
    pub count: usize,
    pub initialized: bool,
    has_inputs: bool,
    fast_ema: ExponentialMovingAverage,
    slow_ema: ExponentialMovingAverage,
}

impl Display for ElliottWaveOscillator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}({},{})",
            self.name(),
            self.fast_period,
            self.slow_period
        )
    }
}

impl ElliottWaveOscillator {
    #[must_use]
    pub fn new(fast_period: usize, slow_period: usize) -> Self {
        Self::new_checked(fast_period, slow_period).expect("valid ElliottWaveOscillator parameters")
    }

    pub fn new_checked(fast_period: usize, slow_period: usize) -> Result<Self, IndicatorError> {
        validate_period("ElliottWaveOscillator", "fast_period", fast_period)?;
        validate_period("ElliottWaveOscillator", "slow_period", slow_period)?;
        if fast_period >= slow_period {
            return Err(IndicatorError::InvalidParameter {
                indicator: "ElliottWaveOscillator",
                reason: format!(
                    "fast_period ({fast_period}) must be strictly less than slow_period ({slow_period})"
                ),
            });
        }
        Ok(Self {
            fast_period,
            slow_period,
            value: 0.0,
            count: 0,
            initialized: false,
            has_inputs: false,
            fast_ema: ExponentialMovingAverage::new_checked(fast_period)?,
            slow_ema: ExponentialMovingAverage::new_checked(slow_period)?,
        })
    }

    pub fn update_raw(&mut self, close: f64) {
        if !close.is_finite() || close <= 0.0 {
            return;
        }
        self.has_inputs = true;
        self.count += 1;
        self.fast_ema.update_raw(close);
        self.slow_ema.update_raw(close);
        if self.fast_ema.initialized && self.slow_ema.initialized {
            self.value = (self.fast_ema.value - self.slow_ema.value) / close * 100.0;
            self.initialized = true;
        }
    }
}

impl Indicator for ElliottWaveOscillator {
    fn name(&self) -> String {
        stringify!(ElliottWaveOscillator).to_owned()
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
        self.fast_ema.reset();
        self.slow_ema.reset();
    }
}
