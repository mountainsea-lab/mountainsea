//! Moving Average Convergence/Divergence (MACD).

use std::fmt::{self, Display};

use crate::indicators::{
    Indicator, IndicatorError, MovingAverage, OhlcvBar,
    average::{MovingAverageFactory, MovingAverageType},
    validate_period,
};

/// Moving Average Convergence/Divergence (MACD) with signal line and histogram, matching
/// `nautilus_indicators::momentum::macd`.
#[derive(Debug)]
pub struct MovingAverageConvergenceDivergence {
    pub fast_period: usize,
    pub slow_period: usize,
    pub signal_period: usize,
    pub ma_type: MovingAverageType,
    pub value: f64,
    pub signal: f64,
    pub histogram: f64,
    pub count: usize,
    pub initialized: bool,
    has_inputs: bool,
    fast_ma: Box<dyn MovingAverage + Send + Sync>,
    slow_ma: Box<dyn MovingAverage + Send + Sync>,
    signal_ma: Box<dyn MovingAverage + Send + Sync>,
}

impl Display for MovingAverageConvergenceDivergence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}({},{},{},{})",
            self.name(),
            self.fast_period,
            self.slow_period,
            self.signal_period,
            self.ma_type
        )
    }
}

impl MovingAverageConvergenceDivergence {
    #[must_use]
    pub fn new(
        fast_period: usize,
        slow_period: usize,
        signal_period: Option<usize>,
        ma_type: Option<MovingAverageType>,
    ) -> Self {
        Self::new_checked(fast_period, slow_period, signal_period, ma_type)
            .expect("valid MovingAverageConvergenceDivergence parameters")
    }

    pub fn new_checked(
        fast_period: usize,
        slow_period: usize,
        signal_period: Option<usize>,
        ma_type: Option<MovingAverageType>,
    ) -> Result<Self, IndicatorError> {
        validate_period(
            "MovingAverageConvergenceDivergence",
            "fast_period",
            fast_period,
        )?;
        validate_period(
            "MovingAverageConvergenceDivergence",
            "slow_period",
            slow_period,
        )?;
        if fast_period >= slow_period {
            return Err(IndicatorError::InvalidParameter {
                indicator: "MovingAverageConvergenceDivergence",
                reason: format!(
                    "fast_period ({fast_period}) must be strictly less than slow_period ({slow_period})"
                ),
            });
        }
        let signal_period = signal_period.unwrap_or(9);
        validate_period(
            "MovingAverageConvergenceDivergence",
            "signal_period",
            signal_period,
        )?;
        let ma_type = ma_type.unwrap_or(MovingAverageType::Exponential);
        Ok(Self {
            fast_period,
            slow_period,
            signal_period,
            ma_type,
            value: 0.0,
            signal: 0.0,
            histogram: 0.0,
            count: 0,
            initialized: false,
            has_inputs: false,
            fast_ma: MovingAverageFactory::create_checked(ma_type, fast_period)?,
            slow_ma: MovingAverageFactory::create_checked(ma_type, slow_period)?,
            signal_ma: MovingAverageFactory::create_checked(ma_type, signal_period)?,
        })
    }

    pub fn update_raw(&mut self, close: f64) {
        if !close.is_finite() {
            return;
        }
        self.fast_ma.update_raw(close);
        self.slow_ma.update_raw(close);
        self.count += 1;
        self.has_inputs = true;

        if self.fast_ma.initialized() && self.slow_ma.initialized() {
            let macd = self.fast_ma.value() - self.slow_ma.value();
            self.signal_ma.update_raw(macd);
            if self.signal_ma.initialized() {
                self.value = macd;
                self.signal = self.signal_ma.value();
                self.histogram = self.value - self.signal;
                self.initialized = true;
            }
        }
    }
}

impl Indicator for MovingAverageConvergenceDivergence {
    fn name(&self) -> String {
        stringify!(MovingAverageConvergenceDivergence).to_owned()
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
        self.signal = 0.0;
        self.histogram = 0.0;
        self.count = 0;
        self.has_inputs = false;
        self.initialized = false;
        self.fast_ma.reset();
        self.slow_ma.reset();
        self.signal_ma.reset();
    }
}
