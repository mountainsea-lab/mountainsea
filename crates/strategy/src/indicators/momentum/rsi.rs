//! Relative Strength Index (RSI).

use std::fmt::{self, Display};

use crate::indicators::{
    Indicator, IndicatorError, MovingAverage, OhlcvBar,
    average::{MovingAverageFactory, MovingAverageType},
    validate_period,
};

/// Relative Strength Index (RSI), matching `nautilus_indicators::momentum::rsi` and TA-Lib `RSI`
/// (default `MovingAverageType::Wilder`).
#[derive(Debug)]
pub struct RelativeStrengthIndex {
    pub period: usize,
    pub ma_type: MovingAverageType,
    pub value: f64,
    pub count: usize,
    pub initialized: bool,
    has_inputs: bool,
    last_value: f64,
    average_gain: Box<dyn MovingAverage + Send + Sync>,
    average_loss: Box<dyn MovingAverage + Send + Sync>,
}

impl Display for RelativeStrengthIndex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}({},{})", self.name(), self.period, self.ma_type)
    }
}

impl RelativeStrengthIndex {
    #[must_use]
    pub fn new(period: usize, ma_type: Option<MovingAverageType>) -> Self {
        Self::new_checked(period, ma_type).expect("valid RelativeStrengthIndex parameters")
    }

    pub fn new_checked(
        period: usize,
        ma_type: Option<MovingAverageType>,
    ) -> Result<Self, IndicatorError> {
        validate_period("RelativeStrengthIndex", "period", period)?;
        let ma_type = ma_type.unwrap_or(MovingAverageType::Wilder);
        Ok(Self {
            period,
            ma_type,
            value: 0.0,
            count: 0,
            initialized: false,
            has_inputs: false,
            last_value: 0.0,
            average_gain: MovingAverageFactory::create_checked(ma_type, period)?,
            average_loss: MovingAverageFactory::create_checked(ma_type, period)?,
        })
    }

    pub fn update_raw(&mut self, value: f64) {
        if !value.is_finite() {
            return;
        }
        self.count += 1;
        self.has_inputs = true;
        if self.count == 1 {
            self.last_value = value;
            return;
        }

        let change = value - self.last_value;
        self.last_value = value;
        self.average_gain.update_raw(change.max(0.0));
        self.average_loss.update_raw((-change).max(0.0));
        if !self.average_gain.initialized() || !self.average_loss.initialized() {
            return;
        }

        let avg_gain = self.average_gain.value();
        let avg_loss = self.average_loss.value();
        let total = avg_gain + avg_loss;
        self.value = if total == 0.0 {
            50.0
        } else {
            100.0 * (avg_gain / total)
        };
        self.initialized = true;
    }
}

impl Indicator for RelativeStrengthIndex {
    fn name(&self) -> String {
        stringify!(RelativeStrengthIndex).to_owned()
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
        self.last_value = 0.0;
        self.count = 0;
        self.has_inputs = false;
        self.initialized = false;
        self.average_gain.reset();
        self.average_loss.reset();
    }
}
