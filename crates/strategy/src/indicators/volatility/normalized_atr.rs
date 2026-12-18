//! Candle-midpoint normalized Average True Range (`NormalizedAtr`).

use std::fmt::{self, Display};

use crate::indicators::{
    Indicator, IndicatorError, OhlcvBar, average::MovingAverageType, is_valid_hlc,
    volatility::AverageTrueRange,
};

/// Relative ATR normalized by candle body midpoint: `atr_real / ((open + close) / 2.0)`.
///
/// Exposes both `atr_real` (absolute price units) and `value` (dimensionless ratio).
#[derive(Debug)]
pub struct NormalizedAtr {
    pub period: usize,
    pub ma_type: MovingAverageType,
    pub atr_real: f64,
    pub value: f64,
    pub count: usize,
    pub initialized: bool,
    has_inputs: bool,
    atr: AverageTrueRange,
}

impl Display for NormalizedAtr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}({},{})", self.name(), self.period, self.ma_type)
    }
}

impl NormalizedAtr {
    #[must_use]
    pub fn new(period: usize, ma_type: Option<MovingAverageType>) -> Self {
        Self::new_checked(period, ma_type).expect("valid NormalizedAtr parameters")
    }

    pub fn new_checked(
        period: usize,
        ma_type: Option<MovingAverageType>,
    ) -> Result<Self, IndicatorError> {
        let ma_type = ma_type.unwrap_or(MovingAverageType::Simple);
        let atr = AverageTrueRange::new_checked(period, Some(ma_type), Some(true), Some(0.0))?;
        Ok(Self {
            period,
            ma_type,
            atr_real: 0.0,
            value: 0.0,
            count: 0,
            initialized: false,
            has_inputs: false,
            atr,
        })
    }

    pub fn update_raw(&mut self, open: f64, high: f64, low: f64, close: f64) {
        if !open.is_finite() || !is_valid_hlc(high, low, close) {
            return;
        }
        self.atr.update_raw(high, low, close);
        self.has_inputs = self.atr.has_inputs();
        self.count = self.atr.count;
        if self.atr.initialized() {
            self.atr_real = self.atr.value;
            let mid = (open + close) * 0.5;
            self.value = if mid > 0.0 { self.atr_real / mid } else { 0.0 };
            self.initialized = true;
        }
    }
}

impl Indicator for NormalizedAtr {
    fn name(&self) -> String {
        stringify!(NormalizedAtr).to_owned()
    }

    fn has_inputs(&self) -> bool {
        self.has_inputs
    }

    fn initialized(&self) -> bool {
        self.initialized
    }

    fn handle_ohlcv(&mut self, bar: &OhlcvBar) {
        self.update_raw(bar.open, bar.high, bar.low, bar.close);
    }

    fn reset(&mut self) {
        self.atr.reset();
        self.atr_real = 0.0;
        self.value = 0.0;
        self.count = 0;
        self.has_inputs = false;
        self.initialized = false;
    }
}
