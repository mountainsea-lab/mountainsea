//! Average True Range (ATR).

use std::fmt::{self, Display};

use crate::indicators::{
    Indicator, IndicatorError, MovingAverage, OhlcvBar,
    average::{MovingAverageFactory, MovingAverageType},
    is_valid_hlc, validate_period,
};

/// Average True Range (ATR), matching `nautilus_indicators::volatility::atr`.
///
/// Defaults to `MovingAverageType::Wilder` (TA-Lib / Nautilus standard). Pass
/// `Some(MovingAverageType::Simple)` to match `qtpylib.atr(df, window=14)`.
#[derive(Debug)]
pub struct AverageTrueRange {
    pub period: usize,
    pub ma_type: MovingAverageType,
    pub use_previous: bool,
    pub value_floor: f64,
    pub value: f64,
    pub count: usize,
    pub initialized: bool,
    has_inputs: bool,
    previous_close: f64,
    ma: Box<dyn MovingAverage + Send + Sync>,
}

impl Display for AverageTrueRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}({},{},{},{})",
            self.name(),
            self.period,
            self.ma_type,
            self.use_previous,
            self.value_floor
        )
    }
}

impl AverageTrueRange {
    #[must_use]
    pub fn new(
        period: usize,
        ma_type: Option<MovingAverageType>,
        use_previous: Option<bool>,
        value_floor: Option<f64>,
    ) -> Self {
        Self::new_checked(period, ma_type, use_previous, value_floor)
            .expect("valid AverageTrueRange parameters")
    }

    pub fn new_checked(
        period: usize,
        ma_type: Option<MovingAverageType>,
        use_previous: Option<bool>,
        value_floor: Option<f64>,
    ) -> Result<Self, IndicatorError> {
        validate_period("AverageTrueRange", "period", period)?;
        let value_floor = value_floor.unwrap_or(0.0);
        if !value_floor.is_finite() || value_floor < 0.0 {
            return Err(IndicatorError::InvalidParameter {
                indicator: "AverageTrueRange",
                reason: "value_floor must be finite and non-negative".into(),
            });
        }
        let ma_type = ma_type.unwrap_or(MovingAverageType::Wilder);
        Ok(Self {
            period,
            ma_type,
            use_previous: use_previous.unwrap_or(true),
            value_floor,
            value: 0.0,
            count: 0,
            initialized: false,
            has_inputs: false,
            previous_close: 0.0,
            ma: MovingAverageFactory::create_checked(ma_type, period)?,
        })
    }

    pub fn update_raw(&mut self, high: f64, low: f64, close: f64) {
        if !is_valid_hlc(high, low, close) {
            return;
        }
        let true_range = if self.use_previous && self.has_inputs {
            self.previous_close.max(high) - low.min(self.previous_close)
        } else {
            high - low
        };
        self.ma.update_raw(true_range);
        if self.use_previous {
            self.previous_close = close;
        }
        self.has_inputs = true;
        self.count += 1;
        if self.ma.initialized() {
            self.initialized = true;
            let raw = self.ma.value();
            self.value = if self.value_floor == 0.0 || raw > self.value_floor {
                raw
            } else {
                self.value_floor
            };
        }
    }
}

impl Indicator for AverageTrueRange {
    fn name(&self) -> String {
        stringify!(AverageTrueRange).to_owned()
    }

    fn has_inputs(&self) -> bool {
        self.has_inputs
    }

    fn initialized(&self) -> bool {
        self.initialized
    }

    fn handle_ohlcv(&mut self, bar: &OhlcvBar) {
        self.update_raw(bar.high, bar.low, bar.close);
    }

    fn reset(&mut self) {
        self.ma.reset();
        self.previous_close = 0.0;
        self.value = 0.0;
        self.count = 0;
        self.has_inputs = false;
        self.initialized = false;
    }
}
