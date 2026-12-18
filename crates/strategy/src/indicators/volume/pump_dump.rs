//! Volume anomaly & pump-and-dump protection indicator.

use std::fmt::{self, Display};

use crate::indicators::{
    Indicator, IndicatorError, OhlcvBar,
    window::{RollingMean, ShiftedRollingMean},
};

/// Streaming volume surge detector generalized from multi-horizon volume ratios:
/// - `volume_mean_short = volume.rolling(short_window).mean()`
/// - `volume_mean_long  = volume.shift(long_shift).rolling(long_window).mean()`
/// - `volume_mean_base  = volume.shift(base_shift).rolling(base_window).mean()`
/// - `volume_change_percentage = volume_mean_long / volume_mean_base`
/// - `volume_warn = (volume_mean_short / volume_mean_long) > warn_ratio`
#[derive(Clone, Debug)]
pub struct PumpDumpProtection {
    pub short_window: usize,
    pub long_shift: usize,
    pub long_window: usize,
    pub base_shift: usize,
    pub base_window: usize,
    pub warn_ratio: f64,
    pub volume_mean_short: f64,
    pub volume_mean_long: f64,
    pub volume_mean_base: f64,
    pub volume_change_percentage: f64,
    pub volume_warn: bool,
    pub count: usize,
    pub initialized: bool,
    has_inputs: bool,
    short_ma: RollingMean,
    long_ma: ShiftedRollingMean,
    base_ma: ShiftedRollingMean,
}

impl Display for PumpDumpProtection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}({},{},{},{},{},{})",
            self.name(),
            self.short_window,
            self.long_shift,
            self.long_window,
            self.base_shift,
            self.base_window,
            self.warn_ratio
        )
    }
}

impl PumpDumpProtection {
    /// Constructs a `PumpDumpProtection` with the classic 5m defaults (`4`, `288/48`, `432/288`, `5.0`).
    #[must_use]
    pub fn default_5m() -> Self {
        Self::new(4, 288, 48, 432, 288, 5.0)
    }

    #[must_use]
    pub fn new(
        short_window: usize,
        long_shift: usize,
        long_window: usize,
        base_shift: usize,
        base_window: usize,
        warn_ratio: f64,
    ) -> Self {
        Self::new_checked(
            short_window,
            long_shift,
            long_window,
            base_shift,
            base_window,
            warn_ratio,
        )
        .expect("valid PumpDumpProtection parameters")
    }

    pub fn new_checked(
        short_window: usize,
        long_shift: usize,
        long_window: usize,
        base_shift: usize,
        base_window: usize,
        warn_ratio: f64,
    ) -> Result<Self, IndicatorError> {
        if !warn_ratio.is_finite() || warn_ratio <= 0.0 {
            return Err(IndicatorError::InvalidParameter {
                indicator: "PumpDumpProtection",
                reason: "warn_ratio must be finite and positive".into(),
            });
        }
        Ok(Self {
            short_window,
            long_shift,
            long_window,
            base_shift,
            base_window,
            warn_ratio,
            volume_mean_short: 0.0,
            volume_mean_long: 0.0,
            volume_mean_base: 0.0,
            volume_change_percentage: 0.0,
            volume_warn: false,
            count: 0,
            initialized: false,
            has_inputs: false,
            short_ma: RollingMean::new_checked(short_window)?,
            long_ma: ShiftedRollingMean::new_checked(long_shift, long_window)?,
            base_ma: ShiftedRollingMean::new_checked(base_shift, base_window)?,
        })
    }

    pub fn update_raw(&mut self, volume: f64) {
        if !volume.is_finite() || volume < 0.0 {
            return;
        }
        self.has_inputs = true;
        self.count += 1;
        self.short_ma.update_raw(volume);
        self.long_ma.update_raw(volume);
        self.base_ma.update_raw(volume);

        if self.short_ma.initialized {
            self.volume_mean_short = self.short_ma.value;
        }
        if self.long_ma.initialized {
            self.volume_mean_long = self.long_ma.value;
        }
        if self.base_ma.initialized {
            self.volume_mean_base = self.base_ma.value;
        }

        if self.short_ma.initialized && self.long_ma.initialized && self.base_ma.initialized {
            self.volume_change_percentage = if self.volume_mean_base > 0.0 {
                self.volume_mean_long / self.volume_mean_base
            } else {
                0.0
            };
            self.volume_warn = self.volume_mean_long > 0.0
                && (self.volume_mean_short / self.volume_mean_long) > self.warn_ratio;
            self.initialized = true;
        }
    }
}

impl Indicator for PumpDumpProtection {
    fn name(&self) -> String {
        stringify!(PumpDumpProtection).to_owned()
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

    fn reset(&mut self) {
        self.short_ma.reset();
        self.long_ma.reset();
        self.base_ma.reset();
        self.volume_mean_short = 0.0;
        self.volume_mean_long = 0.0;
        self.volume_mean_base = 0.0;
        self.volume_change_percentage = 0.0;
        self.volume_warn = false;
        self.count = 0;
        self.has_inputs = false;
        self.initialized = false;
    }
}
