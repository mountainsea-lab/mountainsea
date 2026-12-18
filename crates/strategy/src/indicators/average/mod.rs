//! Moving average indicators (`average/`), mirroring `nautilus_indicators::average`.

pub mod ema;
pub mod hma;
pub mod rma;
pub mod sma;
pub mod wma;

use std::fmt::{self, Display};

use serde::{Deserialize, Serialize};

pub use ema::ExponentialMovingAverage;
pub use hma::HullMovingAverage;
pub use rma::WilderMovingAverage;
pub use sma::SimpleMovingAverage;
pub use wma::WeightedMovingAverage;

use super::{IndicatorError, MovingAverage};

/// Supported moving average smoothing modes (mirrors `nautilus_indicators::average::MovingAverageType`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MovingAverageType {
    Simple,
    Exponential,
    Wilder,
    Weighted,
    Hull,
}

impl Display for MovingAverageType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self {
            Self::Simple => "SIMPLE",
            Self::Exponential => "EXPONENTIAL",
            Self::Wilder => "WILDER",
            Self::Weighted => "WEIGHTED",
            Self::Hull => "HULL",
        };
        f.write_str(label)
    }
}

/// Factory creating boxed [`MovingAverage`] instances by [`MovingAverageType`].
#[derive(Debug)]
pub struct MovingAverageFactory;

impl MovingAverageFactory {
    pub fn create_checked(
        ma_type: MovingAverageType,
        period: usize,
    ) -> Result<Box<dyn MovingAverage + Send + Sync>, IndicatorError> {
        match ma_type {
            MovingAverageType::Simple => Ok(Box::new(SimpleMovingAverage::new_checked(period)?)),
            MovingAverageType::Exponential => {
                Ok(Box::new(ExponentialMovingAverage::new_checked(period)?))
            }
            MovingAverageType::Wilder => Ok(Box::new(WilderMovingAverage::new_checked(period)?)),
            MovingAverageType::Weighted => {
                Ok(Box::new(WeightedMovingAverage::new_checked(period)?))
            }
            MovingAverageType::Hull => Ok(Box::new(HullMovingAverage::new_checked(period)?)),
        }
    }

    #[must_use]
    pub fn create(
        ma_type: MovingAverageType,
        period: usize,
    ) -> Box<dyn MovingAverage + Send + Sync> {
        Self::create_checked(ma_type, period).expect("valid moving average period")
    }
}
