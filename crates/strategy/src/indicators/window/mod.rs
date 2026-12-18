//! Sliding window and series comparison indicators (`window/`).

pub mod crossover;
pub mod rolling_mean;
pub mod rolling_sum;
pub mod shifted_rolling_mean;

pub use crossover::{CrossDetector, CrossDirection};
pub use rolling_mean::RollingMean;
pub use rolling_sum::RollingSum;
pub use shifted_rolling_mean::ShiftedRollingMean;
