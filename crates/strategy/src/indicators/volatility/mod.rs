//! Volatility indicators (`volatility/`), mirroring `nautilus_indicators::volatility`.

pub mod atr;
pub mod normalized_atr;

pub use atr::AverageTrueRange;
pub use normalized_atr::NormalizedAtr;
