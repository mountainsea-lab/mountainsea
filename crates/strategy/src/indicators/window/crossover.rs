//! Series crossover detector matching `qtpylib.crossed_above` / `qtpylib.crossed_below`.

use std::fmt::{self, Display};

/// Result of comparing `(prev_lhs, prev_rhs)` against `(lhs, rhs)`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CrossDirection {
    #[default]
    None,
    Above,
    Below,
}

/// Stateful streaming crossover detector equivalent to `qtpylib`:
/// - `Above`: `prev_lhs <= prev_rhs && lhs > rhs`
/// - `Below`: `prev_lhs >= prev_rhs && lhs < rhs`
#[derive(Clone, Debug, Default)]
pub struct CrossDetector {
    pub last_cross: CrossDirection,
    pub count: usize,
    pub initialized: bool,
    has_inputs: bool,
    prev_lhs: Option<f64>,
    prev_rhs: Option<f64>,
}

impl Display for CrossDetector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CrossDetector")
    }
}

impl CrossDetector {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            last_cross: CrossDirection::None,
            count: 0,
            initialized: false,
            has_inputs: false,
            prev_lhs: None,
            prev_rhs: None,
        }
    }

    #[must_use]
    pub const fn has_inputs(&self) -> bool {
        self.has_inputs
    }

    #[must_use]
    pub const fn initialized(&self) -> bool {
        self.initialized
    }

    pub fn update_raw(&mut self, lhs: f64, rhs: f64) -> CrossDirection {
        if !lhs.is_finite() || !rhs.is_finite() {
            return CrossDirection::None;
        }
        self.has_inputs = true;
        self.count += 1;
        let direction = match (self.prev_lhs, self.prev_rhs) {
            (Some(pl), Some(pr)) => {
                self.initialized = true;
                if pl <= pr && lhs > rhs {
                    CrossDirection::Above
                } else if pl >= pr && lhs < rhs {
                    CrossDirection::Below
                } else {
                    CrossDirection::None
                }
            }
            _ => CrossDirection::None,
        };
        self.prev_lhs = Some(lhs);
        self.prev_rhs = Some(rhs);
        self.last_cross = direction;
        direction
    }

    #[must_use]
    pub const fn crossed_above(&self) -> bool {
        matches!(self.last_cross, CrossDirection::Above)
    }

    #[must_use]
    pub const fn crossed_below(&self) -> bool {
        matches!(self.last_cross, CrossDirection::Below)
    }

    pub fn reset(&mut self) {
        self.last_cross = CrossDirection::None;
        self.count = 0;
        self.has_inputs = false;
        self.initialized = false;
        self.prev_lhs = None;
        self.prev_rhs = None;
    }
}
