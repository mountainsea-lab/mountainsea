//! Zero-lookahead UTC-aligned multi-timeframe OHLCV bar aggregator.
//!
//! Aggregates closed lower-timeframe bars (e.g., `5m`) into closed higher-timeframe bars
//! (e.g., `1h`, `4h`) identically in offline Backtest and live Paper/Venue execution.
//!
//! Handles both:
//! - Binance kline `close_time = bucket_end - 1ms` (e.g., `03:59:59.999` closes `00:00..04:00`);
//! - Exact-boundary `ts_event = bucket_end` (e.g., `04:00:00.000` closes `00:00..04:00`).
//!
//! Emits with zero 1-bar lag and flushes cleanly on missing-bar gaps.

use std::fmt::{self, Display};

use mountainsea_core::BarInterval;

use crate::indicators::{IndicatorError, OhlcvBar};

const NANOS_PER_MINUTE: u64 = 60_000_000_000;

/// Converts a fixed-duration [`BarInterval`] (`1m`..`1w`) to nanoseconds.
/// Returns `None` for calendar-variable `BarInterval::Month1`.
#[must_use]
pub const fn bar_interval_fixed_nanos(interval: BarInterval) -> Option<u64> {
    let minutes = match interval {
        BarInterval::Minute1 => 1,
        BarInterval::Minute3 => 3,
        BarInterval::Minute5 => 5,
        BarInterval::Minute15 => 15,
        BarInterval::Minute30 => 30,
        BarInterval::Hour1 => 60,
        BarInterval::Hour2 => 120,
        BarInterval::Hour4 => 240,
        BarInterval::Hour6 => 360,
        BarInterval::Hour8 => 480,
        BarInterval::Hour12 => 720,
        BarInterval::Day1 => 1_440,
        BarInterval::Day3 => 4_320,
        BarInterval::Week1 => 10_080,
        BarInterval::Month1 => return None,
    };
    Some(minutes * NANOS_PER_MINUTE)
}

#[derive(Clone, Copy, Debug)]
struct PendingBucket {
    bucket_index: u64,
    bar: OhlcvBar,
}

/// Deterministic UTC-bucket bar aggregator converting closed `base_interval` bars into closed
/// `target_interval` bars without lookahead bias.
#[derive(Clone, Debug)]
pub struct TimeframeBarAggregator {
    pub base_interval: BarInterval,
    pub target_interval: BarInterval,
    base_interval_ns: u64,
    target_interval_ns: u64,
    pending: Option<PendingBucket>,
    emitted_count: usize,
    last_bar_ts_ns: Option<u64>,
}

impl Display for TimeframeBarAggregator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "TimeframeBarAggregator({}->{})",
            self.base_interval.as_str(),
            self.target_interval.as_str()
        )
    }
}

impl TimeframeBarAggregator {
    #[must_use]
    pub fn new(base_interval: BarInterval, target_interval: BarInterval) -> Self {
        Self::new_checked(base_interval, target_interval)
            .expect("valid TimeframeBarAggregator intervals")
    }

    pub fn new_checked(
        base_interval: BarInterval,
        target_interval: BarInterval,
    ) -> Result<Self, IndicatorError> {
        let base_interval_ns = bar_interval_fixed_nanos(base_interval).ok_or_else(|| {
            IndicatorError::InvalidParameter {
                indicator: "TimeframeBarAggregator",
                reason: format!(
                    "base_interval {} is not a fixed-duration interval",
                    base_interval.as_str()
                ),
            }
        })?;
        let target_interval_ns = bar_interval_fixed_nanos(target_interval).ok_or_else(|| {
            IndicatorError::InvalidParameter {
                indicator: "TimeframeBarAggregator",
                reason: format!(
                    "target_interval {} is not a fixed-duration interval",
                    target_interval.as_str()
                ),
            }
        })?;
        if target_interval_ns <= base_interval_ns || target_interval_ns % base_interval_ns != 0 {
            return Err(IndicatorError::InvalidParameter {
                indicator: "TimeframeBarAggregator",
                reason: format!(
                    "target_interval ({}) must be a strict integer multiple of base_interval ({})",
                    target_interval.as_str(),
                    base_interval.as_str()
                ),
            });
        }
        Ok(Self {
            base_interval,
            target_interval,
            base_interval_ns,
            target_interval_ns,
            pending: None,
            emitted_count: 0,
            last_bar_ts_ns: None,
        })
    }

    #[must_use]
    pub const fn emitted_count(&self) -> usize {
        self.emitted_count
    }

    /// Feeds one closed base-timeframe bar and returns zero, one, or (if a gap skipped over a
    /// previous bucket and this bar also closes the new bucket) up to two closed target bars in
    /// chronological order.
    pub fn update(&mut self, bar: &OhlcvBar) -> Vec<OhlcvBar> {
        if !bar.is_valid() {
            return Vec::new();
        }
        if let Some(prev_ts) = self.last_bar_ts_ns
            && bar.ts_event_ns <= prev_ts
        {
            // Ignore duplicate or out-of-order base bars.
            return Vec::new();
        }
        self.last_bar_ts_ns = Some(bar.ts_event_ns);

        let bucket_index = bar.ts_event_ns.saturating_sub(1) / self.target_interval_ns;
        let next_bar_bucket = bar
            .ts_event_ns
            .saturating_add(self.base_interval_ns)
            .saturating_sub(1)
            / self.target_interval_ns;
        let closes_bucket = next_bar_bucket > bucket_index;

        let mut emitted = Vec::new();
        if let Some(current) = self.pending
            && bucket_index > current.bucket_index
        {
            // Gap crossed bucket boundary: emit the previously open higher-timeframe bar.
            emitted.push(current.bar);
            self.emitted_count += 1;
            self.pending = None;
        }

        match self.pending {
            None => {
                let aggregated = *bar;
                if closes_bucket {
                    emitted.push(aggregated);
                    self.emitted_count += 1;
                } else {
                    self.pending = Some(PendingBucket {
                        bucket_index,
                        bar: aggregated,
                    });
                }
            }
            Some(mut current) => {
                current.bar.high = current.bar.high.max(bar.high);
                current.bar.low = current.bar.low.min(bar.low);
                current.bar.close = bar.close;
                current.bar.volume += bar.volume;
                current.bar.ts_event_ns = bar.ts_event_ns;
                if closes_bucket {
                    emitted.push(current.bar);
                    self.emitted_count += 1;
                    self.pending = None;
                } else {
                    self.pending = Some(current);
                }
            }
        }
        emitted
    }

    pub fn reset(&mut self) {
        self.pending = None;
        self.emitted_count = 0;
        self.last_bar_ts_ns = None;
    }
}
