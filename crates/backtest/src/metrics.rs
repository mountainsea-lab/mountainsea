//! Pure-Rust deterministic backtest performance metrics, equity curve, drawdown analysis, and
//! UTC daily slices. Zero Nautilus or I/O dependencies.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::BacktestFillRecord;

pub const PERFORMANCE_METRICS_VERSION_V1: u32 = 1;

const NANOS_PER_SEC: f64 = 1_000_000_000.0;
const SECS_PER_DAY: f64 = 86_400.0;
const DAYS_PER_YEAR: f64 = 365.0;
const MAX_SERIALIZED_EQUITY_POINTS: usize = 1_000;

/// Raw mark-to-market equity observation collected during execution.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RawEquityPoint {
    pub ts_ns: u64,
    pub equity: f64,
}

/// Realized round-trip trade PnL input extracted from closed positions / `PortfolioAnalyzer`.
#[derive(Clone, Debug, PartialEq)]
pub struct ClosedTradePnlInput {
    pub position_id: String,
    pub ts_event_ns: u64,
    pub realized_pnl: f64,
}

/// Point on the serialized equity & drawdown curve.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EquityCurvePointV1 {
    pub ts_ns: u64,
    pub equity: f64,
    pub drawdown_amount: f64,
    pub drawdown_pct: f64,
}

/// UTC calendar-day performance slice.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DailyStatSliceV1 {
    pub date_utc: String,
    pub start_equity: f64,
    pub end_equity: f64,
    pub daily_pnl: f64,
    pub daily_return_pct: f64,
    pub trades_count: usize,
    pub commission: f64,
}

/// Versioned, self-contained backtest performance metrics block embedded in [`crate::BacktestReportV1`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PerformanceMetricsV1 {
    pub metrics_version: u32,
    pub starting_balance: f64,
    pub final_equity: f64,
    pub net_pnl: f64,
    pub total_return_pct: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub annualized_return_pct: Option<f64>,
    pub max_drawdown_amount: f64,
    pub max_drawdown_pct: f64,
    pub max_drawdown_duration_ns: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sharpe_ratio: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sortino_ratio: Option<f64>,
    pub round_trip_trades: usize,
    pub winning_trades: usize,
    pub losing_trades: usize,
    pub breakeven_trades: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub win_rate_pct: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profit_factor: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub avg_trade_pnl: Option<f64>,
    pub gross_profit: f64,
    pub gross_loss: f64,
    pub total_commission: f64,
    #[serde(default)]
    pub equity_curve: Vec<EquityCurvePointV1>,
    #[serde(default)]
    pub daily_stats: Vec<DailyStatSliceV1>,
}

/// Computes deterministic [`PerformanceMetricsV1`] from starting balance, equity observations,
/// closed round-trip trade PnLs, and execution fills.
#[must_use]
pub fn compute_performance_metrics(
    starting_balance: f64,
    backtest_start_ns: Option<u64>,
    backtest_end_ns: Option<u64>,
    raw_equity_points: &[RawEquityPoint],
    closed_trades: &[ClosedTradePnlInput],
    fills: &[BacktestFillRecord],
) -> PerformanceMetricsV1 {
    let starting_balance = if starting_balance.is_finite() && starting_balance >= 0.0 {
        starting_balance
    } else {
        0.0
    };

    // 1. Normalize and deduplicate equity points chronologically.
    let mut normalized: Vec<RawEquityPoint> = raw_equity_points
        .iter()
        .copied()
        .filter(|p| p.equity.is_finite())
        .collect();
    normalized.sort_by_key(|p| p.ts_ns);

    let mut merged: Vec<RawEquityPoint> = Vec::with_capacity(normalized.len());
    for pt in normalized {
        if let Some(last) = merged.last_mut()
            && last.ts_ns == pt.ts_ns
        {
            last.equity = pt.equity;
        } else {
            merged.push(pt);
        }
    }
    if merged.is_empty()
        && let Some(start_ts) = backtest_start_ns
    {
        merged.push(RawEquityPoint {
            ts_ns: start_ts,
            equity: starting_balance,
        });
    }

    // 2. Walk equity curve for drawdown & underwater duration.
    let mut peak_equity = starting_balance;
    let mut peak_ts_ns = merged
        .first()
        .map(|p| p.ts_ns)
        .or(backtest_start_ns)
        .unwrap_or(0);
    let mut max_drawdown_amount = 0.0_f64;
    let mut max_drawdown_pct = 0.0_f64;
    let mut max_drawdown_duration_ns: u64 = 0;

    let mut full_curve = Vec::with_capacity(merged.len());
    for pt in &merged {
        if pt.equity >= peak_equity {
            peak_equity = pt.equity;
            peak_ts_ns = pt.ts_ns;
        }
        let dd_amount = (peak_equity - pt.equity).max(0.0);
        let dd_pct = if peak_equity > 0.0 {
            (dd_amount / peak_equity) * 100.0
        } else {
            0.0
        };
        if dd_amount > max_drawdown_amount {
            max_drawdown_amount = dd_amount;
        }
        if dd_pct > max_drawdown_pct {
            max_drawdown_pct = dd_pct;
        }
        if dd_amount > 1e-12 {
            let underwater = pt.ts_ns.saturating_sub(peak_ts_ns);
            if underwater > max_drawdown_duration_ns {
                max_drawdown_duration_ns = underwater;
            }
        }
        full_curve.push(EquityCurvePointV1 {
            ts_ns: pt.ts_ns,
            equity: pt.equity,
            drawdown_amount: dd_amount,
            drawdown_pct: dd_pct,
        });
    }

    let final_equity = full_curve.last().map_or(starting_balance, |pt| pt.equity);
    let net_pnl = final_equity - starting_balance;
    let total_return_pct = if starting_balance > 0.0 {
        (net_pnl / starting_balance) * 100.0
    } else {
        0.0
    };

    // 3. Annualized return (CAGR) for runs spanning >= 1 full day.
    let eff_start_ns = backtest_start_ns.or_else(|| full_curve.first().map(|p| p.ts_ns));
    let eff_end_ns = backtest_end_ns.or_else(|| full_curve.last().map(|p| p.ts_ns));
    let annualized_return_pct = match (eff_start_ns, eff_end_ns) {
        (Some(start), Some(end)) if end > start && starting_balance > 0.0 && final_equity > 0.0 => {
            let duration_secs = (end - start) as f64 / NANOS_PER_SEC;
            if duration_secs >= SECS_PER_DAY {
                let years = duration_secs / (DAYS_PER_YEAR * SECS_PER_DAY);
                let cagr = ((final_equity / starting_balance).powf(1.0 / years) - 1.0) * 100.0;
                cagr.is_finite().then_some(cagr)
            } else {
                None
            }
        }
        _ => None,
    };

    // 4. Commission totals and per-UTC-day aggregation.
    let mut total_commission = 0.0_f64;
    let mut commission_by_day: BTreeMap<String, f64> = BTreeMap::new();
    for fill in fills {
        let comm = parse_leading_number(&fill.commission).unwrap_or(0.0);
        if comm.is_finite() {
            total_commission += comm;
            let day = unix_ns_to_utc_date(fill.ts_event_ns);
            *commission_by_day.entry(day).or_insert(0.0) += comm;
        }
    }

    let mut trades_by_day: BTreeMap<String, usize> = BTreeMap::new();
    for trade in closed_trades {
        let day = unix_ns_to_utc_date(trade.ts_event_ns);
        *trades_by_day.entry(day).or_insert(0) += 1;
    }

    let mut day_end_equity: BTreeMap<String, f64> = BTreeMap::new();
    for pt in &full_curve {
        let day = unix_ns_to_utc_date(pt.ts_ns);
        day_end_equity.insert(day, pt.equity);
    }

    let mut daily_stats = Vec::with_capacity(day_end_equity.len());
    let mut prev_equity = starting_balance;
    for (date_utc, end_equity) in day_end_equity {
        let start_equity = prev_equity;
        let daily_pnl = end_equity - start_equity;
        let daily_return_pct = if start_equity > 0.0 {
            (daily_pnl / start_equity) * 100.0
        } else {
            0.0
        };
        let trades_count = trades_by_day.get(&date_utc).copied().unwrap_or(0);
        let commission = commission_by_day.get(&date_utc).copied().unwrap_or(0.0);
        daily_stats.push(DailyStatSliceV1 {
            date_utc,
            start_equity,
            end_equity,
            daily_pnl,
            daily_return_pct,
            trades_count,
            commission,
        });
        prev_equity = end_equity;
    }

    // 5. Sharpe and Sortino ratios (24/7 crypto annualization sqrt(365) on daily returns, or
    //    unannualized step returns when dataset covers a single UTC day).
    let (sharpe_ratio, sortino_ratio) = if daily_stats.len() >= 2 {
        let daily_returns: Vec<f64> = daily_stats
            .iter()
            .filter(|d| d.start_equity > 0.0)
            .map(|d| d.daily_pnl / d.start_equity)
            .collect();
        compute_risk_adjusted_ratios(&daily_returns, DAYS_PER_YEAR.sqrt())
    } else {
        let step_returns: Vec<f64> = full_curve
            .windows(2)
            .filter(|w| w[0].equity > 0.0 && w[1].ts_ns > w[0].ts_ns)
            .map(|w| (w[1].equity - w[0].equity) / w[0].equity)
            .collect();
        compute_risk_adjusted_ratios(&step_returns, 1.0)
    };

    // 6. Round-trip trade statistics.
    let round_trip_trades = closed_trades.len();
    let mut winning_trades = 0usize;
    let mut losing_trades = 0usize;
    let mut breakeven_trades = 0usize;
    let mut gross_profit = 0.0_f64;
    let mut gross_loss = 0.0_f64;

    for trade in closed_trades {
        if !trade.realized_pnl.is_finite() {
            continue;
        }
        if trade.realized_pnl > 1e-12 {
            winning_trades += 1;
            gross_profit += trade.realized_pnl;
        } else if trade.realized_pnl < -1e-12 {
            losing_trades += 1;
            gross_loss += -trade.realized_pnl;
        } else {
            breakeven_trades += 1;
        }
    }

    let win_rate_pct = if round_trip_trades > 0 {
        Some((winning_trades as f64 / round_trip_trades as f64) * 100.0)
    } else {
        None
    };
    let profit_factor = if gross_loss > 1e-12 {
        Some(gross_profit / gross_loss)
    } else {
        None
    };
    let avg_trade_pnl = if round_trip_trades > 0 {
        Some((gross_profit - gross_loss) / round_trip_trades as f64)
    } else {
        None
    };

    let equity_curve = downsample_equity_curve(full_curve, MAX_SERIALIZED_EQUITY_POINTS);

    PerformanceMetricsV1 {
        metrics_version: PERFORMANCE_METRICS_VERSION_V1,
        starting_balance,
        final_equity,
        net_pnl,
        total_return_pct,
        annualized_return_pct,
        max_drawdown_amount,
        max_drawdown_pct,
        max_drawdown_duration_ns,
        sharpe_ratio,
        sortino_ratio,
        round_trip_trades,
        winning_trades,
        losing_trades,
        breakeven_trades,
        win_rate_pct,
        profit_factor,
        avg_trade_pnl,
        gross_profit,
        gross_loss,
        total_commission,
        equity_curve,
        daily_stats,
    }
}

fn compute_risk_adjusted_ratios(returns: &[f64], scale: f64) -> (Option<f64>, Option<f64>) {
    if returns.len() < 2 {
        return (None, None);
    }
    let n = returns.len() as f64;
    let mean = returns.iter().sum::<f64>() / n;
    let variance = returns
        .iter()
        .map(|r| {
            let diff = r - mean;
            diff * diff
        })
        .sum::<f64>()
        / (n - 1.0);
    let std_dev = variance.sqrt();
    let sharpe = if std_dev > 1e-12 && std_dev.is_finite() {
        let value = (mean / std_dev) * scale;
        value.is_finite().then_some(value)
    } else {
        None
    };

    let downside_sq_sum: f64 = returns
        .iter()
        .map(|&r| {
            let neg = r.min(0.0);
            neg * neg
        })
        .sum();
    let downside_dev = (downside_sq_sum / n).sqrt();
    let sortino = if downside_dev > 1e-12 && downside_dev.is_finite() {
        let value = (mean / downside_dev) * scale;
        value.is_finite().then_some(value)
    } else {
        None
    };

    (sharpe, sortino)
}

fn downsample_equity_curve(
    curve: Vec<EquityCurvePointV1>,
    max_points: usize,
) -> Vec<EquityCurvePointV1> {
    if curve.len() <= max_points || max_points < 4 {
        return curve;
    }
    let last_idx = curve.len() - 1;
    let mut keep = vec![false; curve.len()];
    keep[0] = true;
    keep[last_idx] = true;

    // Always preserve peak equity and deepest drawdown points.
    if let Some((peak_idx, _)) = curve
        .iter()
        .enumerate()
        .max_by(|(_, a), (_, b)| a.equity.total_cmp(&b.equity))
    {
        keep[peak_idx] = true;
    }
    if let Some((dd_idx, _)) = curve
        .iter()
        .enumerate()
        .max_by(|(_, a), (_, b)| a.drawdown_pct.total_cmp(&b.drawdown_pct))
    {
        keep[dd_idx] = true;
    }

    let step = curve.len() as f64 / (max_points.saturating_sub(2) as f64);
    let mut pos = 0.0;
    while (pos as usize) < last_idx {
        keep[pos as usize] = true;
        pos += step;
    }

    curve
        .into_iter()
        .enumerate()
        .filter_map(|(idx, pt)| keep[idx].then_some(pt))
        .collect()
}

pub(crate) fn parse_leading_number(raw: &str) -> Option<f64> {
    let token = raw.split_whitespace().next()?;
    token.parse::<f64>().ok().filter(|v| v.is_finite())
}

/// Converts a UTC Unix nanosecond timestamp into an ISO-8601 date string (`YYYY-MM-DD`) using
/// Howard Hinnant's civil-from-days algorithm (zero external crate dependencies).
#[must_use]
pub fn unix_ns_to_utc_date(ts_ns: u64) -> String {
    let secs = (ts_ns / 1_000_000_000) as i64;
    let days = secs.div_euclid(86_400);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = (z - era * 146_097) as u64; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = doy - (153 * mp + 2) / 5 + 1; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 }; // [1, 12]
    let year = if m <= 2 { y + 1 } else { y };
    format!("{year:04}-{m:02}-{d:02}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::OrderSide;

    #[test]
    fn utc_date_conversion_matches_known_epoch_and_leap_dates() {
        // 1970-01-01T00:00:00Z
        assert_eq!(unix_ns_to_utc_date(0), "1970-01-01");
        // 2025-01-01T00:00:00Z = 1_735_689_600s
        assert_eq!(unix_ns_to_utc_date(1_735_689_600_000_000_000), "2025-01-01");
        // 2024-02-29T12:00:00Z = 1_709_208_000s (leap day)
        assert_eq!(unix_ns_to_utc_date(1_709_208_000_000_000_000), "2024-02-29");
    }

    #[test]
    fn deterministic_metrics_match_hand_calculated_return_drawdown_win_rate_pf_and_sharpe() {
        let day_ns: u64 = 86_400_000_000_000;
        let base_ts: u64 = 1_735_689_600_000_000_000; // 2025-01-01T00:00:00Z

        // 4 daily equity checkpoints starting from 10_000.00:
        // Day 0 (2025-01-01): 10_000 -> 11_000 (+10.0%)
        // Day 1 (2025-01-02): 11_000 ->  9_900 (-10.0%, drawdown = 1_100 / 11_000 = 10.0%)
        // Day 2 (2025-01-03):  9_900 -> 10_890 (+10.0%, underwater duration = 2 days from peak at Day 0)
        // Day 3 (2025-01-04): 10_890 -> 11_979 (+10.0%, new peak!)
        let equity_points = vec![
            RawEquityPoint {
                ts_ns: base_ts,
                equity: 11_000.0,
            },
            RawEquityPoint {
                ts_ns: base_ts + day_ns,
                equity: 9_900.0,
            },
            RawEquityPoint {
                ts_ns: base_ts + 2 * day_ns,
                equity: 10_890.0,
            },
            RawEquityPoint {
                ts_ns: base_ts + 3 * day_ns,
                equity: 11_979.0,
            },
        ];

        // 3 round-trip trades: +1000, -500, +1500
        // Win rate = 2/3 = 66.666666..., Gross Profit = 2500, Gross Loss = 500 -> PF = 5.0
        // Avg trade PnL = 2000 / 3 = 666.666666...
        let closed_trades = vec![
            ClosedTradePnlInput {
                position_id: "P-1".into(),
                ts_event_ns: base_ts,
                realized_pnl: 1000.0,
            },
            ClosedTradePnlInput {
                position_id: "P-2".into(),
                ts_event_ns: base_ts + day_ns,
                realized_pnl: -500.0,
            },
            ClosedTradePnlInput {
                position_id: "P-3".into(),
                ts_event_ns: base_ts + 3 * day_ns,
                realized_pnl: 1500.0,
            },
        ];

        let fills = vec![
            BacktestFillRecord {
                instrument_id: "BTCUSDT-PERP.BINANCE".into(),
                side: OrderSide::Buy,
                quantity: "0.100".into(),
                price: "50000.00".into(),
                commission: "12.50 USDT".into(),
                liquidity_side: "TAKER".into(),
                ts_event_ns: base_ts,
            },
            BacktestFillRecord {
                instrument_id: "BTCUSDT-PERP.BINANCE".into(),
                side: OrderSide::Sell,
                quantity: "0.100".into(),
                price: "51000.00".into(),
                commission: "8.50 USDT".into(),
                liquidity_side: "TAKER".into(),
                ts_event_ns: base_ts + day_ns,
            },
        ];

        let m = compute_performance_metrics(
            10_000.0,
            Some(base_ts),
            Some(base_ts + 3 * day_ns),
            &equity_points,
            &closed_trades,
            &fills,
        );

        assert_eq!(m.metrics_version, PERFORMANCE_METRICS_VERSION_V1);
        assert!((m.net_pnl - 1_979.0).abs() < 1e-9);
        assert!((m.total_return_pct - 19.79).abs() < 1e-9);
        assert!(m.annualized_return_pct.is_some());
        assert!((m.max_drawdown_amount - 1_100.0).abs() < 1e-9);
        assert!((m.max_drawdown_pct - 10.0).abs() < 1e-9);
        assert_eq!(m.max_drawdown_duration_ns, 2 * day_ns);
        assert_eq!(m.round_trip_trades, 3);
        assert_eq!(m.winning_trades, 2);
        assert_eq!(m.losing_trades, 1);
        assert_eq!(m.breakeven_trades, 0);
        assert!((m.win_rate_pct.unwrap() - (200.0 / 3.0)).abs() < 1e-9);
        assert!((m.profit_factor.unwrap() - 5.0).abs() < 1e-9);
        assert!((m.avg_trade_pnl.unwrap() - (2000.0 / 3.0)).abs() < 1e-9);
        assert!((m.total_commission - 21.0).abs() < 1e-9);
        assert_eq!(m.daily_stats.len(), 4);
        assert_eq!(m.daily_stats[0].date_utc, "2025-01-01");
        assert_eq!(m.daily_stats[3].date_utc, "2025-01-04");

        // Daily returns = [+0.10, -0.10, +0.10, +0.10]
        // mean = 0.05, sample variance = (0.05^2 * 3 + (-0.15)^2) / 3 = (0.0075 + 0.0225) / 3 = 0.01
        // std_dev = 0.10 -> daily Sharpe = 0.05 / 0.10 = 0.5 -> annualized = 0.5 * sqrt(365)
        let expected_sharpe = 0.5 * 365.0_f64.sqrt();
        assert!((m.sharpe_ratio.unwrap() - expected_sharpe).abs() < 1e-9);

        // Downside deviation = sqrt((0 + 0.01 + 0 + 0) / 4) = 0.05 -> daily Sortino = 0.05 / 0.05 = 1.0 -> annualized = sqrt(365)
        let expected_sortino = 365.0_f64.sqrt();
        assert!((m.sortino_ratio.unwrap() - expected_sortino).abs() < 1e-9);
    }
}
