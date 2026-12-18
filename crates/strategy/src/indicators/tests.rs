use mountainsea_core::BarInterval;

use super::*;

fn assert_close(actual: f64, expected: f64, eps: f64) {
    assert!(
        (actual - expected).abs() <= eps,
        "expected {expected} (±{eps}), got {actual} (diff={})",
        (actual - expected).abs()
    );
}

#[test]
fn checked_constructors_reject_invalid_periods_and_parameters() {
    assert!(SimpleMovingAverage::new_checked(0).is_err());
    assert!(SimpleMovingAverage::new_checked(MAX_PERIOD + 1).is_err());
    assert!(ExponentialMovingAverage::new_checked(0).is_err());
    assert!(WilderMovingAverage::new_checked(0).is_err());
    assert!(WeightedMovingAverage::new_checked(0).is_err());
    assert!(HullMovingAverage::new_checked(0).is_err());
    assert!(RelativeStrengthIndex::new_checked(0, None).is_err());
    assert!(MovingAverageConvergenceDivergence::new_checked(12, 12, Some(9), None).is_err());
    assert!(MovingAverageConvergenceDivergence::new_checked(26, 12, Some(9), None).is_err());
    assert!(MovingAverageConvergenceDivergence::new_checked(12, 26, Some(0), None).is_err());
    assert!(ElliottWaveOscillator::new_checked(50, 50).is_err());
    assert!(ElliottWaveOscillator::new_checked(200, 50).is_err());
    assert!(AverageTrueRange::new_checked(14, None, None, Some(-1.0)).is_err());
    assert!(AverageTrueRange::new_checked(14, None, None, Some(f64::NAN)).is_err());
    assert!(PumpDumpProtection::new_checked(4, 10, 4, 20, 4, 0.0).is_err());
    assert!(
        TimeframeBarAggregator::new_checked(BarInterval::Minute5, BarInterval::Minute5).is_err()
    );
    assert!(
        TimeframeBarAggregator::new_checked(BarInterval::Minute5, BarInterval::Minute3).is_err()
    );
    assert!(
        TimeframeBarAggregator::new_checked(BarInterval::Minute5, BarInterval::Minute15).is_ok()
    );
    assert!(
        TimeframeBarAggregator::new_checked(BarInterval::Minute5, BarInterval::Month1).is_err()
    );
}

#[test]
fn moving_averages_match_nautilus_and_talib_formulas_and_reset_cleanly() {
    // 1. SMA with non-finite filtering and reseed stability over many updates.
    let mut sma = SimpleMovingAverage::new(3);
    assert_eq!(format!("{sma}"), "SimpleMovingAverage(3)");
    sma.update_raw(f64::NAN);
    assert!(!sma.has_inputs());
    sma.update_raw(10.0);
    sma.update_raw(20.0);
    assert!(!sma.initialized());
    sma.update_raw(30.0);
    assert!(sma.initialized());
    assert_close(sma.value(), 20.0, 1e-12);
    for i in 1..=200 {
        sma.update_raw(f64::from(i));
    }
    assert_close(sma.value(), (198.0 + 199.0 + 200.0) / 3.0, 1e-12);
    sma.reset();
    assert!(!sma.initialized() && !sma.has_inputs() && sma.count() == 0);

    // 2. EMA (SMA-seeded first N inputs, alpha = 2 / (N + 1)).
    let mut ema = ExponentialMovingAverage::new(3);
    assert_eq!(format!("{ema}"), "ExponentialMovingAverage(3)");
    for v in [10.0, 20.0, 30.0] {
        ema.update_raw(v);
    }
    assert!(ema.initialized());
    assert_close(ema.value(), 20.0, 1e-12);
    ema.update_raw(40.0); // alpha = 0.5 => 0.5*40 + 0.5*20 = 30.0
    assert_close(ema.value(), 30.0, 1e-12);

    // 3. Wilder RMA (SMA-seeded, alpha = 1 / N).
    let mut rma = WilderMovingAverage::new(4);
    for v in [10.0, 20.0, 30.0, 40.0] {
        rma.update_raw(v);
    }
    assert!(rma.initialized());
    assert_close(rma.value(), 25.0, 1e-12);
    rma.update_raw(65.0); // 0.25*65 + 0.75*25 = 35.0
    assert_close(rma.value(), 35.0, 1e-12);

    // 4. WMA & HMA (matches Nautilus warmup = period + floor(sqrt(period)) - 1).
    let mut wma = WeightedMovingAverage::new(3);
    for v in [1.0, 2.0, 3.0] {
        wma.update_raw(v);
    }
    assert!(wma.initialized());
    assert_close(wma.value(), (1.0 + 4.0 + 9.0) / 6.0, 1e-12);

    let mut hma = HullMovingAverage::new(10);
    for i in 1..=11 {
        hma.update_raw(f64::from(i));
        assert!(!hma.initialized());
    }
    hma.update_raw(12.0);
    assert!(hma.initialized());
    // For period=10 (half=5, root=3), linear ramp t has analytical value:
    // 2*(t - 4/3) - (t - 3) - 2/3 = t - 1/3 => at t=12, exact value 35/3.
    assert_close(hma.value(), 35.0 / 3.0, 1e-12);

    // For period=4 (half=2, root=2), lag cancels identically: 2*(1/3) - 3/3 + 1/3 = 0.
    let mut hma4 = HullMovingAverage::new(4);
    for i in 1..=5 {
        hma4.update_raw(f64::from(i));
    }
    assert!(hma4.initialized());
    assert_close(hma4.value(), 5.0, 1e-12);
}

#[test]
fn rsi_macd_and_ewo_match_reference_formulas() {
    // RSI edge cases: all rising => 100, all falling => 0, flat => 50.
    let mut rsi_up = RelativeStrengthIndex::new(3, None);
    for v in [1.0, 2.0, 3.0, 4.0] {
        rsi_up.update_raw(v);
    }
    assert!(rsi_up.initialized());
    assert_close(rsi_up.value, 100.0, 1e-12);

    let mut rsi_down = RelativeStrengthIndex::new(3, None);
    for v in [4.0, 3.0, 2.0, 1.0] {
        rsi_down.update_raw(v);
    }
    assert!(rsi_down.initialized());
    assert_close(rsi_down.value, 0.0, 1e-12);

    let mut rsi_flat = RelativeStrengthIndex::new(3, None);
    for v in [5.0, 5.0, 5.0, 5.0] {
        rsi_flat.update_raw(v);
    }
    assert!(rsi_flat.initialized());
    assert_close(rsi_flat.value, 50.0, 1e-12);

    // MACD(3, 5, 2) hand verification.
    let mut macd = MovingAverageConvergenceDivergence::new(3, 5, Some(2), None);
    let mut fast = ExponentialMovingAverage::new(3);
    let mut slow = ExponentialMovingAverage::new(5);
    let mut sig = ExponentialMovingAverage::new(2);
    for &p in &[10.0, 11.0, 12.0, 11.5, 13.0, 14.0, 15.0, 14.5] {
        macd.update_raw(p);
        fast.update_raw(p);
        slow.update_raw(p);
        if fast.initialized && slow.initialized {
            sig.update_raw(fast.value - slow.value);
        }
    }
    assert!(macd.initialized());
    let expected_macd = fast.value - slow.value;
    let expected_sig = sig.value;
    assert_close(macd.value, expected_macd, 1e-12);
    assert_close(macd.signal, expected_sig, 1e-12);
    assert_close(macd.histogram, expected_macd - expected_sig, 1e-12);

    // EWO(3, 5): (EMA(3) - EMA(5)) / close * 100.0.
    let mut ewo = ElliottWaveOscillator::new(3, 5);
    let mut e_fast = ExponentialMovingAverage::new(3);
    let mut e_slow = ExponentialMovingAverage::new(5);
    let series = [100.0, 102.0, 104.0, 103.0, 106.0, 108.0];
    for &p in &series {
        ewo.update_raw(p);
        e_fast.update_raw(p);
        e_slow.update_raw(p);
    }
    assert!(ewo.initialized());
    let last_close = *series.last().unwrap();
    assert_close(
        ewo.value,
        (e_fast.value - e_slow.value) / last_close * 100.0,
        1e-12,
    );
}

#[test]
fn atr_simple_qtpylib_and_normalized_atr_match_python_strategy_formula() {
    let mut natr = NormalizedAtr::new(3, Some(MovingAverageType::Simple));
    assert_eq!(format!("{natr}"), "NormalizedAtr(3,SIMPLE)");
    let bars = [
        // Bar 1: TR = 105 - 95 = 10
        OhlcvBar::new(100.0, 105.0, 95.0, 102.0, 10.0, 1),
        // Bar 2: prev_close=102, high=112, low=100 => max(102,112)-min(100,102)=12
        OhlcvBar::new(102.0, 112.0, 100.0, 110.0, 15.0, 2),
        // Bar 3: prev_close=110, high=114, low=104 => max(110,114)-min(104,110)=10
        OhlcvBar::new(108.0, 114.0, 104.0, 112.0, 12.0, 3),
    ];
    for bar in &bars {
        natr.handle_ohlcv(bar);
    }
    assert!(natr.initialized());
    let expected_atr = (10.0 + 12.0 + 10.0) / 3.0;
    let expected_mid = (108.0 + 112.0) * 0.5;
    assert_close(natr.atr_real, expected_atr, 1e-12);
    assert_close(natr.value, expected_atr / expected_mid, 1e-12);
}

#[test]
fn rolling_sum_shifted_rolling_mean_crossover_and_pump_dump_match_pandas_qtpylib() {
    // RollingSum flag window (lambo2_count / eworsi_count pattern).
    let mut sum = RollingSum::new(3);
    sum.update_flag(true);
    sum.update_flag(false);
    sum.update_flag(true);
    assert!(sum.initialized());
    assert_close(sum.value, 2.0, 1e-12);
    sum.update_flag(false); // window = [false, true, false]
    assert_close(sum.value, 1.0, 1e-12);

    // ShiftedRollingMean(shift=2, period=3) matches pandas `s.shift(2).rolling(3).mean()`.
    // Input: [1, 2, 3, 4, 5, 6]
    // After idx 4 (val=5, 5th input): shifted values fed = [1, 2, 3] => mean = 2.0
    // After idx 5 (val=6, 6th input): shifted values fed = [2, 3, 4] => mean = 3.0
    let mut srm = ShiftedRollingMean::new(2, 3);
    for (idx, &v) in [1.0, 2.0, 3.0, 4.0, 5.0, 6.0].iter().enumerate() {
        srm.update_raw(v);
        if idx < 4 {
            assert!(!srm.initialized());
        } else if idx == 4 {
            assert!(srm.initialized());
            assert_close(srm.value, 2.0, 1e-12);
        } else {
            assert_close(srm.value, 3.0, 1e-12);
        }
    }

    // CrossDetector matching qtpylib crossed_above / crossed_below (including equality touch).
    let mut cross = CrossDetector::new();
    assert_eq!(cross.update_raw(1.0, 1.0), CrossDirection::None);
    assert_eq!(cross.update_raw(1.5, 1.0), CrossDirection::Above);
    assert!(cross.crossed_above());
    assert_eq!(cross.update_raw(1.5, 1.5), CrossDirection::None);
    assert_eq!(cross.update_raw(1.2, 1.5), CrossDirection::Below);
    assert!(cross.crossed_below());

    // PumpDumpProtection with compact windows: short=2, long=(shift=2,win=2), base=(shift=4,win=2), warn>5.0
    let mut pnd = PumpDumpProtection::new(2, 2, 2, 4, 2, 5.0);
    for _ in 0..6 {
        pnd.update_raw(10.0);
    }
    assert!(pnd.initialized());
    assert_close(pnd.volume_change_percentage, 1.0, 1e-12);
    assert!(!pnd.volume_warn);
    // Spike short volume to 100 -> short_mean = 55, long_mean (shifted by 2) = 10 -> 5.5 > 5.0
    pnd.update_raw(100.0);
    assert!(pnd.volume_warn);
}

#[test]
fn timeframe_bar_aggregator_handles_binance_close_time_exact_boundaries_and_gaps() {
    const MIN_NS: u64 = 60_000_000_000;
    const FIVE_M: u64 = 5 * MIN_NS;
    const MS_NS: u64 = 1_000_000;

    // Case A: Binance kline close_time = end - 1ms (12 bars of 5m => 1h bar emitted on bar 12 with zero lag).
    let mut agg_binance = TimeframeBarAggregator::new(BarInterval::Minute5, BarInterval::Hour1);
    let mut emitted = Vec::new();
    for i in 1..=12_u64 {
        let close_ts = i * FIVE_M - MS_NS;
        let bar = OhlcvBar::new(
            100.0 + i as f64,
            110.0 + i as f64,
            90.0 + i as f64,
            105.0 + i as f64,
            10.0,
            close_ts,
        );
        emitted.extend(agg_binance.update(&bar));
        if i < 12 {
            assert!(emitted.is_empty(), "must not emit before hour closes");
        }
    }
    assert_eq!(emitted.len(), 1);
    let h1 = emitted[0];
    assert_close(h1.open, 101.0, 1e-12);
    assert_close(h1.high, 122.0, 1e-12);
    assert_close(h1.low, 91.0, 1e-12);
    assert_close(h1.close, 117.0, 1e-12);
    assert_close(h1.volume, 120.0, 1e-12);
    assert_eq!(h1.ts_event_ns, 12 * FIVE_M - MS_NS);

    // Case B: Exact-close boundary timestamps (e.g. 00:05:00 .. 01:00:00) + missing-bar gap flush.
    let mut agg_exact = TimeframeBarAggregator::new(BarInterval::Minute5, BarInterval::Hour1);
    let mut exact_emitted = Vec::new();
    for i in 1..=12_u64 {
        let bar = OhlcvBar::new(50.0, 60.0, 40.0, 55.0, 5.0, i * FIVE_M);
        exact_emitted.extend(agg_exact.update(&bar));
    }
    assert_eq!(exact_emitted.len(), 1);
    assert_eq!(exact_emitted[0].ts_event_ns, 12 * FIVE_M);

    // Partial second hour (only bar 13), then jump straight to hour 3 (bar 25) -> flushes hour 2!
    assert!(
        agg_exact
            .update(&OhlcvBar::new(55.0, 65.0, 50.0, 62.0, 7.0, 13 * FIVE_M))
            .is_empty()
    );
    let flushed = agg_exact.update(&OhlcvBar::new(62.0, 70.0, 60.0, 68.0, 8.0, 25 * FIVE_M));
    assert_eq!(flushed.len(), 1);
    assert_close(flushed[0].close, 62.0, 1e-12);
    assert_eq!(flushed[0].ts_event_ns, 13 * FIVE_M);
}

#[cfg(feature = "nautilus")]
#[test]
fn indicator_cell_registers_natively_into_nautilus_data_actor_indicators_registry() {
    use std::str::FromStr;

    use nautilus_common::actor::indicators::Indicators;
    use nautilus_model::{
        data::{Bar, BarType},
        types::{Price, Quantity},
    };

    let bar_type = BarType::from_str("BTCUSDT-PERP.BINANCE-5-MINUTE-LAST-EXTERNAL").unwrap();
    let ewo = IndicatorCell::new(ElliottWaveOscillator::new(3, 5));
    let natr = IndicatorCell::new(NormalizedAtr::new(3, Some(MovingAverageType::Simple)));

    let mut registry = Indicators::default();
    registry.register_indicator_for_bars(bar_type, ewo.as_actor_indicator());
    registry.register_indicator_for_bars(bar_type, ewo.as_actor_indicator()); // deduplicated
    registry.register_indicator_for_bars(bar_type, natr.as_actor_indicator());
    assert_eq!(registry.registered_indicators().len(), 2);
    assert!(!registry.initialized().unwrap());

    let bars: Vec<Bar> = [100.0, 102.0, 104.0, 103.0, 106.0]
        .iter()
        .enumerate()
        .map(|(idx, &close)| {
            Bar::new(
                bar_type,
                Price::from(format!("{:.2}", close - 0.5)),
                Price::from(format!("{:.2}", close + 1.0)),
                Price::from(format!("{:.2}", close - 1.0)),
                Price::from(format!("{:.2}", close)),
                Quantity::from("10.000"),
                ((idx as u64 + 1) * 300_000_000_000).into(),
                ((idx as u64 + 1) * 300_000_000_000).into(),
            )
        })
        .collect();

    // Simulates DataActor `request_bars` historical warmup via `handle_bars`.
    registry.handle_bars(&bars).unwrap();
    assert!(registry.initialized().unwrap());
    assert!(ewo.borrow().initialized());
    assert!(natr.borrow().initialized());
    assert!(ewo.borrow().value > 0.0);
    assert!(natr.borrow().value > 0.0);
}
