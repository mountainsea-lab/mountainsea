use mountainsea_core::{
    AccountBinding, BarInterval, ClientId, DataClientSpec, DataEnvironment, DataSubscription,
    ExecutionSpec, InstrumentId, MarketDataProfile, Product, RunId, RunKind, RunSpec, StrategyRef,
    TradingProfile, Venue,
};
use serde_json::json;

use crate::{
    Strategy,
    indicators::OhlcvBar,
    is_native_strategy, static_strategy,
    strategies::native_ewo_lambo::{
        EntryOffsetMode, EwoLamboAction, EwoLamboParameters, EwoLamboPreset, InstrumentEngine,
        InstrumentPositionSnapshot, NATIVE_EWO_LAMBO_KEY, NATIVE_EWO_LAMBO_VERSION,
        NativeEwoLamboSpec, PortfolioContext, TrackedSide, TrailingMode,
    },
};

const FIVE_MIN_NS: u64 = 5 * 60 * 1_000_000_000;

fn bar(index: u64, open: f64, high: f64, low: f64, close: f64, volume: f64) -> OhlcvBar {
    OhlcvBar {
        open,
        high,
        low,
        close,
        volume,
        ts_event_ns: (index + 1) * FIVE_MIN_NS,
    }
}

fn flat_portfolio(equity: f64) -> PortfolioContext {
    PortfolioContext {
        total_equity_usdt: equity,
        total_open_unrealized_pnl_usdt: 0.0,
        open_long_count: 0,
        open_short_count: 0,
        position: None,
    }
}

fn long_portfolio(equity: f64, entry_price: f64, qty: f64, current_price: f64) -> PortfolioContext {
    let pos = InstrumentPositionSnapshot {
        side: TrackedSide::Long,
        avg_entry_price: entry_price,
        quantity: qty,
    };
    PortfolioContext {
        total_equity_usdt: equity,
        total_open_unrealized_pnl_usdt: pos.unrealized_pnl_usdt(current_price),
        open_long_count: 1,
        open_short_count: 0,
        position: Some(pos),
    }
}

fn short_portfolio(
    equity: f64,
    entry_price: f64,
    qty: f64,
    current_price: f64,
) -> PortfolioContext {
    let pos = InstrumentPositionSnapshot {
        side: TrackedSide::Short,
        avg_entry_price: entry_price,
        quantity: qty,
    };
    PortfolioContext {
        total_equity_usdt: equity,
        total_open_unrealized_pnl_usdt: pos.unrealized_pnl_usdt(current_price),
        open_long_count: 0,
        open_short_count: 1,
        position: Some(pos),
    }
}

fn compact_ls_atr_params() -> EwoLamboParameters {
    EwoLamboParameters::parse_and_validate(&json!({
        "preset": "ls_atr",
        "base_timeframe": "5m",
        "higher_timeframe": "15m",
        "use_internal_bar_aggregation": true,
        "startup_bars": 12,
        "max_open_trades": 4,
        "entry": {
            "fast_ewo": 3,
            "slow_ewo": 6,
            "atr_period": 4,
            "atr_mean_period": 4,
            "ema_lambo_period": 5,
            "ma_buy_period": 4,
            "ma_sell_period": 6,
            "confirm_sma_period": 4,
            "rsi_fast_period": 3,
            "rsi_mid_period": 4,
            "rsi_slow_period": 5,
            "signal_window_bars": 6,
            "lambo2_ema_factor": 0.5,
            "atr_mean_min": 0.001,
            "atr_mean_max": 0.50
        },
        "sizing": {
            "fixed_order_notional_usdt": "1000.0"
        }
    }))
    .unwrap()
}

fn compact_ls_dca_params() -> EwoLamboParameters {
    EwoLamboParameters::parse_and_validate(&json!({
        "preset": "ls_dca",
        "base_timeframe": "5m",
        "higher_timeframe": "15m",
        "use_internal_bar_aggregation": true,
        "startup_bars": 12,
        "max_open_trades": 4,
        "entry": {
            "fast_ewo": 3,
            "slow_ewo": 6,
            "atr_period": 4,
            "atr_mean_period": 4,
            "ema_lambo_period": 5,
            "ma_buy_period": 4,
            "ma_sell_period": 6,
            "confirm_sma_period": 4,
            "rsi_fast_period": 3,
            "rsi_mid_period": 4,
            "rsi_slow_period": 5
        },
        "signal_exit": {
            "enabled": true,
            "hma_period": 6
        },
        "sizing": {
            "fixed_order_notional_usdt": "500.0"
        }
    }))
    .unwrap()
}

fn sample_run_spec(subscriptions: Vec<DataSubscription>) -> RunSpec {
    RunSpec {
        schema_version: 1,
        run_id: RunId("ewo-lambo-unit".into()),
        kind: RunKind::Trading,
        trading_profile: TradingProfile::Paper,
        strategy: StrategyRef {
            key: NATIVE_EWO_LAMBO_KEY.into(),
            version: NATIVE_EWO_LAMBO_VERSION.into(),
        },
        strategy_parameters: mountainsea_core::empty_strategy_parameters(),
        data_clients: vec![DataClientSpec {
            id: ClientId("binance-md".into()),
            venue: Venue::Binance,
            product: Product::UsdM,
            environment: DataEnvironment::Testnet,
            market_data_profile: MarketDataProfile::PublicStream,
            instruments: vec![InstrumentId("BTCUSDT-PERP.BINANCE".into())],
            subscriptions,
            credential_ref: None,
            polymarket_discovery: None,
        }],
        execution: ExecutionSpec::sandbox(
            ClientId("paper".into()),
            Venue::Binance,
            Product::UsdM,
            AccountBinding("paper:btc".into()),
        ),
        risk_profile: "paper-conservative".into(),
        risk_limits: None,
    }
}

#[test]
fn registry_and_presets_match_s1_and_s2_defaults() {
    assert!(is_native_strategy(
        NATIVE_EWO_LAMBO_KEY,
        NATIVE_EWO_LAMBO_VERSION
    ));
    let strategy = static_strategy(NATIVE_EWO_LAMBO_KEY, NATIVE_EWO_LAMBO_VERSION).unwrap();
    assert_eq!(strategy.descriptor().reference.key, NATIVE_EWO_LAMBO_KEY);
    assert_eq!(
        strategy.descriptor().reference.version,
        NATIVE_EWO_LAMBO_VERSION
    );

    let s1 = EwoLamboParameters::parse_and_validate(&json!({"preset": "ls_atr"})).unwrap();
    assert_eq!(s1.preset, EwoLamboPreset::LsAtr);
    assert_eq!(s1.base_timeframe, BarInterval::Minute5);
    assert_eq!(s1.higher_timeframe, BarInterval::Hour4);
    assert!(s1.use_internal_bar_aggregation);
    assert_eq!(s1.entry.offset_mode, EntryOffsetMode::AtrDynamic);
    assert_eq!(s1.entry.signal_window_bars, 24);
    assert!(s1.entry.require_bullish_confirm);
    assert_eq!(s1.entry.atr_mean_min, Some(0.0099));
    assert_eq!(s1.entry.atr_mean_max, Some(0.0297));
    assert!(!s1.signal_exit.enabled);
    assert_eq!(s1.long_exit.trailing_mode, TrailingMode::Atr);
    assert!(s1.long_exit.atr_stop_loss_enabled);
    assert!(!s1.dca.enabled);
    assert!(!s1.short.enabled);

    let s2 = EwoLamboParameters::parse_and_validate(&json!({"preset": "ls_dca"})).unwrap();
    assert_eq!(s2.preset, EwoLamboPreset::LsDca);
    assert_eq!(s2.base_timeframe, BarInterval::Minute5);
    assert_eq!(s2.higher_timeframe, BarInterval::Hour4);
    assert!(s2.use_internal_bar_aggregation);
    assert_eq!(s2.entry.offset_mode, EntryOffsetMode::FixedRatio);
    assert_eq!(s2.entry.signal_window_bars, 1);
    assert!(!s2.entry.require_bullish_confirm);
    assert_eq!(s2.entry.atr_mean_min, None);
    assert!(s2.signal_exit.enabled);
    assert_eq!(s2.long_exit.trailing_mode, TrailingMode::Fixed);
    assert!((s2.long_exit.fixed_trailing_trigger - 0.012).abs() < 1e-12);
    assert!((s2.long_exit.fixed_trailing_offset - 0.001).abs() < 1e-12);
    assert!(!s2.long_exit.atr_stop_loss_enabled);
    assert!(s2.long_exit.dca_equity_stop_enabled);
    assert_eq!(s2.long_exit.account_drawdown_stop, Some(-0.30));
    assert!(s2.dca.enabled);
    assert_eq!(s2.dca.max_safety_orders, 3);
    assert!(!s2.short.enabled);
}

#[test]
fn parameter_overrides_and_strict_validation() {
    let custom = EwoLamboParameters::parse_and_validate(&json!({
        "preset": "ls_dca",
        "base_timeframe": "15m",
        "higher_timeframe": "1d",
        "max_open_trades": 6,
        "short": { "enabled": true },
        "dca": { "max_safety_orders": 2, "initial_trigger": -0.025 },
        "sizing": { "fixed_order_notional_usdt": "250.00" }
    }))
    .unwrap();
    assert_eq!(custom.base_timeframe, BarInterval::Minute15);
    assert_eq!(custom.higher_timeframe, BarInterval::Day1);
    assert_eq!(custom.max_positions_per_side(), 3);
    assert!(custom.short.enabled);
    assert_eq!(custom.dca.max_safety_orders, 2);
    assert_eq!(
        custom.sizing.fixed_order_notional_usdt.as_deref(),
        Some("250.00")
    );

    // Reject unknown top-level & nested fields.
    assert!(EwoLamboParameters::parse_and_validate(&json!({"unknown": 1})).is_err());
    assert!(EwoLamboParameters::parse_and_validate(&json!({"dca": {"bogus": true}})).is_err());

    // Reject impossible internal aggregation (higher <= base).
    assert!(
        EwoLamboParameters::parse_and_validate(&json!({
            "base_timeframe": "4h",
            "higher_timeframe": "5m",
            "use_internal_bar_aggregation": true
        }))
        .is_err()
    );

    // Reject invalid ranges.
    assert!(EwoLamboParameters::parse_and_validate(&json!({"max_open_trades": 0})).is_err());
    assert!(
        EwoLamboParameters::parse_and_validate(&json!({
            "entry": { "fast_ewo": 20, "slow_ewo": 20 }
        }))
        .is_err()
    );
    assert!(
        EwoLamboParameters::parse_and_validate(&json!({
            "preset": "ls_dca",
            "dca": { "initial_trigger": 0.01 }
        }))
        .is_err()
    );
    assert!(
        EwoLamboParameters::parse_and_validate(&json!({
            "long_exit": { "account_drawdown_stop": -1.0 }
        }))
        .is_err()
    );
}

#[test]
fn spec_configure_enforces_required_bar_subscriptions() {
    let mut spec = NativeEwoLamboSpec::default();
    let run_5m = sample_run_spec(vec![DataSubscription::Bars(BarInterval::Minute5)]);
    assert!(spec.configure(&run_5m, json!({"preset": "ls_atr"})).is_ok());

    // Missing base timeframe subscription fails.
    let run_1m = sample_run_spec(vec![DataSubscription::Bars(BarInterval::Minute1)]);
    assert!(
        spec.configure(&run_1m, json!({"preset": "ls_atr"}))
            .is_err()
    );

    // External higher-TF mode requires explicit bars:4h subscription.
    assert!(
        spec.configure(
            &run_5m,
            json!({"preset": "ls_atr", "use_internal_bar_aggregation": false})
        )
        .is_err()
    );

    let run_5m_and_4h = sample_run_spec(vec![
        DataSubscription::Bars(BarInterval::Minute5),
        DataSubscription::Bars(BarInterval::Hour4),
    ]);
    assert!(
        spec.configure(
            &run_5m_and_4h,
            json!({"preset": "ls_atr", "use_internal_bar_aggregation": false})
        )
        .is_ok()
    );
}

#[test]
fn ls_atr_entry_window_bullish_confirm_trailing_and_atr_stop() {
    let params = compact_ls_atr_params();
    let mut engine = InstrumentEngine::new(&params);

    // Warm up indicators with stable oscillating bars around 100.0 (NATR ~ 1%).
    for i in 0..14_u64 {
        let mid = 100.0 + if i % 2 == 0 { 0.4 } else { -0.4 };
        let act = engine.on_base_bar(
            &bar(i, mid - 0.2, mid + 0.6, mid - 0.6, mid, 100.0),
            &params,
            &flat_portfolio(10_000.0),
        );
        assert_eq!(act, None);
    }

    // Sharp bearish dip triggers raw lambo2 (close < ema_lambo * (1 - atr * 0.5) & low RSIs),
    // but require_bullish_confirm=true must block entry on the bearish candle itself.
    let dip1 = bar(14, 100.0, 100.0, 95.0, 95.5, 200.0);
    assert_eq!(
        engine.on_base_bar(&dip1, &params, &flat_portfolio(10_000.0)),
        None
    );
    let dip2 = bar(15, 95.5, 95.8, 92.0, 92.5, 220.0);
    assert_eq!(
        engine.on_base_bar(&dip2, &params, &flat_portfolio(10_000.0)),
        None
    );

    // Bullish reversal candle above confirm_sma(4) within 6-bar rolling signal window fires EnterLong.
    let confirm = bar(16, 94.0, 99.5, 93.8, 99.0, 250.0);
    let entry_action = engine.on_base_bar(&confirm, &params, &flat_portfolio(10_000.0));
    assert_eq!(
        entry_action,
        Some(EwoLamboAction::EnterLong {
            notional_usdt: 1_000.0,
            tag: "enter_long_1"
        })
    );
    engine.on_entry_filled(confirm.ts_event_ns);

    // Holding long from 99.0: climb over steady candles so profit exceeds max(3*atr_ratio, 1%).
    let entry_px = 99.0;
    let qty = 10.0;
    for (idx, close) in [(17_u64, 102.0), (18, 105.0), (19, 108.5), (20, 112.0)] {
        let b = bar(idx, close - 2.0, close + 0.5, close - 2.2, close, 150.0);
        assert_eq!(
            engine.on_base_bar(
                &b,
                &params,
                &long_portfolio(10_000.0, entry_px, qty, b.close)
            ),
            None
        );
    }
    let first_tss = engine
        .trailing_stop_price()
        .expect("trailing stop must arm after large profit");

    // Further rally ratchets trailing stop upward.
    let rally2 = bar(21, 112.0, 116.5, 111.8, 116.0, 150.0);
    assert_eq!(
        engine.on_base_bar(
            &rally2,
            &params,
            &long_portfolio(10_000.0, entry_px, qty, rally2.close)
        ),
        None
    );
    let second_tss = engine.trailing_stop_price().unwrap();
    assert!(
        second_tss > first_tss,
        "trailing stop must ratchet upward: {second_tss} vs {first_tss}"
    );

    // Pullback below trailing stop triggers ExitLong("custom_exit_long_tss").
    let pullback = bar(22, 115.5, 115.5, 102.0, 103.0, 180.0);
    assert_eq!(
        engine.on_base_bar(
            &pullback,
            &params,
            &long_portfolio(10_000.0, entry_px, qty, pullback.close)
        ),
        Some(EwoLamboAction::ExitLong {
            reason: "custom_exit_long_tss"
        })
    );
    engine.on_position_closed();
    assert_eq!(engine.trailing_stop_price(), None);

    // Clamped ATR stop-loss test (max cap is 3.8%, so a -4.5% drop MUST trigger stop-loss).
    let stop_bar = bar(23, 100.0, 100.2, 95.0, 95.2, 140.0);
    let stop_action = engine.on_base_bar(
        &stop_bar,
        &params,
        &long_portfolio(10_000.0, 100.0, 10.0, stop_bar.close),
    );
    assert_eq!(
        stop_action,
        Some(EwoLamboAction::ExitLong {
            reason: "custom_exit_long_loss"
        })
    );
}

#[test]
fn ls_dca_immediate_entry_dca_steps_cooldowns_and_equity_drawdown_stops() {
    let params = compact_ls_dca_params();
    let mut engine = InstrumentEngine::new(&params);

    // Warm up indicators around 100.0.
    for i in 0..14_u64 {
        let mid = 100.0 + if i % 2 == 0 { 0.3 } else { -0.3 };
        assert_eq!(
            engine.on_base_bar(
                &bar(i, mid, mid + 0.5, mid - 0.5, mid, 100.0),
                &params,
                &flat_portfolio(10_000.0)
            ),
            None
        );
    }

    // Bearish drop below ema_lambo * 0.981 triggers immediate fixed-ratio EnterLong (no bullish confirm).
    let drop1 = bar(14, 100.0, 100.0, 96.5, 96.8, 200.0);
    let enter = engine.on_base_bar(&drop1, &params, &flat_portfolio(10_000.0));
    assert_eq!(
        enter,
        Some(EwoLamboAction::EnterLong {
            notional_usdt: 500.0,
            tag: "enter_long_1"
        })
    );
    engine.on_entry_filled(drop1.ts_event_ns);
    assert_eq!(engine.entries_count(), 1);

    // Position open at entry=100.0. Continuing fall below prev_close (96.8 -> 96.0 -> 95.2):
    // require_rebound_close=true must block DCA #1 until a bar closes >= prev_close.
    let fall_no_rebound = bar(16, 96.8, 96.8, 95.8, 96.0, 120.0);
    assert_eq!(
        engine.on_base_bar(
            &fall_no_rebound,
            &params,
            &long_portfolio(10_000.0, 100.0, 5.0, fall_no_rebound.close),
        ),
        None
    );
    let deeper_fall = bar(17, 96.0, 96.0, 95.0, 95.2, 120.0);
    assert_eq!(
        engine.on_base_bar(
            &deeper_fall,
            &params,
            &long_portfolio(10_000.0, 100.0, 5.0, deeper_fall.close)
        ),
        None
    );

    // Rebound bar closes at 97.0 (>= 95.2) and still <= -1.8% from entry 100.0 -> DCA #1 fires!
    let dca1_bar = bar(18, 95.2, 97.2, 95.1, 97.0, 130.0);
    let dca1 = engine.on_base_bar(
        &dca1_bar,
        &params,
        &long_portfolio(10_000.0, 100.0, 5.0, dca1_bar.close),
    );
    assert_eq!(
        dca1,
        Some(EwoLamboAction::AddLongDca {
            notional_usdt: 1_000.0, // base(500) * dca_base_multiplier(2.0) * 1.4^0
            safety_order_index: 1,
        })
    );
    engine.on_entry_filled(dca1_bar.ts_event_ns);
    assert_eq!(engine.entries_count(), 2);

    // 5 minutes later (bar 19, elapsed=5m < cooldown[0]=10m), even at -4.5% with rebound, DCA #2 is blocked.
    let dca2_too_soon = bar(19, 95.0, 95.8, 94.8, 95.5, 130.0);
    assert_eq!(
        engine.on_base_bar(
            &dca2_too_soon,
            &params,
            &long_portfolio(10_000.0, 100.0, 15.0, dca2_too_soon.close)
        ),
        None
    );

    // 10 minutes after bar 18 (bar 20, elapsed=10m >= 10m), rebound close at 95.8 (>= 95.5, -4.2% <= -3.96%):
    // DCA #2 fires with volume_scale^1 = 1.4x!
    let dca2_bar = bar(20, 95.5, 96.0, 95.3, 95.8, 130.0);
    let dca2 = engine.on_base_bar(
        &dca2_bar,
        &params,
        &long_portfolio(10_000.0, 100.0, 15.0, dca2_bar.close),
    );
    match dca2 {
        Some(EwoLamboAction::AddLongDca {
            notional_usdt,
            safety_order_index,
        }) => {
            assert_eq!(safety_order_index, 2);
            assert!((notional_usdt - 1_400.0).abs() < 1e-9);
        }
        other => panic!("expected DCA #2, got {other:?}"),
    }
    engine.on_entry_filled(dca2_bar.ts_event_ns);
    assert_eq!(engine.entries_count(), 3);

    // Equity-relative DCA stop (tier2: entries_count=3 > 2, loss < -6% of equity) requires > 15 min cooldown:
    // At bar 23 (15 min elapsed, NOT strictly > 15), should NOT trigger yet.
    let loss_wait = bar(23, 90.0, 90.5, 89.5, 90.0, 130.0);
    let heavy_pos = long_portfolio(10_000.0, 100.0, 70.0, loss_wait.close); // -700 USDT = -7% equity
    assert_eq!(engine.on_base_bar(&loss_wait, &params, &heavy_pos), None);

    // At bar 24 (20 min elapsed > 15 min), triggers custom_exit_loss_1!
    let loss_stop = bar(24, 90.0, 90.2, 89.5, 89.8, 130.0);
    let heavy_pos_2 = long_portfolio(10_000.0, 100.0, 70.0, loss_stop.close);
    assert_eq!(
        engine.on_base_bar(&loss_stop, &params, &heavy_pos_2),
        Some(EwoLamboAction::ExitLong {
            reason: "custom_exit_loss_1"
        })
    );
    engine.on_position_closed();

    // Account-wide -30% drawdown stop triggers immediately without cooldown.
    let crash_bar = bar(25, 95.0, 95.0, 94.0, 94.5, 100.0);
    let mut dd_portfolio = long_portfolio(10_000.0, 100.0, 5.0, crash_bar.close);
    dd_portfolio.total_open_unrealized_pnl_usdt = -3_100.0; // -31% of 10k equity across portfolio
    assert_eq!(
        engine.on_base_bar(&crash_bar, &params, &dd_portfolio),
        Some(EwoLamboAction::ExitLong {
            reason: "custom_exit_loss_2"
        })
    );
    engine.on_position_closed();

    // Fixed trailing stop (+1.2% trigger, 0.1% offset) on LsDca.
    let mut no_sig_params = params.clone();
    no_sig_params.signal_exit.enabled = false;
    let profit_bar = bar(26, 100.0, 102.0, 100.0, 101.8, 100.0); // +1.8% > +1.2% -> arms tss at 101.6982
    assert_eq!(
        engine.on_base_bar(
            &profit_bar,
            &no_sig_params,
            &long_portfolio(10_000.0, 100.0, 5.0, profit_bar.close)
        ),
        None
    );
    let trail_hit = bar(27, 101.8, 101.8, 101.4, 101.5, 100.0); // < 101.6982 -> exits!
    assert_eq!(
        engine.on_base_bar(
            &trail_hit,
            &no_sig_params,
            &long_portfolio(10_000.0, 100.0, 5.0, trail_hit.close)
        ),
        Some(EwoLamboAction::ExitLong {
            reason: "custom_exit_long_tss"
        })
    );
    engine.on_position_closed();

    // Indicator signal exit (s2.py `exit_long_1`): strong upward spike above HMA & ma_sell*1.01 with high RSI.
    let spike1 = bar(28, 101.5, 104.0, 101.5, 103.8, 150.0);
    let _ = engine.on_base_bar(&spike1, &params, &flat_portfolio(10_000.0));
    let spike2 = bar(29, 103.8, 107.0, 103.8, 106.8, 150.0);
    let sig_exit = engine.on_base_bar(
        &spike2,
        &params,
        &long_portfolio(10_000.0, 106.5, 5.0, spike2.close),
    );
    assert_eq!(
        sig_exit,
        Some(EwoLamboAction::ExitLong {
            reason: "exit_long_1"
        })
    );
}

#[test]
fn short_leg_respects_enabled_flag_and_internal_higher_tf_aggregation() {
    let mut disabled_params = EwoLamboParameters::parse_and_validate(&json!({
        "preset": "ls_atr",
        "base_timeframe": "5m",
        "higher_timeframe": "15m",
        "use_internal_bar_aggregation": true,
        "startup_bars": 12,
        "entry": {
            "fast_ewo": 3,
            "slow_ewo": 6,
            "atr_period": 4,
            "atr_mean_period": 4,
            "ema_lambo_period": 5,
            "ma_buy_period": 4,
            "ma_sell_period": 6,
            "confirm_sma_period": 4,
            "rsi_fast_period": 3,
            "rsi_mid_period": 4,
            "rsi_slow_period": 5,
            "signal_window_bars": 4,
            "atr_mean_min": 0.9,
            "atr_mean_max": 1.0
        },
        "short": {
            "enabled": false,
            "macd_fast": 3,
            "macd_slow": 6,
            "macd_signal": 3
        },
        "sizing": {
            "fixed_order_notional_usdt": "1000.0"
        }
    }))
    .unwrap();
    let mut enabled_params = disabled_params.clone();
    enabled_params.short.enabled = true;
    // Block long entries via impossible EWO threshold so we isolate short signal cleanly.
    disabled_params.entry.ewo_high = 999.0;
    enabled_params.entry.ewo_high = 999.0;

    // Synthesize 5m bars forming 15m higher-TF bars:
    // Phase 1 (24 bars = 8 higher bars): steady downtrend so MACD < 0
    // Phase 2 (12 bars = 4 higher bars): mild bounce so MACD rises above signal while still < 0
    // Phase 3 (15 bars = 5 higher bars): sharp renewed selloff so MACD crosses below signal while < 0
    let mut series = Vec::new();
    let mut px = 120.0_f64;
    for i in 0..24_u64 {
        px -= 0.7;
        series.push(bar(i, px + 0.2, px + 0.3, px - 0.3, px, 100.0));
    }
    for i in 24..36_u64 {
        px += 0.35;
        series.push(bar(i, px - 0.1, px + 0.2, px - 0.2, px, 100.0));
    }
    for i in 36..51_u64 {
        px -= 1.2;
        series.push(bar(i, px + 0.3, px + 0.4, px - 0.4, px, 100.0));
    }

    let mut eng_disabled = InstrumentEngine::new(&disabled_params);
    let mut eng_enabled = InstrumentEngine::new(&enabled_params);
    let mut disabled_shorts = 0_usize;
    let mut enabled_short_bar: Option<OhlcvBar> = None;

    for b in &series {
        if let Some(EwoLamboAction::EnterShort { .. }) =
            eng_disabled.on_base_bar(b, &disabled_params, &flat_portfolio(10_000.0))
        {
            disabled_shorts += 1;
        }
        if enabled_short_bar.is_none() {
            if let Some(EwoLamboAction::EnterShort { tag, .. }) =
                eng_enabled.on_base_bar(b, &enabled_params, &flat_portfolio(10_000.0))
            {
                assert_eq!(tag, "enter_short_1");
                eng_enabled.on_entry_filled(b.ts_event_ns);
                enabled_short_bar = Some(*b);
            }
        }
    }

    assert_eq!(
        disabled_shorts, 0,
        "short.enabled=false must never enter short"
    );
    assert!(eng_enabled.higher_tf_macd_initialized());
    let entry_bar =
        enabled_short_bar.expect("short.enabled=true must trigger on 15m MACD cross below");

    // Strong rally flips aggregated 15m MACD histogram > 0 and closes the short position.
    let mut exited = false;
    let mut rally_px = entry_bar.close;
    for i in 51..81_u64 {
        rally_px += 1.8;
        let b = bar(
            i,
            rally_px - 0.3,
            rally_px + 0.4,
            rally_px - 0.4,
            rally_px,
            100.0,
        );
        if let Some(EwoLamboAction::ExitShort { reason }) = eng_enabled.on_base_bar(
            &b,
            &enabled_params,
            &short_portfolio(10_000.0, rally_px, 10.0, b.close),
        ) {
            assert_eq!(reason, "custom_exit_short_signal");
            exited = true;
            break;
        }
    }
    assert!(
        exited,
        "short position must exit when aggregated higher-TF MACD histogram turns > 0"
    );
}

#[test]
fn side_cap_and_pending_order_recovery_prevent_over_allocation_or_wedge() {
    let params = compact_ls_dca_params();
    assert_eq!(params.max_positions_per_side(), 2);
    let mut engine = InstrumentEngine::new(&params);

    for i in 0..14_u64 {
        let mid = 100.0 + if i % 2 == 0 { 0.3 } else { -0.3 };
        let _ = engine.on_base_bar(
            &bar(i, mid, mid + 0.5, mid - 0.5, mid, 100.0),
            &params,
            &flat_portfolio(10_000.0),
        );
    }

    // When open_long_count == max_positions_per_side (2), entry is blocked on dip candle.
    let drop1 = bar(14, 100.0, 100.0, 96.0, 96.2, 200.0);
    let mut full_longs = flat_portfolio(10_000.0);
    full_longs.open_long_count = 2;
    assert_eq!(engine.on_base_bar(&drop1, &params, &full_longs), None);

    // When a slot frees up (open_long_count = 1), entry fires and sets pending_order.
    let drop2 = bar(15, 96.2, 96.2, 93.0, 93.2, 220.0);
    let mut one_long = flat_portfolio(10_000.0);
    one_long.open_long_count = 1;
    assert!(matches!(
        engine.on_base_bar(&drop2, &params, &one_long),
        Some(EwoLamboAction::EnterLong { .. })
    ));

    // While pending_order is true, next bar is ignored until rejected/canceled or filled.
    let drop3 = bar(16, 93.2, 93.2, 90.0, 90.2, 220.0);
    assert_eq!(engine.on_base_bar(&drop3, &params, &one_long), None);

    // Order rejection/denial clears pending_order so strategy is never wedged.
    engine.on_order_rejected_or_canceled();
    let drop4 = bar(17, 90.2, 90.2, 87.0, 87.2, 220.0);
    assert!(matches!(
        engine.on_base_bar(&drop4, &params, &one_long),
        Some(EwoLamboAction::EnterLong { .. })
    ));
}

#[test]
fn higher_tf_historical_warmup_is_order_independent_and_prevents_double_counting() {
    let params = EwoLamboParameters::parse_and_validate(&json!({
        "preset": "ls_dca",
        "base_timeframe": "5m",
        "higher_timeframe": "4h",
        "use_internal_bar_aggregation": true,
        "startup_bars": 200,
        "short": { "enabled": true }
    }))
    .unwrap();

    const FOUR_HOURS_NS: u64 = 4 * 3_600 * 1_000_000_000;
    const BASE_EPOCH_NS: u64 = 1_735_689_600_000_000_000; // aligned to 4h boundary

    // 64 historical 4h bars covering [0 .. 64*4h]
    let higher_bars: Vec<OhlcvBar> = (1..=64_u64)
        .map(|k| {
            let px = 50_000.0 - (k as f64) * 35.0;
            OhlcvBar {
                open: px + 20.0,
                high: px + 50.0,
                low: px - 50.0,
                close: px,
                volume: 500.0,
                ts_event_ns: BASE_EPOCH_NS + k * FOUR_HOURS_NS,
            }
        })
        .collect();

    // Overlapping tail of 240 historical 5m bars (= last 5 four-hour buckets ending at 64*4h)
    let tail_start = BASE_EPOCH_NS + 59 * FOUR_HOURS_NS;
    let base_bars: Vec<OhlcvBar> = (1..=240_u64)
        .map(|j| {
            let px = 47_900.0 - (j as f64) * 0.5;
            OhlcvBar {
                open: px + 5.0,
                high: px + 10.0,
                low: px - 10.0,
                close: px,
                volume: 10.0,
                ts_event_ns: tail_start + j * FIVE_MIN_NS,
            }
        })
        .collect();

    // Order A: 4h historical bars arrive BEFORE 5m historical bars.
    let mut eng_a = InstrumentEngine::new(&params);
    eng_a.warmup_higher_bars(&higher_bars);
    assert!(eng_a.higher_tf_macd_initialized());
    for b in &base_bars {
        eng_a.warmup_base_bar(b, &params);
    }
    assert!(eng_a.higher_tf_macd_initialized());
    assert_eq!(eng_a.bars_seen(), 240);

    // Order B: 5m historical bars arrive BEFORE 4h historical bars.
    let mut eng_b = InstrumentEngine::new(&params);
    for b in &base_bars {
        eng_b.warmup_base_bar(b, &params);
    }
    assert!(!eng_b.higher_tf_macd_initialized());
    eng_b.warmup_higher_bars(&higher_bars);
    assert!(eng_b.higher_tf_macd_initialized());
    assert_eq!(eng_b.bars_seen(), 240);

    // Both engines must remain seamlessly aligned and emit identical actions on subsequent live 5m bars.
    let next_live_bar = OhlcvBar {
        open: 47_780.0,
        high: 47_810.0,
        low: 47_760.0,
        close: 47_790.0,
        volume: 15.0,
        ts_event_ns: BASE_EPOCH_NS + 64 * FOUR_HOURS_NS + FIVE_MIN_NS,
    };
    let act_a = eng_a.on_base_bar(&next_live_bar, &params, &flat_portfolio(10_000.0));
    let act_b = eng_b.on_base_bar(&next_live_bar, &params, &flat_portfolio(10_000.0));
    assert_eq!(act_a, act_b);
    assert_eq!(act_a, None);
}

#[cfg(feature = "nautilus")]
#[test]
fn nautilus_high_precision_accepts_large_crypto_bar_volumes_above_u64_cap() {
    use std::str::FromStr;

    use nautilus_model::{
        data::{Bar, BarSpecification, BarType},
        enums::{AggregationSource, BarAggregation, PriceType},
        identifiers::InstrumentId as NautilusInstrumentId,
        types::{Price, Quantity},
    };

    // 28.69B XRP volume exceeds 64-bit QuantityRaw (~18.44B) and requires 128-bit high-precision.
    let qty =
        Quantity::from_str("28693627898.6").expect("128-bit high-precision must parse 28.69B");
    // Assert compile-time 128-bit high-precision is active (`u128` = 16 bytes vs 64-bit `u64` = 8 bytes).
    assert_eq!(std::mem::size_of_val(&qty.raw()), 16);
    assert!((qty.as_f64() - 28_693_627_898.6).abs() < 1.0);

    let bar_type = BarType::new(
        NautilusInstrumentId::from("XRPUSDT-PERP.BINANCE"),
        BarSpecification::new(4, BarAggregation::Hour, PriceType::Last),
        AggregationSource::External,
    );
    let ts_ns = 1_796_918_400_000_000_000_u64;
    let bar = Bar::new(
        bar_type,
        Price::from("0.7800"),
        Price::from("0.8000"),
        Price::from("0.7700"),
        Price::from("0.7900"),
        qty,
        ts_ns.into(),
        ts_ns.into(),
    );
    let ohlcv = OhlcvBar::from(&bar);
    assert!(ohlcv.is_valid());
    assert!((ohlcv.volume - 28_693_627_898.6).abs() < 1.0);
}

#[test]
fn status_snapshot_reports_indicator_progress_and_ratios() {
    let params = compact_ls_dca_params();
    let mut eng = InstrumentEngine::new(&params);

    let initial = eng.status_snapshot(100.0);
    assert_eq!(initial.bars_seen, 0);
    assert_eq!(initial.close_to_ema14_ratio, None);
    assert_eq!(initial.rsi_fast, None);
    assert_eq!(initial.rsi_mid, None);
    assert_eq!(initial.ewo, None);
    assert!(!initial.higher_tf_macd_ready);
    assert!(!initial.pending_order);

    for i in 0..20_u64 {
        let px = 100.0 + (i as f64) * 0.25;
        let b = bar(i, px - 0.1, px + 0.2, px - 0.2, px, 25.0);
        eng.warmup_base_bar(&b, &params);
    }

    let warmed = eng.status_snapshot(104.75);
    assert_eq!(warmed.bars_seen, 20);
    assert!(
        warmed
            .close_to_ema14_ratio
            .is_some_and(|r| r > 0.9 && r < 1.1)
    );
    assert!(warmed.rsi_fast.is_some_and(|r| (0.0..=100.0).contains(&r)));
    assert!(warmed.rsi_mid.is_some_and(|r| (0.0..=100.0).contains(&r)));
    assert!(warmed.ewo.is_some_and(f64::is_finite));
}
