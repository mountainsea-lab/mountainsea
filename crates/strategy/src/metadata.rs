//! Zero-Nautilus static strategy metadata catalog exposed to control-plane and external
//! monitoring terminals (e.g. MarketSea) via `/v1/strategies`.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    EMA_CROSS_STRATEGY_KEY, EMA_CROSS_STRATEGY_VERSION, NATIVE_BAR_EMA_KEY, NATIVE_BAR_EMA_VERSION,
    NATIVE_EWO_LAMBO_KEY, NATIVE_EWO_LAMBO_VERSION, NATIVE_POLYMARKET_QUOTE_MM_KEY,
    NATIVE_POLYMARKET_QUOTE_MM_VERSION, SMOKE_STRATEGY_KEY, SMOKE_STRATEGY_VERSION,
};

pub const STRATEGY_METADATA_SCHEMA_VERSION_V1: u32 = 1;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyTimeframesMetadata {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<String>,
    #[serde(default)]
    pub higher: Vec<String>,
    pub internal_aggregation: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyChartHints {
    pub default_timeframe: String,
    #[serde(default)]
    pub overlay_indicators: Vec<String>,
    #[serde(default)]
    pub oscillator_indicators: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyPresetMetadata {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preset_value: Option<String>,
    pub display_name: String,
    pub description: String,
    #[serde(default)]
    pub default_instruments: Vec<String>,
    pub default_parameters: Value,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyMetadataV1 {
    pub key: String,
    pub version: String,
    pub display_name: String,
    pub description: String,
    pub category: String,
    pub parameter_schema_version: u32,
    pub supported_profiles: Vec<String>,
    pub supported_venues: Vec<String>,
    pub multi_instrument: bool,
    pub timeframes: StrategyTimeframesMetadata,
    pub chart_hints: StrategyChartHints,
    pub presets: Vec<StrategyPresetMetadata>,
    pub parameters_schema: Value,
}

fn ewo_lambo_default_instruments() -> Vec<String> {
    vec![
        "BTCUSDT-PERP.BINANCE".into(),
        "ETHUSDT-PERP.BINANCE".into(),
        "BNBUSDT-PERP.BINANCE".into(),
        "LINKUSDT-PERP.BINANCE".into(),
        "XRPUSDT-PERP.BINANCE".into(),
    ]
}

fn native_ewo_lambo_metadata() -> StrategyMetadataV1 {
    StrategyMetadataV1 {
        key: NATIVE_EWO_LAMBO_KEY.into(),
        version: NATIVE_EWO_LAMBO_VERSION.into(),
        display_name: "EWO-Lambo Multi-Timeframe Mean Reversion".into(),
        description: "5m oversold mean-reversion with 4h trend/MACD filter, supporting ls_atr (S1) and ls_dca (S2) multi-instrument long/short presets.".into(),
        category: "mean_reversion".into(),
        parameter_schema_version: 1,
        supported_profiles: vec!["backtest".into(), "paper".into(), "live".into()],
        supported_venues: vec!["binance:usd_m".into()],
        multi_instrument: true,
        timeframes: StrategyTimeframesMetadata {
            base: Some("5m".into()),
            higher: vec!["4h".into()],
            internal_aggregation: true,
        },
        chart_hints: StrategyChartHints {
            default_timeframe: "5m".into(),
            overlay_indicators: vec!["ema:50".into(), "sma:20".into()],
            oscillator_indicators: vec!["rsi:14".into(), "macd:12:26:9".into(), "atr:14".into()],
        },
        presets: vec![
            StrategyPresetMetadata {
                id: "s1".into(),
                preset_value: Some("ls_atr".into()),
                display_name: "S1 (ls_atr)".into(),
                description: "5-symbol dynamic ATR-offset entry with 24-bar confirmation window, ATR trailing take-profit and clamped ATR stop-loss (no DCA).".into(),
                default_instruments: ewo_lambo_default_instruments(),
                default_parameters: json!({
                    "preset": "ls_atr",
                    "base_timeframe": "5m",
                    "higher_timeframe": "4h",
                    "use_internal_bar_aggregation": true,
                    "startup_bars": 288,
                    "request_history_on_start": true,
                    "max_open_trades": 4,
                    "close_on_stop": false,
                    "short": { "enabled": true },
                    "sizing": { "fixed_order_notional_usdt": "200.00" }
                }),
            },
            StrategyPresetMetadata {
                id: "s2".into(),
                preset_value: Some("ls_dca".into()),
                display_name: "S2 (ls_dca)".into(),
                description: "5-symbol fixed-ratio immediate entry, HMA/RSI signal exit, fixed trailing take-profit, 3-step DCA safety orders, and optional 4h MACD short leg.".into(),
                default_instruments: ewo_lambo_default_instruments(),
                default_parameters: json!({
                    "preset": "ls_dca",
                    "base_timeframe": "5m",
                    "higher_timeframe": "4h",
                    "use_internal_bar_aggregation": true,
                    "startup_bars": 888,
                    "request_history_on_start": true,
                    "max_open_trades": 4,
                    "close_on_stop": false,
                    "short": { "enabled": true },
                    "sizing": { "fixed_order_notional_usdt": "100.00" }
                }),
            },
        ],
        parameters_schema: json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "preset": {
                    "type": "string",
                    "enum": ["ls_atr", "ls_dca"],
                    "default": "ls_atr",
                    "description": "Strategy preset variant (ls_atr = S1, ls_dca = S2)."
                },
                "base_timeframe": {
                    "type": "string",
                    "default": "5m",
                    "description": "Primary execution bar interval."
                },
                "higher_timeframe": {
                    "type": "string",
                    "default": "4h",
                    "description": "Higher timeframe used for macro trend / short regime filter."
                },
                "use_internal_bar_aggregation": {
                    "type": "boolean",
                    "default": true,
                    "description": "Aggregate higher timeframe internally from base bars without lookahead."
                },
                "startup_bars": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 5000,
                    "default": 888,
                    "description": "Historical base bars requested on startup for indicator warmup."
                },
                "request_history_on_start": {
                    "type": "boolean",
                    "default": true,
                    "description": "Request historical bars from data client during strategy startup."
                },
                "max_open_trades": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 20,
                    "default": 4,
                    "description": "Maximum concurrent open instrument positions across the portfolio."
                },
                "close_on_stop": {
                    "type": "boolean",
                    "default": false,
                    "description": "Whether on_stop closes open positions before disconnecting."
                },
                "short": {
                    "type": "object",
                    "properties": {
                        "enabled": {
                            "type": "boolean",
                            "default": false,
                            "description": "Enable 4h MACD cross-below short leg (also requires risk.limits.allowed_sides = 'both')."
                        }
                    }
                },
                "sizing": {
                    "type": "object",
                    "properties": {
                        "fixed_order_notional_usdt": {
                            "type": "string",
                            "default": "100.00",
                            "description": "Initial order notional value in USDT."
                        }
                    }
                }
            }
        }),
    }
}

fn native_bar_ema_metadata() -> StrategyMetadataV1 {
    StrategyMetadataV1 {
        key: NATIVE_BAR_EMA_KEY.into(),
        version: NATIVE_BAR_EMA_VERSION.into(),
        display_name: "Native Nautilus Bar EMA".into(),
        description: "Native Nautilus StrategyCore bar-driven fast/slow EMA crossover strategy with optional reduce_only exit and close_on_stop.".into(),
        category: "trend_following".into(),
        parameter_schema_version: 1,
        supported_profiles: vec!["backtest".into(), "paper".into(), "live".into()],
        supported_venues: vec!["binance:usd_m".into()],
        multi_instrument: false,
        timeframes: StrategyTimeframesMetadata {
            base: Some("1m".into()),
            higher: Vec::new(),
            internal_aggregation: false,
        },
        chart_hints: StrategyChartHints {
            default_timeframe: "1m".into(),
            overlay_indicators: vec!["ema:5".into(), "ema:15".into()],
            oscillator_indicators: Vec::new(),
        },
        presets: vec![StrategyPresetMetadata {
            id: "smoke_1m".into(),
            preset_value: None,
            display_name: "1m Fast Smoke (EMA 5/15)".into(),
            description: "Fast 1m EMA(5/15) crossover suitable for testnet/demo connectivity and execution verification.".into(),
            default_instruments: vec!["BTCUSDT-PERP.BINANCE".into()],
            default_parameters: json!({
                "fast_period": 5,
                "slow_period": 15,
                "trade_size": "0.010",
                "reduce_only_exit": true,
                "close_on_stop": true
            }),
        }],
        parameters_schema: json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["fast_period", "slow_period", "trade_size"],
            "properties": {
                "fast_period": {
                    "type": "integer",
                    "minimum": 2,
                    "default": 5,
                    "description": "Fast EMA period (must be >= 2)."
                },
                "slow_period": {
                    "type": "integer",
                    "minimum": 3,
                    "default": 15,
                    "description": "Slow EMA period (strictly greater than fast_period)."
                },
                "trade_size": {
                    "type": "string",
                    "default": "0.010",
                    "description": "Positive order quantity string in base asset units."
                },
                "reduce_only_exit": {
                    "type": "boolean",
                    "default": false,
                    "description": "Submit reduce_only close before reversing net position."
                },
                "close_on_stop": {
                    "type": "boolean",
                    "default": false,
                    "description": "Close open positions automatically on strategy stop."
                }
            }
        }),
    }
}

fn ema_cross_metadata() -> StrategyMetadataV1 {
    StrategyMetadataV1 {
        key: EMA_CROSS_STRATEGY_KEY.into(),
        version: EMA_CROSS_STRATEGY_VERSION.into(),
        display_name: "EMA Cross (Shared SignalStrategy)".into(),
        description: "Deterministic runtime-independent EMA crossover strategy shared identically between Backtest and Paper/Live adapters.".into(),
        category: "trend_following".into(),
        parameter_schema_version: 1,
        supported_profiles: vec!["backtest".into(), "paper".into(), "live".into()],
        supported_venues: vec!["binance:usd_m".into()],
        multi_instrument: false,
        timeframes: StrategyTimeframesMetadata {
            base: Some("5m".into()),
            higher: Vec::new(),
            internal_aggregation: false,
        },
        chart_hints: StrategyChartHints {
            default_timeframe: "5m".into(),
            overlay_indicators: vec!["ema:5".into(), "ema:15".into()],
            oscillator_indicators: Vec::new(),
        },
        presets: vec![StrategyPresetMetadata {
            id: "default".into(),
            preset_value: None,
            display_name: "Default Bar Close (EMA 5/15)".into(),
            description: "Bar-close driven EMA(5/15) crossover with 0.010 base size.".into(),
            default_instruments: vec!["BTCUSDT-PERP.BINANCE".into()],
            default_parameters: json!({
                "fast_period": 5,
                "slow_period": 15,
                "trade_size": "0.010",
                "price_source": "bar_close"
            }),
        }],
        parameters_schema: json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["fast_period", "slow_period", "trade_size"],
            "properties": {
                "fast_period": {
                    "type": "integer",
                    "minimum": 2,
                    "default": 5
                },
                "slow_period": {
                    "type": "integer",
                    "minimum": 3,
                    "default": 15
                },
                "trade_size": {
                    "type": "string",
                    "default": "0.010"
                },
                "price_source": {
                    "type": "string",
                    "enum": ["quote_mid", "bar_close"],
                    "default": "quote_mid"
                }
            }
        }),
    }
}

fn smoke_exec_tester_metadata() -> StrategyMetadataV1 {
    StrategyMetadataV1 {
        key: SMOKE_STRATEGY_KEY.into(),
        version: SMOKE_STRATEGY_VERSION.into(),
        display_name: "Smoke Execution Tester".into(),
        description: "Order-free readiness and market-data connectivity smoke strategy.".into(),
        category: "diagnostics".into(),
        parameter_schema_version: 1,
        supported_profiles: vec!["paper".into(), "live".into()],
        supported_venues: vec!["binance:usd_m".into(), "polymarket:prediction".into()],
        multi_instrument: false,
        timeframes: StrategyTimeframesMetadata {
            base: None,
            higher: Vec::new(),
            internal_aggregation: false,
        },
        chart_hints: StrategyChartHints {
            default_timeframe: "1m".into(),
            overlay_indicators: Vec::new(),
            oscillator_indicators: Vec::new(),
        },
        presets: vec![StrategyPresetMetadata {
            id: "default".into(),
            preset_value: None,
            display_name: "Connectivity Smoke".into(),
            description: "Verifies venue data feed, reconciliation, and worker heartbeat without placing orders.".into(),
            default_instruments: vec!["BTCUSDT-PERP.BINANCE".into()],
            default_parameters: json!({}),
        }],
        parameters_schema: json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {}
        }),
    }
}

fn native_polymarket_quote_mm_metadata() -> StrategyMetadataV1 {
    StrategyMetadataV1 {
        key: NATIVE_POLYMARKET_QUOTE_MM_KEY.into(),
        version: NATIVE_POLYMARKET_QUOTE_MM_VERSION.into(),
        display_name: "Polymarket Probability Band Quote Strategy".into(),
        description: "Polymarket Cash/pUSD binary-outcome quote & L2 orderbook strategy with probability entry band, spread filter, take-profit/stop-loss, near-expiry auto-flatten, and optional rolling Up/Down dynamic discovery.".into(),
        category: "prediction_market".into(),
        parameter_schema_version: 1,
        supported_profiles: vec!["backtest".into(), "paper".into(), "live".into()],
        supported_venues: vec!["polymarket:prediction".into()],
        multi_instrument: true,
        timeframes: StrategyTimeframesMetadata {
            base: None,
            higher: Vec::new(),
            internal_aggregation: false,
        },
        chart_hints: StrategyChartHints {
            default_timeframe: "tick".into(),
            overlay_indicators: Vec::new(),
            oscillator_indicators: Vec::new(),
        },
        presets: vec![StrategyPresetMetadata {
            id: "probability_band".into(),
            preset_value: None,
            display_name: "Probability Band (0.25-0.45 -> TP 0.60 / SL 0.15)".into(),
            description: "Buys 10 binary shares within 0.25..=0.45 ask probability when spread <= 0.05, exits on TP 0.60 or SL 0.15, and flattens 5 minutes before contract expiration.".into(),
            default_instruments: vec![
                "0x7ad403c3508f8e3912940fd1a913f227591145ca0614074208e0b962d5fcc422-16040015440196279900485035793550429453516625694844857319147506590755961451627.POLYMARKET".into(),
            ],
            default_parameters: json!({
                "entry_min_probability": "0.25",
                "entry_max_probability": "0.45",
                "take_profit_probability": "0.60",
                "stop_loss_probability": "0.15",
                "max_spread": "0.05",
                "order_shares": "10",
                "min_order_shares": "5",
                "max_position_shares": "20",
                "entry_order_type": "limit_gtc",
                "use_quote_quantity_market_buy": false,
                "expiry_guard_secs": 300,
                "allow_dynamic_instruments": false,
                "close_on_stop": true
            }),
        }],
        parameters_schema: json!({
            "type": "object",
            "additionalProperties": false,
            "required": [
                "entry_min_probability",
                "entry_max_probability",
                "take_profit_probability",
                "stop_loss_probability",
                "order_shares",
                "max_position_shares"
            ],
            "properties": {
                "entry_min_probability": { "type": "string", "default": "0.25" },
                "entry_max_probability": { "type": "string", "default": "0.45" },
                "take_profit_probability": { "type": "string", "default": "0.60" },
                "stop_loss_probability": { "type": "string", "default": "0.15" },
                "max_spread": { "type": "string", "default": "0.05" },
                "order_shares": { "type": "string", "default": "10" },
                "min_order_shares": { "type": "string", "default": "5" },
                "max_position_shares": { "type": "string", "default": "20" },
                "entry_order_type": { "type": "string", "enum": ["limit_gtc", "limit_ioc", "market_ioc"], "default": "limit_gtc" },
                "use_quote_quantity_market_buy": { "type": "boolean", "default": false },
                "expiry_guard_secs": { "type": "integer", "minimum": 0, "default": 300 },
                "allow_dynamic_instruments": { "type": "boolean", "default": false },
                "close_on_stop": { "type": "boolean", "default": true }
            }
        }),
    }
}

/// Returns metadata descriptors for all statically registered strategies in MountainSea,
/// plus any external strategies registered via [`crate::install_external_provider`].
#[must_use]
pub fn registered_strategy_catalog() -> Vec<StrategyMetadataV1> {
    let mut catalog = vec![
        native_ewo_lambo_metadata(),
        native_bar_ema_metadata(),
        native_polymarket_quote_mm_metadata(),
        ema_cross_metadata(),
        smoke_exec_tester_metadata(),
    ];
    if let Some(provider) = crate::external_provider() {
        catalog.extend(provider.metadata_catalog());
    }
    catalog
}

/// Resolves metadata for a specific `(key, version)` strategy, if statically registered.
#[must_use]
pub fn find_strategy_metadata(key: &str, version: &str) -> Option<StrategyMetadataV1> {
    registered_strategy_catalog()
        .into_iter()
        .find(|item| item.key == key && item.version == version)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        EmaCrossStrategy, SmokeExecTester, Strategy, is_native_strategy,
        validate_native_strategy_parameters,
    };

    #[test]
    fn every_catalog_preset_passes_actual_strategy_parameter_validation() {
        let catalog = registered_strategy_catalog();
        assert_eq!(catalog.len(), 5);

        for entry in &catalog {
            assert!(
                !entry.presets.is_empty(),
                "missing presets for {}",
                entry.key
            );
            for preset in &entry.presets {
                let res = if is_native_strategy(&entry.key, &entry.version) {
                    validate_native_strategy_parameters(
                        &entry.key,
                        &entry.version,
                        &preset.default_parameters,
                    )
                } else if entry.key == EMA_CROSS_STRATEGY_KEY {
                    EmaCrossStrategy::default().validate_parameters(&preset.default_parameters)
                } else if entry.key == SMOKE_STRATEGY_KEY {
                    SmokeExecTester::default().validate_parameters(&preset.default_parameters)
                } else {
                    panic!("untested strategy metadata entry: {}", entry.key);
                };
                assert!(
                    res.is_ok(),
                    "preset {} for {}@{} failed validation: {:?}",
                    preset.id,
                    entry.key,
                    entry.version,
                    res.err()
                );
            }
        }
    }

    #[test]
    fn find_strategy_metadata_resolves_ewo_lambo_s2_preset() {
        let ewo = find_strategy_metadata(NATIVE_EWO_LAMBO_KEY, NATIVE_EWO_LAMBO_VERSION).unwrap();
        assert!(ewo.multi_instrument);
        assert_eq!(ewo.timeframes.base.as_deref(), Some("5m"));
        assert_eq!(ewo.timeframes.higher, vec!["4h"]);
        let s2 = ewo.presets.iter().find(|p| p.id == "s2").unwrap();
        assert_eq!(s2.preset_value.as_deref(), Some("ls_dca"));
        assert_eq!(s2.default_instruments.len(), 5);
        assert!(find_strategy_metadata("unknown.strategy", "1.0.0").is_none());
    }
}
