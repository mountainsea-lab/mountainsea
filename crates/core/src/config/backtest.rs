use std::collections::BTreeSet;

use serde::Deserialize;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use crate::{
    BacktestAccountType, BacktestBookType, BacktestDataFormat, BacktestDataSourceSpec,
    BacktestInstrumentSpec, BacktestOmsType, BacktestRunSpec, BacktestVenueSpec, BarInterval,
    CatalogDataFamily, InstrumentId, Product, RiskLimitsSpec, RunId, RunKind, SpecHash,
    StrategyRef, TradingProfile, Venue, is_canonical_binance_usdm_instrument,
    is_canonical_polymarket_instrument,
};

const MAX_BACKTEST_CHUNK_SIZE: usize = 1_000_000;
const MAX_SIMULATION_SLIPPAGE_BPS: f64 = 10_000.0;
const MAX_SIMULATION_LATENCY_MS: u64 = 60_000;
const MAX_SIMULATION_LEVERAGE: f64 = 125.0;

use super::{ConfigError, input::validate_risk_limits, migration::canonicalize_json_value};

/// Strict local TOML schema for offline backtest runs. Kept completely separate from
/// [`super::LocalRunFileV1`] (Paper/Trading) and control-plane wire DTOs.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BacktestFileV1 {
    pub schema_version: u32,
    pub run_id: String,
    pub trading_profile: String,
    pub strategy: BacktestStrategyFileV1,
    pub venue: BacktestVenueFileV1,
    pub instrument: BacktestInstrumentFileV1,
    pub data: BacktestDataFileV1,
    pub window: Option<BacktestWindowFileV1>,
    pub risk: BacktestRiskFileV1,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BacktestStrategyFileV1 {
    pub key: String,
    pub version: String,
    #[serde(default = "default_empty_object")]
    pub parameters: Value,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BacktestVenueFileV1 {
    pub venue: String,
    pub product: String,
    #[serde(default = "default_oms_type")]
    pub oms_type: String,
    #[serde(default = "default_account_type")]
    pub account_type: String,
    #[serde(default = "default_book_type")]
    pub book_type: String,
    pub starting_balance: String,
    pub base_currency: String,
    #[serde(default = "default_zero_fee")]
    pub maker_fee_bps: String,
    #[serde(default = "default_zero_fee")]
    pub taker_fee_bps: String,
    pub slippage_bps: Option<String>,
    pub latency_ms: Option<u64>,
    pub default_leverage: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BacktestInstrumentFileV1 {
    pub id: String,
    pub raw_symbol: String,
    pub base_currency: String,
    pub quote_currency: String,
    pub settlement_currency: String,
    pub price_precision: u8,
    pub size_precision: u8,
    pub price_increment: String,
    pub size_increment: String,
    #[serde(default = "default_margin_init")]
    pub margin_init: String,
    #[serde(default = "default_margin_maint")]
    pub margin_maint: String,
    pub outcome: Option<String>,
    pub activation_ns: Option<u64>,
    pub expiration_ns: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BacktestDataFileV1 {
    pub format: String,
    pub path: String,
    pub bar_interval: Option<String>,
    pub data_type: Option<String>,
    pub data_types: Option<Vec<String>>,
    pub chunk_size: Option<usize>,
    pub extra_instruments: Option<Vec<String>>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BacktestWindowFileV1 {
    pub start_ts_ns: Option<u64>,
    pub end_ts_ns: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BacktestRiskFileV1 {
    pub profile: String,
    #[serde(default)]
    pub limits: Option<RiskLimitsSpec>,
}

fn default_empty_object() -> Value {
    Value::Object(Map::new())
}

fn default_oms_type() -> String {
    "netting".to_owned()
}

fn default_account_type() -> String {
    "margin".to_owned()
}

fn default_book_type() -> String {
    "l1_mbp".to_owned()
}

fn default_zero_fee() -> String {
    "0".to_owned()
}

fn default_margin_init() -> String {
    "0.05".to_owned()
}

fn default_margin_maint() -> String {
    "0.025".to_owned()
}

/// Parses a local backtest TOML specification while discarding parser error details that could
/// quote untrusted input values.
pub fn parse_backtest_run_file_safe(text: &str) -> Result<BacktestRunSpec, ConfigError> {
    let input: BacktestFileV1 =
        toml::from_str(text).map_err(|_| ConfigError::Toml(String::new()))?;
    if input.schema_version != 1 {
        return Err(ConfigError::UnsupportedSchemaVersion(input.schema_version));
    }
    map_v1_to_backtest_spec(input)
}

fn map_v1_to_backtest_spec(input: BacktestFileV1) -> Result<BacktestRunSpec, ConfigError> {
    let trading_profile = match input.trading_profile.as_str() {
        "backtest" => TradingProfile::Backtest,
        "paper" => TradingProfile::Paper,
        "live" => TradingProfile::Live,
        value => return Err(invalid("trading_profile", value)),
    };
    let venue = match input.venue.venue.as_str() {
        "binance" => Venue::Binance,
        "polymarket" => Venue::Polymarket,
        value => return Err(invalid("venue.venue", value)),
    };
    let product = match input.venue.product.as_str() {
        "usd_m" => Product::UsdM,
        "spot" => Product::Spot,
        "prediction" => Product::Prediction,
        value => return Err(invalid("venue.product", value)),
    };
    let oms_type = match input.venue.oms_type.as_str() {
        "netting" => BacktestOmsType::Netting,
        "hedging" => BacktestOmsType::Hedging,
        value => return Err(invalid("venue.oms_type", value)),
    };
    let account_type = match input.venue.account_type.as_str() {
        "margin" => BacktestAccountType::Margin,
        "cash" => BacktestAccountType::Cash,
        value => return Err(invalid("venue.account_type", value)),
    };
    let book_type = match input.venue.book_type.as_str() {
        "l1_mbp" => BacktestBookType::L1Mbp,
        "l2_mbp" => BacktestBookType::L2Mbp,
        value => return Err(invalid("venue.book_type", value)),
    };
    let format = match input.data.format.as_str() {
        "quote_csv" => BacktestDataFormat::QuoteCsv,
        "bar_csv" => BacktestDataFormat::BarCsv,
        "parquet_catalog" => BacktestDataFormat::ParquetCatalog,
        value => return Err(invalid("data.format", value)),
    };
    let bar_interval = match input.data.bar_interval.as_deref() {
        Some(raw) => {
            Some(BarInterval::parse_label(raw).ok_or_else(|| invalid("data.bar_interval", raw))?)
        }
        None => None,
    };
    let data_types = match (input.data.data_type, input.data.data_types) {
        (Some(_), Some(_)) => {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "data.data_types".to_owned(),
                reason: "specify either data.data_type or data.data_types, not both".to_owned(),
            });
        }
        (Some(single), None) => {
            let parsed = CatalogDataFamily::parse_label(&single)
                .ok_or_else(|| invalid("data.data_type", &single))?;
            vec![parsed]
        }
        (None, Some(list)) => {
            let mut parsed = Vec::with_capacity(list.len());
            for item in list {
                parsed.push(
                    CatalogDataFamily::parse_label(&item)
                        .ok_or_else(|| invalid("data.data_types", &item))?,
                );
            }
            parsed
        }
        (None, None) => Vec::new(),
    };
    let extra_instruments = input
        .data
        .extra_instruments
        .unwrap_or_default()
        .into_iter()
        .map(InstrumentId)
        .collect();
    let (start_ts_ns, end_ts_ns) = match input.window {
        Some(window) => (window.start_ts_ns, window.end_ts_ns),
        None => (None, None),
    };

    let spec = BacktestRunSpec {
        schema_version: 1,
        run_id: RunId(input.run_id),
        kind: RunKind::Backtest,
        trading_profile,
        strategy: StrategyRef {
            key: input.strategy.key,
            version: input.strategy.version,
        },
        strategy_parameters: input.strategy.parameters,
        venue: BacktestVenueSpec {
            venue,
            product,
            oms_type,
            account_type,
            book_type,
            starting_balance: input.venue.starting_balance,
            base_currency: input.venue.base_currency,
            maker_fee_bps: input.venue.maker_fee_bps,
            taker_fee_bps: input.venue.taker_fee_bps,
            slippage_bps: input.venue.slippage_bps,
            latency_ms: input.venue.latency_ms,
            default_leverage: input.venue.default_leverage,
        },
        instrument: BacktestInstrumentSpec {
            id: InstrumentId(input.instrument.id),
            raw_symbol: input.instrument.raw_symbol,
            base_currency: input.instrument.base_currency,
            quote_currency: input.instrument.quote_currency,
            settlement_currency: input.instrument.settlement_currency,
            price_precision: input.instrument.price_precision,
            size_precision: input.instrument.size_precision,
            price_increment: input.instrument.price_increment,
            size_increment: input.instrument.size_increment,
            margin_init: input.instrument.margin_init,
            margin_maint: input.instrument.margin_maint,
            outcome: input.instrument.outcome,
            activation_ns: input.instrument.activation_ns,
            expiration_ns: input.instrument.expiration_ns,
        },
        data: BacktestDataSourceSpec {
            format,
            path: input.data.path,
            bar_interval,
            data_types,
            chunk_size: input.data.chunk_size,
            extra_instruments,
        },
        start_ts_ns,
        end_ts_ns,
        risk_profile: input.risk.profile,
        risk_limits: input.risk.limits.filter(|limits| !limits.is_empty()),
    };
    validate_backtest_static(&spec)?;
    Ok(spec)
}

/// Pure static validation for offline backtest specifications. Performs no file I/O or network.
pub fn validate_backtest_static(spec: &BacktestRunSpec) -> Result<(), ConfigError> {
    if spec.schema_version != 1 {
        return Err(ConfigError::UnsupportedSchemaVersion(spec.schema_version));
    }
    if spec.kind != RunKind::Backtest || spec.trading_profile != TradingProfile::Backtest {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: "trading_profile".to_owned(),
            reason: "Backtest configuration requires kind=backtest and trading_profile=backtest"
                .to_owned(),
        });
    }
    require_non_empty(&spec.run_id.0, "run_id")?;
    require_non_empty(&spec.strategy.key, "strategy.key")?;
    require_non_empty(&spec.strategy.version, "strategy.version")?;
    if !spec.strategy_parameters.is_object() {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: "strategy.parameters".to_owned(),
            reason: "strategy parameters must be a JSON/TOML object".to_owned(),
        });
    }
    require_non_empty(&spec.risk_profile, "risk.profile")?;
    if let Some(ref limits) = spec.risk_limits {
        validate_risk_limits(limits, "risk.limits")?;
    }

    let is_polymarket = match (spec.venue.venue, spec.venue.product) {
        (Venue::Binance, Product::UsdM) => false,
        (Venue::Polymarket, Product::Prediction) => true,
        _ => {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "venue".to_owned(),
                reason: "backtest supports Binance USD-M or Polymarket Prediction routes"
                    .to_owned(),
            });
        }
    };
    if is_polymarket {
        if spec.venue.account_type != BacktestAccountType::Cash {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "venue.account_type".to_owned(),
                reason: "Polymarket prediction backtests require cash account type".to_owned(),
            });
        }
        if spec.venue.oms_type != BacktestOmsType::Netting {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "venue.oms_type".to_owned(),
                reason: "Polymarket prediction backtests require netting OMS type".to_owned(),
            });
        }
        if spec.venue.default_leverage.is_some() {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "venue.default_leverage".to_owned(),
                reason: "Polymarket cash accounts do not support leverage".to_owned(),
            });
        }
        if spec.venue.base_currency != "pUSD" {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "venue.base_currency".to_owned(),
                reason: "Polymarket prediction backtests require base_currency = pUSD".to_owned(),
            });
        }
    } else if spec.venue.account_type != BacktestAccountType::Margin {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: "venue.account_type".to_owned(),
            reason: "Binance USD-M perpetual backtests require margin account type".to_owned(),
        });
    }
    validate_positive_decimal(&spec.venue.starting_balance, "venue.starting_balance")?;
    require_currency_code(&spec.venue.base_currency, "venue.base_currency")?;
    validate_signed_decimal(&spec.venue.maker_fee_bps, "venue.maker_fee_bps")?;
    validate_non_negative_decimal(&spec.venue.taker_fee_bps, "venue.taker_fee_bps")?;
    if let Some(ref slippage_bps) = spec.venue.slippage_bps {
        let parsed = parse_finite_decimal(slippage_bps, "venue.slippage_bps")?;
        if !(0.0..=MAX_SIMULATION_SLIPPAGE_BPS).contains(&parsed) {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "venue.slippage_bps".to_owned(),
                reason: format!("slippage_bps must be in range 0..={MAX_SIMULATION_SLIPPAGE_BPS}"),
            });
        }
    }
    if let Some(latency_ms) = spec.venue.latency_ms
        && latency_ms > MAX_SIMULATION_LATENCY_MS
    {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: "venue.latency_ms".to_owned(),
            reason: format!("latency_ms must be <= {MAX_SIMULATION_LATENCY_MS}"),
        });
    }
    if let Some(ref default_leverage) = spec.venue.default_leverage {
        let parsed = parse_finite_decimal(default_leverage, "venue.default_leverage")?;
        if parsed <= 0.0 || parsed > MAX_SIMULATION_LEVERAGE {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "venue.default_leverage".to_owned(),
                reason: format!("default_leverage must be in range (0, {MAX_SIMULATION_LEVERAGE}]"),
            });
        }
    }

    require_non_empty(&spec.instrument.id.0, "instrument.id")?;
    if is_polymarket {
        if !is_canonical_polymarket_instrument(&spec.instrument.id.0) {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "instrument.id".to_owned(),
                reason: "Polymarket instrument ID must use canonical <0x64-hex-condition_id>-<decimal-token_id>.POLYMARKET syntax".to_owned(),
            });
        }
    } else if !spec.instrument.id.0.ends_with(".BINANCE") {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: "instrument.id".to_owned(),
            reason: "instrument ID must use the canonical .BINANCE venue suffix".to_owned(),
        });
    }
    require_non_empty(&spec.instrument.raw_symbol, "instrument.raw_symbol")?;
    require_currency_code(&spec.instrument.base_currency, "instrument.base_currency")?;
    require_currency_code(&spec.instrument.quote_currency, "instrument.quote_currency")?;
    require_currency_code(
        &spec.instrument.settlement_currency,
        "instrument.settlement_currency",
    )?;
    if spec.instrument.settlement_currency != spec.venue.base_currency {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: "instrument.settlement_currency".to_owned(),
            reason: "settlement currency must match venue.base_currency".to_owned(),
        });
    }
    if is_polymarket && spec.instrument.quote_currency != "pUSD" {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: "instrument.quote_currency".to_owned(),
            reason: "Polymarket prediction contracts require quote_currency = pUSD".to_owned(),
        });
    }
    if spec.instrument.price_precision > 9 || spec.instrument.size_precision > 9 {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: "instrument".to_owned(),
            reason: "precision must be <= 9 in standard precision mode".to_owned(),
        });
    }
    validate_positive_decimal(
        &spec.instrument.price_increment,
        "instrument.price_increment",
    )?;
    validate_positive_decimal(&spec.instrument.size_increment, "instrument.size_increment")?;
    if is_polymarket {
        validate_non_negative_decimal(&spec.instrument.margin_init, "instrument.margin_init")?;
        validate_non_negative_decimal(&spec.instrument.margin_maint, "instrument.margin_maint")?;
        if let Some(ref outcome) = spec.instrument.outcome {
            require_non_empty(outcome, "instrument.outcome")?;
        }
        if let (Some(act), Some(exp)) =
            (spec.instrument.activation_ns, spec.instrument.expiration_ns)
            && act > exp
        {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "instrument.expiration_ns".to_owned(),
                reason: "activation_ns must be <= expiration_ns".to_owned(),
            });
        }
    } else {
        validate_positive_decimal(&spec.instrument.margin_init, "instrument.margin_init")?;
        validate_positive_decimal(&spec.instrument.margin_maint, "instrument.margin_maint")?;
    }

    require_non_empty(&spec.data.path, "data.path")?;
    match spec.data.format {
        BacktestDataFormat::QuoteCsv => {
            if spec.venue.book_type != BacktestBookType::L1Mbp {
                return Err(ConfigError::UnsupportedProfileCombination {
                    path: "venue.book_type".to_owned(),
                    reason: "l2_mbp requires parquet_catalog with order_book_delta data".to_owned(),
                });
            }
            if spec.data.bar_interval.is_some() {
                return Err(ConfigError::UnsupportedProfileCombination {
                    path: "data.bar_interval".to_owned(),
                    reason:
                        "bar_interval is only valid for bar_csv or parquet_catalog with bar data"
                            .to_owned(),
                });
            }
            if !spec.data.data_types.is_empty()
                || spec.data.chunk_size.is_some()
                || !spec.data.extra_instruments.is_empty()
            {
                return Err(ConfigError::UnsupportedProfileCombination {
                    path: "data".to_owned(),
                    reason:
                        "data_types, chunk_size, and extra_instruments require format=parquet_catalog"
                            .to_owned(),
                });
            }
        }
        BacktestDataFormat::BarCsv => {
            if is_polymarket {
                return Err(ConfigError::UnsupportedProfileCombination {
                    path: "data.format".to_owned(),
                    reason: "Polymarket does not support bar_csv; use quote_csv or parquet_catalog"
                        .to_owned(),
                });
            }
            if spec.venue.book_type != BacktestBookType::L1Mbp {
                return Err(ConfigError::UnsupportedProfileCombination {
                    path: "venue.book_type".to_owned(),
                    reason: "l2_mbp requires parquet_catalog with order_book_delta data".to_owned(),
                });
            }
            if spec.data.bar_interval.is_none() {
                return Err(ConfigError::UnsupportedProfileCombination {
                    path: "data.bar_interval".to_owned(),
                    reason: "data.bar_interval is required when data.format is bar_csv".to_owned(),
                });
            }
            if !spec.data.data_types.is_empty()
                || spec.data.chunk_size.is_some()
                || !spec.data.extra_instruments.is_empty()
            {
                return Err(ConfigError::UnsupportedProfileCombination {
                    path: "data".to_owned(),
                    reason:
                        "data_types, chunk_size, and extra_instruments require format=parquet_catalog"
                            .to_owned(),
                });
            }
        }
        BacktestDataFormat::ParquetCatalog => {
            validate_local_catalog_path(&spec.data.path)?;
            if spec.data.data_types.is_empty() {
                return Err(ConfigError::UnsupportedProfileCombination {
                    path: "data.data_types".to_owned(),
                    reason: "parquet_catalog requires at least one entry in data.data_types"
                        .to_owned(),
                });
            }
            let mut seen_types = BTreeSet::new();
            for data_type in &spec.data.data_types {
                if !seen_types.insert(*data_type) {
                    return Err(ConfigError::UnsupportedProfileCombination {
                        path: "data.data_types".to_owned(),
                        reason: "duplicate entry in data.data_types".to_owned(),
                    });
                }
                if is_polymarket
                    && !matches!(
                        data_type,
                        CatalogDataFamily::QuoteTick
                            | CatalogDataFamily::TradeTick
                            | CatalogDataFamily::OrderBookDelta
                    )
                {
                    return Err(ConfigError::UnsupportedProfileCombination {
                        path: "data.data_types".to_owned(),
                        reason: "Polymarket parquet_catalog supports quote_tick, trade_tick, and order_book_delta only".to_owned(),
                    });
                }
            }
            let has_bars = seen_types.contains(&CatalogDataFamily::Bar);
            if has_bars && spec.data.bar_interval.is_none() {
                return Err(ConfigError::UnsupportedProfileCombination {
                    path: "data.bar_interval".to_owned(),
                    reason: "data.bar_interval is required when parquet_catalog includes bar data"
                        .to_owned(),
                });
            }
            if !has_bars && spec.data.bar_interval.is_some() {
                return Err(ConfigError::UnsupportedProfileCombination {
                    path: "data.bar_interval".to_owned(),
                    reason: "data.bar_interval is only valid when data.data_types includes bar"
                        .to_owned(),
                });
            }
            if spec.venue.book_type == BacktestBookType::L2Mbp
                && !seen_types.contains(&CatalogDataFamily::OrderBookDelta)
            {
                return Err(ConfigError::UnsupportedProfileCombination {
                    path: "venue.book_type".to_owned(),
                    reason: "venue.book_type=l2_mbp requires order_book_delta in data.data_types"
                        .to_owned(),
                });
            }
            if let Some(chunk_size) = spec.data.chunk_size
                && !(1..=MAX_BACKTEST_CHUNK_SIZE).contains(&chunk_size)
            {
                return Err(ConfigError::UnsupportedProfileCombination {
                    path: "data.chunk_size".to_owned(),
                    reason: format!("chunk_size must be in range 1..={MAX_BACKTEST_CHUNK_SIZE}"),
                });
            }
            let mut seen_instruments = BTreeSet::new();
            seen_instruments.insert(spec.instrument.id.0.as_str());
            for extra in &spec.data.extra_instruments {
                require_non_empty(&extra.0, "data.extra_instruments")?;
                if is_polymarket {
                    if !is_canonical_polymarket_instrument(&extra.0) {
                        return Err(ConfigError::UnsupportedProfileCombination {
                            path: "data.extra_instruments".to_owned(),
                            reason: "extra_instruments entries must be canonical <0x64-hex-condition_id>-<decimal-token_id>.POLYMARKET IDs".to_owned(),
                        });
                    }
                } else if !is_canonical_binance_usdm_instrument(&extra.0) {
                    return Err(ConfigError::UnsupportedProfileCombination {
                        path: "data.extra_instruments".to_owned(),
                        reason:
                            "extra_instruments entries must be canonical <BASE>USDT-PERP.BINANCE IDs"
                                .to_owned(),
                    });
                }
                if !seen_instruments.insert(extra.0.as_str()) {
                    return Err(ConfigError::UnsupportedProfileCombination {
                        path: "data.extra_instruments".to_owned(),
                        reason:
                            "duplicate instrument ID across instrument.id and extra_instruments"
                                .to_owned(),
                    });
                }
            }
        }
    }
    if let (Some(start), Some(end)) = (spec.start_ts_ns, spec.end_ts_ns)
        && start > end
    {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: "window".to_owned(),
            reason: "start_ts_ns must be <= end_ts_ns".to_owned(),
        });
    }
    let _ = canonical_backtest_spec_hash(spec);
    Ok(())
}

/// Deterministic SHA-256 digest of a [`BacktestRunSpec`], invariant to JSON object key ordering
/// inside `strategy_parameters`.
pub fn canonical_backtest_spec_hash(spec: &BacktestRunSpec) -> SpecHash {
    let mut normalized = spec.clone();
    normalized.strategy_parameters = canonicalize_json_value(&normalized.strategy_parameters);
    let bytes = serde_json::to_vec(&normalized)
        .expect("BacktestRunSpec consists only of serializable domain values");
    let digest = Sha256::digest(bytes);
    let mut hash = [0_u8; 32];
    hash.copy_from_slice(&digest);
    SpecHash(hash)
}

fn validate_local_catalog_path(path: &str) -> Result<(), ConfigError> {
    let trimmed = path.trim();
    if let Some((scheme, rest)) = trimmed.split_once("://") {
        if !scheme.eq_ignore_ascii_case("file") {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "data.path".to_owned(),
                reason: "offline parquet_catalog supports local paths or file:// URIs only"
                    .to_owned(),
            });
        }
        if rest.trim().is_empty() {
            return Err(ConfigError::UnsupportedProfileCombination {
                path: "data.path".to_owned(),
                reason: "file:// catalog URI must include a non-empty path".to_owned(),
            });
        }
    }
    Ok(())
}

fn require_non_empty(value: &str, path: &str) -> Result<(), ConfigError> {
    if value.trim().is_empty() || value.chars().any(char::is_control) {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: path.to_owned(),
            reason: "must be non-empty without control characters".to_owned(),
        });
    }
    Ok(())
}

fn require_currency_code(value: &str, path: &str) -> Result<(), ConfigError> {
    if matches!(value, "pUSD" | "USDC.e") {
        return Ok(());
    }
    if value.is_empty()
        || value.len() > 12
        || !value
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
    {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: path.to_owned(),
            reason:
                "currency code must be uppercase ASCII alphanumeric (or canonical pUSD / USDC.e)"
                    .to_owned(),
        });
    }
    Ok(())
}

fn validate_positive_decimal(value: &str, path: &str) -> Result<(), ConfigError> {
    let parsed = parse_finite_decimal(value, path)?;
    if parsed <= 0.0 {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: path.to_owned(),
            reason: "value must be strictly positive".to_owned(),
        });
    }
    Ok(())
}

fn validate_non_negative_decimal(value: &str, path: &str) -> Result<(), ConfigError> {
    let parsed = parse_finite_decimal(value, path)?;
    if parsed < 0.0 {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: path.to_owned(),
            reason: "value must be non-negative".to_owned(),
        });
    }
    Ok(())
}

fn validate_signed_decimal(value: &str, path: &str) -> Result<(), ConfigError> {
    let _ = parse_finite_decimal(value, path)?;
    Ok(())
}

fn parse_finite_decimal(value: &str, path: &str) -> Result<f64, ConfigError> {
    let trimmed = value.trim();
    if trimmed.is_empty()
        || trimmed.starts_with('+')
        || trimmed
            .bytes()
            .any(|b| !matches!(b, b'0'..=b'9' | b'.' | b'-'))
    {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: path.to_owned(),
            reason: "must be a plain finite decimal string".to_owned(),
        });
    }
    let parsed: f64 = trimmed
        .parse()
        .map_err(|_| ConfigError::UnsupportedProfileCombination {
            path: path.to_owned(),
            reason: "invalid decimal representation".to_owned(),
        })?;
    if !parsed.is_finite() {
        return Err(ConfigError::UnsupportedProfileCombination {
            path: path.to_owned(),
            reason: "must be finite".to_owned(),
        });
    }
    Ok(parsed)
}

fn invalid(path: &str, value: &str) -> ConfigError {
    ConfigError::InvalidValue {
        path: path.to_owned(),
        value: value.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BACKTEST_TOML: &str = r#"
schema_version = 1
run_id = "backtest-btc-ema"
trading_profile = "backtest"

[strategy]
key = "trend.ema-cross"
version = "1.0.0"

[strategy.parameters]
fast_period = 5
slow_period = 15
trade_size = "0.010"

[venue]
venue = "binance"
product = "usd_m"
oms_type = "netting"
account_type = "margin"
book_type = "l1_mbp"
starting_balance = "10000.00"
base_currency = "USDT"
maker_fee_bps = "2"
taker_fee_bps = "5"

[instrument]
id = "BTCUSDT-PERP.BINANCE"
raw_symbol = "BTCUSDT"
base_currency = "BTC"
quote_currency = "USDT"
settlement_currency = "USDT"
price_precision = 2
size_precision = 3
price_increment = "0.10"
size_increment = "0.001"
margin_init = "0.05"
margin_maint = "0.025"

[data]
format = "quote_csv"
path = "data/btcusdt-perp-sample-quotes.csv"

[risk]
profile = "backtest-default"
"#;

    #[test]
    fn parses_valid_backtest_toml_into_typed_spec() {
        let spec = parse_backtest_run_file_safe(BACKTEST_TOML).unwrap();
        assert_eq!(spec.run_id.0, "backtest-btc-ema");
        assert_eq!(spec.kind, RunKind::Backtest);
        assert_eq!(spec.trading_profile, TradingProfile::Backtest);
        assert_eq!(spec.strategy.key, "trend.ema-cross");
        assert_eq!(spec.instrument.id.0, "BTCUSDT-PERP.BINANCE");
        assert_eq!(spec.venue.base_currency, "USDT");
        assert_eq!(spec.data.format, BacktestDataFormat::QuoteCsv);
    }

    #[test]
    fn rejects_unknown_schema_version_and_non_backtest_profile() {
        let bad_ver = BACKTEST_TOML.replace("schema_version = 1", "schema_version = 2");
        assert_eq!(
            parse_backtest_run_file_safe(&bad_ver).unwrap_err(),
            ConfigError::UnsupportedSchemaVersion(2)
        );

        let paper = BACKTEST_TOML.replace(
            "trading_profile = \"backtest\"",
            "trading_profile = \"paper\"",
        );
        assert!(matches!(
            parse_backtest_run_file_safe(&paper),
            Err(ConfigError::UnsupportedProfileCombination { .. })
        ));
    }

    #[test]
    fn rejects_unknown_fields_and_does_not_echo_sentinel_on_syntax_error() {
        let with_unknown = format!("{BACKTEST_TOML}\ncredential_ref = \"secret-1\"");
        assert!(parse_backtest_run_file_safe(&with_unknown).is_err());

        let sentinel = "BACKTEST_SECRET_SENTINEL";
        let malformed = format!("{BACKTEST_TOML}\nbroken = \"{sentinel}");
        let err = parse_backtest_run_file_safe(&malformed).unwrap_err();
        assert!(!err.to_string().contains(sentinel));
    }

    #[test]
    fn canonical_backtest_hash_is_invariant_to_parameter_key_order() {
        let first = parse_backtest_run_file_safe(BACKTEST_TOML).unwrap();
        let reordered = BACKTEST_TOML.replace(
            "fast_period = 5\nslow_period = 15\ntrade_size = \"0.010\"",
            "trade_size = \"0.010\"\nslow_period = 15\nfast_period = 5",
        );
        let second = parse_backtest_run_file_safe(&reordered).unwrap();
        assert_eq!(
            canonical_backtest_spec_hash(&first),
            canonical_backtest_spec_hash(&second)
        );

        let modified = BACKTEST_TOML.replace("fast_period = 5", "fast_period = 6");
        let third = parse_backtest_run_file_safe(&modified).unwrap();
        assert_ne!(
            canonical_backtest_spec_hash(&first),
            canonical_backtest_spec_hash(&third)
        );
    }

    #[test]
    fn rejects_invalid_window_currency_mismatch_and_non_positive_balance() {
        let bad_window = format!("{BACKTEST_TOML}\n[window]\nstart_ts_ns = 200\nend_ts_ns = 100");
        assert!(parse_backtest_run_file_safe(&bad_window).is_err());

        let bad_currency = BACKTEST_TOML.replace(
            "settlement_currency = \"USDT\"",
            "settlement_currency = \"USD\"",
        );
        assert!(parse_backtest_run_file_safe(&bad_currency).is_err());

        let zero_balance = BACKTEST_TOML.replace(
            "starting_balance = \"10000.00\"",
            "starting_balance = \"0\"",
        );
        assert!(parse_backtest_run_file_safe(&zero_balance).is_err());
    }

    #[test]
    fn parses_bar_csv_backtest_spec_and_enforces_bar_interval_rules() {
        let bar_toml = BACKTEST_TOML.replace(
            "format = \"quote_csv\"\npath = \"data/btcusdt-perp-sample-quotes.csv\"",
            "format = \"bar_csv\"\npath = \"data/btcusdt-perp-sample-bars-1m.csv\"\nbar_interval = \"1m\"",
        );
        let parsed = parse_backtest_run_file_safe(&bar_toml).unwrap();
        assert_eq!(parsed.data.format, BacktestDataFormat::BarCsv);
        assert_eq!(parsed.data.bar_interval, Some(BarInterval::Minute1));

        let missing_interval =
            BACKTEST_TOML.replace("format = \"quote_csv\"", "format = \"bar_csv\"");
        assert!(parse_backtest_run_file_safe(&missing_interval).is_err());

        let quote_with_interval = BACKTEST_TOML.replace(
            "path = \"data/btcusdt-perp-sample-quotes.csv\"",
            "path = \"data/btcusdt-perp-sample-quotes.csv\"\nbar_interval = \"1m\"",
        );
        assert!(parse_backtest_run_file_safe(&quote_with_interval).is_err());

        let second_bar = bar_toml.replace("bar_interval = \"1m\"", "bar_interval = \"1s\"");
        assert!(parse_backtest_run_file_safe(&second_bar).is_err());
    }

    #[test]
    fn parses_parquet_catalog_spec_with_multi_families_chunk_size_l2_and_file_uri() {
        let parquet_toml = BACKTEST_TOML.replace(
            "format = \"quote_csv\"\npath = \"data/btcusdt-perp-sample-quotes.csv\"",
            "format = \"parquet_catalog\"\npath = \"file://./data/binance-perp-bars\"\ndata_types = [\"quote_tick\", \"bar\", \"funding_rate\"]\nbar_interval = \"1m\"\nchunk_size = 50\nextra_instruments = [\"ETHUSDT-PERP.BINANCE\"]",
        );
        let parsed = parse_backtest_run_file_safe(&parquet_toml).unwrap();
        assert_eq!(parsed.data.format, BacktestDataFormat::ParquetCatalog);
        assert_eq!(
            parsed.data.data_types,
            vec![
                CatalogDataFamily::QuoteTick,
                CatalogDataFamily::Bar,
                CatalogDataFamily::FundingRate,
            ]
        );
        assert_eq!(parsed.data.bar_interval, Some(BarInterval::Minute1));
        assert_eq!(parsed.data.chunk_size, Some(50));
        assert_eq!(
            parsed.data.extra_instruments,
            vec![InstrumentId("ETHUSDT-PERP.BINANCE".into())]
        );

        // Changing chunk_size changes canonical spec_hash
        let different_chunk = parquet_toml.replace("chunk_size = 50", "chunk_size = 100");
        let parsed_chunk = parse_backtest_run_file_safe(&different_chunk).unwrap();
        assert_ne!(
            canonical_backtest_spec_hash(&parsed),
            canonical_backtest_spec_hash(&parsed_chunk)
        );

        // L2_MBP requires order_book_delta
        let l2_without_deltas =
            parquet_toml.replace("book_type = \"l1_mbp\"", "book_type = \"l2_mbp\"");
        assert!(parse_backtest_run_file_safe(&l2_without_deltas).is_err());

        let l2_with_deltas = l2_without_deltas.replace(
            "data_types = [\"quote_tick\", \"bar\", \"funding_rate\"]",
            "data_types = [\"order_book_delta\", \"bar\"]",
        );
        let parsed_l2 = parse_backtest_run_file_safe(&l2_with_deltas).unwrap();
        assert_eq!(parsed_l2.venue.book_type, BacktestBookType::L2Mbp);

        // Remote schemes rejected for offline backtests
        let remote_uri = parquet_toml.replace("file://./data/binance-perp-bars", "s3://bucket/cat");
        assert!(parse_backtest_run_file_safe(&remote_uri).is_err());

        // Zero chunk_size rejected
        let zero_chunk = parquet_toml.replace("chunk_size = 50", "chunk_size = 0");
        assert!(parse_backtest_run_file_safe(&zero_chunk).is_err());

        // Missing data_types rejected
        let missing_types = parquet_toml.replace(
            "data_types = [\"quote_tick\", \"bar\", \"funding_rate\"]\n",
            "",
        );
        assert!(parse_backtest_run_file_safe(&missing_types).is_err());
    }

    #[test]
    fn parses_simulation_slippage_latency_and_leverage_and_affects_spec_hash() {
        let base = parse_backtest_run_file_safe(BACKTEST_TOML).unwrap();
        assert_eq!(base.venue.slippage_bps, None);
        assert_eq!(base.venue.latency_ms, None);
        assert_eq!(base.venue.default_leverage, None);

        let with_sim = BACKTEST_TOML.replace(
            "taker_fee_bps = \"5\"",
            "taker_fee_bps = \"5\"\nslippage_bps = \"3.5\"\nlatency_ms = 50\ndefault_leverage = \"5\"",
        );
        let sim = parse_backtest_run_file_safe(&with_sim).unwrap();
        assert_eq!(sim.venue.slippage_bps.as_deref(), Some("3.5"));
        assert_eq!(sim.venue.latency_ms, Some(50));
        assert_eq!(sim.venue.default_leverage.as_deref(), Some("5"));
        assert_ne!(
            canonical_backtest_spec_hash(&base),
            canonical_backtest_spec_hash(&sim)
        );

        let neg_slip = BACKTEST_TOML.replace(
            "taker_fee_bps = \"5\"",
            "taker_fee_bps = \"5\"\nslippage_bps = \"-1\"",
        );
        assert!(parse_backtest_run_file_safe(&neg_slip).is_err());

        let bad_lev = BACKTEST_TOML.replace(
            "taker_fee_bps = \"5\"",
            "taker_fee_bps = \"5\"\ndefault_leverage = \"0\"",
        );
        assert!(parse_backtest_run_file_safe(&bad_lev).is_err());

        let huge_lat = BACKTEST_TOML.replace(
            "taker_fee_bps = \"5\"",
            "taker_fee_bps = \"5\"\nlatency_ms = 999999",
        );
        assert!(parse_backtest_run_file_safe(&huge_lat).is_err());
    }

    const POLYMARKET_BACKTEST_TOML: &str = r#"
schema_version = 1
run_id = "backtest-polymarket-quote-mm"
trading_profile = "backtest"

[strategy]
key = "native.polymarket-quote-mm"
version = "1.0.0"

[strategy.parameters]
entry_min_probability = "0.25"
entry_max_probability = "0.45"
take_profit_probability = "0.60"
stop_loss_probability = "0.15"
max_spread = "0.05"
order_shares = "10"
max_position_shares = "20"

[venue]
venue = "polymarket"
product = "prediction"
oms_type = "netting"
account_type = "cash"
book_type = "l1_mbp"
starting_balance = "1000.00"
base_currency = "pUSD"
maker_fee_bps = "0"
taker_fee_bps = "0"

[instrument]
id = "0x7ad403c3508f8e3912940fd1a913f227591145ca0614074208e0b962d5fcc422-16040015440196279900485035793550429453516625694844857319147506590755961451627.POLYMARKET"
raw_symbol = "16040015440196279900485035793550429453516625694844857319147506590755961451627"
base_currency = "pUSD"
quote_currency = "pUSD"
settlement_currency = "pUSD"
price_precision = 4
size_precision = 6
price_increment = "0.0010"
size_increment = "0.000001"
margin_init = "0"
margin_maint = "0"
outcome = "Yes"
activation_ns = 1735689600000000000
expiration_ns = 1735776000000000000

[data]
format = "quote_csv"
path = "data/polymarket-sample-quotes.csv"

[risk]
profile = "backtest-default"
"#;

    #[test]
    fn parses_polymarket_prediction_backtest_spec_and_rejects_invalid_combinations() {
        let spec = parse_backtest_run_file_safe(POLYMARKET_BACKTEST_TOML).unwrap();
        assert_eq!(spec.venue.venue, Venue::Polymarket);
        assert_eq!(spec.venue.product, Product::Prediction);
        assert_eq!(spec.venue.account_type, BacktestAccountType::Cash);
        assert_eq!(spec.venue.base_currency, "pUSD");
        assert_eq!(spec.instrument.outcome.as_deref(), Some("Yes"));
        assert_eq!(
            spec.instrument.expiration_ns,
            Some(1_735_776_000_000_000_000)
        );

        // Polymarket parquet_catalog with L2_MBP + order_book_delta passes cleanly.
        let pm_l2 = POLYMARKET_BACKTEST_TOML
            .replace("book_type = \"l1_mbp\"", "book_type = \"l2_mbp\"")
            .replace(
                "format = \"quote_csv\"\npath = \"data/polymarket-sample-quotes.csv\"",
                "format = \"parquet_catalog\"\npath = \"file://./data/polymarket-catalog\"\ndata_types = [\"order_book_delta\"]",
            );
        let parsed_l2 = parse_backtest_run_file_safe(&pm_l2).unwrap();
        assert_eq!(parsed_l2.venue.book_type, BacktestBookType::L2Mbp);

        // Rejects Margin, Hedging, leverage, bar_csv, parquet bar/funding, non-pUSD, cross product.
        assert!(
            parse_backtest_run_file_safe(
                &POLYMARKET_BACKTEST_TOML
                    .replace("account_type = \"cash\"", "account_type = \"margin\"")
            )
            .is_err()
        );
        assert!(
            parse_backtest_run_file_safe(
                &POLYMARKET_BACKTEST_TOML
                    .replace("oms_type = \"netting\"", "oms_type = \"hedging\"")
            )
            .is_err()
        );
        assert!(
            parse_backtest_run_file_safe(&POLYMARKET_BACKTEST_TOML.replace(
                "taker_fee_bps = \"0\"",
                "taker_fee_bps = \"0\"\ndefault_leverage = \"2\""
            ))
            .is_err()
        );
        assert!(
            parse_backtest_run_file_safe(&POLYMARKET_BACKTEST_TOML.replace(
                "format = \"quote_csv\"",
                "format = \"bar_csv\"\nbar_interval = \"5m\""
            ))
            .is_err()
        );
        assert!(
            parse_backtest_run_file_safe(&pm_l2.replace(
                "data_types = [\"order_book_delta\"]",
                "data_types = [\"order_book_delta\", \"funding_rate\"]"
            ))
            .is_err()
        );
        assert!(
            parse_backtest_run_file_safe(
                &POLYMARKET_BACKTEST_TOML
                    .replace("base_currency = \"pUSD\"", "base_currency = \"USDT\"")
            )
            .is_err()
        );
        assert!(
            parse_backtest_run_file_safe(
                &POLYMARKET_BACKTEST_TOML
                    .replace("product = \"prediction\"", "product = \"usd_m\"")
            )
            .is_err()
        );
    }
}
