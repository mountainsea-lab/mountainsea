//! Pure, local mappings from validated domain client specs to Nautilus config/factory pairs.
#[cfg(feature = "binance-usdm-exec")]
use std::collections::HashMap;
#[cfg(any(feature = "binance-usdm-data", feature = "polymarket-data"))]
use std::str::FromStr;
#[cfg(feature = "binance-usdm-live-exec")]
use std::sync::Arc;

#[cfg(feature = "binance-usdm-data")]
use mountainsea_core::is_canonical_binance_usdm_instrument;
#[cfg(feature = "polymarket-data")]
use mountainsea_core::is_canonical_polymarket_instrument;
use mountainsea_core::{
    AccountBinding, BarInterval, DataClientSpec, DataEnvironment, DataSubscription,
    ExecutionEnvironment, ExecutionMode, ExecutionSpec, InstrumentId as DomainInstrumentId,
    MarketDataProfile, Product, Venue,
};
#[cfg(feature = "binance-usdm-exec")]
use mountainsea_core::{ExecutionMarginMode, ExecutionOmsMode};
use nautilus_common::factories::{
    ClientConfig, DataClientFactory, ExecutionClientFactory, SimulatedExecutionClientFactory,
};
#[cfg(feature = "binance-usdm-exec")]
use nautilus_core::string::secret::SecretString;
use nautilus_execution::matching_engine::config::OrderPriorityResetPolicy;
use nautilus_execution::models::fee::{FeeModelAny, MakerTakerFeeModel};
use nautilus_model::{
    data::{BarSpecification, BarType},
    enums::{AccountType, AggregationSource, BarAggregation, OmsType, PriceType},
    identifiers::{AccountId, InstrumentId as NautilusInstrumentId, Venue as NautilusVenue},
    types::{Currency, Money},
};
use rust_decimal::Decimal;
use zeroize::Zeroizing;

use crate::{BuilderError, Capability, compiled_capabilities};

#[cfg(feature = "binance-usdm-exec")]
use nautilus_binance::{
    common::enums::BinanceMarginType, config::BinanceExecutionClientConfig,
    factories::BinanceExecutionClientFactory,
};
#[cfg(feature = "binance-usdm-data")]
use nautilus_binance::{
    common::enums::{BinanceEnvironment, BinanceProductType},
    config::{BinanceDataClientConfig, BinanceInstrumentProviderConfig},
    factories::BinanceDataClientFactory,
};
#[cfg(feature = "polymarket-data")]
use nautilus_polymarket::{
    config::{
        PolymarketDataClientConfig, PolymarketInstrumentProviderConfig,
        PolymarketUpDownEventSlugConfig,
    },
    factories::PolymarketDataClientFactory,
};
use nautilus_sandbox::{SandboxExecutionClientConfig, SandboxExecutionClientFactory};

pub struct BuiltDataClient {
    pub client_id: String,
    pub subscriptions: Vec<DataSubscription>,
    pub factory: Box<dyn DataClientFactory>,
    pub config: Box<dyn ClientConfig>,
}

pub struct BuiltSimulatedExecutionClient {
    pub client_id: String,
    pub factory: Box<dyn SimulatedExecutionClientFactory>,
    pub config: Box<dyn ClientConfig>,
}

pub struct BuiltVenueExecutionClient {
    pub client_id: String,
    pub environment: ExecutionEnvironment,
    pub factory: Box<dyn ExecutionClientFactory>,
    pub config: Box<dyn ClientConfig>,
    #[cfg(feature = "paper-live-node")]
    pub position_mode_guard: Option<(
        mountainsea_core::ExecutionOmsMode,
        crate::observed_client::PositionModeProbe,
    )>,
}

/// Process-local, zeroizing carrier for venue API credentials passed directly into an execution
/// builder. Never part of `RunSpec`, never cloneable/serializable, and redacted in diagnostics.
pub struct VenueExecutionCredentials {
    #[cfg_attr(not(feature = "binance-usdm-exec"), allow(dead_code))]
    api_key: Zeroizing<String>,
    #[cfg_attr(not(feature = "binance-usdm-exec"), allow(dead_code))]
    api_secret: Zeroizing<String>,
}

impl VenueExecutionCredentials {
    /// Constructs a validated credential carrier without echoing invalid values.
    pub fn new(
        api_key: impl Into<String>,
        api_secret: impl Into<String>,
    ) -> Result<Self, BuilderError> {
        let api_key = Zeroizing::new(api_key.into());
        let api_secret = Zeroizing::new(api_secret.into());
        if api_key.trim().is_empty()
            || api_key.len() != api_key.trim().len()
            || api_key
                .chars()
                .any(|ch| ch.is_control() || ch.is_whitespace())
        {
            return Err(BuilderError::Unsupported {
                path: "credentials.api_key",
                value: "API key must be non-empty and free of whitespace or control characters",
            });
        }
        if api_secret.trim().is_empty() || api_secret.contains('\0') {
            return Err(BuilderError::Unsupported {
                path: "credentials.api_secret",
                value: "API secret must be non-empty",
            });
        }
        Ok(Self {
            api_key,
            api_secret,
        })
    }

    #[cfg(feature = "binance-usdm-exec")]
    pub(crate) fn api_key(&self) -> &str {
        self.api_key.as_str()
    }

    #[cfg(feature = "binance-usdm-exec")]
    pub(crate) fn api_secret(&self) -> &str {
        self.api_secret.as_str()
    }
}

impl std::fmt::Debug for VenueExecutionCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("VenueExecutionCredentials([REDACTED])")
    }
}

impl std::fmt::Display for VenueExecutionCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("VenueExecutionCredentials([REDACTED])")
    }
}

/// Worker-deployment-only HTTP/HTTPS proxy URL for market-data clients.
///
/// Never part of `RunSpec`, never serializable, and always redacted in `Debug` output because
/// proxy URLs may contain userinfo credentials. Only `http://` and `https://` proxies are
/// accepted because Nautilus WebSocket tunneling rejects SOCKS proxies.
#[derive(Clone, PartialEq, Eq)]
pub struct DataProxyUrl(String);

impl DataProxyUrl {
    /// Parses and validates an HTTP or HTTPS proxy URL without echoing it on error.
    ///
    /// # Errors
    ///
    /// Returns [`BuilderError::InvalidProxyUrl`] if the URL is empty, uses an unsupported scheme
    /// (including `socks*`), contains whitespace/control characters, or has no host.
    pub fn parse(value: impl Into<String>) -> Result<Self, BuilderError> {
        let raw = value.into();
        let trimmed = raw.trim();
        if trimmed.is_empty()
            || trimmed.len() != raw.len()
            || trimmed
                .chars()
                .any(|ch| ch.is_whitespace() || ch.is_control())
        {
            return Err(BuilderError::InvalidProxyUrl);
        }
        let Some((scheme, rest)) = trimmed.split_once("://") else {
            return Err(BuilderError::InvalidProxyUrl);
        };
        if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
            return Err(BuilderError::InvalidProxyUrl);
        }
        let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
        let host_port = authority
            .rsplit_once('@')
            .map_or(authority, |(_, host_port)| host_port);
        if host_port.is_empty() {
            return Err(BuilderError::InvalidProxyUrl);
        }
        let host_valid = if let Some(after_open) = host_port.strip_prefix('[') {
            match after_open.split_once(']') {
                Some((ipv6, suffix)) if !ipv6.is_empty() => {
                    suffix.is_empty()
                        || suffix
                            .strip_prefix(':')
                            .is_some_and(|port| !port.is_empty() && port.parse::<u16>().is_ok())
                }
                _ => false,
            }
        } else {
            match host_port.rsplit_once(':') {
                Some((host, port)) => {
                    !host.is_empty() && !port.is_empty() && port.parse::<u16>().is_ok()
                }
                None => !host_port.is_empty(),
            }
        };
        if !host_valid {
            return Err(BuilderError::InvalidProxyUrl);
        }
        Ok(Self(raw))
    }

    #[cfg(any(feature = "binance-usdm-data", feature = "polymarket-data"))]
    pub(crate) fn expose(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for DataProxyUrl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DataProxyUrl([REDACTED])")
    }
}

/// Worker-deployment transport options applied outside `RunSpec`.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct DataTransportOptions {
    proxy_url: Option<DataProxyUrl>,
}

impl DataTransportOptions {
    #[must_use]
    pub const fn new() -> Self {
        Self { proxy_url: None }
    }

    #[must_use]
    pub fn with_proxy(proxy_url: DataProxyUrl) -> Self {
        Self {
            proxy_url: Some(proxy_url),
        }
    }

    #[must_use]
    pub fn has_proxy(&self) -> bool {
        self.proxy_url.is_some()
    }

    #[cfg(any(feature = "binance-usdm-data", feature = "polymarket-data"))]
    pub(crate) fn proxy_url(&self) -> Option<&DataProxyUrl> {
        self.proxy_url.as_ref()
    }
}

impl std::fmt::Debug for DataTransportOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DataTransportOptions")
            .field("has_proxy", &self.proxy_url.is_some())
            .finish()
    }
}

/// Maps a domain [`BarInterval`] into the matching Nautilus [`BarSpecification`] (`PriceType::Last`).
#[must_use]
pub fn to_nautilus_bar_specification(interval: BarInterval) -> BarSpecification {
    let (step, aggregation) = match interval {
        BarInterval::Minute1 => (1, BarAggregation::Minute),
        BarInterval::Minute3 => (3, BarAggregation::Minute),
        BarInterval::Minute5 => (5, BarAggregation::Minute),
        BarInterval::Minute15 => (15, BarAggregation::Minute),
        BarInterval::Minute30 => (30, BarAggregation::Minute),
        BarInterval::Hour1 => (1, BarAggregation::Hour),
        BarInterval::Hour2 => (2, BarAggregation::Hour),
        BarInterval::Hour4 => (4, BarAggregation::Hour),
        BarInterval::Hour6 => (6, BarAggregation::Hour),
        BarInterval::Hour8 => (8, BarAggregation::Hour),
        BarInterval::Hour12 => (12, BarAggregation::Hour),
        BarInterval::Day1 => (1, BarAggregation::Day),
        BarInterval::Day3 => (3, BarAggregation::Day),
        BarInterval::Week1 => (1, BarAggregation::Week),
        BarInterval::Month1 => (1, BarAggregation::Month),
    };
    BarSpecification::new(step, aggregation, PriceType::Last)
}

/// Maps a Nautilus [`BarSpecification`] back into a supported domain [`BarInterval`].
#[must_use]
pub fn from_nautilus_bar_specification(spec: BarSpecification) -> Option<BarInterval> {
    let step = spec.step.get();
    match (spec.aggregation, step) {
        (BarAggregation::Minute, 1) => Some(BarInterval::Minute1),
        (BarAggregation::Minute, 3) => Some(BarInterval::Minute3),
        (BarAggregation::Minute, 5) => Some(BarInterval::Minute5),
        (BarAggregation::Minute, 15) => Some(BarInterval::Minute15),
        (BarAggregation::Minute, 30) => Some(BarInterval::Minute30),
        (BarAggregation::Hour, 1) => Some(BarInterval::Hour1),
        (BarAggregation::Hour, 2) => Some(BarInterval::Hour2),
        (BarAggregation::Hour, 4) => Some(BarInterval::Hour4),
        (BarAggregation::Hour, 6) => Some(BarInterval::Hour6),
        (BarAggregation::Hour, 8) => Some(BarInterval::Hour8),
        (BarAggregation::Hour, 12) => Some(BarInterval::Hour12),
        (BarAggregation::Day, 1) => Some(BarInterval::Day1),
        (BarAggregation::Day, 3) => Some(BarInterval::Day3),
        (BarAggregation::Week, 1) => Some(BarInterval::Week1),
        (BarAggregation::Month, 1) => Some(BarInterval::Month1),
        _ => None,
    }
}

/// Constructs an externally-aggregated Nautilus [`BarType`] for Binance USD-M kline subscriptions
/// and historical bar replay.
#[must_use]
pub fn to_nautilus_bar_type(instrument_id: NautilusInstrumentId, interval: BarInterval) -> BarType {
    BarType::new(
        instrument_id,
        to_nautilus_bar_specification(interval),
        AggregationSource::External,
    )
}

/// Constructs a Binance USD-M public data client config without starting a client or using a network.
///
/// # Errors
///
/// Returns an error if the requested route is unsupported, the canonical instrument is invalid,
/// the required feature is absent, or the Nautilus config fails local validation.
pub fn build_data_client(spec: &DataClientSpec) -> Result<BuiltDataClient, BuilderError> {
    build_data_client_with_transport(spec, &DataTransportOptions::new())
}

/// Constructs a public market-data client config (Binance USD-M or Polymarket Prediction) with
/// explicit worker-deployment transport options (such as an HTTP/HTTPS `CONNECT` proxy) without
/// starting a client or touching the network.
///
/// # Errors
///
/// Returns an error if the requested route is unsupported, the canonical instrument is invalid,
/// the required feature is absent, or the Nautilus config fails local validation.
#[allow(clippy::needless_return)]
pub fn build_data_client_with_transport(
    spec: &DataClientSpec,
    #[allow(unused_variables)] transport: &DataTransportOptions,
) -> Result<BuiltDataClient, BuilderError> {
    if spec.id.0.trim().is_empty() {
        return Err(BuilderError::Unsupported {
            path: "id",
            value: "client ID must not be empty",
        });
    }
    if spec.subscriptions.is_empty() {
        return Err(BuilderError::Unsupported {
            path: "subscriptions",
            value: "at least one subscription is required",
        });
    }
    if spec
        .instruments
        .iter()
        .map(|instrument| instrument.0.as_str())
        .collect::<std::collections::HashSet<_>>()
        .len()
        != spec.instruments.len()
    {
        return Err(BuilderError::Unsupported {
            path: "instruments",
            value: "duplicate instrument IDs are not allowed",
        });
    }
    if spec
        .subscriptions
        .iter()
        .enumerate()
        .any(|(index, item)| spec.subscriptions[..index].contains(item))
    {
        return Err(BuilderError::Unsupported {
            path: "subscriptions",
            value: "duplicate subscriptions are not allowed",
        });
    }
    if spec.market_data_profile != MarketDataProfile::PublicStream || spec.credential_ref.is_some()
    {
        return Err(BuilderError::Unsupported {
            path: "market_data_profile",
            value: "data builder supports anonymous public stream only",
        });
    }

    match (spec.venue, spec.product) {
        (Venue::Binance, Product::UsdM) => build_binance_usdm_data_client(spec, transport),
        (Venue::Polymarket, Product::Prediction) => {
            build_polymarket_prediction_data_client(spec, transport)
        }
        (Venue::Binance, _) | (Venue::Polymarket, _) => Err(BuilderError::Unsupported {
            path: "product",
            value: "unsupported product",
        }),
    }
}

#[allow(clippy::needless_return)]
fn build_binance_usdm_data_client(
    spec: &DataClientSpec,
    #[allow(unused_variables)] transport: &DataTransportOptions,
) -> Result<BuiltDataClient, BuilderError> {
    if !matches!(
        spec.environment,
        DataEnvironment::Live | DataEnvironment::Testnet | DataEnvironment::Demo
    ) {
        return Err(BuilderError::Unsupported {
            path: "environment",
            value: "unsupported data environment",
        });
    }
    if spec.instruments.is_empty() {
        return Err(BuilderError::Unsupported {
            path: "instruments",
            value: "at least one instrument is required",
        });
    }
    if spec.polymarket_discovery.is_some() {
        return Err(BuilderError::Unsupported {
            path: "polymarket_discovery",
            value: "polymarket_discovery is only supported for Polymarket",
        });
    }
    if !compiled_capabilities().contains(Capability::BinanceUsdmPublicData) {
        return Err(BuilderError::FeatureUnavailable {
            capability: "Binance USD-M public data",
            required_feature: "binance-usdm-data",
        });
    }

    #[cfg(feature = "binance-usdm-data")]
    {
        let load_ids = spec
            .instruments
            .iter()
            .map(|id| id.0.clone())
            .collect::<Vec<_>>();
        if load_ids
            .iter()
            .any(|instrument| !is_canonical_binance_usdm_instrument(instrument))
        {
            return Err(BuilderError::Unsupported {
                path: "instruments",
                value: "Binance USD-M requires canonical <BASE>USDT-PERP.BINANCE instrument IDs",
            });
        }
        for value in &load_ids {
            NautilusInstrumentId::from_str(value).map_err(|_| BuilderError::InvalidInstrument {
                client_id: spec.id.0.clone(),
            })?;
        }
        let binance_env = match spec.environment {
            DataEnvironment::Live => BinanceEnvironment::Live,
            DataEnvironment::Testnet => BinanceEnvironment::Testnet,
            DataEnvironment::Demo => BinanceEnvironment::Demo,
        };
        let config = BinanceDataClientConfig {
            product_type: BinanceProductType::UsdM,
            environment: binance_env,
            api_key: None,
            api_secret: None,
            proxy_url: transport
                .proxy_url()
                .map(|proxy| proxy.expose().to_owned().into()),
            instrument_provider: BinanceInstrumentProviderConfig {
                load_all: false,
                load_ids: Some(load_ids),
                ..Default::default()
            },
            ..Default::default()
        };
        config
            .validate()
            .map_err(|_| BuilderError::InvalidAdapterConfig {
                client_id: spec.id.0.clone(),
                adapter: "binance data",
            })?;
        Ok(BuiltDataClient {
            client_id: spec.id.0.clone(),
            subscriptions: spec.subscriptions.clone(),
            factory: Box::new(BinanceDataClientFactory::new()),
            config: Box::new(config),
        })
    }

    #[cfg(not(feature = "binance-usdm-data"))]
    Err(BuilderError::FeatureUnavailable {
        capability: "Binance USD-M public data",
        required_feature: "binance-usdm-data",
    })
}

#[allow(clippy::needless_return)]
fn build_polymarket_prediction_data_client(
    spec: &DataClientSpec,
    #[allow(unused_variables)] transport: &DataTransportOptions,
) -> Result<BuiltDataClient, BuilderError> {
    if spec.environment != DataEnvironment::Live {
        return Err(BuilderError::Unsupported {
            path: "environment",
            value: "Polymarket only supports live data environment",
        });
    }
    if spec
        .subscriptions
        .iter()
        .any(|sub| matches!(sub, DataSubscription::Bars(_)))
    {
        return Err(BuilderError::Unsupported {
            path: "subscriptions",
            value: "Polymarket does not support native bar subscriptions",
        });
    }
    let has_discovery = spec
        .polymarket_discovery
        .as_ref()
        .is_some_and(|discovery| !discovery.is_empty());
    if spec.instruments.is_empty() && !has_discovery {
        return Err(BuilderError::Unsupported {
            path: "instruments",
            value: "Polymarket requires non-empty instruments or polymarket_discovery",
        });
    }
    if !compiled_capabilities().contains(Capability::PolymarketPublicData) {
        return Err(BuilderError::FeatureUnavailable {
            capability: "Polymarket public data",
            required_feature: "polymarket-data",
        });
    }

    #[cfg(feature = "polymarket-data")]
    {
        let mut parsed_load_ids = Vec::with_capacity(spec.instruments.len());
        for instrument in &spec.instruments {
            if !is_canonical_polymarket_instrument(&instrument.0) {
                return Err(BuilderError::Unsupported {
                    path: "instruments",
                    value: "Polymarket requires canonical <0x64-hex-condition_id>-<decimal-token_id>.POLYMARKET instrument IDs",
                });
            }
            let nautilus_id = NautilusInstrumentId::from_str(&instrument.0).map_err(|_| {
                BuilderError::InvalidInstrument {
                    client_id: spec.id.0.clone(),
                }
            })?;
            parsed_load_ids.push(nautilus_id);
        }
        let load_ids = (!parsed_load_ids.is_empty()).then_some(parsed_load_ids);

        let (event_slugs, market_slugs, event_slug_builder, series_ids) =
            if let Some(ref discovery) = spec.polymarket_discovery {
                let event_slugs =
                    (!discovery.event_slugs.is_empty()).then(|| discovery.event_slugs.clone());
                let market_slugs =
                    (!discovery.market_slugs.is_empty()).then(|| discovery.market_slugs.clone());
                let series_ids =
                    (!discovery.series_ids.is_empty()).then(|| discovery.series_ids.clone());
                let event_slug_builder =
                    discovery
                        .updown
                        .as_ref()
                        .map(|updown| PolymarketUpDownEventSlugConfig {
                            assets: updown.assets.clone(),
                            interval_mins: updown.interval_mins,
                            periods: updown.periods,
                            start_offset_periods: updown.start_offset_periods,
                        });
                (event_slugs, market_slugs, event_slug_builder, series_ids)
            } else {
                (None, None, None, None)
            };

        let instrument_config = PolymarketInstrumentProviderConfig {
            load_all: false,
            load_ids,
            event_slugs,
            market_slugs,
            event_slug_builder,
            series_ids,
            ..Default::default()
        };

        let config = PolymarketDataClientConfig {
            instrument_config: Some(instrument_config),
            api_key: None,
            api_secret: None,
            passphrase: None,
            proxy_url: transport
                .proxy_url()
                .map(|proxy| proxy.expose().to_owned().into()),
            ..Default::default()
        };
        config
            .validate()
            .map_err(|_| BuilderError::InvalidAdapterConfig {
                client_id: spec.id.0.clone(),
                adapter: "polymarket data",
            })?;
        let _ = config
            .validated_proxy_url()
            .map_err(|_| BuilderError::InvalidProxyUrl)?;

        Ok(BuiltDataClient {
            client_id: spec.id.0.clone(),
            subscriptions: spec.subscriptions.clone(),
            factory: Box::new(PolymarketDataClientFactory),
            config: Box::new(config),
        })
    }

    #[cfg(not(feature = "polymarket-data"))]
    Err(BuilderError::FeatureUnavailable {
        capability: "Polymarket public data",
        required_feature: "polymarket-data",
    })
}

/// Constructs a local Sandbox simulated execution config. It has no venue credential input.
///
/// # Errors
///
/// Returns an error if the mode, route, or approved paper account binding is unsupported, or if
/// the Nautilus Sandbox config fails local validation.
pub fn build_paper_execution_client(
    spec: &ExecutionSpec,
) -> Result<BuiltSimulatedExecutionClient, BuilderError> {
    if spec.id.0.trim().is_empty() {
        return Err(BuilderError::Unsupported {
            path: "id",
            value: "client ID must not be empty",
        });
    }
    if spec.mode != ExecutionMode::Sandbox {
        return Err(BuilderError::Unsupported {
            path: "mode",
            value: "Paper requires Sandbox",
        });
    }
    let config = match (spec.venue, spec.product) {
        (Venue::Binance, Product::UsdM) => {
            if spec.account_binding.0 != "paper:btc" {
                return Err(BuilderError::Unsupported {
                    path: "account_binding",
                    value: "no approved Paper account mapping exists",
                });
            }
            // AccountBinding is a logical reference. The reviewed V1 binding maps explicitly to a
            // stable Sandbox account ID; it is never parsed as a Nautilus AccountId or credential.
            let account_id = AccountId::from("BINANCE-PAPER");
            let usdt = Currency::USDT();
            SandboxExecutionClientConfig {
                account_id,
                venue: NautilusVenue::new("BINANCE"),
                starting_balances: vec![Money::new(10_000.0, usdt)],
                base_currency: Some(usdt),
                oms_type: OmsType::Netting,
                account_type: AccountType::Margin,
                default_leverage: Decimal::ONE,
                fee_model: Some(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero())),
                frozen_account: false,
                bar_execution: true,
                trade_execution: true,
                reject_stop_orders: true,
                support_gtd_orders: true,
                support_contingent_orders: true,
                use_position_ids: true,
                use_random_ids: false,
                use_reduce_only: true,
                queue_position: false,
                liquidity_consumption: false,
                bar_adaptive_high_low_ordering: false,
                use_market_order_acks: false,
                oto_full_trigger: false,
                price_protection_points: 0,
                order_priority_reset_policy: OrderPriorityResetPolicy::PriceChange,
                ..Default::default()
            }
        }
        (Venue::Polymarket, Product::Prediction) => {
            if spec.account_binding.0 != "paper:polymarket" {
                return Err(BuilderError::Unsupported {
                    path: "account_binding",
                    value: "no approved Polymarket Paper account mapping exists",
                });
            }
            let account_id = AccountId::from("POLYMARKET-PAPER");
            let pusd = Currency::pUSD();
            SandboxExecutionClientConfig {
                account_id,
                venue: NautilusVenue::new("POLYMARKET"),
                starting_balances: vec![Money::new(10_000.0, pusd)],
                base_currency: Some(pusd),
                oms_type: OmsType::Netting,
                account_type: AccountType::Cash,
                default_leverage: Decimal::ONE,
                fee_model: Some(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero())),
                frozen_account: false,
                bar_execution: false,
                trade_execution: true,
                reject_stop_orders: true,
                support_gtd_orders: true,
                support_contingent_orders: false,
                use_position_ids: true,
                use_random_ids: false,
                use_reduce_only: false,
                queue_position: false,
                liquidity_consumption: false,
                bar_adaptive_high_low_ordering: false,
                use_market_order_acks: false,
                oto_full_trigger: false,
                price_protection_points: 0,
                order_priority_reset_policy: OrderPriorityResetPolicy::PriceChange,
                ..Default::default()
            }
        }
        _ => {
            return Err(BuilderError::Unsupported {
                path: "venue/product",
                value: "Paper Sandbox supports Binance USD-M and Polymarket Prediction",
            });
        }
    };
    config
        .validate()
        .map_err(|_| BuilderError::InvalidAdapterConfig {
            client_id: spec.id.0.clone(),
            adapter: "sandbox execution",
        })?;
    Ok(BuiltSimulatedExecutionClient {
        client_id: spec.id.0.clone(),
        factory: Box::new(SandboxExecutionClientFactory::new()),
        config: Box::new(config),
    })
}

/// Deterministically maps a logical platform [`AccountBinding`] and [`ExecutionEnvironment`] into a
/// valid Nautilus [`AccountId`] (`BINANCE-<ENV>-<SANITIZED_TAG>`).
///
/// The logical binding is never treated as a credential and never echoed raw on error.
pub fn map_account_binding_to_nautilus_id(
    binding: &AccountBinding,
    environment: ExecutionEnvironment,
) -> Result<AccountId, BuilderError> {
    let raw = binding.0.trim();
    if raw.is_empty() || raw.chars().any(char::is_control) {
        return Err(BuilderError::Unsupported {
            path: "account_binding",
            value: "account binding must be non-empty",
        });
    }
    let env_tag = match environment {
        ExecutionEnvironment::Testnet => "TESTNET",
        ExecutionEnvironment::Demo => "DEMO",
        ExecutionEnvironment::Live => "LIVE",
    };
    let mut sanitized = String::new();
    let mut prev_sep = false;
    for ch in raw.chars() {
        if ch.is_ascii_alphanumeric() {
            sanitized.push(ch.to_ascii_uppercase());
            prev_sep = false;
        } else if !prev_sep && !sanitized.is_empty() {
            sanitized.push('_');
            prev_sep = true;
        }
        if sanitized.len() >= 24 {
            break;
        }
    }
    let sanitized = sanitized.trim_end_matches('_');
    if sanitized.is_empty() {
        return Err(BuilderError::Unsupported {
            path: "account_binding",
            value: "account binding must contain at least one ASCII alphanumeric character",
        });
    }
    let formatted = format!("BINANCE-{env_tag}_{sanitized}");
    AccountId::new_checked(formatted).map_err(|_| BuilderError::Unsupported {
        path: "account_binding",
        value: "account binding cannot map to a valid Nautilus AccountId",
    })
}

/// Constructs a Binance USD-M simulated-venue (`Testnet` or `Demo`) execution client config and
/// factory without touching the network.
///
/// Explicit [`VenueExecutionCredentials`] are always injected as `Some(SecretString)` so upstream
/// `nautilus-binance` can never silently fall back to ambient process environment variables.
/// Mainnet `Live` execution is rejected unless the separate `binance-usdm-live-exec` capability
/// is compiled (reserved for M5.3).
///
/// # Errors
///
/// Returns an error if the execution spec, environment, instruments, feature gate, or Nautilus
/// adapter config validation fails.
#[allow(clippy::needless_return)]
pub fn build_binance_venue_execution_client(
    spec: &ExecutionSpec,
    instruments: &[DomainInstrumentId],
    #[allow(unused_variables)] credentials: &VenueExecutionCredentials,
    #[allow(unused_variables)] transport: &DataTransportOptions,
) -> Result<BuiltVenueExecutionClient, BuilderError> {
    if spec.id.0.trim().is_empty() {
        return Err(BuilderError::Unsupported {
            path: "id",
            value: "client ID must not be empty",
        });
    }
    if spec.mode != ExecutionMode::Venue {
        return Err(BuilderError::Unsupported {
            path: "mode",
            value: "venue execution builder requires ExecutionMode::Venue",
        });
    }
    if spec.venue != Venue::Binance || spec.product != Product::UsdM {
        return Err(BuilderError::Unsupported {
            path: "venue/product",
            value: "Binance USD-M venue execution only",
        });
    }
    let environment = spec.environment.ok_or(BuilderError::Unsupported {
        path: "environment",
        value: "venue execution requires an explicit execution environment",
    })?;
    if environment.is_live() {
        return Err(BuilderError::FeatureUnavailable {
            capability: "Binance USD-M Live execution",
            required_feature: "binance-usdm-live-exec",
        });
    }
    if instruments.is_empty() {
        return Err(BuilderError::Unsupported {
            path: "instruments",
            value: "venue execution requires at least one instrument",
        });
    }
    if !compiled_capabilities().contains(Capability::BinanceUsdmTestnetDemoExecution) {
        return Err(BuilderError::FeatureUnavailable {
            capability: "Binance USD-M Testnet/Demo execution",
            required_feature: "binance-usdm-exec",
        });
    }

    #[cfg(feature = "binance-usdm-exec")]
    {
        let load_ids = instruments
            .iter()
            .map(|id| id.0.clone())
            .collect::<Vec<_>>();
        if load_ids
            .iter()
            .any(|instrument| !is_canonical_binance_usdm_instrument(instrument))
        {
            return Err(BuilderError::Unsupported {
                path: "instruments",
                value: "Binance USD-M requires canonical <BASE>USDT-PERP.BINANCE instrument IDs",
            });
        }
        let mut raw_symbols = Vec::with_capacity(load_ids.len());
        for value in &load_ids {
            NautilusInstrumentId::from_str(value).map_err(|_| BuilderError::InvalidInstrument {
                client_id: spec.id.0.clone(),
            })?;
            let symbol =
                value
                    .strip_suffix("-PERP.BINANCE")
                    .ok_or(BuilderError::InvalidInstrument {
                        client_id: spec.id.0.clone(),
                    })?;
            raw_symbols.push(symbol.to_owned());
        }

        let account_id = map_account_binding_to_nautilus_id(&spec.account_binding, environment)?;
        let binance_env = match environment {
            ExecutionEnvironment::Testnet => BinanceEnvironment::Testnet,
            ExecutionEnvironment::Demo => BinanceEnvironment::Demo,
            ExecutionEnvironment::Live => unreachable!("Live execution gated above"),
        };
        let oms_type = Some(match spec.oms_mode.unwrap_or_default() {
            ExecutionOmsMode::Netting => OmsType::Netting,
            ExecutionOmsMode::Hedging => OmsType::Hedging,
        });
        let futures_leverages = spec.default_leverage.map(|leverage| {
            raw_symbols
                .iter()
                .map(|symbol| (symbol.clone(), leverage))
                .collect::<HashMap<_, _>>()
        });
        let futures_margin_types = spec.margin_mode.map(|margin_mode| {
            let binance_margin = match margin_mode {
                ExecutionMarginMode::Cross => BinanceMarginType::Cross,
                ExecutionMarginMode::Isolated => BinanceMarginType::Isolated,
            };
            raw_symbols
                .iter()
                .map(|symbol| (symbol.clone(), binance_margin))
                .collect::<HashMap<_, _>>()
        });

        let config = BinanceExecutionClientConfig {
            account_id,
            product_type: BinanceProductType::UsdM,
            environment: binance_env,
            api_key: Some(SecretString::from(credentials.api_key().to_owned())),
            api_secret: Some(SecretString::from(credentials.api_secret().to_owned())),
            proxy_url: transport
                .proxy_url()
                .map(|proxy| proxy.expose().to_owned().into()),
            use_ws_trading: spec.effective_use_ws_trading(),
            instrument_provider: BinanceInstrumentProviderConfig {
                load_all: false,
                load_ids: Some(load_ids),
                ..Default::default()
            },
            oms_type,
            futures_leverages,
            futures_margin_types,
            treat_expired_as_canceled: true,
            recv_window_ms: 5_000,
            ..Default::default()
        };
        config
            .validate()
            .map_err(|_| BuilderError::InvalidAdapterConfig {
                client_id: spec.id.0.clone(),
                adapter: "binance execution",
            })?;
        Ok(BuiltVenueExecutionClient {
            client_id: spec.id.0.clone(),
            environment,
            factory: Box::new(BinanceExecutionClientFactory::new()),
            config: Box::new(config),
            #[cfg(feature = "paper-live-node")]
            position_mode_guard: None,
        })
    }

    #[cfg(not(feature = "binance-usdm-exec"))]
    Err(BuilderError::FeatureUnavailable {
        capability: "Binance USD-M Testnet/Demo execution",
        required_feature: "binance-usdm-exec",
    })
}

/// Constructs a Binance USD-M **Mainnet Live** execution client config, factory, and mandatory
/// post-connect account position-mode alignment probe without touching the network.
///
/// Strictly separated from [`build_binance_venue_execution_client`] and compiled ONLY behind the
/// opt-in `binance-usdm-live-exec` Cargo feature. Callers MUST enforce the 4-layer Live approval,
/// arming, allowlist, and hard risk-ceiling gates before invoking this builder.
#[allow(clippy::needless_return)]
pub fn build_binance_live_execution_client(
    spec: &ExecutionSpec,
    instruments: &[DomainInstrumentId],
    #[allow(unused_variables)] credentials: &VenueExecutionCredentials,
    #[allow(unused_variables)] transport: &DataTransportOptions,
) -> Result<BuiltVenueExecutionClient, BuilderError> {
    if spec.id.0.trim().is_empty() {
        return Err(BuilderError::Unsupported {
            path: "id",
            value: "client ID must not be empty",
        });
    }
    if spec.mode != ExecutionMode::Venue {
        return Err(BuilderError::Unsupported {
            path: "mode",
            value: "live execution builder requires ExecutionMode::Venue",
        });
    }
    if spec.venue != Venue::Binance || spec.product != Product::UsdM {
        return Err(BuilderError::Unsupported {
            path: "venue/product",
            value: "Binance USD-M live execution only",
        });
    }
    if spec.environment != Some(ExecutionEnvironment::Live) {
        return Err(BuilderError::Unsupported {
            path: "environment",
            value: "live execution builder requires ExecutionEnvironment::Live",
        });
    }
    if spec.live_approval_ref.is_none() {
        return Err(BuilderError::Unsupported {
            path: "live_approval_ref",
            value: "live execution requires an explicit live_approval_ref",
        });
    }
    if instruments.is_empty() {
        return Err(BuilderError::Unsupported {
            path: "instruments",
            value: "live execution requires at least one instrument",
        });
    }
    if !compiled_capabilities().contains(Capability::BinanceUsdmLiveExecution) {
        return Err(BuilderError::FeatureUnavailable {
            capability: "Binance USD-M Live execution",
            required_feature: "binance-usdm-live-exec",
        });
    }

    #[cfg(feature = "binance-usdm-live-exec")]
    {
        let load_ids = instruments
            .iter()
            .map(|id| id.0.clone())
            .collect::<Vec<_>>();
        if load_ids
            .iter()
            .any(|instrument| !is_canonical_binance_usdm_instrument(instrument))
        {
            return Err(BuilderError::Unsupported {
                path: "instruments",
                value: "Binance USD-M requires canonical <BASE>USDT-PERP.BINANCE instrument IDs",
            });
        }
        let mut raw_symbols = Vec::with_capacity(load_ids.len());
        for value in &load_ids {
            NautilusInstrumentId::from_str(value).map_err(|_| BuilderError::InvalidInstrument {
                client_id: spec.id.0.clone(),
            })?;
            let symbol =
                value
                    .strip_suffix("-PERP.BINANCE")
                    .ok_or(BuilderError::InvalidInstrument {
                        client_id: spec.id.0.clone(),
                    })?;
            raw_symbols.push(symbol.to_owned());
        }

        let account_id =
            map_account_binding_to_nautilus_id(&spec.account_binding, ExecutionEnvironment::Live)?;
        let expected_oms_mode = spec.oms_mode.unwrap_or_default();
        let oms_type = Some(match expected_oms_mode {
            ExecutionOmsMode::Netting => OmsType::Netting,
            ExecutionOmsMode::Hedging => OmsType::Hedging,
        });
        let futures_leverages = spec.default_leverage.map(|leverage| {
            raw_symbols
                .iter()
                .map(|symbol| (symbol.clone(), leverage))
                .collect::<HashMap<_, _>>()
        });
        let futures_margin_types = spec.margin_mode.map(|margin_mode| {
            let binance_margin = match margin_mode {
                ExecutionMarginMode::Cross => BinanceMarginType::Cross,
                ExecutionMarginMode::Isolated => BinanceMarginType::Isolated,
            };
            raw_symbols
                .iter()
                .map(|symbol| (symbol.clone(), binance_margin))
                .collect::<HashMap<_, _>>()
        });
        let proxy_url_string = transport.proxy_url().map(|proxy| proxy.expose().to_owned());

        let config = BinanceExecutionClientConfig {
            account_id,
            product_type: BinanceProductType::UsdM,
            environment: BinanceEnvironment::Live,
            api_key: Some(SecretString::from(credentials.api_key().to_owned())),
            api_secret: Some(SecretString::from(credentials.api_secret().to_owned())),
            proxy_url: proxy_url_string.clone().map(SecretString::from),
            use_ws_trading: spec.effective_use_ws_trading(),
            instrument_provider: BinanceInstrumentProviderConfig {
                load_all: false,
                load_ids: Some(load_ids),
                ..Default::default()
            },
            oms_type,
            futures_leverages,
            futures_margin_types,
            treat_expired_as_canceled: true,
            recv_window_ms: 5_000,
            ..Default::default()
        };
        config
            .validate()
            .map_err(|_| BuilderError::InvalidAdapterConfig {
                client_id: spec.id.0.clone(),
                adapter: "binance live execution",
            })?;

        // Build a lazy post-connect hedge-mode verification probe (zero network I/O until connect).
        let probe_key = Zeroizing::new(credentials.api_key().to_owned());
        let probe_secret = Zeroizing::new(credentials.api_secret().to_owned());
        let probe_proxy = proxy_url_string;
        let position_mode_probe: crate::observed_client::PositionModeProbe = Arc::new(move || {
            let key = probe_key.as_str().to_owned();
            let secret = probe_secret.as_str().to_owned();
            let proxy = probe_proxy.clone();
            Box::pin(async move {
                let clock = nautilus_core::time::get_atomic_clock_realtime();
                let http_client =
                    nautilus_binance::futures::http::client::BinanceFuturesHttpClient::new(
                        BinanceProductType::UsdM,
                        BinanceEnvironment::Live,
                        clock,
                        Some(key),
                        Some(secret),
                        None,
                        Some(5_000),
                        None,
                        proxy,
                        true,
                    )
                    .map_err(|_| {
                        anyhow::anyhow!(
                            "failed to build read-only Binance Futures position-mode client"
                        )
                    })?;
                let response = http_client.query_hedge_mode().await.map_err(|_| {
                    anyhow::anyhow!(
                        "Binance Futures position-mode query failed during Live startup"
                    )
                })?;
                Ok(response.dual_side_position)
            })
        });

        Ok(BuiltVenueExecutionClient {
            client_id: spec.id.0.clone(),
            environment: ExecutionEnvironment::Live,
            factory: Box::new(BinanceExecutionClientFactory::new()),
            config: Box::new(config),
            position_mode_guard: Some((expected_oms_mode, position_mode_probe)),
        })
    }

    #[cfg(not(feature = "binance-usdm-live-exec"))]
    Err(BuilderError::FeatureUnavailable {
        capability: "Binance USD-M Live execution",
        required_feature: "binance-usdm-live-exec",
    })
}
