//! Pure, local mappings from validated domain client specs to Nautilus config/factory pairs.
#[cfg(feature = "binance-usdm-data")]
use std::str::FromStr;

#[cfg(feature = "binance-usdm-data")]
use mountainsea_core::is_canonical_binance_usdm_instrument;
use mountainsea_core::{
    BarInterval, DataClientSpec, DataEnvironment, DataSubscription, ExecutionMode, ExecutionSpec,
    MarketDataProfile, Product, Venue,
};
use nautilus_common::factories::{
    ClientConfig, DataClientFactory, SimulatedExecutionClientFactory,
};
use nautilus_execution::matching_engine::config::OrderPriorityResetPolicy;
use nautilus_execution::models::fee::{FeeModelAny, MakerTakerFeeModel};
use nautilus_model::{
    data::{BarSpecification, BarType},
    enums::{AccountType, AggregationSource, BarAggregation, OmsType, PriceType},
    identifiers::{AccountId, InstrumentId as NautilusInstrumentId, Venue as NautilusVenue},
    types::{Currency, Money},
};
use rust_decimal::Decimal;

use crate::{BuilderError, Capability, compiled_capabilities};

#[cfg(feature = "binance-usdm-data")]
use nautilus_binance::{
    common::enums::{BinanceEnvironment, BinanceProductType},
    config::{BinanceDataClientConfig, BinanceInstrumentProviderConfig},
    factories::BinanceDataClientFactory,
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

    #[cfg(feature = "binance-usdm-data")]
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

    #[cfg(feature = "binance-usdm-data")]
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

/// Constructs a Binance USD-M public data client config with explicit worker-deployment transport
/// options (such as an HTTP/HTTPS `CONNECT` proxy) without starting a client or touching the network.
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
    if spec.venue != Venue::Binance {
        return Err(BuilderError::Unsupported {
            path: "venue",
            value: "unsupported venue",
        });
    }
    if spec.product != Product::UsdM {
        return Err(BuilderError::Unsupported {
            path: "product",
            value: "unsupported product",
        });
    }
    if spec.environment != DataEnvironment::Live {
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
            value: "TASK4 supports anonymous public stream only",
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
        let config = BinanceDataClientConfig {
            product_type: BinanceProductType::UsdM,
            environment: BinanceEnvironment::Live,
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
    if spec.venue != Venue::Binance || spec.product != Product::UsdM {
        return Err(BuilderError::Unsupported {
            path: "venue/product",
            value: "TASK4 supports Binance USD-M Paper",
        });
    }
    if spec.account_binding.0 != "paper:btc" {
        return Err(BuilderError::Unsupported {
            path: "account_binding",
            value: "no approved Paper account mapping exists",
        });
    }

    // AccountBinding is a logical reference. The reviewed V1 binding maps explicitly to a stable
    // Sandbox account ID; it is never parsed as a Nautilus AccountId or treated as a credential.
    let account_id = AccountId::from("BINANCE-PAPER");
    let usdt = Currency::USDT();
    let config = SandboxExecutionClientConfig {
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
