//! Pure, local mappings from validated domain client specs to Nautilus config/factory pairs.
#[cfg(feature = "binance-usdm-data")]
use std::str::FromStr;

use mountainsea_core::{
    DataClientSpec, DataEnvironment, DataSubscription, ExecutionMode, ExecutionSpec,
    MarketDataProfile, Product, Venue,
};
use nautilus_common::factories::{
    ClientConfig, DataClientFactory, SimulatedExecutionClientFactory,
};
use nautilus_execution::matching_engine::config::OrderPriorityResetPolicy;
use nautilus_execution::models::fee::{FeeModelAny, MakerTakerFeeModel};
#[cfg(feature = "binance-usdm-data")]
use nautilus_model::identifiers::InstrumentId as NautilusInstrumentId;
use nautilus_model::{
    enums::{AccountType, OmsType},
    identifiers::{AccountId, Venue as NautilusVenue},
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

/// Constructs a Binance USD-M public data client config without starting a client or using a network.
///
/// # Errors
///
/// Returns an error if the requested route is unsupported, the canonical instrument is invalid,
/// the required feature is absent, or the Nautilus config fails local validation.
#[allow(clippy::needless_return)]
pub fn build_data_client(spec: &DataClientSpec) -> Result<BuiltDataClient, BuilderError> {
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
            .any(|instrument| instrument != "BTCUSDT-PERP.BINANCE")
        {
            return Err(BuilderError::Unsupported {
                path: "instruments",
                value: "TASK4 supports only the canonical BTC USD-M fixture",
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
    let usd = Currency::USD();
    let config = SandboxExecutionClientConfig {
        account_id,
        venue: NautilusVenue::new("BINANCE"),
        starting_balances: vec![Money::new(10_000.0, usd)],
        base_currency: Some(usd),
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
