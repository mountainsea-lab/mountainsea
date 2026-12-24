//! Compile-time capabilities exposed by the builders in this crate.
use mountainsea_core::{DataEnvironment, ExecutionMode, Product, Venue};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Capability {
    BinanceUsdmPublicData,
    /// Polymarket public Gamma/CLOB market data (`polymarket-data` feature).
    PolymarketPublicData,
    SandboxExecution,
    BacktestEngine,
    ParquetCatalog,
    /// Reserved for Binance USD-M Testnet/Demo venue execution (`binance-usdm-exec` feature).
    BinanceUsdmTestnetDemoExecution,
    /// Reserved for Binance USD-M Mainnet Live execution (`binance-usdm-live-exec` feature).
    BinanceUsdmLiveExecution,
    /// Reserved for Polymarket Mainnet Live execution (`polymarket-live-exec` feature).
    PolymarketLiveExecution,
    /// Legacy umbrella marker kept for explicit reporting that live venue execution is not enabled.
    BinanceVenueExecution,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CapabilityInfo {
    pub capability: Capability,
    pub venue: Option<Venue>,
    pub product: Option<Product>,
    pub data_environment: Option<DataEnvironment>,
    pub execution_mode: Option<ExecutionMode>,
    pub required_feature: Option<&'static str>,
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct CapabilitySet {
    entries: Vec<CapabilityInfo>,
}

impl CapabilitySet {
    pub(crate) fn new(entries: Vec<CapabilityInfo>) -> Self {
        Self { entries }
    }

    #[must_use]
    pub fn entries(&self) -> &[CapabilityInfo] {
        &self.entries
    }

    #[must_use]
    pub fn contains(&self, capability: Capability) -> bool {
        self.entries
            .iter()
            .any(|entry| entry.capability == capability)
    }
}

/// Reports the capabilities implemented and compiled by MountainSea builders.
/// The upstream Binance crate includes execution code even though this crate provides no live
/// execution builder, so upstream linked code is deliberately not reported as a capability.
#[must_use]
pub fn compiled_capabilities() -> CapabilitySet {
    // The base Sandbox capability is backed by an unconditional typed builder in `builders`.
    let entries = vec![CapabilityInfo {
        capability: Capability::SandboxExecution,
        venue: None,
        product: None,
        data_environment: None,
        execution_mode: Some(ExecutionMode::Sandbox),
        required_feature: None,
    }];

    // Keep this cfg aligned with the Binance factory/config mapping cfg in `builders`.
    #[cfg(feature = "binance-usdm-data")]
    let entries = {
        let mut entries = entries;
        entries.push(CapabilityInfo {
            capability: Capability::BinanceUsdmPublicData,
            venue: Some(Venue::Binance),
            product: Some(Product::UsdM),
            data_environment: Some(DataEnvironment::Live),
            execution_mode: None,
            required_feature: Some("binance-usdm-data"),
        });
        entries
    };

    #[cfg(feature = "polymarket-data")]
    let entries = {
        let mut entries = entries;
        entries.push(CapabilityInfo {
            capability: Capability::PolymarketPublicData,
            venue: Some(Venue::Polymarket),
            product: Some(Product::Prediction),
            data_environment: Some(DataEnvironment::Live),
            execution_mode: None,
            required_feature: Some("polymarket-data"),
        });
        entries
    };

    #[cfg(feature = "binance-usdm-exec")]
    let entries = {
        let mut entries = entries;
        entries.push(CapabilityInfo {
            capability: Capability::BinanceUsdmTestnetDemoExecution,
            venue: Some(Venue::Binance),
            product: Some(Product::UsdM),
            data_environment: None,
            execution_mode: Some(ExecutionMode::Venue),
            required_feature: Some("binance-usdm-exec"),
        });
        entries
    };

    #[cfg(feature = "binance-usdm-live-exec")]
    let entries = {
        let mut entries = entries;
        entries.push(CapabilityInfo {
            capability: Capability::BinanceUsdmLiveExecution,
            venue: Some(Venue::Binance),
            product: Some(Product::UsdM),
            data_environment: Some(DataEnvironment::Live),
            execution_mode: Some(ExecutionMode::Venue),
            required_feature: Some("binance-usdm-live-exec"),
        });
        entries
    };

    #[cfg(feature = "polymarket-live-exec")]
    let entries = {
        let mut entries = entries;
        entries.push(CapabilityInfo {
            capability: Capability::PolymarketLiveExecution,
            venue: Some(Venue::Polymarket),
            product: Some(Product::Prediction),
            data_environment: Some(DataEnvironment::Live),
            execution_mode: Some(ExecutionMode::Venue),
            required_feature: Some("polymarket-live-exec"),
        });
        entries
    };

    #[cfg(feature = "backtest-engine")]
    let entries = {
        let mut entries = entries;
        entries.push(CapabilityInfo {
            capability: Capability::BacktestEngine,
            venue: Some(Venue::Binance),
            product: Some(Product::UsdM),
            data_environment: None,
            execution_mode: None,
            required_feature: Some("backtest-engine"),
        });
        entries
    };

    #[cfg(feature = "parquet-catalog")]
    let entries = {
        let mut entries = entries;
        entries.push(CapabilityInfo {
            capability: Capability::ParquetCatalog,
            venue: Some(Venue::Binance),
            product: Some(Product::UsdM),
            data_environment: None,
            execution_mode: None,
            required_feature: Some("parquet-catalog"),
        });
        entries
    };

    CapabilitySet::new(entries)
}
