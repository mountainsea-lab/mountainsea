//! Nautilus boundary: feature-gated static builders and typed config mappings.

use mountainsea_core::TradingProfile;

mod builders;
mod capabilities;

pub use builders::{
    BuiltDataClient, BuiltSimulatedExecutionClient, build_data_client, build_paper_execution_client,
};
pub use capabilities::{Capability, CapabilityInfo, CapabilitySet, compiled_capabilities};

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum BuilderError {
    #[error("capability {capability} is not compiled; enable feature {required_feature}")]
    FeatureUnavailable {
        capability: &'static str,
        required_feature: &'static str,
    },
    #[error("unsupported client configuration at {path}: {value}")]
    Unsupported {
        path: &'static str,
        value: &'static str,
    },
    #[error("invalid canonical instrument ID for client {client_id}")]
    InvalidInstrument { client_id: String },
    #[error("invalid {adapter} config for client {client_id}")]
    InvalidAdapterConfig {
        client_id: String,
        adapter: &'static str,
    },
}

#[cfg(test)]
mod tests;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RuntimeSelection {
    pub profile: TradingProfile,
}

impl RuntimeSelection {
    #[must_use]
    pub const fn profile(self) -> TradingProfile {
        self.profile
    }
}
