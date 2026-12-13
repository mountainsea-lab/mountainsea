#[cfg(feature = "paper-live-node")]
use crate::{
    WorkerRole,
    secrets::{
        PreflightCommandMetadata, RunFence, SecretError, SecretProvider,
        WorkerAuthorizationContext, paper_secret_preflight,
    },
};
use mountainsea_core::RunSpec;
#[cfg(feature = "paper-live-node")]
use mountainsea_core::SpecHash;
#[cfg(feature = "paper-live-node")]
use mountainsea_nautilus::{PaperNodeRegistrations, assemble_paper_node, build_paper_clients};
use std::time::Instant;

#[cfg(feature = "paper-live-node")]
/// Offline local Paper preparation; it never resolves secrets or starts clients.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum LocalPaperPrepareError {
    #[error("local Paper run requires a Paper Sandbox trading profile")]
    UnsupportedProfile,
    #[error("local public Paper run does not accept credential references")]
    CredentialsNotAllowed,
    #[error("Paper node configuration failed static validation")]
    StaticValidationFailed,
}

#[cfg(feature = "paper-live-node")]
pub struct LocalPaperBootstrap {
    spec: RunSpec,
    registrations: PaperNodeRegistrations,
}

#[cfg(feature = "paper-live-node")]
impl LocalPaperBootstrap {
    pub fn spec(&self) -> &RunSpec {
        &self.spec
    }
    pub fn registrations(&self) -> &PaperNodeRegistrations {
        &self.registrations
    }
    pub fn into_registrations(self) -> PaperNodeRegistrations {
        self.registrations
    }
}

#[cfg(feature = "paper-live-node")]
pub fn prepare_local_public_paper(
    spec: RunSpec,
) -> Result<LocalPaperBootstrap, LocalPaperPrepareError> {
    if spec.kind != mountainsea_core::RunKind::Trading
        || spec.trading_profile != mountainsea_core::TradingProfile::Paper
        || spec.execution.mode != mountainsea_core::ExecutionMode::Sandbox
    {
        return Err(LocalPaperPrepareError::UnsupportedProfile);
    }
    if spec.data_clients.iter().any(|client| {
        client.venue != mountainsea_core::Venue::Binance
            || client.product != mountainsea_core::Product::UsdM
            || client.environment != mountainsea_core::DataEnvironment::Live
            || client.market_data_profile != mountainsea_core::MarketDataProfile::PublicStream
            || client.credential_ref.is_some()
    }) {
        return Err(LocalPaperPrepareError::CredentialsNotAllowed);
    }
    if spec.strategy.key != "smoke.exec-tester" || spec.strategy.version != "1.0.0" {
        return Err(LocalPaperPrepareError::StaticValidationFailed);
    }
    let clients =
        build_paper_clients(&spec).map_err(|_| LocalPaperPrepareError::StaticValidationFailed)?;
    let registrations =
        assemble_paper_node(clients).map_err(|_| LocalPaperPrepareError::StaticValidationFailed)?;
    Ok(LocalPaperBootstrap {
        spec,
        registrations,
    })
}

#[cfg(feature = "paper-live-node")]
pub struct PaperWorkerBootstrap {
    spec: RunSpec,
    generation: u64,
    spec_hash: mountainsea_core::SpecHash,
    registrations: PaperNodeRegistrations,
    _preflight: crate::secrets::PaperPreflight,
}

#[cfg(feature = "paper-live-node")]
impl PaperWorkerBootstrap {
    pub fn spec(&self) -> &RunSpec {
        &self.spec
    }
    pub fn registrations(&self) -> &PaperNodeRegistrations {
        &self.registrations
    }

    pub fn into_registrations(self) -> PaperNodeRegistrations {
        self.registrations
    }
    pub fn role(&self) -> WorkerRole {
        WorkerRole::Trading
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn spec_hash(&self) -> mountainsea_core::SpecHash {
        self.spec_hash
    }
}

#[cfg(feature = "paper-live-node")]
pub fn prepare_paper_worker(
    spec: RunSpec,
    generation: u64,
    command_deadline: Instant,
    fence: RunFence,
    authorization: WorkerAuthorizationContext,
    provider: &dyn SecretProvider,
) -> Result<PaperWorkerBootstrap, SecretError> {
    let spec_hash: SpecHash = mountainsea_core::config::canonical_spec_hash(&spec);
    let preflight = paper_secret_preflight(
        spec,
        PreflightCommandMetadata {
            protocol_version: 1,
            deadline: command_deadline,
            generation,
            spec_hash,
        },
        fence,
        authorization,
        provider,
    )?;
    let spec = preflight.spec().clone();
    let clients = build_paper_clients(&spec).map_err(|_| SecretError::StaticValidationFailed)?;
    let registrations =
        assemble_paper_node(clients).map_err(|_| SecretError::StaticValidationFailed)?;
    Ok(PaperWorkerBootstrap {
        spec,
        generation,
        spec_hash,
        registrations,
        _preflight: preflight,
    })
}
