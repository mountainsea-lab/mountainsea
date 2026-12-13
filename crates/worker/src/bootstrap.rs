use crate::{
    WorkerRole,
    secrets::{
        PreflightCommandMetadata, RunFence, SecretError, SecretProvider,
        WorkerAuthorizationContext, paper_secret_preflight,
    },
};
use mountainsea_core::{RunSpec, SpecHash};
use mountainsea_nautilus::{PaperNodeRegistrations, assemble_paper_node, build_paper_clients};
use std::time::Instant;

pub struct PaperWorkerBootstrap {
    spec: RunSpec,
    generation: u64,
    spec_hash: mountainsea_core::SpecHash,
    registrations: PaperNodeRegistrations,
    _preflight: crate::secrets::PaperPreflight,
}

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
