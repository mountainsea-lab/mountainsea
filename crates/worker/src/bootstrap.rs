#[cfg(feature = "paper-live-node")]
use crate::{
    WorkerRole,
    secrets::{
        PreflightCommandMetadata, RunFence, ScopedPolymarketSignatureType,
        ScopedPolymarketSignerType, SecretError, SecretProvider, TradingPreflight,
        WorkerAuthorizationContext, paper_secret_preflight, trading_secret_preflight,
    },
};
use mountainsea_core::RunSpec;
#[cfg(feature = "paper-live-node")]
use mountainsea_core::{SpecHash, Venue};
#[cfg(feature = "paper-live-node")]
use mountainsea_trading::{
    DataTransportOptions, LiveApprovalSnapshot, LiveDeploymentPolicy, LiveExecutionCredentials,
    LiveGateError, PaperNodeCoordinator, PaperNodeRegistrations, PaperOrchestrationError,
    PolymarketExecutionCredentials, PolymarketWalletSignatureType, PolymarketWalletSignerType,
    PreparedPaperRun, ShutdownConfig, VenueExecutionCredentials, evaluate_live_execution_gates,
    prepare_live_run_with_credentials, prepare_local_public_paper_run, prepare_paper_run,
    prepare_venue_paper_run,
};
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
impl From<PaperOrchestrationError> for LocalPaperPrepareError {
    fn from(error: PaperOrchestrationError) -> Self {
        match error {
            PaperOrchestrationError::UnsupportedProfile => Self::UnsupportedProfile,
            PaperOrchestrationError::CredentialsNotAllowed => Self::CredentialsNotAllowed,
            PaperOrchestrationError::UnsupportedStrategy
            | PaperOrchestrationError::FeatureUnavailable
            | PaperOrchestrationError::StaticValidationFailed => Self::StaticValidationFailed,
        }
    }
}

#[cfg(feature = "paper-live-node")]
pub struct LocalPaperBootstrap {
    prepared: PreparedPaperRun,
}

#[cfg(feature = "paper-live-node")]
impl LocalPaperBootstrap {
    pub fn spec(&self) -> &RunSpec {
        self.prepared.spec()
    }
    pub fn registrations(&self) -> &PaperNodeRegistrations {
        self.prepared.registrations()
    }
    pub fn into_registrations(self) -> PaperNodeRegistrations {
        self.prepared.into_registrations()
    }
    pub fn into_prepared(self) -> PreparedPaperRun {
        self.prepared
    }
    /// Builds a bounded Paper node coordinator exposing readiness and shutdown handles without
    /// starting the node yet.
    ///
    /// # Errors
    ///
    /// Returns an error if LiveNode construction or smoke strategy registration fails.
    pub fn into_coordinator(
        self,
        shutdown_config: ShutdownConfig,
    ) -> Result<PaperNodeCoordinator, LocalPaperPrepareError> {
        self.prepared
            .into_coordinator(shutdown_config)
            .map_err(LocalPaperPrepareError::from)
    }
}

#[cfg(feature = "paper-live-node")]
pub fn prepare_local_public_paper(
    spec: RunSpec,
) -> Result<LocalPaperBootstrap, LocalPaperPrepareError> {
    prepare_local_public_paper_with_transport(spec, &DataTransportOptions::new())
}

#[cfg(feature = "paper-live-node")]
pub fn prepare_local_public_paper_with_transport(
    spec: RunSpec,
    transport: &DataTransportOptions,
) -> Result<LocalPaperBootstrap, LocalPaperPrepareError> {
    let prepared = prepare_local_public_paper_run(spec, transport)?;
    Ok(LocalPaperBootstrap { prepared })
}

#[cfg(feature = "paper-live-node")]
pub struct PaperWorkerBootstrap {
    prepared: PreparedPaperRun,
    generation: u64,
    spec_hash: mountainsea_core::SpecHash,
    _preflight: crate::secrets::PaperPreflight,
}

#[cfg(feature = "paper-live-node")]
impl PaperWorkerBootstrap {
    pub fn spec(&self) -> &RunSpec {
        self.prepared.spec()
    }
    pub fn registrations(&self) -> &PaperNodeRegistrations {
        self.prepared.registrations()
    }

    pub fn into_registrations(self) -> PaperNodeRegistrations {
        self.prepared.into_registrations()
    }
    pub fn into_prepared(self) -> PreparedPaperRun {
        self.prepared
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
    let prepared = prepare_paper_run(spec, &DataTransportOptions::new())
        .map_err(|_| SecretError::StaticValidationFailed)?;
    Ok(PaperWorkerBootstrap {
        prepared,
        generation,
        spec_hash,
        _preflight: preflight,
    })
}

/// Prepared simulated-venue (`Testnet` or `Demo`) trading worker bootstrap holding resolved
/// worker-local secret leases and unbuilt Nautilus node registrations.
#[cfg(feature = "paper-live-node")]
pub struct VenuePaperWorkerBootstrap {
    prepared: PreparedPaperRun,
    generation: u64,
    spec_hash: SpecHash,
    _preflight: TradingPreflight,
}

#[cfg(feature = "paper-live-node")]
impl VenuePaperWorkerBootstrap {
    pub fn spec(&self) -> &RunSpec {
        self.prepared.spec()
    }

    pub fn registrations(&self) -> &PaperNodeRegistrations {
        self.prepared.registrations()
    }

    pub fn into_registrations(self) -> PaperNodeRegistrations {
        self.prepared.into_registrations()
    }

    pub fn into_prepared(self) -> PreparedPaperRun {
        self.prepared
    }

    pub fn role(&self) -> WorkerRole {
        WorkerRole::Trading
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn spec_hash(&self) -> SpecHash {
        self.spec_hash
    }
}

/// Runs secret preflight against `provider`, decodes the scoped venue API credential lease in
/// worker memory, and prepares unbuilt Binance USD-M simulated-venue (`Testnet` or `Demo`)
/// Nautilus node registrations. Never starts the node or allows Mainnet `Live` execution.
#[cfg(feature = "paper-live-node")]
#[allow(clippy::too_many_arguments)]
pub fn prepare_venue_paper_worker(
    spec: RunSpec,
    generation: u64,
    command_deadline: Instant,
    fence: RunFence,
    authorization: WorkerAuthorizationContext,
    provider: &dyn SecretProvider,
    transport: &DataTransportOptions,
) -> Result<VenuePaperWorkerBootstrap, SecretError> {
    if spec.trading_profile != mountainsea_core::TradingProfile::Paper
        || spec.execution.mode != mountainsea_core::ExecutionMode::Venue
        || !spec
            .execution
            .environment
            .is_some_and(mountainsea_core::ExecutionEnvironment::is_simulated_venue)
    {
        return Err(SecretError::PolicyViolation {
            path: "trading_profile",
            reason: "venue paper worker requires Paper + Venue (testnet or demo)",
        });
    }
    let spec_hash: SpecHash = mountainsea_core::config::canonical_spec_hash(&spec);
    let preflight = trading_secret_preflight(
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
    let lease = preflight
        .execution_credentials()?
        .ok_or(SecretError::ReferenceNotFound)?;
    let credentials = lease
        .with_credentials(|api_key, api_secret| VenueExecutionCredentials::new(api_key, api_secret))
        .map_err(|_| SecretError::InvalidProviderResponse)?;
    let spec = preflight.spec().clone();
    let prepared =
        prepare_venue_paper_run(spec, &credentials, transport).map_err(|err| match err {
            PaperOrchestrationError::FeatureUnavailable => SecretError::PolicyViolation {
                path: "clients.execution",
                reason: "binance-usdm-exec feature is not compiled into this worker binary",
            },
            _ => SecretError::StaticValidationFailed,
        })?;
    Ok(VenuePaperWorkerBootstrap {
        prepared,
        generation,
        spec_hash,
        _preflight: preflight,
    })
}

/// Fail-fast error returned while preparing a Mainnet Live worker (never echoes secret material).
#[cfg(feature = "paper-live-node")]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum LiveWorkerPrepareError {
    #[error(transparent)]
    Gate(#[from] LiveGateError),
    #[error(transparent)]
    Secret(#[from] SecretError),
}

/// Prepared Mainnet Live trading worker bootstrap holding resolved `live`-scoped secret leases
/// and unbuilt Nautilus node registrations (with mandatory post-connect position-mode guard).
#[cfg(feature = "paper-live-node")]
pub struct LiveWorkerBootstrap {
    prepared: PreparedPaperRun,
    generation: u64,
    spec_hash: SpecHash,
    _preflight: TradingPreflight,
}

#[cfg(feature = "paper-live-node")]
impl LiveWorkerBootstrap {
    pub fn spec(&self) -> &RunSpec {
        self.prepared.spec()
    }

    pub fn registrations(&self) -> &PaperNodeRegistrations {
        self.prepared.registrations()
    }

    pub fn into_registrations(self) -> PaperNodeRegistrations {
        self.prepared.into_registrations()
    }

    pub fn into_prepared(self) -> PreparedPaperRun {
        self.prepared
    }

    pub fn role(&self) -> WorkerRole {
        WorkerRole::Trading
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn spec_hash(&self) -> SpecHash {
        self.spec_hash
    }
}

/// Evaluates all four Mainnet Live safety gates BEFORE touching any secret provider, then executes
/// `live`-scoped secret preflight and prepares unbuilt Mainnet Live node registrations (Binance
/// USD-M with mandatory post-connect position-mode guard, or Polymarket CLOB with explicit wallet
/// + L2 credentials). Never starts the node.
#[cfg(feature = "paper-live-node")]
#[allow(clippy::too_many_arguments)]
pub fn prepare_live_worker(
    spec: RunSpec,
    generation: u64,
    approval: Option<&LiveApprovalSnapshot>,
    now_unix_ms: u64,
    policy: &LiveDeploymentPolicy,
    command_deadline: Instant,
    fence: RunFence,
    authorization: WorkerAuthorizationContext,
    provider: &dyn SecretProvider,
    transport: &DataTransportOptions,
) -> Result<LiveWorkerBootstrap, LiveWorkerPrepareError> {
    // Evaluate all 4 Live gates BEFORE resolving any secret lease or building clients.
    let spec_hash =
        evaluate_live_execution_gates(&spec, generation, approval, now_unix_ms, policy)?;
    let preflight = trading_secret_preflight(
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
    let credentials = match preflight.spec().execution.venue {
        Venue::Binance => {
            let lease = preflight
                .execution_credentials()?
                .ok_or(SecretError::ReferenceNotFound)?;
            let binance = lease
                .with_credentials(|api_key, api_secret| {
                    VenueExecutionCredentials::new(api_key, api_secret)
                })
                .map_err(|_| SecretError::InvalidProviderResponse)?;
            LiveExecutionCredentials::Binance(binance)
        }
        Venue::Polymarket => {
            let lease = preflight
                .polymarket_execution_credentials()?
                .ok_or(SecretError::ReferenceNotFound)?;
            let polymarket = lease
                .with_credentials(
                    |private_key,
                     api_key,
                     api_secret,
                     passphrase,
                     funder,
                     signature_type,
                     signer_type| {
                        let mapped_sig = match signature_type {
                            ScopedPolymarketSignatureType::Eoa => {
                                PolymarketWalletSignatureType::Eoa
                            }
                            ScopedPolymarketSignatureType::PolyProxy => {
                                PolymarketWalletSignatureType::PolyProxy
                            }
                            ScopedPolymarketSignatureType::PolyGnosisSafe => {
                                PolymarketWalletSignatureType::PolyGnosisSafe
                            }
                            ScopedPolymarketSignatureType::Poly1271 => {
                                PolymarketWalletSignatureType::Poly1271
                            }
                        };
                        let mapped_signer = match signer_type {
                            ScopedPolymarketSignerType::Owner => PolymarketWalletSignerType::Owner,
                            ScopedPolymarketSignerType::Session => {
                                PolymarketWalletSignerType::Session
                            }
                        };
                        PolymarketExecutionCredentials::new(
                            private_key,
                            api_key,
                            api_secret,
                            passphrase,
                            funder.map(str::to_owned),
                            mapped_sig,
                            mapped_signer,
                        )
                    },
                )
                .map_err(|_| SecretError::InvalidProviderResponse)?;
            LiveExecutionCredentials::Polymarket(polymarket)
        }
    };
    let spec = preflight.spec().clone();
    let prepared = prepare_live_run_with_credentials(
        spec,
        generation,
        approval,
        now_unix_ms,
        policy,
        &credentials,
        transport,
    )?;
    Ok(LiveWorkerBootstrap {
        prepared,
        generation,
        spec_hash,
        _preflight: preflight,
    })
}
