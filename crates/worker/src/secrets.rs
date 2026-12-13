//! Worker-local secret port. Opaque references cross process boundaries; material does not.

use std::time::Instant;

use mountainsea_core::{
    ClientId, MarketDataProfile, Product, RunId, RunSpec, SecretRef, SpecHash, TradingProfile,
    Venue,
};
use thiserror::Error;
use zeroize::Zeroizing;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SecretPurpose {
    MarketData { venue: Venue, product: Product },
}

#[derive(Clone, PartialEq, Eq)]
pub struct OpaqueAuthorizationRef(String);

impl OpaqueAuthorizationRef {
    #[must_use]
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }
}

impl std::fmt::Debug for OpaqueAuthorizationRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OpaqueAuthorizationRef([REDACTED])")
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkerAuthorizationContext {
    pub run_id: RunId,
    pub profile: TradingProfile,
    pub deadline: Instant,
    pub client_authorizations: Vec<ClientAuthorization>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct ClientAuthorization {
    pub client_id: ClientId,
    pub authorization_ref: OpaqueAuthorizationRef,
}

impl std::fmt::Debug for ClientAuthorization {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientAuthorization")
            .field("client_id", &self.client_id)
            .field("authorization_ref", &"[REDACTED]")
            .finish()
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct SecretRequest {
    pub run_id: RunId,
    pub client_id: ClientId,
    pub reference: SecretRef,
    pub purpose: SecretPurpose,
    pub profile: TradingProfile,
    pub deadline: Instant,
    pub authorization_ref: OpaqueAuthorizationRef,
}

impl std::fmt::Debug for SecretRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SecretRequest")
            .field("run_id", &self.run_id)
            .field("client_id", &self.client_id)
            .field("reference", &"[REDACTED]")
            .field("purpose", &self.purpose)
            .field("profile", &self.profile)
            .field("deadline", &self.deadline)
            .field("authorization_ref", &self.authorization_ref)
            .finish()
    }
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum SecretError {
    #[error("secret authorization denied")]
    AuthorizationDenied,
    #[error("secret reference not found")]
    ReferenceNotFound,
    #[error("secret scope does not match request")]
    ScopeMismatch,
    #[error("secret provider unavailable (retryable: {retryable})")]
    ProviderUnavailable { retryable: bool },
    #[error("secret resolution deadline exceeded")]
    DeadlineExceeded,
    #[error("secret lease expired")]
    LeaseExpired,
    #[error("secret provider returned an invalid response")]
    InvalidProviderResponse,
    #[error("worker command generation is stale")]
    StaleGeneration,
    #[error("worker command protocol version is unsupported")]
    UnsupportedProtocolVersion,
    #[error("worker command has expired")]
    CommandExpired,
    #[error("worker command spec hash does not match current fence")]
    SpecHashMismatch,
    #[error("Paper run static validation failed")]
    StaticValidationFailed,
    #[error("secret request violates Paper policy at {path}: {reason}")]
    PolicyViolation {
        path: &'static str,
        reason: &'static str,
    },
}

/// Lease material is worker-process memory only, redacted in diagnostics and zeroized on drop.
/// It deliberately implements neither Clone nor Serialize nor Debug.
pub struct SecretLease {
    material: Zeroizing<Vec<u8>>,
    expires_at: Instant,
}

impl std::fmt::Display for SecretLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SecretLease([REDACTED])")
    }
}

impl SecretLease {
    #[must_use]
    pub fn new(material: Vec<u8>, expires_at: Instant) -> Self {
        Self {
            material: Zeroizing::new(material),
            expires_at,
        }
    }

    #[must_use]
    pub const fn expires_at(&self) -> Instant {
        self.expires_at
    }

    #[must_use]
    pub fn is_valid_at(&self, now: Instant) -> bool {
        self.expires_at > now && !self.material.is_empty()
    }

    pub fn with_secret<T>(&self, consume: impl FnOnce(&[u8]) -> T) -> T {
        consume(self.material.as_slice())
    }
}

pub trait SecretProvider: Send + Sync {
    fn resolve(&self, request: SecretRequest) -> Result<SecretLease, SecretError>;
}

pub fn required_secret_requests(
    spec: &RunSpec,
    authorization: &WorkerAuthorizationContext,
) -> Result<Vec<SecretRequest>, SecretError> {
    if spec.kind != mountainsea_core::RunKind::Trading
        || spec.trading_profile != TradingProfile::Paper
        || spec.execution.mode != mountainsea_core::ExecutionMode::Sandbox
        || authorization.profile != TradingProfile::Paper
        || authorization.run_id != spec.run_id
    {
        return Err(SecretError::PolicyViolation {
            path: "trading_profile",
            reason: "secret requests are limited to matching Paper Sandbox runs",
        });
    }
    let mut requests = Vec::new();
    for client in &spec.data_clients {
        match (client.market_data_profile, &client.credential_ref) {
            (MarketDataProfile::PublicStream, None) => {}
            (MarketDataProfile::PublicStream, Some(_)) => {
                return Err(SecretError::PolicyViolation {
                    path: "clients.data.credential_ref",
                    reason: "public stream does not accept a credential reference",
                });
            }
            (MarketDataProfile::AuthenticatedStream, None) => {
                return Err(SecretError::PolicyViolation {
                    path: "clients.data.credential_ref",
                    reason: "authenticated stream requires a credential reference",
                });
            }
            (MarketDataProfile::AuthenticatedStream, Some(reference)) => {
                if authorization.deadline <= Instant::now() {
                    return Err(SecretError::DeadlineExceeded);
                }
                let authorization_ref = authorization
                    .client_authorizations
                    .iter()
                    .find(|entry| entry.client_id == client.id)
                    .map(|entry| entry.authorization_ref.clone())
                    .ok_or(SecretError::AuthorizationDenied)?;
                requests.push(SecretRequest {
                    run_id: spec.run_id.clone(),
                    client_id: client.id.clone(),
                    reference: reference.clone(),
                    purpose: SecretPurpose::MarketData {
                        venue: client.venue,
                        product: client.product,
                    },
                    profile: TradingProfile::Paper,
                    deadline: authorization.deadline,
                    authorization_ref,
                });
            }
        }
    }
    Ok(requests)
}

pub fn resolve_required_secrets(
    provider: &dyn SecretProvider,
    requests: Vec<SecretRequest>,
) -> Result<Vec<(ClientId, SecretLease)>, SecretError> {
    let mut leases = Vec::with_capacity(requests.len());
    for request in requests {
        if request.deadline <= Instant::now() {
            return Err(SecretError::DeadlineExceeded);
        }
        let client_id = request.client_id.clone();
        let request_deadline = request.deadline;
        let lease = provider.resolve(request)?;
        if !lease.is_valid_at(Instant::now()) {
            return Err(SecretError::LeaseExpired);
        }
        if lease.expires_at() > request_deadline {
            return Err(SecretError::InvalidProviderResponse);
        }
        leases.push((client_id, lease));
    }
    Ok(leases)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RunFence {
    pub generation: u64,
    pub spec_hash: SpecHash,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PreflightCommandMetadata {
    pub protocol_version: u16,
    pub deadline: Instant,
    pub generation: u64,
    pub spec_hash: SpecHash,
}

pub struct PaperPreflight {
    spec: RunSpec,
    spec_hash: SpecHash,
    leases: Vec<(ClientId, SecretLease)>,
}

impl PaperPreflight {
    #[must_use]
    pub fn spec(&self) -> &RunSpec {
        &self.spec
    }

    #[must_use]
    pub fn spec_hash(&self) -> SpecHash {
        self.spec_hash
    }

    #[must_use]
    pub fn lease_count(&self) -> usize {
        self.leases.len()
    }
}

pub fn paper_secret_preflight(
    spec: RunSpec,
    command: PreflightCommandMetadata,
    current_fence: RunFence,
    authorization: WorkerAuthorizationContext,
    provider: &dyn SecretProvider,
) -> Result<PaperPreflight, SecretError> {
    if command.protocol_version != 1 {
        return Err(SecretError::UnsupportedProtocolVersion);
    }
    if command.deadline <= Instant::now() {
        return Err(SecretError::CommandExpired);
    }
    if authorization.deadline <= Instant::now() {
        return Err(SecretError::DeadlineExceeded);
    }
    if command.generation != current_fence.generation {
        return Err(SecretError::StaleGeneration);
    }
    if command.spec_hash != current_fence.spec_hash
        || mountainsea_core::config::canonical_spec_hash(&spec) != command.spec_hash
    {
        return Err(SecretError::SpecHashMismatch);
    }
    if spec.trading_profile != TradingProfile::Paper
        || spec.execution.mode != mountainsea_core::ExecutionMode::Sandbox
    {
        return Err(SecretError::PolicyViolation {
            path: "trading_profile",
            reason: "preflight supports Paper Sandbox only",
        });
    }
    mountainsea_core::config::validate_static(&spec)
        .map_err(|_| SecretError::StaticValidationFailed)?;
    let requests = required_secret_requests(&spec, &authorization)?;
    let leases = resolve_required_secrets(provider, requests)?;
    if leases
        .iter()
        .any(|(_, lease)| !lease.is_valid_at(Instant::now()))
    {
        return Err(SecretError::LeaseExpired);
    }
    Ok(PaperPreflight {
        spec,
        spec_hash: command.spec_hash,
        leases,
    })
}
