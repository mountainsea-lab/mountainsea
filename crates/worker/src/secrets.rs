//! Worker-local secret port. Opaque references cross process boundaries; material does not.

use std::{
    collections::BTreeMap,
    fs,
    io::Read as _,
    path::Path,
    time::{Duration, Instant},
};

use mountainsea_core::{
    AccountBinding, ClientId, DataEnvironment, ExecutionEnvironment, ExecutionMode,
    MarketDataProfile, Product, RunId, RunKind, RunSpec, SecretRef, SpecHash, TradingProfile,
    Venue,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use zeroize::Zeroizing;

/// Upper bound for deploy-local secret mapping files (256 KiB).
pub const MAX_SECRETS_FILE_BYTES: u64 = 256 * 1024;
/// Supported schema version for [`ScopedFileSecretProvider`] mapping files.
pub const SCOPED_SECRETS_SCHEMA_VERSION_V1: u32 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SecretPurpose {
    MarketData {
        venue: Venue,
        product: Product,
        environment: DataEnvironment,
    },
    Execution {
        venue: Venue,
        product: Product,
        environment: ExecutionEnvironment,
    },
}

/// Detected signing format of a venue API secret without exposing secret bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApiKeyKind {
    HmacSha256,
    Ed25519Pem,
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
    pub account_binding: Option<AccountBinding>,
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
            .field("account_binding", &self.account_binding)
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
    #[error("trading run static validation failed")]
    StaticValidationFailed,
    #[error("secret request violates policy at {path}: {reason}")]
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

/// Structured venue API key/secret lease kept strictly in worker memory and zeroized on drop.
///
/// Deliberately implements neither `Clone` nor `Serialize`; both `Debug` and `Display` redact
/// all credential material.
pub struct VenueApiCredentialLease {
    api_key: Zeroizing<String>,
    api_secret: Zeroizing<String>,
    key_kind: ApiKeyKind,
    expires_at: Instant,
}

impl std::fmt::Debug for VenueApiCredentialLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VenueApiCredentialLease")
            .field("api_key", &"[REDACTED]")
            .field("api_secret", &"[REDACTED]")
            .field("key_kind", &self.key_kind)
            .finish()
    }
}

impl std::fmt::Display for VenueApiCredentialLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("VenueApiCredentialLease([REDACTED])")
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct VenueCredentialPayload {
    api_key: String,
    api_secret: String,
}

impl VenueApiCredentialLease {
    /// Decodes a structured `(api_key, api_secret)` lease from a raw [`SecretLease`].
    pub fn from_secret_lease(lease: &SecretLease) -> Result<Self, SecretError> {
        if !lease.is_valid_at(Instant::now()) {
            return Err(SecretError::LeaseExpired);
        }
        let parsed = lease.with_secret(|bytes| {
            serde_json::from_slice::<VenueCredentialPayload>(bytes)
                .map_err(|_| SecretError::InvalidProviderResponse)
        })?;
        let api_key = Zeroizing::new(parsed.api_key);
        let api_secret = Zeroizing::new(parsed.api_secret);
        validate_api_key_str(api_key.as_str())?;
        let key_kind = detect_api_key_kind(api_secret.as_str())?;
        Ok(Self {
            api_key,
            api_secret,
            key_kind,
            expires_at: lease.expires_at(),
        })
    }

    #[must_use]
    pub const fn key_kind(&self) -> ApiKeyKind {
        self.key_kind
    }

    #[must_use]
    pub const fn expires_at(&self) -> Instant {
        self.expires_at
    }

    #[must_use]
    pub fn is_valid_at(&self, now: Instant) -> bool {
        self.expires_at > now && !self.api_key.is_empty() && !self.api_secret.is_empty()
    }

    /// Passes borrowed `(api_key, api_secret)` slices into a short-lived consumer (such as a
    /// Nautilus config builder) without exposing ownership or cloning plaintext unnecessarily.
    pub fn with_credentials<T>(&self, consume: impl FnOnce(&str, &str) -> T) -> T {
        consume(self.api_key.as_str(), self.api_secret.as_str())
    }
}

pub trait SecretProvider: Send + Sync {
    fn resolve(&self, request: SecretRequest) -> Result<SecretLease, SecretError>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ScopedEntryPurpose {
    Execution,
    MarketData,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ScopedEnvironment {
    Testnet,
    Demo,
    Live,
}

impl ScopedEnvironment {
    fn parse(raw: &str) -> Option<Self> {
        match raw {
            "testnet" => Some(Self::Testnet),
            "demo" => Some(Self::Demo),
            "live" => Some(Self::Live),
            _ => None,
        }
    }

    const fn matches_data_env(self, env: DataEnvironment) -> bool {
        matches!(
            (self, env),
            (Self::Testnet, DataEnvironment::Testnet)
                | (Self::Demo, DataEnvironment::Demo)
                | (Self::Live, DataEnvironment::Live)
        )
    }

    const fn matches_exec_env(self, env: ExecutionEnvironment) -> bool {
        matches!(
            (self, env),
            (Self::Testnet, ExecutionEnvironment::Testnet)
                | (Self::Demo, ExecutionEnvironment::Demo)
                | (Self::Live, ExecutionEnvironment::Live)
        )
    }
}

struct ScopedSecretEntry {
    api_key: Zeroizing<String>,
    api_secret: Zeroizing<String>,
    allowed_profile: TradingProfile,
    allowed_environment: ScopedEnvironment,
    allowed_account_binding: Option<AccountBinding>,
    allowed_venue: Venue,
    allowed_product: Product,
    allowed_purpose: ScopedEntryPurpose,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ScopedSecretsFileV1 {
    schema_version: u32,
    secrets: BTreeMap<String, ScopedSecretEntryFileV1>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ScopedSecretEntryFileV1 {
    api_key: String,
    api_secret: String,
    allowed_profile: String,
    allowed_environment: String,
    #[serde(default)]
    allowed_account_binding: Option<String>,
    #[serde(default = "default_binance_venue")]
    allowed_venue: String,
    #[serde(default = "default_usdm_product")]
    allowed_product: String,
    #[serde(default = "default_execution_purpose")]
    allowed_purpose: String,
}

fn default_binance_venue() -> String {
    "binance".to_owned()
}

fn default_usdm_product() -> String {
    "usd_m".to_owned()
}

fn default_execution_purpose() -> String {
    "execution".to_owned()
}

/// Deployment-local read-only secret mapping provider backed by a permission-checked TOML file.
///
/// Every entry binds an opaque [`SecretRef`] to an explicit `(allowed_profile, allowed_environment,
/// allowed_account_binding, allowed_venue, allowed_product, allowed_purpose)` tuple, preventing
/// cross-environment credential leakage (e.g. a Paper/Testnet run resolving a Live key).
pub struct ScopedFileSecretProvider {
    entries: BTreeMap<String, ScopedSecretEntry>,
    max_lease_ttl: Duration,
}

impl std::fmt::Debug for ScopedFileSecretProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScopedFileSecretProvider")
            .field("entry_count", &self.entries.len())
            .field("max_lease_ttl", &self.max_lease_ttl)
            .finish()
    }
}

impl ScopedFileSecretProvider {
    /// Loads and validates a deployment-local secret mapping file.
    ///
    /// On Unix systems, rejects files whose permissions grant any group or other access
    /// (`mode & 0o077 != 0`, requiring `0600` or stricter). Never echoes secret bytes or file
    /// contents in returned errors.
    pub fn from_file(path: &Path, max_lease_ttl: Duration) -> Result<Self, SecretError> {
        if max_lease_ttl.is_zero() {
            return Err(SecretError::PolicyViolation {
                path: "secrets_file.max_lease_ttl",
                reason: "max_lease_ttl must be non-zero",
            });
        }
        let metadata = fs::metadata(path)
            .map_err(|_| SecretError::ProviderUnavailable { retryable: false })?;
        if !metadata.is_file() {
            return Err(SecretError::PolicyViolation {
                path: "secrets_file",
                reason: "secret mapping path must be a regular file",
            });
        }
        if metadata.len() > MAX_SECRETS_FILE_BYTES {
            return Err(SecretError::PolicyViolation {
                path: "secrets_file",
                reason: "secret mapping file exceeds maximum size limit",
            });
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = metadata.permissions().mode();
            if mode & 0o077 != 0 {
                return Err(SecretError::PolicyViolation {
                    path: "secrets_file",
                    reason: "secret mapping file must restrict group and other permissions (0600)",
                });
            }
        }
        let mut file = fs::File::open(path)
            .map_err(|_| SecretError::ProviderUnavailable { retryable: false })?;
        let mut buf = Zeroizing::new(Vec::with_capacity(
            metadata.len().min(MAX_SECRETS_FILE_BYTES) as usize,
        ));
        (&mut file)
            .take(MAX_SECRETS_FILE_BYTES + 1)
            .read_to_end(&mut buf)
            .map_err(|_| SecretError::ProviderUnavailable { retryable: false })?;
        if buf.len() as u64 > MAX_SECRETS_FILE_BYTES {
            return Err(SecretError::PolicyViolation {
                path: "secrets_file",
                reason: "secret mapping file exceeds maximum size limit",
            });
        }
        let raw = Zeroizing::new(
            String::from_utf8(std::mem::take(&mut *buf))
                .map_err(|_| SecretError::InvalidProviderResponse)?,
        );
        Self::from_toml_str(raw.as_str(), max_lease_ttl)
    }

    /// Parses and validates a secret mapping TOML document without touching the filesystem.
    pub fn from_toml_str(text: &str, max_lease_ttl: Duration) -> Result<Self, SecretError> {
        if max_lease_ttl.is_zero() {
            return Err(SecretError::PolicyViolation {
                path: "secrets_file.max_lease_ttl",
                reason: "max_lease_ttl must be non-zero",
            });
        }
        let parsed: ScopedSecretsFileV1 =
            toml::from_str(text).map_err(|_| SecretError::InvalidProviderResponse)?;
        if parsed.schema_version != SCOPED_SECRETS_SCHEMA_VERSION_V1 {
            return Err(SecretError::PolicyViolation {
                path: "secrets_file.schema_version",
                reason: "unsupported secret mapping schema version",
            });
        }
        let mut entries = BTreeMap::new();
        for (reference, raw_entry) in parsed.secrets {
            if reference.trim().is_empty() || reference.chars().any(char::is_control) {
                return Err(SecretError::PolicyViolation {
                    path: "secrets_file.secrets",
                    reason: "secret reference key must be non-empty and free of control chars",
                });
            }
            let api_key = Zeroizing::new(raw_entry.api_key);
            let api_secret = Zeroizing::new(raw_entry.api_secret);
            validate_api_key_str(api_key.as_str())?;
            let _ = detect_api_key_kind(api_secret.as_str())?;

            let allowed_profile = match raw_entry.allowed_profile.as_str() {
                "paper" => TradingProfile::Paper,
                "live" => TradingProfile::Live,
                _ => {
                    return Err(SecretError::PolicyViolation {
                        path: "secrets_file.allowed_profile",
                        reason: "allowed_profile must be paper or live",
                    });
                }
            };
            let allowed_environment = ScopedEnvironment::parse(&raw_entry.allowed_environment)
                .ok_or(SecretError::PolicyViolation {
                    path: "secrets_file.allowed_environment",
                    reason: "allowed_environment must be testnet, demo, or live",
                })?;
            let allowed_venue = match raw_entry.allowed_venue.as_str() {
                "binance" => Venue::Binance,
                "polymarket" => Venue::Polymarket,
                _ => {
                    return Err(SecretError::PolicyViolation {
                        path: "secrets_file.allowed_venue",
                        reason: "unsupported venue in secret mapping",
                    });
                }
            };
            let allowed_product = match raw_entry.allowed_product.as_str() {
                "usd_m" => Product::UsdM,
                "spot" => Product::Spot,
                "prediction" => Product::Prediction,
                _ => {
                    return Err(SecretError::PolicyViolation {
                        path: "secrets_file.allowed_product",
                        reason: "unsupported product in secret mapping",
                    });
                }
            };
            let allowed_purpose = match raw_entry.allowed_purpose.as_str() {
                "execution" => ScopedEntryPurpose::Execution,
                "market_data" => ScopedEntryPurpose::MarketData,
                _ => {
                    return Err(SecretError::PolicyViolation {
                        path: "secrets_file.allowed_purpose",
                        reason: "allowed_purpose must be execution or market_data",
                    });
                }
            };

            let allowed_account_binding = match raw_entry.allowed_account_binding {
                Some(raw) => {
                    if raw.trim().is_empty() || raw.chars().any(char::is_control) {
                        return Err(SecretError::PolicyViolation {
                            path: "secrets_file.allowed_account_binding",
                            reason: "allowed_account_binding must be non-empty",
                        });
                    }
                    Some(AccountBinding(raw))
                }
                None => None,
            };

            // Enforce hard profile/environment separation at load time.
            match allowed_purpose {
                ScopedEntryPurpose::Execution => {
                    if allowed_account_binding.is_none() {
                        return Err(SecretError::PolicyViolation {
                            path: "secrets_file.allowed_account_binding",
                            reason: "execution credentials require explicit allowed_account_binding",
                        });
                    }
                    if allowed_profile == TradingProfile::Paper
                        && allowed_environment == ScopedEnvironment::Live
                    {
                        return Err(SecretError::PolicyViolation {
                            path: "secrets_file.allowed_environment",
                            reason: "paper execution secret cannot bind to live environment",
                        });
                    }
                    if allowed_profile == TradingProfile::Live
                        && allowed_environment != ScopedEnvironment::Live
                    {
                        return Err(SecretError::PolicyViolation {
                            path: "secrets_file.allowed_environment",
                            reason: "live execution secret must bind to live environment",
                        });
                    }
                }
                ScopedEntryPurpose::MarketData => {
                    if allowed_profile == TradingProfile::Live
                        && allowed_environment != ScopedEnvironment::Live
                    {
                        return Err(SecretError::PolicyViolation {
                            path: "secrets_file.allowed_environment",
                            reason: "live market-data secret must bind to live environment",
                        });
                    }
                }
            }

            entries.insert(
                reference,
                ScopedSecretEntry {
                    api_key,
                    api_secret,
                    allowed_profile,
                    allowed_environment,
                    allowed_account_binding,
                    allowed_venue,
                    allowed_product,
                    allowed_purpose,
                },
            );
        }
        Ok(Self {
            entries,
            max_lease_ttl,
        })
    }

    #[must_use]
    pub fn entry_count(&self) -> usize {
        self.entries.len()
    }
}

impl SecretProvider for ScopedFileSecretProvider {
    fn resolve(&self, request: SecretRequest) -> Result<SecretLease, SecretError> {
        let now = Instant::now();
        if request.deadline <= now {
            return Err(SecretError::DeadlineExceeded);
        }
        let Some(entry) = self.entries.get(&request.reference.0) else {
            return Err(SecretError::ReferenceNotFound);
        };
        if entry.allowed_profile != request.profile {
            return Err(SecretError::ScopeMismatch);
        }
        let scope_matches = match (entry.allowed_purpose, request.purpose) {
            (
                ScopedEntryPurpose::MarketData,
                SecretPurpose::MarketData {
                    venue,
                    product,
                    environment,
                },
            ) => {
                entry.allowed_venue == venue
                    && entry.allowed_product == product
                    && entry.allowed_environment.matches_data_env(environment)
            }
            (
                ScopedEntryPurpose::Execution,
                SecretPurpose::Execution {
                    venue,
                    product,
                    environment,
                },
            ) => {
                entry.allowed_venue == venue
                    && entry.allowed_product == product
                    && entry.allowed_environment.matches_exec_env(environment)
                    && entry.allowed_account_binding.is_some()
                    && entry.allowed_account_binding == request.account_binding
            }
            _ => false,
        };
        if !scope_matches {
            return Err(SecretError::ScopeMismatch);
        }

        let payload = VenueCredentialPayload {
            api_key: (*entry.api_key).clone(),
            api_secret: (*entry.api_secret).clone(),
        };
        let encoded =
            serde_json::to_vec(&payload).map_err(|_| SecretError::InvalidProviderResponse)?;
        let expires_at = (now + self.max_lease_ttl).min(request.deadline);
        Ok(SecretLease::new(encoded, expires_at))
    }
}

fn validate_api_key_str(raw: &str) -> Result<(), SecretError> {
    if raw.trim().is_empty()
        || raw.len() != raw.trim().len()
        || raw.chars().any(|ch| ch.is_control() || ch.is_whitespace())
    {
        return Err(SecretError::InvalidProviderResponse);
    }
    Ok(())
}

fn detect_api_key_kind(raw: &str) -> Result<ApiKeyKind, SecretError> {
    if raw.trim().is_empty() || raw.contains('\0') {
        return Err(SecretError::InvalidProviderResponse);
    }
    if raw.contains("-----BEGIN ") {
        if !raw.contains("-----END ") {
            return Err(SecretError::InvalidProviderResponse);
        }
        return Ok(ApiKeyKind::Ed25519Pem);
    }
    if raw.chars().any(char::is_control) {
        return Err(SecretError::InvalidProviderResponse);
    }
    Ok(ApiKeyKind::HmacSha256)
}

/// Computes the ordered list of worker-local [`SecretRequest`] items required for `spec`.
///
/// Enforces:
/// - `Paper + Sandbox` never requests an execution credential;
/// - `Paper + Venue (Testnet|Demo)` requests an execution credential scoped strictly to
///   `(Paper, Testnet|Demo, account_binding)`;
/// - `Live + Venue (Live)` requires `live_approval_ref` and requests an execution credential
///   scoped strictly to `(Live, Live, account_binding)`.
pub fn required_secret_requests(
    spec: &RunSpec,
    authorization: &WorkerAuthorizationContext,
) -> Result<Vec<SecretRequest>, SecretError> {
    if spec.kind != RunKind::Trading
        || authorization.profile != spec.trading_profile
        || authorization.run_id != spec.run_id
    {
        return Err(SecretError::PolicyViolation {
            path: "trading_profile",
            reason: "authorization context does not match run_id or trading_profile",
        });
    }
    match (spec.trading_profile, spec.execution.mode) {
        (TradingProfile::Paper, ExecutionMode::Sandbox) => {
            if spec.execution.credential_ref.is_some() {
                return Err(SecretError::PolicyViolation {
                    path: "clients.execution.credential_ref",
                    reason: "Paper Sandbox execution does not accept a credential reference",
                });
            }
        }
        (TradingProfile::Paper, ExecutionMode::Venue) => {
            let Some(env) = spec.execution.environment else {
                return Err(SecretError::PolicyViolation {
                    path: "clients.execution.environment",
                    reason: "Paper venue execution requires testnet or demo environment",
                });
            };
            if !env.is_simulated_venue() {
                return Err(SecretError::PolicyViolation {
                    path: "clients.execution.environment",
                    reason: "Paper venue execution cannot request live credentials",
                });
            }
        }
        (TradingProfile::Live, ExecutionMode::Venue) => {
            if spec.execution.environment != Some(ExecutionEnvironment::Live) {
                return Err(SecretError::PolicyViolation {
                    path: "clients.execution.environment",
                    reason: "Live execution requires environment = live",
                });
            }
            if spec.execution.live_approval_ref.is_none() {
                return Err(SecretError::PolicyViolation {
                    path: "clients.execution.live_approval_ref",
                    reason: "Live execution requires live_approval_ref before secret resolution",
                });
            }
        }
        _ => {
            return Err(SecretError::PolicyViolation {
                path: "trading_profile",
                reason: "unsupported trading_profile and execution mode combination",
            });
        }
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
                        environment: client.environment,
                    },
                    profile: spec.trading_profile,
                    account_binding: None,
                    deadline: authorization.deadline,
                    authorization_ref,
                });
            }
        }
    }

    if spec.execution.mode == ExecutionMode::Venue {
        let Some(reference) = spec.execution.credential_ref.as_ref() else {
            return Err(SecretError::PolicyViolation {
                path: "clients.execution.credential_ref",
                reason: "venue execution requires a credential reference",
            });
        };
        let Some(environment) = spec.execution.environment else {
            return Err(SecretError::PolicyViolation {
                path: "clients.execution.environment",
                reason: "venue execution requires an explicit execution environment",
            });
        };
        if authorization.deadline <= Instant::now() {
            return Err(SecretError::DeadlineExceeded);
        }
        let authorization_ref = authorization
            .client_authorizations
            .iter()
            .find(|entry| entry.client_id == spec.execution.id)
            .map(|entry| entry.authorization_ref.clone())
            .ok_or(SecretError::AuthorizationDenied)?;
        requests.push(SecretRequest {
            run_id: spec.run_id.clone(),
            client_id: spec.execution.id.clone(),
            reference: reference.clone(),
            purpose: SecretPurpose::Execution {
                venue: spec.execution.venue,
                product: spec.execution.product,
                environment,
            },
            profile: spec.trading_profile,
            account_binding: Some(spec.execution.account_binding.clone()),
            deadline: authorization.deadline,
            authorization_ref,
        });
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

/// Validated preflight result for Sandbox, Testnet/Demo Venue, or Live Venue runs.
pub struct TradingPreflight {
    spec: RunSpec,
    spec_hash: SpecHash,
    leases: Vec<(ClientId, SecretLease)>,
}

impl TradingPreflight {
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

    /// Decodes the execution client's [`VenueApiCredentialLease`] if `spec.execution.mode == Venue`.
    pub fn execution_credentials(&self) -> Result<Option<VenueApiCredentialLease>, SecretError> {
        if self.spec.execution.mode != ExecutionMode::Venue {
            return Ok(None);
        }
        let (_, lease) = self
            .leases
            .iter()
            .find(|(client_id, _)| *client_id == self.spec.execution.id)
            .ok_or(SecretError::ReferenceNotFound)?;
        VenueApiCredentialLease::from_secret_lease(lease).map(Some)
    }
}

/// Strictly Sandbox-only Paper secret preflight retained for backward compatibility.
pub fn paper_secret_preflight(
    spec: RunSpec,
    command: PreflightCommandMetadata,
    current_fence: RunFence,
    authorization: WorkerAuthorizationContext,
    provider: &dyn SecretProvider,
) -> Result<PaperPreflight, SecretError> {
    if spec.trading_profile != TradingProfile::Paper
        || spec.execution.mode != ExecutionMode::Sandbox
    {
        return Err(SecretError::PolicyViolation {
            path: "trading_profile",
            reason: "preflight supports Paper Sandbox only",
        });
    }
    let preflight =
        trading_secret_preflight(spec, command, current_fence, authorization, provider)?;
    Ok(PaperPreflight {
        spec: preflight.spec,
        spec_hash: preflight.spec_hash,
        leases: preflight.leases,
    })
}

/// Unified preflight for Sandbox, Testnet/Demo Venue, and Live Venue runs.
///
/// Validates command protocol, deadline, generation/spec_hash fence, static domain rules,
/// and resolves scoped worker-local secret leases before any Nautilus node is constructed.
pub fn trading_secret_preflight(
    spec: RunSpec,
    command: PreflightCommandMetadata,
    current_fence: RunFence,
    authorization: WorkerAuthorizationContext,
    provider: &dyn SecretProvider,
) -> Result<TradingPreflight, SecretError> {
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
    Ok(TradingPreflight {
        spec,
        spec_hash: command.spec_hash,
        leases,
    })
}

#[cfg(test)]
mod scoped_provider_tests {
    use super::*;
    use mountainsea_core::{
        ApprovalRef, DataClientSpec, DataSubscription, ExecutionSpec, InstrumentId, RiskLimitsSpec,
        StrategyRef, empty_strategy_parameters,
    };

    const SAMPLE_SECRETS_TOML: &str = r#"
schema_version = 1

[secrets."secret:binance:testnet:btc-sim"]
api_key = "TESTNET_KEY_SENTINEL_001"
api_secret = "TESTNET_HMAC_SECRET_SENTINEL_001"
allowed_profile = "paper"
allowed_environment = "testnet"
allowed_account_binding = "testnet:btc-sim"

[secrets."secret:binance:demo:btc-sim"]
api_key = "DEMO_KEY_SENTINEL_002"
api_secret = """-----BEGIN PRIVATE KEY-----
MC4CAQAwBQYDK2VwBCIEINotARealEd25519KeySentinelValue000000000000
-----END PRIVATE KEY-----"""
allowed_profile = "paper"
allowed_environment = "demo"
allowed_account_binding = "demo:btc-sim"

[secrets."secret:binance:live:btc-main"]
api_key = "LIVE_KEY_SENTINEL_003"
api_secret = "LIVE_HMAC_SECRET_SENTINEL_003"
allowed_profile = "live"
allowed_environment = "live"
allowed_account_binding = "live:btc-main"
"#;

    fn venue_spec(
        profile: TradingProfile,
        exec_env: ExecutionEnvironment,
        binding: &str,
        cred_ref: &str,
        approval: Option<&str>,
    ) -> RunSpec {
        let risk_limits = if profile == TradingProfile::Live {
            Some(RiskLimitsSpec {
                max_order_notional_usdt: Some("500.00".into()),
                max_position_notional_usdt: Some("1000.00".into()),
                max_daily_loss_usdt: Some("100.00".into()),
                max_orders_per_minute: Some(10),
                allowed_sides: None,
            })
        } else {
            None
        };
        RunSpec {
            schema_version: 1,
            run_id: RunId(format!("run-{}", exec_env.as_str())),
            kind: RunKind::Trading,
            trading_profile: profile,
            strategy: StrategyRef {
                key: "native.bar-ema".into(),
                version: "1.0.0".into(),
            },
            strategy_parameters: empty_strategy_parameters(),
            data_clients: vec![DataClientSpec {
                id: ClientId("binance-md".into()),
                venue: Venue::Binance,
                product: Product::UsdM,
                environment: exec_env.expected_data_environment(),
                market_data_profile: MarketDataProfile::PublicStream,
                instruments: vec![InstrumentId("BTCUSDT-PERP.BINANCE".into())],
                subscriptions: vec![DataSubscription::Quotes],
                credential_ref: None,
                polymarket_discovery: None,
            }],
            execution: ExecutionSpec {
                id: ClientId("binance-exec".into()),
                mode: ExecutionMode::Venue,
                venue: Venue::Binance,
                product: Product::UsdM,
                account_binding: AccountBinding(binding.into()),
                environment: Some(exec_env),
                credential_ref: Some(SecretRef(cred_ref.into())),
                oms_mode: None,
                margin_mode: None,
                default_leverage: Some(5),
                use_ws_trading: None,
                reconciliation: None,
                on_stop_policy: None,
                live_approval_ref: approval.map(|v| ApprovalRef(v.into())),
            },
            risk_profile: "paper-conservative".into(),
            risk_limits,
        }
    }

    fn auth_for(spec: &RunSpec) -> WorkerAuthorizationContext {
        WorkerAuthorizationContext {
            run_id: spec.run_id.clone(),
            profile: spec.trading_profile,
            deadline: Instant::now() + Duration::from_secs(60),
            client_authorizations: vec![ClientAuthorization {
                client_id: spec.execution.id.clone(),
                authorization_ref: OpaqueAuthorizationRef::new("authz-exec-1"),
            }],
        }
    }

    #[test]
    fn scoped_file_provider_resolves_hmac_and_ed25519_and_enforces_strict_scope_isolation() {
        let dir = tempfile::tempdir().unwrap();
        let file_path = dir.path().join("secrets.toml");
        fs::write(&file_path, SAMPLE_SECRETS_TOML).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            // World/group-readable permissions must be rejected on Unix.
            fs::set_permissions(&file_path, fs::Permissions::from_mode(0o644)).unwrap();
            assert!(matches!(
                ScopedFileSecretProvider::from_file(&file_path, Duration::from_secs(30)),
                Err(SecretError::PolicyViolation {
                    path: "secrets_file",
                    ..
                })
            ));
            fs::set_permissions(&file_path, fs::Permissions::from_mode(0o600)).unwrap();
        }

        let provider =
            ScopedFileSecretProvider::from_file(&file_path, Duration::from_secs(30)).unwrap();
        assert_eq!(provider.entry_count(), 3);
        let provider_debug = format!("{provider:?}");
        assert!(!provider_debug.contains("TESTNET_KEY_SENTINEL_001"));
        assert!(!provider_debug.contains("LIVE_HMAC_SECRET_SENTINEL_003"));

        // 1. Testnet HMAC resolves cleanly.
        let testnet_spec = venue_spec(
            TradingProfile::Paper,
            ExecutionEnvironment::Testnet,
            "testnet:btc-sim",
            "secret:binance:testnet:btc-sim",
            None,
        );
        let hash = mountainsea_core::config::canonical_spec_hash(&testnet_spec);
        let preflight = trading_secret_preflight(
            testnet_spec.clone(),
            PreflightCommandMetadata {
                protocol_version: 1,
                deadline: Instant::now() + Duration::from_secs(60),
                generation: 1,
                spec_hash: hash,
            },
            RunFence {
                generation: 1,
                spec_hash: hash,
            },
            auth_for(&testnet_spec),
            &provider,
        )
        .unwrap();
        assert_eq!(preflight.lease_count(), 1);
        let creds = preflight.execution_credentials().unwrap().unwrap();
        assert_eq!(creds.key_kind(), ApiKeyKind::HmacSha256);
        assert!(!format!("{creds:?}").contains("TESTNET_KEY_SENTINEL_001"));
        assert!(!format!("{creds}").contains("TESTNET_HMAC_SECRET_SENTINEL_001"));
        creds.with_credentials(|k, s| {
            assert_eq!(k, "TESTNET_KEY_SENTINEL_001");
            assert_eq!(s, "TESTNET_HMAC_SECRET_SENTINEL_001");
        });

        // 2. Demo Ed25519 PEM resolves cleanly.
        let demo_spec = venue_spec(
            TradingProfile::Paper,
            ExecutionEnvironment::Demo,
            "demo:btc-sim",
            "secret:binance:demo:btc-sim",
            None,
        );
        let demo_hash = mountainsea_core::config::canonical_spec_hash(&demo_spec);
        let demo_preflight = trading_secret_preflight(
            demo_spec.clone(),
            PreflightCommandMetadata {
                protocol_version: 1,
                deadline: Instant::now() + Duration::from_secs(60),
                generation: 2,
                spec_hash: demo_hash,
            },
            RunFence {
                generation: 2,
                spec_hash: demo_hash,
            },
            auth_for(&demo_spec),
            &provider,
        )
        .unwrap();
        let demo_creds = demo_preflight.execution_credentials().unwrap().unwrap();
        assert_eq!(demo_creds.key_kind(), ApiKeyKind::Ed25519Pem);

        // 3. Cross-environment isolation: Paper/Testnet trying to resolve Live or Demo secret fails
        //    with ScopeMismatch without echoing the secret or reference.
        let cross_live_spec = venue_spec(
            TradingProfile::Paper,
            ExecutionEnvironment::Testnet,
            "testnet:btc-sim",
            "secret:binance:live:btc-main",
            None,
        );
        let cross_hash = mountainsea_core::config::canonical_spec_hash(&cross_live_spec);
        let cross_err = trading_secret_preflight(
            cross_live_spec.clone(),
            PreflightCommandMetadata {
                protocol_version: 1,
                deadline: Instant::now() + Duration::from_secs(60),
                generation: 1,
                spec_hash: cross_hash,
            },
            RunFence {
                generation: 1,
                spec_hash: cross_hash,
            },
            auth_for(&cross_live_spec),
            &provider,
        )
        .err()
        .unwrap();
        assert_eq!(cross_err, SecretError::ScopeMismatch);
        assert!(!cross_err.to_string().contains("LIVE_KEY_SENTINEL_003"));

        // 4. Wrong account_binding fails with ScopeMismatch.
        let wrong_acct_spec = venue_spec(
            TradingProfile::Paper,
            ExecutionEnvironment::Testnet,
            "testnet:other-account",
            "secret:binance:testnet:btc-sim",
            None,
        );
        let wrong_acct_hash = mountainsea_core::config::canonical_spec_hash(&wrong_acct_spec);
        let wrong_acct_err = trading_secret_preflight(
            wrong_acct_spec.clone(),
            PreflightCommandMetadata {
                protocol_version: 1,
                deadline: Instant::now() + Duration::from_secs(60),
                generation: 1,
                spec_hash: wrong_acct_hash,
            },
            RunFence {
                generation: 1,
                spec_hash: wrong_acct_hash,
            },
            auth_for(&wrong_acct_spec),
            &provider,
        )
        .err()
        .unwrap();
        assert_eq!(wrong_acct_err, SecretError::ScopeMismatch);

        // 5. Live run with approval resolves live key; Live run trying to resolve testnet key fails.
        let live_spec = venue_spec(
            TradingProfile::Live,
            ExecutionEnvironment::Live,
            "live:btc-main",
            "secret:binance:live:btc-main",
            Some("approval:live-2026-001"),
        );
        let live_hash = mountainsea_core::config::canonical_spec_hash(&live_spec);
        let live_preflight = trading_secret_preflight(
            live_spec.clone(),
            PreflightCommandMetadata {
                protocol_version: 1,
                deadline: Instant::now() + Duration::from_secs(60),
                generation: 4,
                spec_hash: live_hash,
            },
            RunFence {
                generation: 4,
                spec_hash: live_hash,
            },
            auth_for(&live_spec),
            &provider,
        )
        .unwrap();
        let live_creds = live_preflight.execution_credentials().unwrap().unwrap();
        live_creds.with_credentials(|k, _| assert_eq!(k, "LIVE_KEY_SENTINEL_003"));

        let live_using_testnet = venue_spec(
            TradingProfile::Live,
            ExecutionEnvironment::Live,
            "testnet:btc-sim",
            "secret:binance:testnet:btc-sim",
            Some("approval:live-2026-001"),
        );
        let lut_hash = mountainsea_core::config::canonical_spec_hash(&live_using_testnet);
        let lut_err = trading_secret_preflight(
            live_using_testnet.clone(),
            PreflightCommandMetadata {
                protocol_version: 1,
                deadline: Instant::now() + Duration::from_secs(60),
                generation: 4,
                spec_hash: lut_hash,
            },
            RunFence {
                generation: 4,
                spec_hash: lut_hash,
            },
            auth_for(&live_using_testnet),
            &provider,
        )
        .err()
        .unwrap();
        assert_eq!(lut_err, SecretError::ScopeMismatch);
    }

    #[test]
    fn scoped_file_provider_rejects_misconfigured_cross_environment_bindings_at_load_time() {
        let bad_paper_live = r#"
schema_version = 1

[secrets."bad:paper-live"]
api_key = "SOME_KEY"
api_secret = "SOME_SECRET"
allowed_profile = "paper"
allowed_environment = "live"
allowed_account_binding = "paper:bad"
"#;
        assert!(matches!(
            ScopedFileSecretProvider::from_toml_str(bad_paper_live, Duration::from_secs(30)),
            Err(SecretError::PolicyViolation {
                path: "secrets_file.allowed_environment",
                ..
            })
        ));

        let bad_live_testnet = r#"
schema_version = 1

[secrets."bad:live-testnet"]
api_key = "SOME_KEY"
api_secret = "SOME_SECRET"
allowed_profile = "live"
allowed_environment = "testnet"
allowed_account_binding = "live:bad"
"#;
        assert!(matches!(
            ScopedFileSecretProvider::from_toml_str(bad_live_testnet, Duration::from_secs(30)),
            Err(SecretError::PolicyViolation {
                path: "secrets_file.allowed_environment",
                ..
            })
        ));

        let bad_missing_binding = r#"
schema_version = 1

[secrets."bad:no-binding"]
api_key = "SOME_KEY"
api_secret = "SOME_SECRET"
allowed_profile = "paper"
allowed_environment = "testnet"
"#;
        assert!(matches!(
            ScopedFileSecretProvider::from_toml_str(bad_missing_binding, Duration::from_secs(30)),
            Err(SecretError::PolicyViolation {
                path: "secrets_file.allowed_account_binding",
                ..
            })
        ));
    }
}
