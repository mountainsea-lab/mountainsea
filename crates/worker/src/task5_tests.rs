use std::time::{Duration, Instant};

use crate::secrets::{
    ClientAuthorization, OpaqueAuthorizationRef, PreflightCommandMetadata, RunFence, SecretError,
    SecretLease, SecretProvider, SecretPurpose, SecretRequest, WorkerAuthorizationContext,
    paper_secret_preflight, required_secret_requests,
};
use mountainsea_core::{
    ClientId, DataClientSpec, DataEnvironment, DataSubscription, ExecutionSpec, InstrumentId,
    MarketDataProfile, Product, RunId, RunKind, RunSpec, SecretRef, StrategyRef, TradingProfile,
    Venue,
};
use std::sync::{Arc, Mutex};

struct FakeProvider {
    calls: Mutex<Vec<SecretPurpose>>,
    material: Vec<u8>,
    fail: bool,
}

impl SecretProvider for FakeProvider {
    fn resolve(&self, request: SecretRequest) -> Result<SecretLease, SecretError> {
        self.calls.lock().unwrap().push(request.purpose);
        if self.fail {
            return Err(SecretError::ProviderUnavailable { retryable: true });
        }
        Ok(SecretLease::new(self.material.clone(), request.deadline))
    }
}

fn paper_spec(profile: MarketDataProfile, credential_ref: Option<SecretRef>) -> RunSpec {
    RunSpec {
        schema_version: 1,
        run_id: RunId("run-test".into()),
        kind: RunKind::Trading,
        trading_profile: TradingProfile::Paper,
        strategy: StrategyRef {
            key: "smoke".into(),
            version: "1".into(),
        },
        strategy_parameters: mountainsea_core::empty_strategy_parameters(),
        data_clients: vec![DataClientSpec {
            id: ClientId("market-data".into()),
            venue: Venue::Binance,
            product: Product::UsdM,
            environment: DataEnvironment::Live,
            market_data_profile: profile,
            instruments: vec![InstrumentId("BTCUSDT-PERP.BINANCE".into())],
            subscriptions: vec![DataSubscription::Quotes],
            credential_ref,
            polymarket_discovery: None,
        }],
        execution: ExecutionSpec::sandbox(
            ClientId("paper-exec".into()),
            Venue::Binance,
            Product::UsdM,
            mountainsea_core::AccountBinding("paper:btc".into()),
        ),
        risk_profile: "paper-default".into(),
        risk_limits: None,
    }
}

fn auth() -> WorkerAuthorizationContext {
    WorkerAuthorizationContext {
        run_id: RunId("run-test".into()),
        profile: TradingProfile::Paper,
        deadline: Instant::now() + Duration::from_secs(30),
        client_authorizations: vec![ClientAuthorization {
            client_id: ClientId("market-data".into()),
            authorization_ref: OpaqueAuthorizationRef::new("authz-test"),
        }],
    }
}

#[test]
fn anonymous_paper_run_creates_no_secret_request_or_provider_call() {
    let spec = paper_spec(MarketDataProfile::PublicStream, None);
    let spec_hash = mountainsea_core::config::canonical_spec_hash(&spec);
    let provider = FakeProvider {
        calls: Mutex::new(Vec::new()),
        material: b"TASK5_SECRET_SENTINEL".to_vec(),
        fail: false,
    };
    let preflight = paper_secret_preflight(
        spec,
        PreflightCommandMetadata {
            protocol_version: 1,
            deadline: Instant::now() + Duration::from_secs(30),
            generation: 1,
            spec_hash,
        },
        RunFence {
            generation: 1,
            spec_hash,
        },
        auth(),
        &provider,
    )
    .unwrap();
    assert_eq!(preflight.lease_count(), 0);
    assert_eq!(provider.calls.lock().unwrap().len(), 0);
}

#[test]
fn paper_authenticated_data_request_is_scoped_to_market_data_only() {
    let spec = paper_spec(
        MarketDataProfile::AuthenticatedStream,
        Some(SecretRef("opaque-ref".into())),
    );
    let requests = required_secret_requests(&spec, &auth()).unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].purpose,
        SecretPurpose::MarketData {
            venue: Venue::Binance,
            product: Product::UsdM,
            environment: DataEnvironment::Live,
        }
    );
    assert_eq!(requests[0].client_id, ClientId("market-data".into()));
}

#[test]
fn public_stream_with_credential_reference_is_rejected_without_echo() {
    let spec = paper_spec(
        MarketDataProfile::PublicStream,
        Some(SecretRef("sensitive-reference".into())),
    );
    let error = required_secret_requests(&spec, &auth()).unwrap_err();
    assert!(!error.to_string().contains("sensitive-reference"));
}

#[test]
fn secret_lease_is_redacted_and_expires_without_serializable_or_clone_contracts() {
    fn assert_not_clone<T: ?Sized>() {}
    assert_not_clone::<SecretLease>();

    let lease = SecretLease::new(
        b"TASK5_SECRET_SENTINEL".to_vec(),
        Instant::now() + Duration::from_secs(5),
    );
    assert!(!lease.to_string().contains("TASK5_SECRET_SENTINEL"));
    assert!(lease.is_valid_at(Instant::now()));
    assert!(!lease.is_valid_at(Instant::now() + Duration::from_secs(6)));
    let observed = Arc::new(Mutex::new(false));
    let observed_in = observed.clone();
    lease.with_secret(|bytes| {
        *observed_in.lock().unwrap() = bytes == b"TASK5_SECRET_SENTINEL";
    });
    assert!(*observed.lock().unwrap());
}

#[test]
fn secret_request_carries_deadline_and_opaque_authorization_scope() {
    let spec = paper_spec(
        MarketDataProfile::AuthenticatedStream,
        Some(SecretRef("opaque-ref".into())),
    );
    let authorization = auth();
    let requests = required_secret_requests(&spec, &authorization).unwrap();
    assert_eq!(requests[0].deadline, authorization.deadline);
    assert_eq!(
        requests[0].authorization_ref,
        authorization.client_authorizations[0].authorization_ref
    );
    assert!(!format!("{:?}", requests[0]).contains("opaque-ref"));
}

#[test]
fn missing_client_authorization_is_denied_before_secret_resolution() {
    let spec = paper_spec(
        MarketDataProfile::AuthenticatedStream,
        Some(SecretRef("opaque-ref".into())),
    );
    let mut authorization = auth();
    authorization.client_authorizations.clear();
    assert!(matches!(
        required_secret_requests(&spec, &authorization),
        Err(SecretError::AuthorizationDenied)
    ));
}

#[test]
fn authorization_context_cannot_be_reused_for_another_run_or_live_profile() {
    let mut authorization = auth();
    authorization.run_id = RunId("another-run".into());
    let spec = paper_spec(MarketDataProfile::PublicStream, None);
    assert!(matches!(
        required_secret_requests(&spec, &authorization),
        Err(SecretError::PolicyViolation { .. })
    ));
}

#[test]
fn stale_generation_is_rejected_before_secret_provider_side_effect() {
    let spec = paper_spec(MarketDataProfile::PublicStream, None);
    let spec_hash = mountainsea_core::config::canonical_spec_hash(&spec);
    let provider = FakeProvider {
        calls: Mutex::new(Vec::new()),
        material: b"TASK5_SECRET_SENTINEL".to_vec(),
        fail: false,
    };
    let result = paper_secret_preflight(
        spec,
        PreflightCommandMetadata {
            protocol_version: 1,
            deadline: Instant::now() + Duration::from_secs(30),
            generation: 8,
            spec_hash,
        },
        RunFence {
            generation: 7,
            spec_hash,
        },
        auth(),
        &provider,
    );
    assert!(matches!(result, Err(SecretError::StaleGeneration)));
    assert!(provider.calls.lock().unwrap().is_empty());
}

#[test]
fn spec_hash_mismatch_is_rejected_before_secret_provider_side_effect() {
    let spec = paper_spec(MarketDataProfile::PublicStream, None);
    let spec_hash = mountainsea_core::config::canonical_spec_hash(&spec);
    let provider = FakeProvider {
        calls: Mutex::new(Vec::new()),
        material: b"TASK5_SECRET_SENTINEL".to_vec(),
        fail: false,
    };
    let result = paper_secret_preflight(
        spec,
        PreflightCommandMetadata {
            protocol_version: 1,
            deadline: Instant::now() + Duration::from_secs(30),
            generation: 7,
            spec_hash: mountainsea_core::SpecHash([0; 32]),
        },
        RunFence {
            generation: 7,
            spec_hash,
        },
        auth(),
        &provider,
    );
    assert!(matches!(result, Err(SecretError::SpecHashMismatch)));
    assert!(provider.calls.lock().unwrap().is_empty());
}

#[test]
fn provider_failure_is_mapped_to_safe_error_and_no_partial_preflight() {
    let spec = paper_spec(
        MarketDataProfile::AuthenticatedStream,
        Some(SecretRef("opaque-ref".into())),
    );
    let spec_hash = mountainsea_core::config::canonical_spec_hash(&spec);
    let provider = FakeProvider {
        calls: Mutex::new(Vec::new()),
        material: b"https://user:password@host/?token=TASK5_SECRET_SENTINEL".to_vec(),
        fail: true,
    };
    let error = match paper_secret_preflight(
        spec,
        PreflightCommandMetadata {
            protocol_version: 1,
            deadline: Instant::now() + Duration::from_secs(30),
            generation: 7,
            spec_hash,
        },
        RunFence {
            generation: 7,
            spec_hash,
        },
        auth(),
        &provider,
    ) {
        Ok(_) => panic!("provider failure must reject preflight"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        SecretError::ProviderUnavailable { retryable: true }
    ));
    assert!(!error.to_string().contains("password"));
    assert!(!error.to_string().contains("TASK5_SECRET_SENTINEL"));
}

#[test]
fn static_domain_validation_failure_precedes_any_secret_provider_lookup() {
    let mut spec = paper_spec(
        MarketDataProfile::AuthenticatedStream,
        Some(SecretRef("opaque-ref".into())),
    );
    spec.data_clients[0].instruments.clear();
    let provider = FakeProvider {
        calls: Mutex::new(Vec::new()),
        material: b"TASK5_SECRET_SENTINEL".to_vec(),
        fail: false,
    };
    let hash = mountainsea_core::config::canonical_spec_hash(&spec);
    let result = paper_secret_preflight(
        spec,
        PreflightCommandMetadata {
            protocol_version: 1,
            deadline: Instant::now() + Duration::from_secs(30),
            generation: 1,
            spec_hash: hash,
        },
        RunFence {
            generation: 1,
            spec_hash: hash,
        },
        auth(),
        &provider,
    );
    assert!(matches!(result, Err(SecretError::StaticValidationFailed)));
    assert!(provider.calls.lock().unwrap().is_empty());
}

#[test]
fn expired_command_is_rejected_before_secret_provider_side_effect() {
    let spec = paper_spec(
        MarketDataProfile::AuthenticatedStream,
        Some(SecretRef("opaque-ref".into())),
    );
    let hash = mountainsea_core::config::canonical_spec_hash(&spec);
    let provider = FakeProvider {
        calls: Mutex::new(Vec::new()),
        material: b"TASK5_SECRET_SENTINEL".to_vec(),
        fail: false,
    };
    let result = paper_secret_preflight(
        spec,
        PreflightCommandMetadata {
            protocol_version: 1,
            deadline: Instant::now() - Duration::from_secs(1),
            generation: 1,
            spec_hash: hash,
        },
        RunFence {
            generation: 1,
            spec_hash: hash,
        },
        auth(),
        &provider,
    );
    assert!(matches!(result, Err(SecretError::CommandExpired)));
    assert!(provider.calls.lock().unwrap().is_empty());
}
