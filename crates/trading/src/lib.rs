//! Paper/live trading runtime orchestration boundary.

pub mod live_gates;
pub use live_gates::{
    LIVE_POLICY_SCHEMA_VERSION_V1, LiveApprovalSnapshot, LiveDeploymentPolicy, LiveGateError,
    LiveRiskHardCeiling, any_live_execution_compiled, evaluate_live_execution_gates,
    live_execution_compiled, live_execution_compiled_for, polymarket_live_execution_compiled,
};

use mountainsea_core::{
    DataEnvironment, ExecutionEnvironment, ExecutionMode, MarketDataProfile, Product, RunId,
    RunKind, RunSpec, TradingProfile, Venue, config::validate_static,
};
use mountainsea_strategy::static_strategy;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TradingRequest {
    pub run_id: RunId,
    pub profile: TradingProfile,
}

/// Pure Paper trading profile validation and orchestration errors.
/// Variants intentionally never echo secret references or untrusted config values.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PaperOrchestrationError {
    #[error("Paper trading requires a Paper Sandbox or simulated-venue (testnet/demo) profile")]
    UnsupportedProfile,
    #[error(
        "local public Paper run does not accept credential references or authenticated streams"
    )]
    CredentialsNotAllowed,
    #[error("strategy is not statically registered or incompatible with Paper profile")]
    UnsupportedStrategy,
    #[error("required execution capability is not compiled into this binary")]
    FeatureUnavailable,
    #[error("Paper run configuration failed static validation or node assembly")]
    StaticValidationFailed,
}

/// Runtime startup error returned by Paper execution helpers.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("Paper runtime failed: {0}")]
pub struct PaperRuntimeError(String);

fn is_supported_paper_sandbox_route(
    venue: Venue,
    product: Product,
    environment: DataEnvironment,
) -> bool {
    environment == DataEnvironment::Live
        && matches!(
            (venue, product),
            (Venue::Binance, Product::UsdM) | (Venue::Polymarket, Product::Prediction)
        )
}

/// Validates that `spec` satisfies V1 Paper/Sandbox trading profile rules, static domain
/// validation, and static strategy registration without reading secrets or opening connections.
pub fn validate_paper_profile(spec: &RunSpec) -> Result<(), PaperOrchestrationError> {
    if spec.kind != RunKind::Trading
        || spec.trading_profile != TradingProfile::Paper
        || spec.execution.mode != ExecutionMode::Sandbox
    {
        return Err(PaperOrchestrationError::UnsupportedProfile);
    }
    if spec.data_clients.iter().any(|client| {
        !is_supported_paper_sandbox_route(client.venue, client.product, client.environment)
    }) {
        return Err(PaperOrchestrationError::UnsupportedProfile);
    }
    validate_static(spec).map_err(|_| PaperOrchestrationError::StaticValidationFailed)?;
    let mut strategy = static_strategy(&spec.strategy.key, &spec.strategy.version)
        .map_err(|_| PaperOrchestrationError::UnsupportedStrategy)?;
    strategy
        .configure(spec, spec.strategy_parameters.clone())
        .map_err(|_| PaperOrchestrationError::UnsupportedStrategy)?;
    Ok(())
}

/// Validates a local anonymous public-data Paper profile. Rejects any credential reference or
/// authenticated market-data profile before static validation or runtime preparation.
pub fn validate_local_public_paper_profile(spec: &RunSpec) -> Result<(), PaperOrchestrationError> {
    if spec.kind != RunKind::Trading
        || spec.trading_profile != TradingProfile::Paper
        || spec.execution.mode != ExecutionMode::Sandbox
    {
        return Err(PaperOrchestrationError::UnsupportedProfile);
    }
    if spec.data_clients.iter().any(|client| {
        !is_supported_paper_sandbox_route(client.venue, client.product, client.environment)
    }) {
        return Err(PaperOrchestrationError::UnsupportedProfile);
    }
    if spec.data_clients.iter().any(|client| {
        client.market_data_profile != MarketDataProfile::PublicStream
            || client.credential_ref.is_some()
    }) {
        return Err(PaperOrchestrationError::CredentialsNotAllowed);
    }
    let mut strategy = static_strategy(&spec.strategy.key, &spec.strategy.version)
        .map_err(|_| PaperOrchestrationError::UnsupportedStrategy)?;
    strategy
        .configure(spec, spec.strategy_parameters.clone())
        .map_err(|_| PaperOrchestrationError::UnsupportedStrategy)?;
    validate_static(spec).map_err(|_| PaperOrchestrationError::StaticValidationFailed)?;
    Ok(())
}

/// Validates a simulated-venue (`Testnet` or `Demo`) Paper profile statically without touching
/// secrets or opening network connections. Rejects Sandbox and Mainnet `Live` profiles.
pub fn validate_venue_paper_profile(spec: &RunSpec) -> Result<(), PaperOrchestrationError> {
    if spec.kind != RunKind::Trading
        || spec.trading_profile != TradingProfile::Paper
        || spec.execution.mode != ExecutionMode::Venue
        || !spec
            .execution
            .environment
            .is_some_and(ExecutionEnvironment::is_simulated_venue)
    {
        return Err(PaperOrchestrationError::UnsupportedProfile);
    }
    let expected_data_env = spec
        .execution
        .environment
        .expect("checked above")
        .expected_data_environment();
    if spec.data_clients.iter().any(|client| {
        client.venue != Venue::Binance
            || client.product != Product::UsdM
            || client.environment != expected_data_env
            || client.market_data_profile != MarketDataProfile::PublicStream
            || client.credential_ref.is_some()
    }) {
        return Err(PaperOrchestrationError::UnsupportedProfile);
    }
    validate_static(spec).map_err(|_| PaperOrchestrationError::StaticValidationFailed)?;
    let mut strategy = static_strategy(&spec.strategy.key, &spec.strategy.version)
        .map_err(|_| PaperOrchestrationError::UnsupportedStrategy)?;
    strategy
        .configure(spec, spec.strategy_parameters.clone())
        .map_err(|_| PaperOrchestrationError::UnsupportedStrategy)?;
    Ok(())
}

#[cfg(feature = "paper-live-node")]
mod paper_runtime {
    use mountainsea_core::RunSpec;
    use mountainsea_nautilus::{
        BuilderError, DataTransportOptions, LiveExecutionCredentials, PaperControlHooks,
        PaperNodeCoordinator, PaperNodeRegistrations, PaperRunOutcome, ShutdownConfig,
        VenueExecutionCredentials, assemble_paper_node,
        build_live_clients_for_venue_with_transport, build_live_clients_with_transport,
        build_paper_clients_with_transport, build_venue_paper_clients_with_transport,
        get_nautilus_runtime, run_paper_node, run_paper_node_with_hooks,
    };

    use crate::{
        LiveApprovalSnapshot, LiveDeploymentPolicy, LiveGateError, PaperOrchestrationError,
        PaperRuntimeError, evaluate_live_execution_gates, validate_local_public_paper_profile,
        validate_paper_profile, validate_venue_paper_profile,
    };

    /// Prepared Paper trading run holding validated domain intent and static Nautilus
    /// registrations. No network connection or runtime loop has started yet.
    pub struct PreparedPaperRun {
        spec: RunSpec,
        registrations: PaperNodeRegistrations,
    }

    impl PreparedPaperRun {
        #[must_use]
        pub fn spec(&self) -> &RunSpec {
            &self.spec
        }

        #[must_use]
        pub fn registrations(&self) -> &PaperNodeRegistrations {
            &self.registrations
        }

        #[must_use]
        pub fn into_registrations(self) -> PaperNodeRegistrations {
            self.registrations
        }

        /// Builds a bounded Paper node coordinator exposing readiness and shutdown handles without
        /// starting the node yet.
        pub fn into_coordinator(
            self,
            shutdown_config: ShutdownConfig,
        ) -> Result<PaperNodeCoordinator, PaperOrchestrationError> {
            PaperNodeCoordinator::prepare(self.registrations, shutdown_config)
                .map_err(|_| PaperOrchestrationError::StaticValidationFailed)
        }

        /// Runs the prepared Paper node on Nautilus's live runtime until Ctrl-C bounded stop,
        /// deadline expiration, or failure.
        pub fn run_blocking(self) -> Result<PaperRunOutcome, PaperRuntimeError> {
            let runtime = get_nautilus_runtime();
            runtime
                .block_on(run_paper_node(self.registrations))
                .map_err(|error| PaperRuntimeError(error.to_string()))
        }

        /// Runs the prepared Paper node with optional control-plane readiness callbacks and
        /// stop-command polling alongside Ctrl-C bounded shutdown.
        pub fn run_blocking_with_hooks(
            self,
            shutdown_config: ShutdownConfig,
            hooks: PaperControlHooks,
        ) -> Result<PaperRunOutcome, PaperRuntimeError> {
            let runtime = get_nautilus_runtime();
            runtime
                .block_on(run_paper_node_with_hooks(
                    self.registrations,
                    shutdown_config,
                    hooks,
                ))
                .map_err(|error| PaperRuntimeError(error.to_string()))
        }
    }

    /// Validates a local anonymous public-data Paper spec and prepares static Nautilus
    /// registrations with optional deployment transport settings.
    pub fn prepare_local_public_paper_run(
        spec: RunSpec,
        transport: &DataTransportOptions,
    ) -> Result<PreparedPaperRun, PaperOrchestrationError> {
        validate_local_public_paper_profile(&spec)?;
        assemble_prepared_paper_run(spec, transport)
    }

    /// Validates a Paper spec (after worker-local preflight/authorization) and prepares static
    /// Nautilus registrations with optional deployment transport settings.
    pub fn prepare_paper_run(
        spec: RunSpec,
        transport: &DataTransportOptions,
    ) -> Result<PreparedPaperRun, PaperOrchestrationError> {
        validate_paper_profile(&spec)?;
        assemble_prepared_paper_run(spec, transport)
    }

    /// Validates a simulated-venue (`Testnet` or `Demo`) Paper spec and prepares static Nautilus
    /// registrations using worker-resolved [`VenueExecutionCredentials`].
    ///
    /// Never permits Mainnet `Live` execution.
    pub fn prepare_venue_paper_run(
        spec: RunSpec,
        credentials: &VenueExecutionCredentials,
        transport: &DataTransportOptions,
    ) -> Result<PreparedPaperRun, PaperOrchestrationError> {
        validate_venue_paper_profile(&spec)?;
        let clients = build_venue_paper_clients_with_transport(&spec, credentials, transport)
            .map_err(|error| match error {
                BuilderError::FeatureUnavailable { .. } => {
                    PaperOrchestrationError::FeatureUnavailable
                }
                _ => PaperOrchestrationError::StaticValidationFailed,
            })?;
        let registrations = assemble_paper_node(clients)
            .map_err(|_| PaperOrchestrationError::StaticValidationFailed)?;
        Ok(PreparedPaperRun {
            spec,
            registrations,
        })
    }

    /// Evaluates all four Mainnet Live safety gates in strict fail-fast order, then builds the
    /// venue-dispatched Live execution client (Binance USD-M with mandatory post-connect
    /// position-mode guard, or Polymarket CLOB with explicit wallet/L2 credentials) and assembles
    /// static unbuilt Nautilus node registrations. Never starts the node.
    #[allow(clippy::too_many_arguments)]
    pub fn prepare_live_run_with_credentials(
        spec: RunSpec,
        generation: u64,
        approval: Option<&LiveApprovalSnapshot>,
        now_unix_ms: u64,
        policy: &LiveDeploymentPolicy,
        credentials: &LiveExecutionCredentials,
        transport: &DataTransportOptions,
    ) -> Result<PreparedPaperRun, LiveGateError> {
        let _spec_hash =
            evaluate_live_execution_gates(&spec, generation, approval, now_unix_ms, policy)?;
        let clients = build_live_clients_for_venue_with_transport(&spec, credentials, transport)
            .map_err(|error| match error {
                BuilderError::FeatureUnavailable {
                    required_feature, ..
                } => LiveGateError::FeatureUnavailable { required_feature },
                _ => LiveGateError::StaticValidationFailed,
            })?;
        let registrations =
            assemble_paper_node(clients).map_err(|_| LiveGateError::StaticValidationFailed)?;
        Ok(PreparedPaperRun {
            spec,
            registrations,
        })
    }

    /// Evaluates all four Mainnet Live safety gates in strict fail-fast order, then builds the
    /// Live Binance USD-M execution client (with mandatory post-connect position-mode guard) and
    /// assembles static unbuilt Nautilus node registrations. Never starts the node.
    #[allow(clippy::too_many_arguments)]
    pub fn prepare_live_run(
        spec: RunSpec,
        generation: u64,
        approval: Option<&LiveApprovalSnapshot>,
        now_unix_ms: u64,
        policy: &LiveDeploymentPolicy,
        credentials: &VenueExecutionCredentials,
        transport: &DataTransportOptions,
    ) -> Result<PreparedPaperRun, LiveGateError> {
        let _spec_hash =
            evaluate_live_execution_gates(&spec, generation, approval, now_unix_ms, policy)?;
        let clients =
            build_live_clients_with_transport(&spec, credentials, transport).map_err(|error| {
                match error {
                    BuilderError::FeatureUnavailable {
                        required_feature, ..
                    } => LiveGateError::FeatureUnavailable { required_feature },
                    _ => LiveGateError::StaticValidationFailed,
                }
            })?;
        let registrations =
            assemble_paper_node(clients).map_err(|_| LiveGateError::StaticValidationFailed)?;
        Ok(PreparedPaperRun {
            spec,
            registrations,
        })
    }

    fn assemble_prepared_paper_run(
        spec: RunSpec,
        transport: &DataTransportOptions,
    ) -> Result<PreparedPaperRun, PaperOrchestrationError> {
        let clients = build_paper_clients_with_transport(&spec, transport)
            .map_err(|_| PaperOrchestrationError::StaticValidationFailed)?;
        let registrations = assemble_paper_node(clients)
            .map_err(|_| PaperOrchestrationError::StaticValidationFailed)?;
        Ok(PreparedPaperRun {
            spec,
            registrations,
        })
    }
}

#[cfg(any(
    feature = "binance-usdm-data",
    feature = "polymarket-data",
    feature = "paper-live-node"
))]
pub use mountainsea_nautilus::{
    Capability, CapabilityInfo, CapabilitySet, DataProxyUrl, DataTransportOptions,
    LiveExecutionCredentials, PolymarketExecutionCredentials, PolymarketWalletSignatureType,
    PolymarketWalletSignerType, VenueExecutionCredentials, compiled_capabilities,
};
#[cfg(feature = "paper-live-node")]
pub use mountainsea_nautilus::{
    CompletedRuntimeCommand, ExecutionConnectionOutcome, PaperAccountSnapshot, PaperControlHooks,
    PaperFillEvent, PaperNodeCoordinator, PaperNodeRegistrations, PaperOrderEvent, PaperPhase,
    PaperPositionSnapshot, PaperReadinessHandle, PaperRunOutcome, PaperShutdownHandle,
    PaperTelemetryDelta, PaperTelemetryHandle, PaperTelemetrySink, PaperTelemetrySnapshot,
    PlatformRiskLimits, PlatformRiskSnapshot, PositionModeMismatchError, PositionModeProbe,
    ReadinessFailure, ReadinessReport, ReconciliationOutcome, RuntimeControlCallback,
    RuntimeControlCommandKind, RuntimeControlHandle, ShutdownConfig, TradingNodeRegistrations,
    get_nautilus_runtime, run_paper_node, run_paper_node_with_hooks,
    verify_binance_position_mode_alignment,
};
#[cfg(feature = "paper-live-node")]
pub use paper_runtime::{
    PreparedPaperRun, prepare_live_run, prepare_live_run_with_credentials,
    prepare_local_public_paper_run, prepare_paper_run, prepare_venue_paper_run,
};

#[cfg(test)]
mod tests {
    use super::*;
    use mountainsea_core::{
        AccountBinding, ClientId, DataClientSpec, DataSubscription, ExecutionSpec, InstrumentId,
        SecretRef, StrategyRef,
    };

    fn paper_spec() -> RunSpec {
        RunSpec {
            schema_version: 1,
            run_id: RunId("paper-btc-trading".into()),
            kind: RunKind::Trading,
            trading_profile: TradingProfile::Paper,
            strategy: StrategyRef {
                key: "smoke.exec-tester".into(),
                version: "1.0.0".into(),
            },
            strategy_parameters: mountainsea_core::empty_strategy_parameters(),
            data_clients: vec![DataClientSpec {
                id: ClientId("binance-md".into()),
                venue: Venue::Binance,
                product: Product::UsdM,
                environment: DataEnvironment::Live,
                market_data_profile: MarketDataProfile::PublicStream,
                instruments: vec![InstrumentId("BTCUSDT-PERP.BINANCE".into())],
                subscriptions: vec![DataSubscription::Quotes, DataSubscription::Trades],
                credential_ref: None,
                polymarket_discovery: None,
            }],
            execution: ExecutionSpec::sandbox(
                ClientId("binance-paper".into()),
                Venue::Binance,
                Product::UsdM,
                AccountBinding("paper:btc".into()),
            ),
            risk_profile: "paper-conservative".into(),
            risk_limits: None,
        }
    }

    #[test]
    fn validates_paper_profile_and_rejects_non_paper_or_unregistered_strategy() {
        let valid = paper_spec();
        assert_eq!(validate_paper_profile(&valid), Ok(()));
        assert_eq!(validate_local_public_paper_profile(&valid), Ok(()));

        let mut live = paper_spec();
        live.trading_profile = TradingProfile::Live;
        assert_eq!(
            validate_paper_profile(&live),
            Err(PaperOrchestrationError::UnsupportedProfile)
        );
        assert_eq!(
            validate_local_public_paper_profile(&live),
            Err(PaperOrchestrationError::UnsupportedProfile)
        );

        let mut bad_strategy = paper_spec();
        bad_strategy.strategy.key = "unknown.strategy".into();
        assert_eq!(
            validate_paper_profile(&bad_strategy),
            Err(PaperOrchestrationError::UnsupportedStrategy)
        );
        assert_eq!(
            validate_local_public_paper_profile(&bad_strategy),
            Err(PaperOrchestrationError::UnsupportedStrategy)
        );

        let mut ema = paper_spec();
        ema.strategy = StrategyRef {
            key: "trend.ema-cross".into(),
            version: "1.0.0".into(),
        };
        ema.strategy_parameters = serde_json::json!({
            "fast_period": 5,
            "slow_period": 15,
            "trade_size": "0.010"
        });
        assert_eq!(validate_paper_profile(&ema), Ok(()));
        assert_eq!(validate_local_public_paper_profile(&ema), Ok(()));

        ema.strategy_parameters = serde_json::json!({
            "fast_period": 15,
            "slow_period": 5,
            "trade_size": "0.010"
        });
        assert_eq!(
            validate_local_public_paper_profile(&ema),
            Err(PaperOrchestrationError::UnsupportedStrategy)
        );
    }

    #[test]
    fn local_public_profile_rejects_credentials_without_echo() {
        let sentinel = "TRADING_CRED_SENTINEL";
        let mut with_cred = paper_spec();
        with_cred.data_clients[0].credential_ref = Some(SecretRef(sentinel.into()));
        let error = validate_local_public_paper_profile(&with_cred).unwrap_err();
        assert_eq!(error, PaperOrchestrationError::CredentialsNotAllowed);
        assert!(!error.to_string().contains(sentinel));
        assert!(!format!("{error:?}").contains(sentinel));

        let mut auth_stream = paper_spec();
        auth_stream.data_clients[0].market_data_profile = MarketDataProfile::AuthenticatedStream;
        assert_eq!(
            validate_local_public_paper_profile(&auth_stream),
            Err(PaperOrchestrationError::CredentialsNotAllowed)
        );
    }

    #[cfg(feature = "paper-live-node")]
    #[test]
    fn prepares_static_paper_registrations_without_starting_node() {
        let proxy = DataProxyUrl::parse("http://127.0.0.1:7897").unwrap();
        let prepared =
            prepare_local_public_paper_run(paper_spec(), &DataTransportOptions::with_proxy(proxy))
                .unwrap();
        assert_eq!(prepared.registrations().data_client_ids(), ["binance-md"]);
        assert_eq!(
            prepared.registrations().simulated_execution_client_ids(),
            ["binance-paper"]
        );
        assert!(!prepared.registrations().is_built());
    }

    #[test]
    fn validates_polymarket_public_paper_profile_and_rejects_venue_testnet() {
        let sample_id = "0x7ad403c3508f8e3912940fd1a913f227591145ca0614074208e0b962d5fcc422-16040015440196279900485035793550429453516625694844857319147506590755961451627.POLYMARKET";
        let pm_spec = RunSpec {
            schema_version: 1,
            run_id: RunId("paper-polymarket-trading".into()),
            kind: RunKind::Trading,
            trading_profile: TradingProfile::Paper,
            strategy: StrategyRef {
                key: "smoke.exec-tester".into(),
                version: "1.0.0".into(),
            },
            strategy_parameters: mountainsea_core::empty_strategy_parameters(),
            data_clients: vec![DataClientSpec {
                id: ClientId("polymarket-md".into()),
                venue: Venue::Polymarket,
                product: Product::Prediction,
                environment: DataEnvironment::Live,
                market_data_profile: MarketDataProfile::PublicStream,
                instruments: vec![InstrumentId(sample_id.into())],
                subscriptions: vec![
                    DataSubscription::Quotes,
                    DataSubscription::Trades,
                    DataSubscription::BookDeltas,
                ],
                credential_ref: None,
                polymarket_discovery: None,
            }],
            execution: ExecutionSpec::sandbox(
                ClientId("polymarket-paper".into()),
                Venue::Polymarket,
                Product::Prediction,
                AccountBinding("paper:polymarket".into()),
            ),
            risk_profile: "paper-conservative".into(),
            risk_limits: None,
        };
        assert_eq!(validate_paper_profile(&pm_spec), Ok(()));
        assert_eq!(validate_local_public_paper_profile(&pm_spec), Ok(()));

        #[cfg(all(feature = "paper-live-node", feature = "polymarket-data"))]
        {
            let prepared =
                prepare_local_public_paper_run(pm_spec, &DataTransportOptions::new()).unwrap();
            assert_eq!(
                prepared.registrations().data_client_ids(),
                ["polymarket-md"]
            );
            assert_eq!(
                prepared.registrations().simulated_execution_client_ids(),
                ["polymarket-paper"]
            );
            assert!(!prepared.registrations().is_built());
        }
    }
}
