//! Pure local validation and static registration for Paper LiveNode clients.

use std::collections::HashSet;

use mountainsea_core::{
    ExecutionEnvironment, ExecutionMode, RunKind, RunSpec, SpecHash, TradingProfile, Venue,
    config::canonical_spec_hash,
};

use crate::{
    BuilderError, BuiltDataClient, BuiltSimulatedExecutionClient, BuiltVenueExecutionClient,
    DataConnectionObserver, DataTransportOptions, ExecutionLifecycleObserver,
    LiveExecutionCredentials, ObservedDataClientFactory, ObservedExecutionClientFactory,
    StartupExternalClaimProbe, VenueExecutionCredentials, build_paper_execution_client,
    build_polymarket_live_execution_client,
    builders::{
        build_binance_live_execution_client_with_options,
        build_binance_venue_execution_client_with_options, build_data_client_with_options,
    },
};

fn binance_dynamic_universe_enabled(spec: &RunSpec) -> bool {
    spec.strategy_parameters
        .get("dynamic_universe")
        .and_then(|value| value.get("enabled"))
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
}

enum BuiltExecutionClientKind {
    Simulated(BuiltSimulatedExecutionClient),
    Venue(BuiltVenueExecutionClient),
}

impl BuiltExecutionClientKind {
    fn client_id(&self) -> &str {
        match self {
            Self::Simulated(client) => &client.client_id,
            Self::Venue(client) => &client.client_id,
        }
    }
}

/// Validated MountainSea configuration plus already constructed factory/config pairs.
pub struct PaperClientBuild {
    pub spec: RunSpec,
    pub spec_hash: SpecHash,
    data_clients: Vec<BuiltDataClient>,
    execution_client: BuiltExecutionClientKind,
}

/// Alias highlighting that registrations support both Sandbox Paper and simulated-venue runs.
pub type TradingNodeRegistrations = PaperNodeRegistrations;

/// Owns a configured LiveNodeBuilder with registered factory/config pairs. It owns no clients and
/// has no operation that creates or starts the node.
pub struct PaperNodeRegistrations {
    builder: nautilus_live::node::LiveNodeBuilder,
    pub(crate) spec: RunSpec,
    data_client_ids: Vec<String>,
    simulated_execution_client_ids: Vec<String>,
    venue_execution_client_ids: Vec<String>,
    strategy_key: String,
    strategy_version: String,
    data_observer: DataConnectionObserver,
    exec_observer: Option<ExecutionLifecycleObserver>,
    startup_claim_probe: Option<StartupExternalClaimProbe>,
}

impl PaperNodeRegistrations {
    #[must_use]
    pub fn data_client_ids(&self) -> &[String] {
        &self.data_client_ids
    }
    #[must_use]
    pub fn simulated_execution_client_ids(&self) -> &[String] {
        &self.simulated_execution_client_ids
    }
    #[must_use]
    pub fn venue_execution_client_ids(&self) -> &[String] {
        &self.venue_execution_client_ids
    }
    #[must_use]
    pub fn strategy_key(&self) -> &str {
        &self.strategy_key
    }
    #[must_use]
    pub fn strategy_version(&self) -> &str {
        &self.strategy_version
    }
    #[must_use]
    pub const fn is_built(&self) -> bool {
        false
    }

    pub fn into_builder(self) -> nautilus_live::node::LiveNodeBuilder {
        self.builder
    }

    #[allow(clippy::type_complexity)]
    pub(crate) fn into_parts(
        self,
    ) -> (
        nautilus_live::node::LiveNodeBuilder,
        RunSpec,
        Vec<String>,
        Vec<String>,
        DataConnectionObserver,
        Option<ExecutionLifecycleObserver>,
        Option<StartupExternalClaimProbe>,
    ) {
        (
            self.builder,
            self.spec,
            self.data_client_ids,
            self.venue_execution_client_ids,
            self.data_observer,
            self.exec_observer,
            self.startup_claim_probe,
        )
    }
}

/// Validates a Paper run and constructs only static factory/config values.
///
/// # Errors
/// Returns a safe error when the run is unsupported or an ID is duplicated.
pub fn build_paper_clients(spec: &RunSpec) -> Result<PaperClientBuild, BuilderError> {
    build_paper_clients_with_transport(spec, &DataTransportOptions::new())
}

/// Validates a Paper run and constructs static factory/config values with worker-deployment
/// transport options (such as an HTTP/HTTPS proxy URL outside `RunSpec`).
///
/// # Errors
/// Returns a safe error when the run is unsupported or an ID is duplicated.
pub fn build_paper_clients_with_transport(
    spec: &RunSpec,
    transport: &DataTransportOptions,
) -> Result<PaperClientBuild, BuilderError> {
    if spec.kind != mountainsea_core::RunKind::Trading
        || spec.trading_profile != mountainsea_core::TradingProfile::Paper
        || spec.execution.mode != mountainsea_core::ExecutionMode::Sandbox
    {
        return Err(BuilderError::Unsupported {
            path: "trading_profile",
            value: "Paper Sandbox required",
        });
    }
    let mut ids = HashSet::new();
    for id in spec
        .data_clients
        .iter()
        .map(|client| &client.id)
        .chain(std::iter::once(&spec.execution.id))
    {
        if !ids.insert(id.0.as_str()) {
            return Err(BuilderError::DuplicateClientId(id.0.clone()));
        }
    }
    mountainsea_core::config::validate_static(spec).map_err(|error| match error {
        mountainsea_core::config::ConfigError::DuplicateClientId(id) => {
            BuilderError::DuplicateClientId(id)
        }
        _ => BuilderError::Unsupported {
            path: "run_spec",
            value: "static validation failed",
        },
    })?;
    let mut strategy =
        mountainsea_strategy::static_strategy(&spec.strategy.key, &spec.strategy.version).map_err(
            |_| BuilderError::Unsupported {
                path: "strategy",
                value: "no static implementation is registered",
            },
        )?;
    strategy
        .configure(spec, spec.strategy_parameters.clone())
        .map_err(|_| BuilderError::Unsupported {
            path: "strategy.parameters",
            value: "strategy parameters or profile are incompatible",
        })?;
    if spec.strategy.key == mountainsea_strategy::SMOKE_STRATEGY_KEY {
        let total_instruments: usize = spec.data_clients.iter().map(|c| c.instruments.len()).sum();
        if total_instruments == 0 {
            return Err(BuilderError::Unsupported {
                path: "clients.data.instruments",
                value: "smoke.exec-tester requires at least one explicit instrument ID",
            });
        }
    } else {
        if mountainsea_strategy::is_native_strategy(&spec.strategy.key, &spec.strategy.version) {
            mountainsea_strategy::validate_native_strategy_parameters(
                &spec.strategy.key,
                &spec.strategy.version,
                &spec.strategy_parameters,
            )
            .map_err(|_| BuilderError::Unsupported {
                path: "strategy.parameters",
                value: "native strategy parameters are invalid",
            })?;
        } else {
            let _ = mountainsea_strategy::static_signal_strategy(
                &spec.strategy.key,
                &spec.strategy.version,
                &spec.strategy_parameters,
            )
            .map_err(|_| BuilderError::Unsupported {
                path: "strategy",
                value: "shared signal strategy is unavailable",
            })?;
        }
        let total_instruments: usize = spec.data_clients.iter().map(|c| c.instruments.len()).sum();
        let allows_dynamic_pm_discovery = spec.trading_profile == TradingProfile::Paper
            && spec.execution.mode == ExecutionMode::Sandbox
            && mountainsea_strategy::is_native_strategy(&spec.strategy.key, &spec.strategy.version)
            && spec.data_clients.iter().any(|c| {
                c.venue == Venue::Polymarket
                    && c.polymarket_discovery
                        .as_ref()
                        .is_some_and(|d| !d.is_empty())
            });
        if total_instruments == 0 && !allows_dynamic_pm_discovery {
            return Err(BuilderError::Unsupported {
                path: "clients.data.instruments",
                value: "Paper strategies require at least one instrument",
            });
        }
    }
    let load_all_binance_usdt_perps = binance_dynamic_universe_enabled(spec);
    let data_clients = spec
        .data_clients
        .iter()
        .map(|client| {
            build_data_client_with_options(client, transport, load_all_binance_usdt_perps)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let execution_client = build_paper_execution_client(&spec.execution)?;
    Ok(PaperClientBuild {
        spec: spec.clone(),
        spec_hash: canonical_spec_hash(spec),
        data_clients,
        execution_client: BuiltExecutionClientKind::Simulated(execution_client),
    })
}

/// Validates a simulated-venue (`Testnet` or `Demo`) Paper run and constructs static Binance data
/// and execution factory/config pairs using explicit worker-resolved credentials.
///
/// Mainnet `Live` runs are strictly rejected here.
///
/// # Errors
///
/// Returns a safe error when the run is unsupported, missing required features, or has duplicate
/// client IDs.
pub fn build_venue_paper_clients_with_transport(
    spec: &RunSpec,
    credentials: &VenueExecutionCredentials,
    transport: &DataTransportOptions,
) -> Result<PaperClientBuild, BuilderError> {
    if spec.kind != RunKind::Trading
        || spec.trading_profile != TradingProfile::Paper
        || spec.execution.mode != ExecutionMode::Venue
        || !spec
            .execution
            .environment
            .is_some_and(ExecutionEnvironment::is_simulated_venue)
    {
        return Err(BuilderError::Unsupported {
            path: "trading_profile",
            value: "Paper simulated-venue (testnet/demo) profile required",
        });
    }
    validate_common_trading_spec(spec)?;
    let load_all_binance_usdt_perps = binance_dynamic_universe_enabled(spec);
    let data_clients = spec
        .data_clients
        .iter()
        .map(|client| {
            build_data_client_with_options(client, transport, load_all_binance_usdt_perps)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let instruments = spec
        .data_clients
        .iter()
        .flat_map(|client| client.instruments.iter().cloned())
        .collect::<Vec<_>>();
    let execution_client = build_binance_venue_execution_client_with_options(
        &spec.execution,
        &instruments,
        credentials,
        transport,
        load_all_binance_usdt_perps,
    )?;
    Ok(PaperClientBuild {
        spec: spec.clone(),
        spec_hash: canonical_spec_hash(spec),
        data_clients,
        execution_client: BuiltExecutionClientKind::Venue(execution_client),
    })
}

/// Validates and builds static Binance USD-M **Mainnet Live** data + execution factories/configs
/// without touching the network. Callers MUST pass the 4-layer Live safety gates first.
pub fn build_live_clients_with_transport(
    spec: &RunSpec,
    credentials: &VenueExecutionCredentials,
    transport: &DataTransportOptions,
) -> Result<PaperClientBuild, BuilderError> {
    if spec.trading_profile != TradingProfile::Live
        || spec.execution.mode != ExecutionMode::Venue
        || spec.execution.environment != Some(ExecutionEnvironment::Live)
    {
        return Err(BuilderError::Unsupported {
            path: "trading_profile",
            value: "Live Mainnet Venue trading profile required",
        });
    }
    validate_common_trading_spec(spec)?;
    let load_all_binance_usdt_perps = binance_dynamic_universe_enabled(spec);
    let data_clients = spec
        .data_clients
        .iter()
        .map(|client| {
            build_data_client_with_options(client, transport, load_all_binance_usdt_perps)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let instruments = spec
        .data_clients
        .iter()
        .flat_map(|client| client.instruments.iter().cloned())
        .collect::<Vec<_>>();
    let execution_client = build_binance_live_execution_client_with_options(
        &spec.execution,
        &instruments,
        credentials,
        transport,
        load_all_binance_usdt_perps,
    )?;
    Ok(PaperClientBuild {
        spec: spec.clone(),
        spec_hash: canonical_spec_hash(spec),
        data_clients,
        execution_client: BuiltExecutionClientKind::Venue(execution_client),
    })
}

/// Validates and builds venue-dispatched **Mainnet Live** data + execution factories/configs
/// (Binance USD-M or Polymarket Prediction) without touching the network.
///
/// Callers MUST enforce all 4 Live safety gates before invoking this builder.
pub fn build_live_clients_for_venue_with_transport(
    spec: &RunSpec,
    credentials: &LiveExecutionCredentials,
    transport: &DataTransportOptions,
) -> Result<PaperClientBuild, BuilderError> {
    if spec.trading_profile != TradingProfile::Live
        || spec.execution.mode != ExecutionMode::Venue
        || spec.execution.environment != Some(ExecutionEnvironment::Live)
    {
        return Err(BuilderError::Unsupported {
            path: "trading_profile",
            value: "Live Mainnet Venue trading profile required",
        });
    }
    validate_common_trading_spec(spec)?;
    let load_all_binance_usdt_perps = binance_dynamic_universe_enabled(spec);
    let data_clients = spec
        .data_clients
        .iter()
        .map(|client| {
            build_data_client_with_options(client, transport, load_all_binance_usdt_perps)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let instruments = spec
        .data_clients
        .iter()
        .flat_map(|client| client.instruments.iter().cloned())
        .collect::<Vec<_>>();
    let execution_client = match (spec.execution.venue, credentials) {
        (Venue::Binance, LiveExecutionCredentials::Binance(binance_creds)) => {
            build_binance_live_execution_client_with_options(
                &spec.execution,
                &instruments,
                binance_creds,
                transport,
                load_all_binance_usdt_perps,
            )?
        }
        (Venue::Polymarket, LiveExecutionCredentials::Polymarket(pm_creds)) => {
            let discovery = spec
                .data_clients
                .first()
                .and_then(|client| client.polymarket_discovery.as_ref());
            build_polymarket_live_execution_client(
                &spec.execution,
                &instruments,
                discovery,
                pm_creds,
                transport,
            )?
        }
        _ => {
            return Err(BuilderError::Unsupported {
                path: "credentials",
                value: "credential carrier does not match execution venue",
            });
        }
    };
    Ok(PaperClientBuild {
        spec: spec.clone(),
        spec_hash: canonical_spec_hash(spec),
        data_clients,
        execution_client: BuiltExecutionClientKind::Venue(execution_client),
    })
}

fn validate_common_trading_spec(spec: &RunSpec) -> Result<(), BuilderError> {
    let mut ids = HashSet::new();
    for id in spec
        .data_clients
        .iter()
        .map(|client| &client.id)
        .chain(std::iter::once(&spec.execution.id))
    {
        if !ids.insert(id.0.as_str()) {
            return Err(BuilderError::DuplicateClientId(id.0.clone()));
        }
    }
    mountainsea_core::config::validate_static(spec).map_err(|error| match error {
        mountainsea_core::config::ConfigError::DuplicateClientId(id) => {
            BuilderError::DuplicateClientId(id)
        }
        _ => BuilderError::Unsupported {
            path: "run_spec",
            value: "static validation failed",
        },
    })?;
    let mut strategy =
        mountainsea_strategy::static_strategy(&spec.strategy.key, &spec.strategy.version).map_err(
            |_| BuilderError::Unsupported {
                path: "strategy",
                value: "no static implementation is registered",
            },
        )?;
    strategy
        .configure(spec, spec.strategy_parameters.clone())
        .map_err(|_| BuilderError::Unsupported {
            path: "strategy.parameters",
            value: "strategy parameters or profile are incompatible",
        })?;
    if spec.strategy.key == mountainsea_strategy::SMOKE_STRATEGY_KEY {
        let total_instruments: usize = spec.data_clients.iter().map(|c| c.instruments.len()).sum();
        if total_instruments == 0 {
            return Err(BuilderError::Unsupported {
                path: "clients.data.instruments",
                value: "smoke.exec-tester requires at least one explicit instrument ID",
            });
        }
    } else {
        if mountainsea_strategy::is_native_strategy(&spec.strategy.key, &spec.strategy.version) {
            mountainsea_strategy::validate_native_strategy_parameters(
                &spec.strategy.key,
                &spec.strategy.version,
                &spec.strategy_parameters,
            )
            .map_err(|_| BuilderError::Unsupported {
                path: "strategy.parameters",
                value: "native strategy parameters are invalid",
            })?;
        } else {
            let _ = mountainsea_strategy::static_signal_strategy(
                &spec.strategy.key,
                &spec.strategy.version,
                &spec.strategy_parameters,
            )
            .map_err(|_| BuilderError::Unsupported {
                path: "strategy",
                value: "shared signal strategy is unavailable",
            })?;
        }
        let total_instruments: usize = spec.data_clients.iter().map(|c| c.instruments.len()).sum();
        if total_instruments == 0 {
            return Err(BuilderError::Unsupported {
                path: "clients.data.instruments",
                value: "Trading strategies require at least one instrument",
            });
        }
    }
    Ok(())
}

/// Registers preconstructed factories and configs with Nautilus' public builder APIs.
/// No client `create` method is called here, and no live node is built or run.
///
/// # Errors
/// Returns an error if Nautilus builder registration rejects a client ID.
pub fn assemble_paper_node(build: PaperClientBuild) -> anyhow::Result<PaperNodeRegistrations> {
    use nautilus_common::enums::Environment;
    use nautilus_live::config::{LiveExecutionEngineConfig, LiveRiskEngineConfig};
    use nautilus_model::identifiers::{StrategyId, TraderId, Venue as NautilusVenue};
    use std::collections::HashSet;

    let mut client_ids = HashSet::new();
    for id in build
        .data_clients
        .iter()
        .map(|client| client.client_id.as_str())
        .chain(std::iter::once(build.execution_client.client_id()))
    {
        if !client_ids.insert(id) {
            return Err(anyhow::anyhow!(
                "duplicate client ID in Paper node registration"
            ));
        }
    }
    const PAPER_DELAY_POST_STOP_SECS: u64 = 2;
    const VENUE_DELAY_POST_STOP_SECS: u64 = 5;
    const POLYMARKET_LIVE_DELAY_POST_STOP_SECS: u64 = 30;
    const PAPER_TIMEOUT_DISCONNECTION_SECS: u64 = 5;
    const POLYMARKET_LIVE_TIMEOUT_DISCONNECTION_SECS: u64 = 30;
    const VENUE_TIMEOUT_CONNECTION_SECS: u64 = 30;
    const VENUE_TIMEOUT_RECONCILIATION_SECS: u64 = 30;

    let is_venue_exec = matches!(build.execution_client, BuiltExecutionClientKind::Venue(_));
    let is_polymarket_venue_exec = is_venue_exec && build.spec.execution.venue == Venue::Polymarket;
    let logging_options = crate::logging::RuntimeLoggingOptions::from_env();
    let logger_config = logging_options.build_nautilus_logger_config(&build.spec.run_id.0);
    if let Some(summary) = logging_options.file_logging_summary(&build.spec.run_id.0) {
        eprintln!("mountainsea trading worker file logging enabled: {summary}");
    }
    let (cache_config, cache_customized) = resolve_live_cache_config_from_env();
    if cache_customized {
        eprintln!(
            "mountainsea trading worker cache config: data_capacity={} bar_capacity={}",
            cache_config.data_capacity, cache_config.bar_capacity
        );
    }
    let mut builder = nautilus_live::node::LiveNode::builder(
        TraderId::from("MOUNTAINSEA-001"),
        Environment::Live,
    )?
    .with_logging(logger_config)
    .with_cache_config(cache_config)
    .with_delay_post_stop_secs(if is_polymarket_venue_exec {
        POLYMARKET_LIVE_DELAY_POST_STOP_SECS
    } else if is_venue_exec {
        VENUE_DELAY_POST_STOP_SECS
    } else {
        PAPER_DELAY_POST_STOP_SECS
    })
    .with_timeout_disconnection_secs(if is_polymarket_venue_exec {
        POLYMARKET_LIVE_TIMEOUT_DISCONNECTION_SECS
    } else {
        PAPER_TIMEOUT_DISCONNECTION_SECS
    });
    let dynamic_binance_universe = binance_dynamic_universe_enabled(&build.spec);
    let symbol_config_sync = match &build.execution_client {
        BuiltExecutionClientKind::Venue(exec) => exec.symbol_config_sync.clone(),
        BuiltExecutionClientKind::Simulated(_) => None,
    };
    let data_client_ids = build
        .data_clients
        .iter()
        .map(|client| client.client_id.clone())
        .collect::<Vec<_>>();
    let data_observer = DataConnectionObserver::new(data_client_ids.clone());
    for client in build.data_clients {
        let mut factory = ObservedDataClientFactory::wrap(client.factory, data_observer.clone());
        if let Some(ref sync) = symbol_config_sync {
            factory = factory.with_symbol_config_sync(sync.clone());
        }
        builder = builder.add_data_client(Some(client.client_id), Box::new(factory), client.config)?;
    }

    let mut simulated_execution_client_ids = Vec::new();
    let mut venue_execution_client_ids = Vec::new();
    let (exec_observer, startup_claim_probe) = match build.execution_client {
        BuiltExecutionClientKind::Simulated(exec) => {
            simulated_execution_client_ids.push(exec.client_id.clone());
            builder = builder.add_simulated_exec_client(
                Some(exec.client_id),
                exec.factory,
                exec.config,
            )?;
            (None, None)
        }
        BuiltExecutionClientKind::Venue(exec) => {
            let rec = build
                .spec
                .execution
                .reconciliation
                .clone()
                .unwrap_or_default();
            // When `dynamic_universe` is enabled, keep `reconciliation_instrument_ids = None` so
            // open positions/orders on dynamically added satellite symbols survive worker restarts
            // instead of being filtered out by the static core instrument list.
            let reconciliation_instrument_ids = if dynamic_binance_universe {
                None
            } else {
                let ids = build
                    .spec
                    .data_clients
                    .iter()
                    .flat_map(|client| client.instruments.iter().map(|id| id.0.clone()))
                    .collect::<Vec<_>>();
                (!ids.is_empty()).then_some(ids)
            };
            let exec_engine_config = LiveExecutionEngineConfig {
                reconciliation: true,
                reconciliation_lookback_mins: rec.lookback_mins,
                reconciliation_instrument_ids,
                open_check_interval_secs: rec.open_check_interval_secs.map(|s| s as f64),
                position_check_interval_secs: rec.position_check_interval_secs.map(|s| s as f64),
                ..Default::default()
            };
            let risk_engine_venue = match build.spec.execution.venue {
                Venue::Binance => NautilusVenue::new("BINANCE"),
                Venue::Polymarket => NautilusVenue::new("POLYMARKET"),
            };
            let risk_engine_config = LiveRiskEngineConfig {
                full_position_exit_venues: vec![risk_engine_venue],
                ..Default::default()
            };
            venue_execution_client_ids.push(exec.client_id.clone());
            let observer = ExecutionLifecycleObserver::new(venue_execution_client_ids.clone());
            let mut wrapped_factory =
                ObservedExecutionClientFactory::wrap(exec.factory, observer.clone());
            if let Some((expected_oms_mode, probe)) = exec.position_mode_guard {
                wrapped_factory =
                    wrapped_factory.with_position_mode_guard(expected_oms_mode, probe);
            }
            if let Some(sync) = exec.symbol_config_sync {
                wrapped_factory = wrapped_factory.with_symbol_config_sync(sync);
            }
            let startup_claim_probe = exec.startup_claim_probe;
            let wrapped_factory = Box::new(wrapped_factory);
            builder = builder
                .with_exec_engine_config(exec_engine_config)
                .with_risk_engine_config(risk_engine_config)
                .with_reconciliation(true)
                .with_timeout_connection_secs(VENUE_TIMEOUT_CONNECTION_SECS)
                .with_timeout_reconciliation_secs(VENUE_TIMEOUT_RECONCILIATION_SECS)
                .add_exec_client(Some(exec.client_id), wrapped_factory, exec.config)?;
            if let Some(mins) = rec.lookback_mins {
                builder = builder.with_reconciliation_lookback_mins(mins);
            }
            (Some(observer), startup_claim_probe)
        }
    };
    let spec = build.spec;
    let strategy_key = spec.strategy.key.clone();
    let strategy_version = spec.strategy.version.clone();
    if strategy_key == mountainsea_strategy::SMOKE_STRATEGY_KEY {
        let _strategy =
            crate::smoke::NautilusSmokeStrategy::new(StrategyId::from("SMOKE-001"), &spec, None)?;
    } else if mountainsea_strategy::is_native_strategy(&strategy_key, &strategy_version) {
        struct DryRunNativeRegistrar;
        impl mountainsea_strategy::NativeStrategyRegistrar for DryRunNativeRegistrar {
            fn register_strategy<T>(&mut self, _strategy: T) -> anyhow::Result<()>
            where
                T: nautilus_trading::strategy::Strategy
                    + nautilus_trading::strategy::StrategyNative
                    + nautilus_common::actor::DataActorNative
                    + nautilus_common::component::Component
                    + std::fmt::Debug
                    + 'static,
            {
                Ok(())
            }
        }

        let data_client = spec
            .data_clients
            .first()
            .ok_or_else(|| anyhow::anyhow!("native Paper strategy requires a data client"))?;
        let instruments = data_client
            .instruments
            .iter()
            .map(|raw_instrument| {
                raw_instrument
                    .0
                    .parse::<nautilus_model::identifiers::InstrumentId>()
                    .map_err(|_| {
                        anyhow::anyhow!("invalid canonical instrument ID for native Paper strategy")
                    })
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        let allows_dynamic_pm_discovery = spec.trading_profile == TradingProfile::Paper
            && spec.execution.mode == ExecutionMode::Sandbox
            && data_client.venue == Venue::Polymarket
            && data_client
                .polymarket_discovery
                .as_ref()
                .is_some_and(|d| !d.is_empty());
        if instruments.is_empty() && !allows_dynamic_pm_discovery {
            return Err(anyhow::anyhow!(
                "native Paper strategy requires at least one instrument"
            ));
        }
        let mut bar_types = Vec::new();
        for &instrument_id in &instruments {
            for subscription in &data_client.subscriptions {
                if let mountainsea_core::DataSubscription::Bars(interval) = subscription {
                    bar_types.push(crate::to_nautilus_bar_type(instrument_id, *interval));
                }
            }
        }
        let ctx = mountainsea_strategy::NativeStrategyLaunchContext {
            strategy_id: StrategyId::from(crate::NATIVE_STRATEGY_ID),
            client_id: Some(nautilus_model::identifiers::ClientId::from(
                data_client.id.0.as_str(),
            )),
            instruments,
            subscriptions: data_client.subscriptions.clone(),
            bar_types,
            parameters: spec.strategy_parameters.clone(),
            metrics_sink: None,
        };
        let registered = mountainsea_strategy::register_native_strategy(
            &strategy_key,
            &strategy_version,
            ctx.clone(),
            &mut DryRunNativeRegistrar,
        )
        .map_err(|err| anyhow::anyhow!("native Paper strategy validation failed: {err}"))?;
        let registered = if registered {
            true
        } else {
            let mut host = crate::external::NativeRegistrarHost::DryRun;
            crate::external::register_external_native_strategy(
                &strategy_key,
                &strategy_version,
                ctx,
                &mut host,
            )
            .map_err(|err| {
                anyhow::anyhow!("external native Paper strategy validation failed: {err}")
            })?
        };
        if !registered {
            return Err(anyhow::anyhow!("native Paper strategy is not registered"));
        }
    } else {
        let _signal = mountainsea_strategy::static_signal_strategy(
            &spec.strategy.key,
            &spec.strategy.version,
            &spec.strategy_parameters,
        )
        .map_err(|_| anyhow::anyhow!("shared Paper strategy parameters are invalid"))?;
        let instruments = spec
            .data_clients
            .iter()
            .flat_map(|client| client.instruments.iter())
            .collect::<Vec<_>>();
        if instruments.is_empty() {
            return Err(anyhow::anyhow!(
                "shared Paper strategy requires at least one instrument"
            ));
        }
        for raw_instrument in instruments {
            let _instrument_id: nautilus_model::identifiers::InstrumentId =
                raw_instrument.0.parse().map_err(|_| {
                    anyhow::anyhow!("invalid canonical instrument ID for shared Paper strategy")
                })?;
        }
    }
    Ok(PaperNodeRegistrations {
        builder,
        spec,
        data_client_ids,
        simulated_execution_client_ids,
        venue_execution_client_ids,
        strategy_key,
        strategy_version,
        data_observer,
        exec_observer,
        startup_claim_probe,
    })
}

#[cfg(feature = "paper-live-node")]
const MAX_CACHE_CAPACITY: usize = 1_000_000;

#[cfg(feature = "paper-live-node")]
fn parse_cache_capacity_override(var_name: &str, raw: Option<&str>) -> Option<usize> {
    let trimmed = raw?.trim();
    if trimmed.is_empty() {
        return None;
    }
    match trimmed.parse::<usize>() {
        Ok(val) if (1..=MAX_CACHE_CAPACITY).contains(&val) => Some(val),
        Ok(val) => {
            eprintln!(
                "warn: {var_name}={val} is out of valid range [1, {MAX_CACHE_CAPACITY}]; using Nautilus default"
            );
            None
        }
        Err(_) => {
            eprintln!(
                "warn: invalid {var_name}='{trimmed}' (expected integer in [1, {MAX_CACHE_CAPACITY}]); using Nautilus default"
            );
            None
        }
    }
}

#[cfg(feature = "paper-live-node")]
fn build_live_cache_config(
    data_capacity_raw: Option<&str>,
    bar_capacity_raw: Option<&str>,
) -> (nautilus_common::cache::CacheConfig, bool) {
    let mut cfg = nautilus_common::cache::CacheConfig::default();
    let mut customized = false;
    if let Some(cap) =
        parse_cache_capacity_override("MOUNTAINSEA_CACHE_DATA_CAPACITY", data_capacity_raw)
    {
        cfg.data_capacity = cap;
        customized = true;
    }
    if let Some(cap) =
        parse_cache_capacity_override("MOUNTAINSEA_CACHE_BAR_CAPACITY", bar_capacity_raw)
    {
        cfg.bar_capacity = cap;
        customized = true;
    }
    (cfg, customized)
}

#[cfg(feature = "paper-live-node")]
fn resolve_live_cache_config_from_env() -> (nautilus_common::cache::CacheConfig, bool) {
    let data_cap = std::env::var("MOUNTAINSEA_CACHE_DATA_CAPACITY").ok();
    let bar_cap = std::env::var("MOUNTAINSEA_CACHE_BAR_CAPACITY").ok();
    build_live_cache_config(data_cap.as_deref(), bar_cap.as_deref())
}

#[cfg(all(test, feature = "paper-live-node"))]
mod cache_config_tests {
    use super::*;

    #[test]
    fn live_cache_config_defaults_and_valid_overrides_apply_cleanly() {
        let (def, customized) = build_live_cache_config(None, None);
        assert!(!customized);
        assert_eq!(def.data_capacity, 10_000);
        assert_eq!(def.bar_capacity, 10_000);

        let (custom, customized) = build_live_cache_config(Some("500"), Some("1500"));
        assert!(customized);
        assert_eq!(custom.data_capacity, 500);
        assert_eq!(custom.bar_capacity, 1_500);

        let (fallback, customized) = build_live_cache_config(Some("0"), Some("invalid"));
        assert!(!customized);
        assert_eq!(fallback.data_capacity, 10_000);
        assert_eq!(fallback.bar_capacity, 10_000);
    }
}
