//! Pure local validation and static registration for Paper LiveNode clients.

use std::collections::HashSet;

use mountainsea_core::{RunSpec, SpecHash, config::canonical_spec_hash};

use crate::{
    BuilderError, BuiltDataClient, BuiltSimulatedExecutionClient, DataConnectionObserver,
    DataTransportOptions, ObservedDataClientFactory, build_data_client_with_transport,
    build_paper_execution_client,
};

/// Validated MountainSea configuration plus already constructed factory/config pairs.
pub struct PaperClientBuild {
    pub spec: RunSpec,
    pub spec_hash: SpecHash,
    data_clients: Vec<BuiltDataClient>,
    execution_client: BuiltSimulatedExecutionClient,
}

/// Owns a configured LiveNodeBuilder with registered factory/config pairs. It owns no clients and
/// has no operation that creates or starts the node.
pub struct PaperNodeRegistrations {
    builder: nautilus_live::node::LiveNodeBuilder,
    pub(crate) spec: RunSpec,
    data_client_ids: Vec<String>,
    simulated_execution_client_ids: Vec<String>,
    strategy_key: String,
    strategy_version: String,
    data_observer: DataConnectionObserver,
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

    pub(crate) fn into_parts(
        self,
    ) -> (
        nautilus_live::node::LiveNodeBuilder,
        RunSpec,
        Vec<String>,
        DataConnectionObserver,
    ) {
        (
            self.builder,
            self.spec,
            self.data_client_ids,
            self.data_observer,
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
    if spec.strategy.key != mountainsea_strategy::SMOKE_STRATEGY_KEY {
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
                value: "Paper strategies require at least one instrument",
            });
        }
    }
    let data_clients = spec
        .data_clients
        .iter()
        .map(|client| build_data_client_with_transport(client, transport))
        .collect::<Result<Vec<_>, _>>()?;
    let execution_client = build_paper_execution_client(&spec.execution)?;
    Ok(PaperClientBuild {
        spec: spec.clone(),
        spec_hash: canonical_spec_hash(spec),
        data_clients,
        execution_client,
    })
}

/// Registers preconstructed factories and configs with Nautilus' public builder APIs.
/// No client `create` method is called here, and no live node is built or run.
///
/// # Errors
/// Returns an error if Nautilus builder registration rejects a client ID.
pub fn assemble_paper_node(build: PaperClientBuild) -> anyhow::Result<PaperNodeRegistrations> {
    use nautilus_common::enums::Environment;
    use nautilus_model::identifiers::{StrategyId, TraderId};
    use std::collections::HashSet;

    let mut client_ids = HashSet::new();
    for id in build
        .data_clients
        .iter()
        .map(|client| &client.client_id)
        .chain(std::iter::once(&build.execution_client.client_id))
    {
        if !client_ids.insert(id.as_str()) {
            return Err(anyhow::anyhow!(
                "duplicate client ID in Paper node registration"
            ));
        }
    }
    const PAPER_DELAY_POST_STOP_SECS: u64 = 2;
    const PAPER_TIMEOUT_DISCONNECTION_SECS: u64 = 5;

    let mut builder = nautilus_live::node::LiveNode::builder(
        TraderId::from("MOUNTAINSEA-001"),
        Environment::Live,
    )?
    .with_delay_post_stop_secs(PAPER_DELAY_POST_STOP_SECS)
    .with_timeout_disconnection_secs(PAPER_TIMEOUT_DISCONNECTION_SECS);
    let data_client_ids = build
        .data_clients
        .iter()
        .map(|client| client.client_id.clone())
        .collect::<Vec<_>>();
    let data_observer = DataConnectionObserver::new(data_client_ids.clone());
    let simulated_execution_client_ids = vec![build.execution_client.client_id.clone()];
    for client in build.data_clients {
        let factory = Box::new(ObservedDataClientFactory::wrap(
            client.factory,
            data_observer.clone(),
        ));
        builder = builder.add_data_client(Some(client.client_id), factory, client.config)?;
    }
    let exec = build.execution_client;
    builder = builder.add_simulated_exec_client(Some(exec.client_id), exec.factory, exec.config)?;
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
        if instruments.is_empty() {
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
        };
        let registered = mountainsea_strategy::register_native_strategy(
            &strategy_key,
            &strategy_version,
            ctx,
            &mut DryRunNativeRegistrar,
        )
        .map_err(|err| anyhow::anyhow!("native Paper strategy validation failed: {err}"))?;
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
        strategy_key,
        strategy_version,
        data_observer,
    })
}
