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
    if spec.strategy.key != "smoke.exec-tester" || spec.strategy.version != "1.0.0" {
        return Err(BuilderError::Unsupported {
            path: "strategy",
            value: "no static implementation is registered",
        });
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
    let _strategy =
        crate::smoke::NautilusSmokeStrategy::new(StrategyId::from("SMOKE-001"), &spec, None)?;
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
