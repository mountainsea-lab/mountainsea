use nautilus_model::identifiers::StrategyId;
use nautilus_trading::{
    nautilus_strategy,
    strategy::{StrategyConfig, StrategyCore},
};

#[derive(Debug)]
pub struct NautilusSmokeStrategy {
    core: StrategyCore,
}

impl NautilusSmokeStrategy {
    pub fn new(strategy_id: StrategyId, run: &mountainsea_core::RunSpec) -> anyhow::Result<Self> {
        let mut registered =
            mountainsea_strategy::static_strategy(&run.strategy.key, &run.strategy.version)
                .map_err(|_| anyhow::anyhow!("Paper strategy is not statically registered"))?;
        registered
            .configure(run, serde_json::json!({}))
            .map_err(|_| anyhow::anyhow!("Paper strategy configuration is incompatible"))?;
        Ok(Self {
            core: StrategyCore::new(StrategyConfig {
                strategy_id: Some(strategy_id),
                manage_stop: false,
                ..Default::default()
            }),
        })
    }
}

nautilus_strategy!(NautilusSmokeStrategy);

impl nautilus_common::actor::DataActor for NautilusSmokeStrategy {}
