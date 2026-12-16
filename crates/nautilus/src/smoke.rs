use std::{collections::HashSet, str::FromStr};

use mountainsea_core::DataSubscription;
use nautilus_common::actor::DataActor;
use nautilus_model::{
    data::{QuoteTick, TradeTick},
    identifiers::{ClientId as NautilusClientId, InstrumentId, StrategyId},
    instruments::{Instrument, InstrumentAny},
};
use nautilus_trading::{
    nautilus_strategy,
    strategy::{StrategyConfig, StrategyCore},
};

use crate::readiness::StrategyReadinessReporter;

#[derive(Clone, Debug)]
struct SubscriptionPlan {
    client_id: NautilusClientId,
    instruments: Vec<InstrumentId>,
    subscriptions: Vec<DataSubscription>,
}

/// Order-free native Rust smoke strategy for Paper runtime wiring and readiness observation.
///
/// Subscribes only to the read-only market-data streams declared in `RunSpec` and never creates
/// or submits orders.
#[derive(Debug)]
pub struct NautilusSmokeStrategy {
    core: StrategyCore,
    plans: Vec<SubscriptionPlan>,
    requested_instruments: HashSet<InstrumentId>,
    readiness: Option<StrategyReadinessReporter>,
    logged_instruments: HashSet<InstrumentId>,
    logged_first_market_data: bool,
}

impl NautilusSmokeStrategy {
    pub fn new(
        strategy_id: StrategyId,
        run: &mountainsea_core::RunSpec,
        readiness: Option<StrategyReadinessReporter>,
    ) -> anyhow::Result<Self> {
        let mut registered =
            mountainsea_strategy::static_strategy(&run.strategy.key, &run.strategy.version)
                .map_err(|_| anyhow::anyhow!("Paper strategy is not statically registered"))?;
        registered
            .configure(run, serde_json::json!({}))
            .map_err(|_| anyhow::anyhow!("Paper strategy configuration is incompatible"))?;

        let mut plans = Vec::with_capacity(run.data_clients.len());
        let mut requested_instruments = HashSet::new();
        for data_client in &run.data_clients {
            let client_id = NautilusClientId::from(data_client.id.0.as_str());
            let mut instruments = Vec::with_capacity(data_client.instruments.len());
            for raw_id in &data_client.instruments {
                let instrument_id = InstrumentId::from_str(&raw_id.0).map_err(|_| {
                    anyhow::anyhow!("invalid canonical instrument ID in Paper strategy config")
                })?;
                requested_instruments.insert(instrument_id);
                instruments.push(instrument_id);
            }
            plans.push(SubscriptionPlan {
                client_id,
                instruments,
                subscriptions: data_client.subscriptions.clone(),
            });
        }

        Ok(Self {
            core: StrategyCore::new(StrategyConfig {
                strategy_id: Some(strategy_id),
                manage_stop: false,
                ..Default::default()
            }),
            plans,
            requested_instruments,
            readiness,
            logged_instruments: HashSet::new(),
            logged_first_market_data: false,
        })
    }

    fn note_instrument_ready(&mut self, instrument_id: InstrumentId, source: &'static str) {
        if !self.requested_instruments.contains(&instrument_id) {
            return;
        }
        if self.logged_instruments.insert(instrument_id) {
            log::info!(
                "Paper smoke strategy observed instrument ready ({source}): instrument_id={instrument_id}"
            );
        }
        if let Some(readiness) = &self.readiness {
            readiness.on_instrument(&instrument_id);
        }
    }
}

nautilus_strategy!(NautilusSmokeStrategy, {
    fn on_start(&mut self) -> anyhow::Result<()> {
        log::info!(
            "Paper smoke strategy started (order-free, read-only subscriptions): instruments={}",
            self.requested_instruments.len()
        );
        if let Some(readiness) = &self.readiness {
            readiness.on_strategy_started();
        }

        let plans = self.plans.clone();
        for plan in plans {
            for instrument_id in plan.instruments {
                // Startup data-client connection flushes loaded instruments into cache before
                // trader startup; check cache immediately and also subscribe for updates.
                if self.cache().instrument(&instrument_id).is_some() {
                    self.note_instrument_ready(instrument_id, "cache");
                }
                self.subscribe_instrument(instrument_id, Some(plan.client_id), None);
                for subscription in &plan.subscriptions {
                    match subscription {
                        DataSubscription::Quotes => {
                            self.subscribe_quotes(instrument_id, Some(plan.client_id), None);
                        }
                        DataSubscription::Trades => {
                            self.subscribe_trades(instrument_id, Some(plan.client_id), None);
                        }
                    }
                }
            }
        }
        Ok(())
    }
});

impl DataActor for NautilusSmokeStrategy {
    fn on_instrument(&mut self, instrument: &InstrumentAny) -> anyhow::Result<()> {
        self.note_instrument_ready(instrument.id(), "callback");
        Ok(())
    }

    fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        if !self.requested_instruments.contains(&quote.instrument_id) {
            return Ok(());
        }
        if !self.logged_first_market_data {
            self.logged_first_market_data = true;
            log::info!(
                "Paper smoke strategy observed first market data (quote): instrument_id={} bid={} ask={} ts_event={}",
                quote.instrument_id,
                quote.bid_price,
                quote.ask_price,
                quote.ts_event
            );
        }
        if let Some(readiness) = &self.readiness {
            readiness.on_quote(quote);
        }
        Ok(())
    }

    fn on_trade(&mut self, trade: &TradeTick) -> anyhow::Result<()> {
        if !self.requested_instruments.contains(&trade.instrument_id) {
            return Ok(());
        }
        if !self.logged_first_market_data {
            self.logged_first_market_data = true;
            log::info!(
                "Paper smoke strategy observed first market data (trade): instrument_id={} price={} size={} ts_event={}",
                trade.instrument_id,
                trade.price,
                trade.size,
                trade.ts_event
            );
        }
        if let Some(readiness) = &self.readiness {
            readiness.on_trade(trade);
        }
        Ok(())
    }
}
