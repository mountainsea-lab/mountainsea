use std::{collections::HashSet, str::FromStr};

use mountainsea_core::DataSubscription;
use nautilus_common::actor::DataActor;
use nautilus_model::{
    data::{Bar, OrderBookDeltas, QuoteTick, TradeTick},
    enums::BookType,
    identifiers::{ClientId as NautilusClientId, InstrumentId, StrategyId},
    instruments::{Instrument, InstrumentAny},
};
use nautilus_trading::{
    nautilus_strategy,
    strategy::{Strategy, StrategyConfig, StrategyCore},
};

use crate::{
    builders::to_nautilus_bar_type,
    readiness::StrategyReadinessReporter,
    telemetry::{PaperAccountSnapshot, PaperPositionSnapshot, PaperTelemetrySink},
};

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
    telemetry: Option<PaperTelemetrySink>,
    logged_instruments: HashSet<InstrumentId>,
    logged_first_market_data: bool,
    market_data_events: u64,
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
            telemetry: None,
            logged_instruments: HashSet::new(),
            logged_first_market_data: false,
            market_data_events: 0,
        })
    }

    #[must_use]
    pub fn with_telemetry(mut self, telemetry: PaperTelemetrySink) -> Self {
        self.telemetry = Some(telemetry);
        self
    }

    fn refresh_portfolio_telemetry(&self) {
        let Some(ref telemetry) = self.telemetry else {
            return;
        };
        let Some(first_instrument) = self.requested_instruments.iter().next().copied() else {
            return;
        };
        let portfolio = self.portfolio();
        let venue = first_instrument.venue;
        let equity = portfolio
            .equity(&venue, None)
            .into_iter()
            .map(|(currency, money)| (currency.to_string(), money.to_string()))
            .collect();
        let balances_locked = portfolio
            .balances_locked(&venue, None)
            .into_iter()
            .map(|(currency, money)| (currency.to_string(), money.to_string()))
            .collect();
        let unrealized_pnls = portfolio
            .unrealized_pnls(&venue, None)
            .unwrap_or_default()
            .into_iter()
            .map(|(currency, money)| (currency.to_string(), money.to_string()))
            .collect();
        let realized_pnls = portfolio
            .realized_pnls(&venue, None)
            .unwrap_or_default()
            .into_iter()
            .map(|(currency, money)| (currency.to_string(), money.to_string()))
            .collect();
        let total_pnls = portfolio
            .total_pnls(&venue, None)
            .unwrap_or_default()
            .into_iter()
            .map(|(currency, money)| (currency.to_string(), money.to_string()))
            .collect();

        let mut instruments: Vec<InstrumentId> =
            self.requested_instruments.iter().copied().collect();
        instruments.sort_by_key(|id| id.to_string());
        let positions = instruments
            .into_iter()
            .map(|instrument_id| PaperPositionSnapshot {
                instrument_id: instrument_id.to_string(),
                net_position: portfolio.net_position(&instrument_id).to_string(),
                net_exposure: portfolio
                    .net_exposure(&instrument_id, None)
                    .map(|money| money.to_string()),
                unrealized_pnl: portfolio
                    .unrealized_pnl(&instrument_id)
                    .map(|money| money.to_string()),
                realized_pnl: portfolio
                    .realized_pnl(&instrument_id)
                    .map(|money| money.to_string()),
                total_pnl: portfolio
                    .total_pnl(&instrument_id)
                    .map(|money| money.to_string()),
                condition_id: crate::observer::extract_polymarket_condition_id(&instrument_id),
                outcome: None,
                expiration_ns: None,
                best_bid: None,
                best_ask: None,
            })
            .collect();

        telemetry.update_portfolio(
            Some(PaperAccountSnapshot {
                venue: venue.to_string(),
                equity,
                balances_locked,
                unrealized_pnls,
                realized_pnls,
                total_pnls,
            }),
            positions,
        );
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
        self.refresh_portfolio_telemetry();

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
                        DataSubscription::BookDeltas => {
                            self.subscribe_book_deltas(
                                instrument_id,
                                BookType::L2_MBP,
                                None,
                                Some(plan.client_id),
                                true,
                                None,
                            );
                        }
                        DataSubscription::Bars(interval) => {
                            let bar_type = to_nautilus_bar_type(instrument_id, *interval);
                            self.subscribe_bars(bar_type, Some(plan.client_id), None);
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
        if let Some(ref telemetry) = self.telemetry {
            telemetry.record_quote(
                quote.bid_price.to_string(),
                quote.ask_price.to_string(),
                quote.ts_event.as_u64(),
            );
        }
        self.market_data_events = self.market_data_events.saturating_add(1);
        if self.market_data_events == 1 || self.market_data_events % 20 == 0 {
            self.refresh_portfolio_telemetry();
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
        if let Some(ref telemetry) = self.telemetry {
            telemetry.record_trade(trade.price.to_string(), trade.ts_event.as_u64());
        }
        self.market_data_events = self.market_data_events.saturating_add(1);
        if self.market_data_events == 1 || self.market_data_events % 20 == 0 {
            self.refresh_portfolio_telemetry();
        }
        Ok(())
    }

    fn on_bar(&mut self, bar: &Bar) -> anyhow::Result<()> {
        let instrument_id = bar.bar_type.instrument_id();
        if !self.requested_instruments.contains(&instrument_id) {
            return Ok(());
        }
        if !self.logged_first_market_data {
            self.logged_first_market_data = true;
            log::info!(
                "Paper smoke strategy observed first market data (bar): bar_type={} close={} volume={} ts_event={}",
                bar.bar_type,
                bar.close,
                bar.volume,
                bar.ts_event
            );
        }
        if let Some(readiness) = &self.readiness {
            readiness.on_bar(bar);
        }
        if let Some(ref telemetry) = self.telemetry {
            telemetry.record_bar(bar.close.to_string(), bar.ts_event.as_u64());
        }
        self.market_data_events = self.market_data_events.saturating_add(1);
        if self.market_data_events == 1 || self.market_data_events % 20 == 0 {
            self.refresh_portfolio_telemetry();
        }
        Ok(())
    }

    fn on_book_deltas(&mut self, deltas: &OrderBookDeltas) -> anyhow::Result<()> {
        if !self.requested_instruments.contains(&deltas.instrument_id) {
            return Ok(());
        }
        if !self.logged_first_market_data {
            self.logged_first_market_data = true;
            log::info!(
                "Paper smoke strategy observed first market data (book_deltas): instrument_id={} count={} ts_event={}",
                deltas.instrument_id,
                deltas.deltas.len(),
                deltas.ts_event
            );
        }
        if let Some(readiness) = &self.readiness {
            readiness.on_book_deltas(deltas);
        }
        self.market_data_events = self.market_data_events.saturating_add(1);
        if self.market_data_events == 1 || self.market_data_events % 20 == 0 {
            self.refresh_portfolio_telemetry();
        }
        Ok(())
    }
}
