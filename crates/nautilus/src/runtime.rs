use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    pin::Pin,
    str::FromStr,
    sync::Arc,
    time::Duration,
};

use mountainsea_core::{DataSubscription, ExecutionMode, StopExecutionPolicy};
use mountainsea_strategy::{
    NativeStrategyLaunchContext, NativeStrategyRegistrar, StrategyMetricsSink, is_native_strategy,
    register_native_strategy,
};
use nautilus_common::{
    actor::{DataActorNative, registry::try_get_actor_unchecked},
    component::Component,
};
use nautilus_live::node::{LiveNode, LiveNodeBuilder, NodeRunMode};
use nautilus_model::{
    enums::{OrderSide, TimeInForce},
    identifiers::{ClientId as NautilusClientId, InstrumentId as NautilusInstrumentId, StrategyId},
    instruments::Instrument,
    types::Quantity,
};
use nautilus_trading::strategy::{Strategy as NautilusStrategy, StrategyNative};
use rust_decimal::Decimal;
use tokio::sync::watch;

use crate::{
    PaperNodeRegistrations,
    builders::to_nautilus_bar_type,
    observed_client::{
        DataConnectionObserver, DataConnectionOutcome, ExecutionConnectionOutcome,
        ExecutionLifecycleObserver, ReconciliationOutcome, StartupExternalClaimProbe,
    },
    observer::{MountainSeaRuntimeObserver, NATIVE_STRATEGY_ID, extract_polymarket_condition_id},
    readiness::{
        PaperPhase, PaperReadinessHandle, PaperReadinessSink, ReadinessFailure, ReadinessReport,
        StrategyReadinessReporter,
    },
    risk_guard::{
        PlatformRiskLimits, RuntimeControlCommandKind, RuntimeControlHandle, SharedRiskGuard,
        TargetStrategyActions,
    },
    shared_strategy::{NautilusSharedStrategy, SharedStrategyMetrics},
    smoke::NautilusSmokeStrategy,
    telemetry::{PaperTelemetryHandle, PaperTelemetrySink},
};

/// Computes ONLY the unhedged directional excess shares for Polymarket binary outcome tokens
/// grouped by `<0x64hex condition_id>`, preserving all matched riskless `$1.00` pairs
/// (`min(pos_a, pos_b)`).
///
/// Single-leg Polymarket instruments without a loaded complement report their full positive long
/// position as unhedged excess. Non-Polymarket instruments are ignored by this helper.
#[must_use]
pub(crate) fn compute_polymarket_unhedged_excess(
    positions: &[(NautilusInstrumentId, Decimal)],
) -> Vec<(NautilusInstrumentId, Decimal)> {
    let mut by_condition: BTreeMap<String, Vec<(NautilusInstrumentId, Decimal)>> = BTreeMap::new();
    for &(instrument_id, raw_pos) in positions {
        if let Some(cond) = extract_polymarket_condition_id(&instrument_id) {
            by_condition
                .entry(cond)
                .or_default()
                .push((instrument_id, raw_pos.max(Decimal::ZERO)));
        }
    }

    let mut excess_legs = Vec::new();
    for legs in by_condition.into_values() {
        match legs.as_slice() {
            [(id_a, pos_a), (id_b, pos_b)] => {
                let matched = (*pos_a).min(*pos_b);
                let ex_a = *pos_a - matched;
                let ex_b = *pos_b - matched;
                if ex_a > Decimal::ZERO {
                    excess_legs.push((*id_a, ex_a));
                }
                if ex_b > Decimal::ZERO {
                    excess_legs.push((*id_b, ex_b));
                }
            }
            [(id_a, pos_a)] => {
                if *pos_a > Decimal::ZERO {
                    excess_legs.push((*id_a, *pos_a));
                }
            }
            many => {
                // Fallback if >2 tokens share a prefix: treat min across legs as matched.
                let matched = many.iter().map(|(_, p)| *p).min().unwrap_or(Decimal::ZERO);
                for &(id, pos) in many {
                    let ex = pos - matched;
                    if ex > Decimal::ZERO {
                        excess_legs.push((id, ex));
                    }
                }
            }
        }
    }
    excess_legs
}

/// Submits IOC unwind orders for ONLY unhedged Polymarket excess (preserving matched `$1.00` pairs)
/// and standard reduce-only `close_all_positions` for non-Polymarket instruments.
pub(crate) fn flatten_unhedged_on_strategy<T>(
    target: &mut T,
    instruments: &[NautilusInstrumentId],
) -> anyhow::Result<usize>
where
    T: NautilusStrategy + StrategyNative + DataActorNative,
{
    let mut pm_positions = Vec::new();
    let mut other_instruments = Vec::new();
    for &instrument_id in instruments {
        if extract_polymarket_condition_id(&instrument_id).is_some() {
            let net_pos = target.portfolio().net_position(&instrument_id);
            pm_positions.push((instrument_id, net_pos));
        } else {
            other_instruments.push(instrument_id);
        }
    }

    let mut count = 0usize;
    for (instrument_id, excess_shares) in compute_polymarket_unhedged_excess(&pm_positions) {
        let (size_prec, best_bid) = {
            let cache = target.cache();
            let size_prec = cache
                .instrument(&instrument_id)
                .map_or(6, |inst| inst.size_precision());
            let bid = cache
                .order_book(&instrument_id)
                .and_then(|book| book.best_bid_price())
                .or_else(|| cache.quote(&instrument_id).map(|q| q.bid_price));
            (size_prec, bid)
        };
        let rounded = excess_shares.round_dp(u32::from(size_prec));
        let Ok(qty) = Quantity::from_decimal_dp(rounded, size_prec) else {
            continue;
        };
        if qty.is_zero() {
            continue;
        }
        let order = if let Some(bid_px) = best_bid {
            target.order().limit(
                instrument_id,
                OrderSide::Sell,
                qty,
                bid_px,
                Some(TimeInForce::Ioc),
                None,
                Some(false),
                Some(false),
                Some(false),
                None,
                None,
                None,
                None,
                None,
                None,
                None,
            )
        } else {
            target.order().market(
                instrument_id,
                OrderSide::Sell,
                qty,
                Some(TimeInForce::Ioc),
                Some(false),
                Some(false),
                None,
                None,
                None,
                None,
            )
        };
        target.submit_order(order, None, None, None)?;
        count += 1;
    }

    for instrument_id in other_instruments {
        let net_pos = target.portfolio().net_position(&instrument_id);
        if !net_pos.is_zero() {
            target.close_all_positions(
                instrument_id,
                None,
                None,
                None,
                Some(TimeInForce::Gtc),
                Some(true),
                None,
                None,
            )?;
            count += 1;
        }
    }

    Ok(count)
}

/// Bridges `mountainsea-strategy`'s [`NativeStrategyRegistrar`] trait directly onto a concrete
/// Nautilus [`LiveNode`], optionally capturing concrete-type cancel/flatten closures for
/// [`MountainSeaRuntimeObserver`] runtime control execution.
pub struct LiveNodeStrategyRegistrar<'a> {
    node: &'a mut LiveNode,
    target_actions: Option<TargetStrategyActions>,
}

impl<'a> LiveNodeStrategyRegistrar<'a> {
    pub fn new(node: &'a mut LiveNode) -> Self {
        Self {
            node,
            target_actions: None,
        }
    }

    pub fn with_actions(node: &'a mut LiveNode, target_actions: TargetStrategyActions) -> Self {
        Self {
            node,
            target_actions: Some(target_actions),
        }
    }
}

impl NativeStrategyRegistrar for LiveNodeStrategyRegistrar<'_> {
    fn register_strategy<T>(&mut self, strategy: T) -> anyhow::Result<()>
    where
        T: NautilusStrategy
            + StrategyNative
            + DataActorNative
            + Component
            + std::fmt::Debug
            + 'static,
    {
        let configured_id = strategy.strategy_core().strategy_id();
        self.node.add_strategy(strategy)?;
        if let (Some(actions), Some(strategy_id)) = (&self.target_actions, configured_id) {
            let actor_id_cancel = strategy_id.inner();
            let cancel_fn = Box::new(move |instruments: &[NautilusInstrumentId]| {
                let Some(mut target) = try_get_actor_unchecked::<T>(&actor_id_cancel) else {
                    anyhow::bail!("native strategy {actor_id_cancel} not found for cancel");
                };
                let mut count = 0usize;
                for &instrument_id in instruments {
                    target.cancel_all_orders(instrument_id, None, None, true, None)?;
                    count += 1;
                }
                Ok(count)
            });

            let actor_id_flatten = strategy_id.inner();
            let flatten_fn = Box::new(move |instruments: &[NautilusInstrumentId]| {
                let Some(mut target) = try_get_actor_unchecked::<T>(&actor_id_flatten) else {
                    anyhow::bail!("native strategy {actor_id_flatten} not found for flatten");
                };
                let mut count = 0usize;
                for &instrument_id in instruments {
                    let net_pos = target.portfolio().net_position(&instrument_id);
                    if !net_pos.is_zero() {
                        let (tif, reduce_only) = if instrument_id.venue.as_str() == "POLYMARKET" {
                            (Some(TimeInForce::Ioc), Some(false))
                        } else {
                            (Some(TimeInForce::Gtc), Some(true))
                        };
                        target.close_all_positions(
                            instrument_id,
                            None,
                            None,
                            None,
                            tif,
                            reduce_only,
                            None,
                            None,
                        )?;
                        count += 1;
                    }
                }
                Ok(count)
            });
            let actor_id_unhedged = strategy_id.inner();
            let flatten_unhedged_fn = Box::new(move |instruments: &[NautilusInstrumentId]| {
                let Some(mut target) = try_get_actor_unchecked::<T>(&actor_id_unhedged) else {
                    anyhow::bail!(
                        "native strategy {actor_id_unhedged} not found for flatten_unhedged"
                    );
                };
                flatten_unhedged_on_strategy(&mut *target, instruments)
            });
            actions.install(cancel_fn, flatten_fn, flatten_unhedged_fn);
        }
        Ok(())
    }
}

fn run_lifecycle<T, E>(
    build: impl FnOnce() -> Result<T, E>,
    add_strategy: impl FnOnce(T) -> Result<T, E>,
) -> Result<T, E> {
    add_strategy(build()?)
}

/// Time bounds governing Paper runtime shutdown.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShutdownConfig {
    /// Deadline after stop is requested before latching `PaperPhase::StopIncomplete`.
    pub stop_deadline: Duration,
    /// Additional window after latching `StopIncomplete` to allow `LiveNode::run_with_mode` to
    /// complete `finalize_stop()` instead of cancelling teardown immediately. Completing during
    /// this grace window never promotes `StopIncomplete` to `Stopped`.
    pub finalization_grace: Duration,
}

impl Default for ShutdownConfig {
    fn default() -> Self {
        Self {
            stop_deadline: Duration::from_secs(15),
            finalization_grace: Duration::from_secs(5),
        }
    }
}

/// Idempotent, thread-safe handle for requesting Paper runtime shutdown.
#[derive(Clone, Debug)]
pub struct PaperShutdownHandle {
    tx: Arc<watch::Sender<bool>>,
}

impl PaperShutdownHandle {
    fn new() -> Self {
        let (tx, _rx) = watch::channel(false);
        Self { tx: Arc::new(tx) }
    }

    /// Requests shutdown. Repeated calls are safe no-ops.
    pub fn request_stop(&self) {
        self.tx.send_if_modified(|stopped| {
            if *stopped {
                false
            } else {
                *stopped = true;
                true
            }
        });
    }

    #[must_use]
    pub fn is_stop_requested(&self) -> bool {
        *self.tx.borrow()
    }

    fn subscribe(&self) -> watch::Receiver<bool> {
        self.tx.subscribe()
    }
}

/// Terminal outcome produced by [`PaperNodeCoordinator::run`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PaperRunOutcome {
    /// Node stopped cleanly before the stop deadline and completed disposal.
    Stopped { report: ReadinessReport },
    /// Stop deadline expired or Nautilus finalization failed; node disposal still ran.
    StopIncomplete {
        report: ReadinessReport,
        finalization_completed: bool,
    },
    /// Startup or runtime exited with an error before stop; node disposal still ran.
    Failed {
        failure: ReadinessFailure,
        report: ReadinessReport,
    },
}

impl PaperRunOutcome {
    #[must_use]
    pub const fn report(&self) -> &ReadinessReport {
        match self {
            Self::Stopped { report }
            | Self::StopIncomplete { report, .. }
            | Self::Failed { report, .. } => report,
        }
    }

    #[must_use]
    pub const fn is_clean_stop(&self) -> bool {
        matches!(self, Self::Stopped { .. })
    }
}

trait HostedLifecycle {
    fn stop_fn(&self) -> Box<dyn Fn() + Send + Sync>;
    fn data_connection_outcome(&self) -> DataConnectionOutcome;
    fn wait_data_connection(&self) -> Pin<Box<dyn Future<Output = DataConnectionOutcome>>>;
    fn has_execution_observer(&self) -> bool {
        false
    }
    fn execution_connection_outcome(&self) -> ExecutionConnectionOutcome {
        ExecutionConnectionOutcome::Pending
    }
    fn wait_execution_connection(
        &self,
    ) -> Pin<Box<dyn Future<Output = ExecutionConnectionOutcome>>> {
        Box::pin(std::future::pending())
    }
    fn reconciliation_outcome(&self) -> ReconciliationOutcome {
        ReconciliationOutcome::Pending
    }
    fn wait_reconciliation(&self) -> Pin<Box<dyn Future<Output = ReconciliationOutcome>>> {
        Box::pin(std::future::pending())
    }
    fn mark_connection_aborted_if_pending(&self);
    fn run_hosted(&mut self) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + '_>>;
    fn is_running(&self) -> bool;
    fn dispose(&mut self);
}

struct ObservedLiveNode {
    node: LiveNode,
    data_observer: DataConnectionObserver,
    exec_observer: Option<ExecutionLifecycleObserver>,
    external_claim_target: Option<(StrategyId, BTreeSet<NautilusInstrumentId>)>,
    startup_claim_probe: Option<StartupExternalClaimProbe>,
}

const STARTUP_CLAIM_PROBE_TIMEOUT: Duration = Duration::from_secs(10);

fn register_external_claims_best_effort(
    node: &LiveNode,
    strategy_id: StrategyId,
    instrument_ids: &[NautilusInstrumentId],
) {
    if instrument_ids.is_empty() {
        return;
    }
    if node
        .register_external_order_claims(strategy_id, instrument_ids)
        .is_ok()
    {
        return;
    }
    // Fallback to per-instrument registration if a strategy already claimed a subset via
    // `StrategyConfig::external_order_instrument_ids`, ensuring remaining instruments still claim.
    for &id in instrument_ids {
        if let Err(err) = node.register_external_order_claims(strategy_id, &[id]) {
            log::debug!(
                "Skipping external order claim for {id} on {strategy_id} (already claimed or unavailable): {err}"
            );
        }
    }
}

impl HostedLifecycle for ObservedLiveNode {
    fn stop_fn(&self) -> Box<dyn Fn() + Send + Sync> {
        let handle = self.node.handle();
        Box::new(move || handle.stop())
    }

    fn data_connection_outcome(&self) -> DataConnectionOutcome {
        self.data_observer.outcome()
    }

    fn wait_data_connection(&self) -> Pin<Box<dyn Future<Output = DataConnectionOutcome>>> {
        let observer = self.data_observer.clone();
        Box::pin(async move { observer.wait().await })
    }

    fn has_execution_observer(&self) -> bool {
        self.exec_observer.is_some()
    }

    fn execution_connection_outcome(&self) -> ExecutionConnectionOutcome {
        self.exec_observer
            .as_ref()
            .map_or(ExecutionConnectionOutcome::Pending, |obs| {
                obs.connection_outcome()
            })
    }

    fn wait_execution_connection(
        &self,
    ) -> Pin<Box<dyn Future<Output = ExecutionConnectionOutcome>>> {
        match self.exec_observer.clone() {
            Some(observer) => Box::pin(async move { observer.wait_connection().await }),
            None => Box::pin(std::future::pending()),
        }
    }

    fn reconciliation_outcome(&self) -> ReconciliationOutcome {
        self.exec_observer
            .as_ref()
            .map_or(ReconciliationOutcome::Pending, |obs| {
                obs.reconciliation_outcome()
            })
    }

    fn wait_reconciliation(&self) -> Pin<Box<dyn Future<Output = ReconciliationOutcome>>> {
        match self.exec_observer.clone() {
            Some(observer) => Box::pin(async move { observer.wait_reconciliation().await }),
            None => Box::pin(std::future::pending()),
        }
    }

    fn mark_connection_aborted_if_pending(&self) {
        self.data_observer.record_aborted_if_pending();
        if let Some(ref exec_observer) = self.exec_observer {
            exec_observer.record_aborted_if_pending();
        }
    }

    fn run_hosted(&mut self) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + '_>> {
        Box::pin(async move {
            if let (Some((strategy_id, claimed)), Some(probe)) = (
                &mut self.external_claim_target,
                self.startup_claim_probe.take(),
            ) {
                match tokio::time::timeout(STARTUP_CLAIM_PROBE_TIMEOUT, probe()).await {
                    Ok(Ok(discovered)) => {
                        let extra: Vec<NautilusInstrumentId> = discovered
                            .into_iter()
                            .filter(|id| claimed.insert(*id))
                            .collect();
                        if !extra.is_empty() {
                            register_external_claims_best_effort(&self.node, *strategy_id, &extra);
                            log::info!(
                                "Registered {} dynamic startup external order claim(s) for {}: {:?}",
                                extra.len(),
                                strategy_id,
                                extra,
                            );
                        }
                    }
                    Ok(Err(err)) => {
                        log::warn!(
                            "Dynamic startup external claim probe failed (static claims remain active): {err}"
                        );
                    }
                    Err(_) => {
                        log::warn!(
                            "Dynamic startup external claim probe timed out after {}s (static claims remain active)",
                            STARTUP_CLAIM_PROBE_TIMEOUT.as_secs()
                        );
                    }
                }
            }
            self.node.run_with_mode(NodeRunMode::Hosted).await
        })
    }

    fn is_running(&self) -> bool {
        self.node.is_running()
    }

    fn dispose(&mut self) {
        self.node.dispose();
    }
}

/// Coordinates a Hosted Paper `LiveNode`, wiring real observed data-client connection and strategy
/// readiness observations alongside bounded shutdown and guaranteed disposal.
pub struct PaperNodeCoordinator {
    node: ObservedLiveNode,
    sink: PaperReadinessSink,
    readiness: PaperReadinessHandle,
    telemetry: PaperTelemetryHandle,
    runtime_control: RuntimeControlHandle,
    shutdown: PaperShutdownHandle,
    shutdown_config: ShutdownConfig,
    stop_policy: Option<StopExecutionPolicy>,
}

impl PaperNodeCoordinator {
    /// Builds the registered Paper/Venue `LiveNode` and attaches the configured strategy with
    /// runtime-owned readiness and telemetry reporting.
    ///
    /// # Errors
    ///
    /// Returns an error if node construction or strategy registration fails; no node is started.
    pub fn prepare(
        registrations: PaperNodeRegistrations,
        shutdown_config: ShutdownConfig,
    ) -> anyhow::Result<Self> {
        let (
            builder,
            run_spec,
            data_client_ids,
            venue_execution_client_ids,
            data_observer,
            exec_observer,
            startup_claim_probe,
        ) = registrations.into_parts();
        let is_venue_exec = run_spec.execution.mode == ExecutionMode::Venue;
        let hosted_strategy_id = if run_spec.strategy.key == mountainsea_strategy::SMOKE_STRATEGY_KEY
        {
            StrategyId::from("SMOKE-001")
        } else if is_native_strategy(&run_spec.strategy.key, &run_spec.strategy.version) {
            StrategyId::from(NATIVE_STRATEGY_ID)
        } else {
            StrategyId::from("SHARED-001")
        };
        let static_claim_ids: Vec<NautilusInstrumentId> = if is_venue_exec {
            let mut seen = BTreeSet::new();
            run_spec
                .data_clients
                .iter()
                .flat_map(|client| client.instruments.iter())
                .filter_map(|raw| NautilusInstrumentId::from_str(&raw.0).ok())
                .filter(|id| seen.insert(*id))
                .collect()
        } else {
            Vec::new()
        };
        let static_claim_ids_for_attach = static_claim_ids.clone();
        let stop_policy = run_spec.execution.on_stop_policy;
        let expected_instruments = run_spec
            .data_clients
            .iter()
            .flat_map(|client| client.instruments.iter().map(|id| id.0.clone()))
            .collect::<Vec<_>>();
        let is_polymarket_paper_sandbox = run_spec.trading_profile
            == mountainsea_core::TradingProfile::Paper
            && run_spec.execution.mode == mountainsea_core::ExecutionMode::Sandbox
            && run_spec
                .data_clients
                .iter()
                .any(|client| client.venue == mountainsea_core::Venue::Polymarket);
        let allow_dynamic_instruments = expected_instruments.is_empty()
            && is_polymarket_paper_sandbox
            && run_spec.data_clients.iter().any(|client| {
                client
                    .polymarket_discovery
                    .as_ref()
                    .is_some_and(|d| !d.is_empty())
            });
        let observer_dynamic_instruments = allow_dynamic_instruments
            || (is_polymarket_paper_sandbox
                && run_spec
                    .strategy_parameters
                    .get("allow_dynamic_instruments")
                    .and_then(serde_json::Value::as_bool)
                    .unwrap_or(false));
        let (telemetry_sink, telemetry_handle) = PaperTelemetrySink::pair();
        let risk_limits =
            PlatformRiskLimits::from_profile(&run_spec.risk_profile, run_spec.risk_limits.as_ref())
                .map_err(|msg| anyhow::anyhow!("invalid Paper risk limits: {msg}"))?;
        let risk_guard = SharedRiskGuard::new(risk_limits);
        let runtime_control = RuntimeControlHandle::new(risk_guard);
        let runtime_control_for_strategy = runtime_control.clone();
        let mut coordinator = Self::build_hosted_with_execution_and_dynamic(
            builder,
            data_observer,
            exec_observer,
            data_client_ids,
            venue_execution_client_ids,
            expected_instruments,
            allow_dynamic_instruments,
            shutdown_config,
            move |node, reporter| {
                if run_spec.strategy.key == mountainsea_strategy::SMOKE_STRATEGY_KEY {
                    let strategy = NautilusSmokeStrategy::new(
                        StrategyId::from("SMOKE-001"),
                        &run_spec,
                        Some(reporter),
                    )?
                    .with_telemetry(telemetry_sink);
                    node.add_strategy(strategy)?;
                    if is_venue_exec && !static_claim_ids_for_attach.is_empty() {
                        register_external_claims_best_effort(
                            node,
                            hosted_strategy_id,
                            &static_claim_ids_for_attach,
                        );
                    }
                    Ok(())
                } else if is_native_strategy(&run_spec.strategy.key, &run_spec.strategy.version) {
                    let data_client = run_spec
                        .data_clients
                        .first()
                        .ok_or_else(|| anyhow::anyhow!("Paper run requires a data client"))?;
                    let instruments = data_client
                        .instruments
                        .iter()
                        .map(|raw_instrument| {
                            NautilusInstrumentId::from_str(&raw_instrument.0).map_err(|_| {
                                anyhow::anyhow!(
                                    "invalid canonical instrument ID for native Paper strategy"
                                )
                            })
                        })
                        .collect::<anyhow::Result<Vec<_>>>()?;
                    if instruments.is_empty() && !allow_dynamic_instruments {
                        return Err(anyhow::anyhow!(
                            "native Paper strategy requires at least one instrument"
                        ));
                    }
                    let client_id = NautilusClientId::from(data_client.id.0.as_str());
                    let mut bar_types = Vec::new();
                    for &instrument_id in &instruments {
                        for subscription in &data_client.subscriptions {
                            if let DataSubscription::Bars(interval) = subscription {
                                bar_types.push(to_nautilus_bar_type(instrument_id, *interval));
                            }
                        }
                    }
                    let native_strategy_id = StrategyId::from(NATIVE_STRATEGY_ID);
                    let target_actions = TargetStrategyActions::new();
                    let strategy_metrics = StrategyMetricsSink::new();

                    // Register platform observer BEFORE the native strategy so MessageBus
                    // order/position listeners and the hard Risk Guard interceptor are armed
                    // before custom `on_start` executes.
                    let observer = MountainSeaRuntimeObserver::new(
                        native_strategy_id,
                        instruments.clone(),
                        data_client.subscriptions.clone(),
                        Some(client_id),
                        Arc::new(SharedStrategyMetrics::default()),
                    )
                    .with_dynamic_instruments(observer_dynamic_instruments)
                    .with_readiness(reporter)
                    .with_telemetry(telemetry_sink)
                    .with_strategy_metrics(strategy_metrics.clone())
                    .with_runtime_control(runtime_control_for_strategy, target_actions.clone());
                    node.add_strategy(observer)?;

                    let ctx = NativeStrategyLaunchContext {
                        strategy_id: native_strategy_id,
                        client_id: Some(client_id),
                        instruments,
                        subscriptions: data_client.subscriptions.clone(),
                        bar_types,
                        parameters: run_spec.strategy_parameters.clone(),
                        metrics_sink: Some(strategy_metrics),
                    };
                    let mut registrar =
                        LiveNodeStrategyRegistrar::with_actions(node, target_actions);
                    let registered = register_native_strategy(
                        &run_spec.strategy.key,
                        &run_spec.strategy.version,
                        ctx.clone(),
                        &mut registrar,
                    )?;
                    let registered = if registered {
                        true
                    } else {
                        let mut host = crate::external::NativeRegistrarHost::Live(&mut registrar);
                        crate::external::register_external_native_strategy(
                            &run_spec.strategy.key,
                            &run_spec.strategy.version,
                            ctx,
                            &mut host,
                        )?
                    };
                    if !registered {
                        anyhow::bail!("native Paper strategy is not registered");
                    }
                    if is_venue_exec && !static_claim_ids_for_attach.is_empty() {
                        register_external_claims_best_effort(
                            node,
                            hosted_strategy_id,
                            &static_claim_ids_for_attach,
                        );
                    }
                    Ok(())
                } else {
                    let signal_strategy = mountainsea_strategy::static_signal_strategy(
                        &run_spec.strategy.key,
                        &run_spec.strategy.version,
                        &run_spec.strategy_parameters,
                    )?;
                    let data_client = run_spec
                        .data_clients
                        .first()
                        .ok_or_else(|| anyhow::anyhow!("Paper run requires a data client"))?;
                    let instruments = data_client
                        .instruments
                        .iter()
                        .map(|raw_instrument| {
                            NautilusInstrumentId::from_str(&raw_instrument.0).map_err(|_| {
                                anyhow::anyhow!(
                                    "invalid canonical instrument ID for shared Paper strategy"
                                )
                            })
                        })
                        .collect::<anyhow::Result<Vec<_>>>()?;
                    if instruments.is_empty() {
                        return Err(anyhow::anyhow!(
                            "shared Paper strategy requires at least one instrument"
                        ));
                    }
                    let client_id = NautilusClientId::from(data_client.id.0.as_str());
                    let strategy = NautilusSharedStrategy::new_multi(
                        StrategyId::from("SHARED-001"),
                        instruments,
                        data_client.subscriptions.clone(),
                        Some(client_id),
                        signal_strategy,
                        Arc::new(SharedStrategyMetrics::default()),
                    )
                    .with_readiness(reporter)
                    .with_telemetry(telemetry_sink)
                    .with_runtime_control(runtime_control_for_strategy);
                    node.add_strategy(strategy)?;
                    if is_venue_exec && !static_claim_ids_for_attach.is_empty() {
                        register_external_claims_best_effort(
                            node,
                            hosted_strategy_id,
                            &static_claim_ids_for_attach,
                        );
                    }
                    Ok(())
                }
            },
        )?;
        if is_venue_exec {
            coordinator.node.external_claim_target =
                Some((hosted_strategy_id, static_claim_ids.into_iter().collect()));
            coordinator.node.startup_claim_probe = startup_claim_probe;
        }
        coordinator.telemetry = telemetry_handle;
        coordinator.runtime_control = runtime_control;
        coordinator.stop_policy = stop_policy;
        Ok(coordinator)
    }

    /// Builds a Hosted `LiveNode` with runtime-owned readiness and bounded shutdown coordination.
    ///
    /// Callers must register data clients decorated with [`crate::ObservedDataClientFactory`]
    /// bound to `data_observer`. The callback receives only a narrow [`StrategyReadinessReporter`]
    /// that accepts typed strategy callbacks and cannot forge connection or `Ready` states.
    ///
    /// # Errors
    ///
    /// Returns an error if node construction or strategy attachment fails.
    pub fn build_hosted(
        builder: LiveNodeBuilder,
        data_observer: DataConnectionObserver,
        expected_data_clients: Vec<String>,
        expected_instruments: Vec<String>,
        shutdown_config: ShutdownConfig,
        attach_strategy: impl FnOnce(&mut LiveNode, StrategyReadinessReporter) -> anyhow::Result<()>,
    ) -> anyhow::Result<Self> {
        Self::build_hosted_with_execution(
            builder,
            data_observer,
            None,
            expected_data_clients,
            Vec::new(),
            expected_instruments,
            shutdown_config,
            attach_strategy,
        )
    }

    /// Builds a Hosted `LiveNode` with both data and venue execution/reconciliation readiness
    /// observers wired into the coordinator.
    #[allow(clippy::too_many_arguments)]
    pub fn build_hosted_with_execution(
        builder: LiveNodeBuilder,
        data_observer: DataConnectionObserver,
        exec_observer: Option<ExecutionLifecycleObserver>,
        expected_data_clients: Vec<String>,
        expected_execution_clients: Vec<String>,
        expected_instruments: Vec<String>,
        shutdown_config: ShutdownConfig,
        attach_strategy: impl FnOnce(&mut LiveNode, StrategyReadinessReporter) -> anyhow::Result<()>,
    ) -> anyhow::Result<Self> {
        Self::build_hosted_with_execution_and_dynamic(
            builder,
            data_observer,
            exec_observer,
            expected_data_clients,
            expected_execution_clients,
            expected_instruments,
            false,
            shutdown_config,
            attach_strategy,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn build_hosted_with_execution_and_dynamic(
        builder: LiveNodeBuilder,
        data_observer: DataConnectionObserver,
        exec_observer: Option<ExecutionLifecycleObserver>,
        expected_data_clients: Vec<String>,
        expected_execution_clients: Vec<String>,
        expected_instruments: Vec<String>,
        allow_dynamic_instruments: bool,
        shutdown_config: ShutdownConfig,
        attach_strategy: impl FnOnce(&mut LiveNode, StrategyReadinessReporter) -> anyhow::Result<()>,
    ) -> anyhow::Result<Self> {
        let (sink, readiness) = PaperReadinessSink::new_with_execution_and_dynamic(
            expected_data_clients,
            expected_execution_clients,
            expected_instruments,
            allow_dynamic_instruments,
        );
        let reporter = sink.strategy_reporter();
        let node = match run_lifecycle(
            || builder.build(),
            |mut node| {
                attach_strategy(&mut node, reporter)?;
                Ok(node)
            },
        ) {
            Ok(node) => node,
            Err(error) => {
                sink.record_failure(ReadinessFailure::NodeConstruction);
                return Err(error);
            }
        };
        let (_unused_telemetry_sink, telemetry) = PaperTelemetrySink::pair();
        sink.record_node_constructed();
        Ok(Self {
            node: ObservedLiveNode {
                node,
                data_observer,
                exec_observer,
                external_claim_target: None,
                startup_claim_probe: None,
            },
            sink,
            readiness,
            telemetry,
            runtime_control: RuntimeControlHandle::new(SharedRiskGuard::unrestricted()),
            shutdown: PaperShutdownHandle::new(),
            shutdown_config,
            stop_policy: None,
        })
    }

    #[must_use]
    pub const fn stop_policy(&self) -> Option<StopExecutionPolicy> {
        self.stop_policy
    }

    #[must_use]
    pub fn readiness(&self) -> PaperReadinessHandle {
        self.readiness.clone()
    }

    #[must_use]
    pub fn telemetry(&self) -> PaperTelemetryHandle {
        self.telemetry.clone()
    }

    #[must_use]
    pub fn runtime_control(&self) -> RuntimeControlHandle {
        self.runtime_control.clone()
    }

    #[must_use]
    pub fn shutdown_handle(&self) -> PaperShutdownHandle {
        self.shutdown.clone()
    }

    /// Drives the Hosted node event loop until stop completes, deadline expires, or an error exits
    /// startup/runtime, unconditionally disposing and dropping the node before returning.
    pub async fn run(self) -> PaperRunOutcome {
        let Self {
            mut node,
            sink,
            readiness: _,
            telemetry: _,
            runtime_control: _,
            shutdown,
            shutdown_config,
            stop_policy: _,
        } = self;
        drive_hosted_lifecycle(&mut node, &sink, &shutdown, shutdown_config).await
    }
}

fn classify_early_error(current_phase: PaperPhase, has_exec_observer: bool) -> ReadinessFailure {
    match current_phase {
        PaperPhase::Failed(failure) => failure,
        PaperPhase::Prepared => ReadinessFailure::NodeConstruction,
        PaperPhase::NodeConstructed => ReadinessFailure::DataConnection,
        PaperPhase::DataConnected => {
            if has_exec_observer {
                ReadinessFailure::ExecutionConnection
            } else {
                ReadinessFailure::InstrumentAvailability
            }
        }
        PaperPhase::ExecutionConnected => ReadinessFailure::Reconciliation,
        PaperPhase::Reconciled => ReadinessFailure::InstrumentAvailability,
        PaperPhase::InstrumentReady => ReadinessFailure::StrategyStartup,
        PaperPhase::StrategyStarted => ReadinessFailure::MarketData,
        PaperPhase::FirstMarketData
        | PaperPhase::Ready
        | PaperPhase::Stopping
        | PaperPhase::Stopped
        | PaperPhase::StopIncomplete => ReadinessFailure::Shutdown,
    }
}

async fn drive_hosted_lifecycle<N: HostedLifecycle>(
    node: &mut N,
    sink: &PaperReadinessSink,
    shutdown: &PaperShutdownHandle,
    shutdown_config: ShutdownConfig,
) -> PaperRunOutcome {
    if sink.phase() == PaperPhase::Prepared {
        sink.record_node_constructed();
    }

    let stop_node = node.stop_fn();
    let mut shutdown_rx = shutdown.subscribe();
    let mut conn_fut = node.wait_data_connection();
    let mut conn_observed = false;
    let has_exec = node.has_execution_observer();
    let mut exec_conn_fut = node.wait_execution_connection();
    let mut exec_conn_observed = !has_exec;
    let mut recon_fut = node.wait_reconciliation();
    let mut recon_observed = !has_exec;

    let mut run_fut = node.run_hosted();
    enum LoopExit {
        StopRequested,
        ExitedEarly(anyhow::Result<()>),
    }

    let exit = loop {
        if *shutdown_rx.borrow() {
            break LoopExit::StopRequested;
        }
        tokio::select! {
            biased;

            res = shutdown_rx.wait_for(|stopped| *stopped) => {
                if res.is_ok() {
                    break LoopExit::StopRequested;
                }
            }
            conn_outcome = &mut conn_fut, if !conn_observed => {
                conn_observed = true;
                sink.record_data_connection_outcome(&conn_outcome);
            }
            exec_outcome = &mut exec_conn_fut, if !exec_conn_observed => {
                exec_conn_observed = true;
                sink.record_execution_connection_outcome(&exec_outcome);
            }
            recon_outcome = &mut recon_fut, if !recon_observed => {
                recon_observed = true;
                sink.record_reconciliation_outcome(&recon_outcome);
            }
            run_result = &mut run_fut => {
                break LoopExit::ExitedEarly(run_result);
            }
        }
    };

    match exit {
        LoopExit::StopRequested => {
            sink.begin_stop();
            stop_node();

            let deadline = tokio::time::Instant::now() + shutdown_config.stop_deadline;
            match tokio::time::timeout_at(deadline, &mut run_fut).await {
                Ok(run_result) => {
                    drop(run_fut);
                    let still_running = node.is_running();
                    node.dispose();
                    if run_result.is_ok() && !still_running {
                        sink.stopped();
                        PaperRunOutcome::Stopped {
                            report: sink.snapshot(),
                        }
                    } else {
                        sink.stop_incomplete();
                        PaperRunOutcome::StopIncomplete {
                            report: sink.snapshot(),
                            finalization_completed: true,
                        }
                    }
                }
                Err(_) => {
                    // Deadline expired: latch StopIncomplete immediately so observers never
                    // see Stopped, then allow a bounded finalization grace window so Nautilus
                    // can still finish `finalize_stop()` cleanly when possible.
                    sink.stop_incomplete();
                    let finalization_completed = if shutdown_config.finalization_grace.is_zero() {
                        false
                    } else {
                        tokio::time::timeout(shutdown_config.finalization_grace, &mut run_fut)
                            .await
                            .is_ok()
                    };
                    drop(run_fut);
                    node.dispose();
                    PaperRunOutcome::StopIncomplete {
                        report: sink.snapshot(),
                        finalization_completed,
                    }
                }
            }
        }
        LoopExit::ExitedEarly(run_result) => {
            drop(run_fut);
            if run_result.is_err() {
                node.mark_connection_aborted_if_pending();
            }
            if !conn_observed {
                let latest = node.data_connection_outcome();
                if !matches!(latest, DataConnectionOutcome::Pending) {
                    sink.record_data_connection_outcome(&latest);
                }
            }
            if !exec_conn_observed {
                let latest = node.execution_connection_outcome();
                if !matches!(latest, ExecutionConnectionOutcome::Pending) {
                    sink.record_execution_connection_outcome(&latest);
                }
            }
            if !recon_observed {
                let latest = node.reconciliation_outcome();
                if !matches!(latest, ReconciliationOutcome::Pending) {
                    sink.record_reconciliation_outcome(&latest);
                }
            }
            node.dispose();
            match run_result {
                Ok(()) => {
                    if !matches!(
                        sink.phase(),
                        PaperPhase::Failed(_) | PaperPhase::Stopped | PaperPhase::StopIncomplete
                    ) {
                        sink.begin_stop();
                        sink.stopped();
                    }
                    match sink.phase() {
                        PaperPhase::Failed(failure) => PaperRunOutcome::Failed {
                            failure,
                            report: sink.snapshot(),
                        },
                        PaperPhase::StopIncomplete => PaperRunOutcome::StopIncomplete {
                            report: sink.snapshot(),
                            finalization_completed: true,
                        },
                        _ => PaperRunOutcome::Stopped {
                            report: sink.snapshot(),
                        },
                    }
                }
                Err(_) => {
                    let failure = classify_early_error(sink.phase(), has_exec);
                    sink.record_failure(failure);
                    PaperRunOutcome::Failed {
                        failure,
                        report: sink.snapshot(),
                    }
                }
            }
        }
    }
}

pub type ReadyCallback = Box<dyn Fn(&ReadinessReport) + Send + Sync>;
pub type StopCallback = Box<dyn Fn() + Send + Sync>;
pub type StopPollCallback = Box<dyn Fn() -> bool + Send + Sync>;
pub type TelemetryCallback = Box<dyn Fn(&PaperTelemetryHandle) + Send + Sync>;
pub type RuntimeControlCallback = Box<dyn Fn(&RuntimeControlHandle) + Send + Sync>;

/// Optional lifecycle hooks for control-plane-driven Paper workers without exposing `tokio` or
/// Nautilus runtime types across crate boundaries.
pub struct PaperControlHooks {
    pub on_ready: Option<ReadyCallback>,
    pub on_stop_requested: Option<StopCallback>,
    pub poll_stop: Option<StopPollCallback>,
    pub on_telemetry_tick: Option<TelemetryCallback>,
    pub on_runtime_control_tick: Option<RuntimeControlCallback>,
    pub poll_interval: Duration,
}

impl Default for PaperControlHooks {
    fn default() -> Self {
        Self {
            on_ready: None,
            on_stop_requested: None,
            poll_stop: None,
            on_telemetry_tick: None,
            on_runtime_control_tick: None,
            poll_interval: Duration::from_millis(250),
        }
    }
}

/// Build the registered Paper node, attach the native strategy while Idle, wire readiness
/// and Ctrl-C bounded shutdown, and run it until stopped or failed.
///
/// This is the only API that starts the Paper node or opens configured public market-data
/// connections. Callers must expose it only behind an explicit runtime command.
pub async fn run_paper_node(
    registrations: PaperNodeRegistrations,
) -> anyhow::Result<PaperRunOutcome> {
    run_paper_node_with_hooks(
        registrations,
        ShutdownConfig::default(),
        PaperControlHooks::default(),
    )
    .await
}

/// Build and run the registered Paper node with optional control-plane readiness callbacks,
/// periodic telemetry flushing, and stop polling alongside Ctrl-C bounded shutdown.
pub async fn run_paper_node_with_hooks(
    registrations: PaperNodeRegistrations,
    shutdown_config: ShutdownConfig,
    hooks: PaperControlHooks,
) -> anyhow::Result<PaperRunOutcome> {
    let coordinator = PaperNodeCoordinator::prepare(registrations, shutdown_config)?;
    let readiness = coordinator.readiness();
    let telemetry = coordinator.telemetry();
    let runtime_control = coordinator.runtime_control();
    let shutdown = coordinator.shutdown_handle();
    let stop_policy = coordinator.stop_policy();
    let outcome = drive_run_with_hooks(
        coordinator.run(),
        readiness,
        telemetry,
        runtime_control,
        shutdown,
        stop_policy,
        hooks,
    )
    .await;
    Ok(outcome)
}

async fn next_poll_tick(interval: &mut Option<tokio::time::Interval>) {
    match interval {
        Some(ticker) => {
            ticker.tick().await;
        }
        None => std::future::pending::<()>().await,
    }
}

fn enqueue_stop_policy_actions(
    policy: Option<StopExecutionPolicy>,
    runtime_control: &RuntimeControlHandle,
) -> Option<Duration> {
    match policy {
        None | Some(StopExecutionPolicy::KeepPositions) => None,
        Some(StopExecutionPolicy::CancelOpenOrders) => {
            runtime_control.enqueue(
                "stop-policy-cancel".into(),
                RuntimeControlCommandKind::CancelOpenOrders,
            );
            Some(Duration::from_millis(1_500))
        }
        Some(StopExecutionPolicy::CancelAndFlatten) => {
            runtime_control.enqueue(
                "stop-policy-cancel".into(),
                RuntimeControlCommandKind::CancelOpenOrders,
            );
            runtime_control.enqueue(
                "stop-policy-flatten".into(),
                RuntimeControlCommandKind::FlattenPositions,
            );
            Some(Duration::from_millis(2_500))
        }
    }
}

async fn drive_run_with_hooks<F>(
    run_fut: F,
    readiness: PaperReadinessHandle,
    telemetry: PaperTelemetryHandle,
    runtime_control: RuntimeControlHandle,
    hooks_shutdown: PaperShutdownHandle,
    stop_policy: Option<StopExecutionPolicy>,
    hooks: PaperControlHooks,
) -> PaperRunOutcome
where
    F: Future<Output = PaperRunOutcome>,
{
    let mut run_fut = Box::pin(run_fut);
    let mut ready_logged = false;
    let mut ready_fut = Box::pin(readiness.wait_for_ready_or_terminal());
    let mut ctrl_c_fut = Box::pin(tokio::signal::ctrl_c());
    let mut ctrl_c_armed = true;
    let mut stop_notified = false;
    let mut pending_stop_policy_deadline: Option<tokio::time::Instant> = None;
    let mut stop_poll_armed = hooks.poll_stop.is_some();
    let mut poll_interval = (hooks.poll_stop.is_some()
        || hooks.on_telemetry_tick.is_some()
        || hooks.on_runtime_control_tick.is_some())
    .then(|| {
        let mut ticker = tokio::time::interval(hooks.poll_interval.max(Duration::from_millis(10)));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker
    });

    let outcome = loop {
        tokio::select! {
            biased;

            outcome = &mut run_fut => break outcome,
            () = async {
                match pending_stop_policy_deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending::<()>().await,
                }
            }, if pending_stop_policy_deadline.is_some() => {
                pending_stop_policy_deadline = None;
                hooks_shutdown.request_stop();
            }
            signal = &mut ctrl_c_fut, if ctrl_c_armed => {
                ctrl_c_armed = false;
                if signal.is_ok() {
                    log::info!("Received Ctrl-C; requesting bounded trading node shutdown...");
                    if !stop_notified {
                        stop_notified = true;
                        if let Some(ref on_stop) = hooks.on_stop_requested {
                            on_stop();
                        }
                    }
                    if let Some(grace) = enqueue_stop_policy_actions(stop_policy, &runtime_control) {
                        pending_stop_policy_deadline = Some(tokio::time::Instant::now() + grace);
                    } else {
                        hooks_shutdown.request_stop();
                    }
                }
            }
            () = next_poll_tick(&mut poll_interval), if poll_interval.is_some() => {
                if let Some(ref on_control) = hooks.on_runtime_control_tick {
                    on_control(&runtime_control);
                }
                if let Some(ref on_telemetry) = hooks.on_telemetry_tick {
                    on_telemetry(&telemetry);
                }
                if stop_poll_armed
                    && let Some(ref poll_stop) = hooks.poll_stop
                    && poll_stop()
                {
                    stop_poll_armed = false;
                    if hooks.on_telemetry_tick.is_none() && hooks.on_runtime_control_tick.is_none() {
                        poll_interval = None;
                    }
                    log::info!("Received control-plane stop request; requesting bounded trading node shutdown...");
                    if !stop_notified {
                        stop_notified = true;
                        if let Some(ref on_stop) = hooks.on_stop_requested {
                            on_stop();
                        }
                    }
                    if let Some(grace) = enqueue_stop_policy_actions(stop_policy, &runtime_control) {
                        pending_stop_policy_deadline = Some(tokio::time::Instant::now() + grace);
                    } else {
                        hooks_shutdown.request_stop();
                    }
                }
            }
            report = &mut ready_fut, if !ready_logged => {
                ready_logged = true;
                if report.is_ready() {
                    log::info!(
                        "Trading runtime reached Ready: data_clients={:?} exec_clients={:?} instruments={:?}",
                        report.connected_data_clients,
                        report.connected_execution_clients,
                        report.ready_instruments
                    );
                    if let Some(ref on_ready) = hooks.on_ready {
                        on_ready(&report);
                    }
                    if let Some(ref on_telemetry) = hooks.on_telemetry_tick {
                        on_telemetry(&telemetry);
                    }
                }
            }
        }
    };

    if let Some(ref on_control) = hooks.on_runtime_control_tick {
        on_control(&runtime_control);
    }
    if let Some(ref on_telemetry) = hooks.on_telemetry_tick {
        on_telemetry(&telemetry);
    }
    outcome
}

#[cfg(test)]
mod tests {
    use std::{
        cell::RefCell,
        future::Future,
        pin::Pin,
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use tokio::sync::watch;

    use super::{
        HostedLifecycle, PaperControlHooks, PaperRunOutcome, PaperShutdownHandle, ShutdownConfig,
        drive_hosted_lifecycle, drive_run_with_hooks, run_lifecycle,
    };
    use crate::{
        observed_client::DataConnectionOutcome,
        readiness::{PaperPhase, PaperReadinessSink, ReadinessFailure},
    };

    #[derive(Clone, Copy)]
    enum FakeBehavior {
        CleanStop { stop_delay: Duration },
        StopFinalizeError { stop_delay: Duration },
        HangForeverOnStop,
        EarlyStartupError { fail_data_connect: bool },
        MidRunError { delay: Duration },
    }

    struct FakeHostedNode {
        behavior: FakeBehavior,
        stop_tx: Arc<watch::Sender<bool>>,
        conn_tx: Arc<watch::Sender<DataConnectionOutcome>>,
        stop_calls: Arc<AtomicUsize>,
        running: Arc<AtomicBool>,
        disposed: Arc<AtomicUsize>,
        finalized: Arc<AtomicBool>,
    }

    impl FakeHostedNode {
        fn new(behavior: FakeBehavior) -> Self {
            let (stop_tx, _stop_rx) = watch::channel(false);
            let (conn_tx, _conn_rx) = watch::channel(DataConnectionOutcome::Pending);
            Self {
                behavior,
                stop_tx: Arc::new(stop_tx),
                conn_tx: Arc::new(conn_tx),
                stop_calls: Arc::new(AtomicUsize::new(0)),
                running: Arc::new(AtomicBool::new(false)),
                disposed: Arc::new(AtomicUsize::new(0)),
                finalized: Arc::new(AtomicBool::new(false)),
            }
        }
    }

    impl HostedLifecycle for FakeHostedNode {
        fn stop_fn(&self) -> Box<dyn Fn() + Send + Sync> {
            let tx = Arc::clone(&self.stop_tx);
            let calls = Arc::clone(&self.stop_calls);
            Box::new(move || {
                calls.fetch_add(1, Ordering::SeqCst);
                let _ = tx.send_replace(true);
            })
        }

        fn data_connection_outcome(&self) -> DataConnectionOutcome {
            self.conn_tx.borrow().clone()
        }

        fn wait_data_connection(&self) -> Pin<Box<dyn Future<Output = DataConnectionOutcome>>> {
            let mut rx = self.conn_tx.subscribe();
            Box::pin(async move {
                if let Ok(outcome) = rx
                    .wait_for(|v| !matches!(v, DataConnectionOutcome::Pending))
                    .await
                {
                    return outcome.clone();
                }
                DataConnectionOutcome::Pending
            })
        }

        fn mark_connection_aborted_if_pending(&self) {
            self.conn_tx.send_if_modified(|state| {
                if matches!(state, DataConnectionOutcome::Pending) {
                    *state = DataConnectionOutcome::Failed {
                        failed_client_ids: vec!["binance-usdm-md".into()],
                    };
                    true
                } else {
                    false
                }
            });
        }

        fn run_hosted(&mut self) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + '_>> {
            let behavior = self.behavior;
            let mut stop_rx = self.stop_tx.subscribe();
            let conn_tx = Arc::clone(&self.conn_tx);
            let running = Arc::clone(&self.running);
            let finalized = Arc::clone(&self.finalized);

            Box::pin(async move {
                match behavior {
                    FakeBehavior::CleanStop { stop_delay } => {
                        running.store(true, Ordering::SeqCst);
                        let _ = conn_tx.send_replace(DataConnectionOutcome::Connected {
                            connected_client_ids: vec!["binance-usdm-md".into()],
                        });
                        let _ = stop_rx.wait_for(|&stopped| stopped).await;
                        tokio::time::sleep(stop_delay).await;
                        running.store(false, Ordering::SeqCst);
                        finalized.store(true, Ordering::SeqCst);
                        Ok(())
                    }
                    FakeBehavior::StopFinalizeError { stop_delay } => {
                        running.store(true, Ordering::SeqCst);
                        let _ = conn_tx.send_replace(DataConnectionOutcome::Connected {
                            connected_client_ids: vec!["binance-usdm-md".into()],
                        });
                        let _ = stop_rx.wait_for(|&stopped| stopped).await;
                        tokio::time::sleep(stop_delay).await;
                        running.store(false, Ordering::SeqCst);
                        finalized.store(true, Ordering::SeqCst);
                        anyhow::bail!("simulated finalize_stop disconnect error")
                    }
                    FakeBehavior::HangForeverOnStop => {
                        running.store(true, Ordering::SeqCst);
                        let _ = conn_tx.send_replace(DataConnectionOutcome::Connected {
                            connected_client_ids: vec!["binance-usdm-md".into()],
                        });
                        let _ = stop_rx.wait_for(|&stopped| stopped).await;
                        std::future::pending::<anyhow::Result<()>>().await
                    }
                    FakeBehavior::EarlyStartupError { fail_data_connect } => {
                        if fail_data_connect {
                            let _ = conn_tx.send_replace(DataConnectionOutcome::Failed {
                                failed_client_ids: vec!["binance-usdm-md".into()],
                            });
                        }
                        anyhow::bail!("simulated startup error")
                    }
                    FakeBehavior::MidRunError { delay } => {
                        running.store(true, Ordering::SeqCst);
                        let _ = conn_tx.send_replace(DataConnectionOutcome::Connected {
                            connected_client_ids: vec!["binance-usdm-md".into()],
                        });
                        tokio::time::sleep(delay).await;
                        running.store(false, Ordering::SeqCst);
                        anyhow::bail!("simulated mid-run error")
                    }
                }
            })
        }

        fn is_running(&self) -> bool {
            self.running.load(Ordering::SeqCst)
        }

        fn dispose(&mut self) {
            self.running.store(false, Ordering::SeqCst);
            self.disposed.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn lifecycle_registers_strategy_only_after_successful_build() {
        let events = RefCell::new(Vec::new());
        let node = run_lifecycle(
            || {
                events.borrow_mut().push("build");
                Ok::<_, ()>("node")
            },
            |node| {
                events.borrow_mut().push("add_strategy");
                Ok(node)
            },
        )
        .unwrap();
        assert_eq!(node, "node");
        assert_eq!(*events.borrow(), ["build", "add_strategy"]);
    }

    #[test]
    fn failed_build_prevents_strategy_registration() {
        let events = RefCell::new(Vec::new());
        let result = run_lifecycle(
            || {
                events.borrow_mut().push("build");
                Err::<(), _>("failed")
            },
            |()| {
                events.borrow_mut().push("add_strategy");
                Ok(())
            },
        );
        assert_eq!(result, Err("failed"));
        assert_eq!(*events.borrow(), ["build"]);
    }

    #[tokio::test]
    async fn bounded_stop_completing_before_deadline_reports_stopped_and_disposes() {
        let (sink, handle) = PaperReadinessSink::new(
            vec!["binance-usdm-md".into()],
            vec!["BTCUSDT-PERP.BINANCE".into()],
        );
        let shutdown = PaperShutdownHandle::new();
        let mut node = FakeHostedNode::new(FakeBehavior::CleanStop {
            stop_delay: Duration::from_millis(20),
        });
        let disposed = Arc::clone(&node.disposed);
        let stop_calls = Arc::clone(&node.stop_calls);

        let shutdown_trigger = shutdown.clone();
        let outcome = tokio::join!(
            drive_hosted_lifecycle(
                &mut node,
                &sink,
                &shutdown,
                ShutdownConfig {
                    stop_deadline: Duration::from_millis(300),
                    finalization_grace: Duration::from_millis(100),
                },
            ),
            async move {
                tokio::time::sleep(Duration::from_millis(15)).await;
                // Repeated stop requests are idempotent.
                shutdown_trigger.request_stop();
                shutdown_trigger.request_stop();
            }
        )
        .0;

        assert!(matches!(outcome, PaperRunOutcome::Stopped { .. }));
        assert_eq!(handle.phase(), PaperPhase::Stopped);
        assert_eq!(disposed.load(Ordering::SeqCst), 1);
        assert_eq!(stop_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn bounded_stop_deadline_expiry_latches_stop_incomplete_while_allowing_grace_finalization()
     {
        let (sink, handle) = PaperReadinessSink::new(
            vec!["binance-usdm-md".into()],
            vec!["BTCUSDT-PERP.BINANCE".into()],
        );
        let shutdown = PaperShutdownHandle::new();
        let mut node = FakeHostedNode::new(FakeBehavior::CleanStop {
            stop_delay: Duration::from_millis(90),
        });
        let disposed = Arc::clone(&node.disposed);
        let finalized = Arc::clone(&node.finalized);

        shutdown.request_stop();
        let outcome = drive_hosted_lifecycle(
            &mut node,
            &sink,
            &shutdown,
            ShutdownConfig {
                stop_deadline: Duration::from_millis(25),
                finalization_grace: Duration::from_millis(250),
            },
        )
        .await;

        assert!(matches!(
            outcome,
            PaperRunOutcome::StopIncomplete {
                finalization_completed: true,
                ..
            }
        ));
        assert_eq!(handle.phase(), PaperPhase::StopIncomplete);
        assert!(finalized.load(Ordering::SeqCst));
        assert_eq!(disposed.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn bounded_stop_hung_future_still_disposes_and_reports_stop_incomplete() {
        let (sink, handle) = PaperReadinessSink::new(
            vec!["binance-usdm-md".into()],
            vec!["BTCUSDT-PERP.BINANCE".into()],
        );
        let shutdown = PaperShutdownHandle::new();
        let mut node = FakeHostedNode::new(FakeBehavior::HangForeverOnStop);
        let disposed = Arc::clone(&node.disposed);

        shutdown.request_stop();
        let outcome = drive_hosted_lifecycle(
            &mut node,
            &sink,
            &shutdown,
            ShutdownConfig {
                stop_deadline: Duration::from_millis(20),
                finalization_grace: Duration::from_millis(20),
            },
        )
        .await;

        assert!(matches!(
            outcome,
            PaperRunOutcome::StopIncomplete {
                finalization_completed: false,
                ..
            }
        ));
        assert_eq!(handle.phase(), PaperPhase::StopIncomplete);
        assert_eq!(disposed.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn finalize_stop_error_before_deadline_reports_stop_incomplete_and_disposes() {
        let (sink, handle) = PaperReadinessSink::new(
            vec!["binance-usdm-md".into()],
            vec!["BTCUSDT-PERP.BINANCE".into()],
        );
        let shutdown = PaperShutdownHandle::new();
        let mut node = FakeHostedNode::new(FakeBehavior::StopFinalizeError {
            stop_delay: Duration::from_millis(10),
        });
        let disposed = Arc::clone(&node.disposed);

        shutdown.request_stop();
        let outcome = drive_hosted_lifecycle(
            &mut node,
            &sink,
            &shutdown,
            ShutdownConfig {
                stop_deadline: Duration::from_millis(300),
                finalization_grace: Duration::from_millis(100),
            },
        )
        .await;

        assert!(matches!(
            outcome,
            PaperRunOutcome::StopIncomplete {
                finalization_completed: true,
                ..
            }
        ));
        assert_eq!(handle.phase(), PaperPhase::StopIncomplete);
        assert_eq!(disposed.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn early_startup_error_marks_data_connection_failure_and_disposes() {
        let (sink, handle) = PaperReadinessSink::new(
            vec!["binance-usdm-md".into()],
            vec!["BTCUSDT-PERP.BINANCE".into()],
        );
        let shutdown = PaperShutdownHandle::new();
        let mut node = FakeHostedNode::new(FakeBehavior::EarlyStartupError {
            fail_data_connect: true,
        });
        let disposed = Arc::clone(&node.disposed);

        let outcome =
            drive_hosted_lifecycle(&mut node, &sink, &shutdown, ShutdownConfig::default()).await;

        assert!(matches!(
            outcome,
            PaperRunOutcome::Failed {
                failure: ReadinessFailure::DataConnection,
                ..
            }
        ));
        assert_eq!(
            handle.phase(),
            PaperPhase::Failed(ReadinessFailure::DataConnection)
        );
        assert_eq!(disposed.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn mid_run_error_marks_failure_and_disposes_cleanly() {
        let (sink, handle) = PaperReadinessSink::new(
            vec!["binance-usdm-md".into()],
            vec!["BTCUSDT-PERP.BINANCE".into()],
        );
        let shutdown = PaperShutdownHandle::new();
        let mut node = FakeHostedNode::new(FakeBehavior::MidRunError {
            delay: Duration::from_millis(20),
        });
        let disposed = Arc::clone(&node.disposed);

        let outcome =
            drive_hosted_lifecycle(&mut node, &sink, &shutdown, ShutdownConfig::default()).await;

        assert!(matches!(outcome, PaperRunOutcome::Failed { .. }));
        assert!(matches!(handle.phase(), PaperPhase::Failed(_)));
        assert_eq!(disposed.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn control_hooks_poll_stop_triggers_bounded_shutdown_and_callbacks() {
        let (sink, handle) = PaperReadinessSink::new(
            vec!["binance-usdm-md".into()],
            vec!["BTCUSDT-PERP.BINANCE".into()],
        );
        let shutdown = PaperShutdownHandle::new();
        let mut node = FakeHostedNode::new(FakeBehavior::CleanStop {
            stop_delay: Duration::from_millis(15),
        });
        let disposed = Arc::clone(&node.disposed);
        let poll_count = Arc::new(AtomicUsize::new(0));
        let poll_count_hook = Arc::clone(&poll_count);
        let stop_notified = Arc::new(AtomicUsize::new(0));
        let stop_notified_hook = Arc::clone(&stop_notified);

        let (telem_sink, telem_handle) = crate::telemetry::PaperTelemetrySink::pair();
        telem_sink.record_quote("50000.00".into(), "50000.10".into(), 123);
        let telem_ticks = Arc::new(AtomicUsize::new(0));
        let telem_ticks_hook = Arc::clone(&telem_ticks);

        let hooks = PaperControlHooks {
            on_ready: None,
            on_stop_requested: Some(Box::new(move || {
                stop_notified_hook.fetch_add(1, Ordering::SeqCst);
            })),
            poll_stop: Some(Box::new(move || {
                poll_count_hook.fetch_add(1, Ordering::SeqCst) >= 2
            })),
            on_telemetry_tick: Some(Box::new(move |handle| {
                let _ = handle.drain_delta();
                telem_ticks_hook.fetch_add(1, Ordering::SeqCst);
            })),
            on_runtime_control_tick: None,
            poll_interval: Duration::from_millis(15),
        };

        let outcome = drive_run_with_hooks(
            drive_hosted_lifecycle(
                &mut node,
                &sink,
                &shutdown,
                ShutdownConfig {
                    stop_deadline: Duration::from_millis(300),
                    finalization_grace: Duration::from_millis(100),
                },
            ),
            handle.clone(),
            telem_handle,
            crate::risk_guard::RuntimeControlHandle::new(
                crate::risk_guard::SharedRiskGuard::unrestricted(),
            ),
            shutdown.clone(),
            None,
            hooks,
        )
        .await;

        assert!(matches!(outcome, PaperRunOutcome::Stopped { .. }));
        assert_eq!(handle.phase(), PaperPhase::Stopped);
        assert_eq!(stop_notified.load(Ordering::SeqCst), 1);
        assert!(poll_count.load(Ordering::SeqCst) >= 2);
        assert!(telem_ticks.load(Ordering::SeqCst) >= 2);
        assert_eq!(disposed.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn compute_polymarket_unhedged_excess_preserves_matched_pairs() {
        use super::{Decimal, NautilusInstrumentId, compute_polymarket_unhedged_excess};
        use std::str::FromStr;

        let cond_a = "0x277d708ed19d6c1e8c8eba109c8782966a54a53ce455a7d2160a84e4b6da1628";
        let cond_b = "0x7ad403c3508f8e3912940fd1a913f227591145ca0614074208e0b962d5fcc422";
        let cond_c = "0x1111111111111111111111111111111111111111111111111111111111111111";

        let a_yes = NautilusInstrumentId::from_str(&format!("{cond_a}-1001.POLYMARKET")).unwrap();
        let a_no = NautilusInstrumentId::from_str(&format!("{cond_a}-1002.POLYMARKET")).unwrap();
        let b_yes = NautilusInstrumentId::from_str(&format!("{cond_b}-2001.POLYMARKET")).unwrap();
        let b_no = NautilusInstrumentId::from_str(&format!("{cond_b}-2002.POLYMARKET")).unwrap();
        let c_up = NautilusInstrumentId::from_str(&format!("{cond_c}-3001.POLYMARKET")).unwrap();
        let perp = NautilusInstrumentId::from_str("BTCUSDT-PERP.BINANCE").unwrap();

        let excess = compute_polymarket_unhedged_excess(&[
            // Condition A: perfectly balanced 200 YES / 200 NO -> 0 sold!
            (a_yes, Decimal::from(200)),
            (a_no, Decimal::from(200)),
            // Condition B: 200 YES / 180 NO -> preserve 180 matched, sell ONLY 20 YES!
            (b_yes, Decimal::from(200)),
            (b_no, Decimal::from(180)),
            // Condition C: single leg 25 UP -> sell 25 UP.
            (c_up, Decimal::from(25)),
            // Non-Polymarket ignored here.
            (perp, Decimal::from(5)),
        ]);

        assert_eq!(
            excess,
            vec![(c_up, Decimal::from(25)), (b_yes, Decimal::from(20))]
        );
    }
}
