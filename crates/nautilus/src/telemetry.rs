//! Thread-safe in-memory Paper runtime telemetry capture (orders, fills, account equity,
//! positions, and market-data counters) decoupled from disk/network hot paths.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

/// Order lifecycle fact captured from Nautilus strategy callbacks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PaperOrderEvent {
    pub client_order_id: String,
    pub venue_order_id: Option<String>,
    pub instrument_id: String,
    pub status: String,
    pub side: Option<String>,
    pub quantity: Option<String>,
    pub price: Option<String>,
    pub reason: Option<String>,
    pub ts_event_ns: u64,
}

/// Execution fill fact captured from Nautilus `OrderFilled` callbacks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PaperFillEvent {
    pub client_order_id: String,
    pub venue_order_id: Option<String>,
    pub trade_id: Option<String>,
    pub instrument_id: String,
    pub side: String,
    pub quantity: String,
    pub price: String,
    pub commission: String,
    pub liquidity_side: String,
    pub ts_event_ns: u64,
}

/// Point-in-time instrument net position and PnL snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PaperPositionSnapshot {
    pub instrument_id: String,
    pub net_position: String,
    pub net_exposure: Option<String>,
    pub unrealized_pnl: Option<String>,
    pub realized_pnl: Option<String>,
    pub total_pnl: Option<String>,
    pub condition_id: Option<String>,
    pub outcome: Option<String>,
    pub expiration_ns: Option<u64>,
    pub best_bid: Option<String>,
    pub best_ask: Option<String>,
}

/// Point-in-time venue account equity, locked balance, and PnL snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PaperAccountSnapshot {
    pub venue: String,
    pub equity: BTreeMap<String, String>,
    pub balances_locked: BTreeMap<String, String>,
    pub unrealized_pnls: BTreeMap<String, String>,
    pub realized_pnls: BTreeMap<String, String>,
    pub total_pnls: BTreeMap<String, String>,
}

/// Point-in-time Paper runtime telemetry snapshot.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PaperTelemetrySnapshot {
    pub quotes_received: u64,
    pub trades_received: u64,
    pub bars_received: u64,
    pub orders_submitted: u64,
    pub orders_accepted: u64,
    pub orders_rejected: u64,
    pub orders_canceled: u64,
    pub fills_observed: u64,
    pub last_quote_bid: Option<String>,
    pub last_quote_ask: Option<String>,
    pub last_trade_price: Option<String>,
    pub last_bar_close: Option<String>,
    pub last_market_data_ts_ns: Option<u64>,
    pub account: Option<PaperAccountSnapshot>,
    pub positions: Vec<PaperPositionSnapshot>,
    pub strategy_paused: bool,
    pub risk_kill_switch_tripped: bool,
    pub risk_denials: u64,
    pub strategy_metrics: Option<serde_json::Value>,
}

/// Incremental telemetry batch returned by [`PaperTelemetryHandle::drain_delta`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PaperTelemetryDelta {
    pub snapshot: PaperTelemetrySnapshot,
    pub new_orders: Vec<PaperOrderEvent>,
    pub new_fills: Vec<PaperFillEvent>,
    pub changed: bool,
}

#[derive(Debug, Default)]
struct TelemetryState {
    snapshot: PaperTelemetrySnapshot,
    orders: Vec<PaperOrderEvent>,
    fills: Vec<PaperFillEvent>,
    orders_drained: usize,
    fills_drained: usize,
    version: u64,
    last_drained_version: u64,
}

/// Strategy-side write handle for recording Paper runtime observations in memory without blocking
/// the Nautilus event loop.
#[derive(Clone, Debug)]
pub struct PaperTelemetrySink {
    state: Arc<Mutex<TelemetryState>>,
}

/// Runtime/worker-side read and delta-drain handle paired with a [`PaperTelemetrySink`].
#[derive(Clone, Debug)]
pub struct PaperTelemetryHandle {
    state: Arc<Mutex<TelemetryState>>,
}

impl PaperTelemetrySink {
    #[must_use]
    pub fn pair() -> (Self, PaperTelemetryHandle) {
        let state = Arc::new(Mutex::new(TelemetryState::default()));
        (
            Self {
                state: Arc::clone(&state),
            },
            PaperTelemetryHandle { state },
        )
    }

    pub fn record_quote(&self, bid: String, ask: String, ts_event_ns: u64) {
        if let Ok(mut guard) = self.state.lock() {
            guard.snapshot.quotes_received = guard.snapshot.quotes_received.saturating_add(1);
            guard.snapshot.last_quote_bid = Some(bid);
            guard.snapshot.last_quote_ask = Some(ask);
            guard.snapshot.last_market_data_ts_ns = Some(ts_event_ns);
            guard.version = guard.version.saturating_add(1);
        }
    }

    /// Updates top-of-book bid/ask and latest market-data timestamp from an L2 book delta without
    /// mutating `quotes_received`.
    pub fn record_book_top(&self, bid: Option<String>, ask: Option<String>, ts_event_ns: u64) {
        if let Ok(mut guard) = self.state.lock() {
            if let Some(bid) = bid {
                guard.snapshot.last_quote_bid = Some(bid);
            }
            if let Some(ask) = ask {
                guard.snapshot.last_quote_ask = Some(ask);
            }
            guard.snapshot.last_market_data_ts_ns = Some(ts_event_ns);
            guard.version = guard.version.saturating_add(1);
        }
    }

    pub fn record_trade(&self, price: String, ts_event_ns: u64) {
        if let Ok(mut guard) = self.state.lock() {
            guard.snapshot.trades_received = guard.snapshot.trades_received.saturating_add(1);
            guard.snapshot.last_trade_price = Some(price);
            guard.snapshot.last_market_data_ts_ns = Some(ts_event_ns);
            guard.version = guard.version.saturating_add(1);
        }
    }

    pub fn record_bar(&self, close: String, ts_event_ns: u64) {
        if let Ok(mut guard) = self.state.lock() {
            guard.snapshot.bars_received = guard.snapshot.bars_received.saturating_add(1);
            guard.snapshot.last_bar_close = Some(close);
            guard.snapshot.last_market_data_ts_ns = Some(ts_event_ns);
            guard.version = guard.version.saturating_add(1);
        }
    }

    pub fn record_order_event(&self, event: PaperOrderEvent) {
        if let Ok(mut guard) = self.state.lock() {
            match event.status.as_str() {
                "submitted" => {
                    guard.snapshot.orders_submitted =
                        guard.snapshot.orders_submitted.saturating_add(1);
                }
                "accepted" => {
                    guard.snapshot.orders_accepted =
                        guard.snapshot.orders_accepted.saturating_add(1);
                }
                "denied" | "rejected" => {
                    guard.snapshot.orders_rejected =
                        guard.snapshot.orders_rejected.saturating_add(1);
                }
                "canceled" => {
                    guard.snapshot.orders_canceled =
                        guard.snapshot.orders_canceled.saturating_add(1);
                }
                _ => {}
            }
            guard.orders.push(event);
            guard.version = guard.version.saturating_add(1);
        }
    }

    pub fn record_fill(&self, fill: PaperFillEvent) {
        if let Ok(mut guard) = self.state.lock() {
            guard.snapshot.fills_observed = guard.snapshot.fills_observed.saturating_add(1);
            guard.fills.push(fill);
            guard.version = guard.version.saturating_add(1);
        }
    }

    pub fn update_portfolio(
        &self,
        account: Option<PaperAccountSnapshot>,
        positions: Vec<PaperPositionSnapshot>,
    ) {
        if let Ok(mut guard) = self.state.lock() {
            let changed =
                guard.snapshot.account != account || guard.snapshot.positions != positions;
            if changed {
                guard.snapshot.account = account;
                guard.snapshot.positions = positions;
                guard.version = guard.version.saturating_add(1);
            }
        }
    }

    pub fn update_risk_state(
        &self,
        strategy_paused: bool,
        risk_kill_switch_tripped: bool,
        risk_denials: u64,
    ) {
        if let Ok(mut guard) = self.state.lock()
            && (guard.snapshot.strategy_paused != strategy_paused
                || guard.snapshot.risk_kill_switch_tripped != risk_kill_switch_tripped
                || guard.snapshot.risk_denials != risk_denials)
        {
            guard.snapshot.strategy_paused = strategy_paused;
            guard.snapshot.risk_kill_switch_tripped = risk_kill_switch_tripped;
            guard.snapshot.risk_denials = risk_denials;
            guard.version = guard.version.saturating_add(1);
        }
    }

    pub fn update_strategy_metrics(&self, metrics: Option<serde_json::Value>) {
        if let Ok(mut guard) = self.state.lock()
            && guard.snapshot.strategy_metrics != metrics
        {
            guard.snapshot.strategy_metrics = metrics;
            guard.version = guard.version.saturating_add(1);
        }
    }
}

impl PaperTelemetryHandle {
    #[must_use]
    pub fn snapshot(&self) -> PaperTelemetrySnapshot {
        self.state
            .lock()
            .map(|guard| guard.snapshot.clone())
            .unwrap_or_default()
    }

    #[must_use]
    pub fn all_orders(&self) -> Vec<PaperOrderEvent> {
        self.state
            .lock()
            .map(|guard| guard.orders.clone())
            .unwrap_or_default()
    }

    #[must_use]
    pub fn all_fills(&self) -> Vec<PaperFillEvent> {
        self.state
            .lock()
            .map(|guard| guard.fills.clone())
            .unwrap_or_default()
    }

    /// Returns any newly observed order/fill events since the previous drain along with the latest
    /// snapshot. `changed` is `false` when no telemetry state changed since the last drain.
    #[must_use]
    pub fn drain_delta(&self) -> PaperTelemetryDelta {
        let Ok(mut guard) = self.state.lock() else {
            return PaperTelemetryDelta::default();
        };
        let new_orders = guard.orders[guard.orders_drained..].to_vec();
        guard.orders_drained = guard.orders.len();
        let new_fills = guard.fills[guard.fills_drained..].to_vec();
        guard.fills_drained = guard.fills.len();
        let changed = guard.version != guard.last_drained_version
            || !new_orders.is_empty()
            || !new_fills.is_empty();
        guard.last_drained_version = guard.version;
        PaperTelemetryDelta {
            snapshot: guard.snapshot.clone(),
            new_orders,
            new_fills,
            changed,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn telemetry_sink_drains_incremental_deltas_without_duplication() {
        let (sink, handle) = PaperTelemetrySink::pair();
        assert!(!handle.drain_delta().changed);

        sink.record_quote("50000.00".into(), "50000.10".into(), 100);
        sink.record_order_event(PaperOrderEvent {
            client_order_id: "O-1".into(),
            venue_order_id: None,
            instrument_id: "BTCUSDT-PERP.BINANCE".into(),
            status: "submitted".into(),
            side: Some("buy".into()),
            quantity: Some("0.010".into()),
            price: None,
            reason: None,
            ts_event_ns: 101,
        });
        sink.record_fill(PaperFillEvent {
            client_order_id: "O-1".into(),
            venue_order_id: Some("V-1".into()),
            trade_id: Some("T-1".into()),
            instrument_id: "BTCUSDT-PERP.BINANCE".into(),
            side: "buy".into(),
            quantity: "0.010".into(),
            price: "50000.10".into(),
            commission: "0.25 USDT".into(),
            liquidity_side: "TAKER".into(),
            ts_event_ns: 102,
        });

        let first = handle.drain_delta();
        assert!(first.changed);
        assert_eq!(first.snapshot.quotes_received, 1);
        assert_eq!(first.snapshot.orders_submitted, 1);
        assert_eq!(first.snapshot.fills_observed, 1);
        assert_eq!(first.new_orders.len(), 1);
        assert_eq!(first.new_fills.len(), 1);

        // Second drain without new events returns changed=false and empty deltas.
        let second = handle.drain_delta();
        assert!(!second.changed);
        assert!(second.new_orders.is_empty());
        assert!(second.new_fills.is_empty());
        assert_eq!(handle.all_orders().len(), 1);
        assert_eq!(handle.all_fills().len(), 1);
    }
}
