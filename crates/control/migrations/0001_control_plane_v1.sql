-- MountainSea Control Plane SQLite Schema Migration 0001 (v1)
-- WAL-backed atomic persistence for run records, idempotency index, worker command outbox,
-- append-only audit events, and append-only order/fill telemetry streams.

CREATE TABLE IF NOT EXISTS schema_migrations (
    version INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    applied_at_unix_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS control_meta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    schema_version INTEGER NOT NULL,
    next_command_seq INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    trading_profile TEXT NOT NULL,
    generation INTEGER NOT NULL,
    observed_state TEXT NOT NULL,
    desired_state TEXT NOT NULL,
    worker_lease_expired INTEGER NOT NULL DEFAULT 0,
    updated_at_unix_ms INTEGER NOT NULL,
    record_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_runs_state ON runs (observed_state, updated_at_unix_ms);

CREATE TABLE IF NOT EXISTS idempotency_index (
    idempotency_key TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    generation INTEGER NOT NULL,
    recorded_at_unix_ms INTEGER NOT NULL,
    entry_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS outbox (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    command_id TEXT NOT NULL UNIQUE,
    run_id TEXT NOT NULL,
    generation INTEGER NOT NULL,
    status TEXT NOT NULL,
    created_at_unix_ms INTEGER NOT NULL,
    entry_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_outbox_run_status ON outbox (run_id, status, seq);

CREATE TABLE IF NOT EXISTS audit_events (
    seq INTEGER PRIMARY KEY,
    timestamp_unix_ms INTEGER NOT NULL,
    kind TEXT NOT NULL,
    run_id TEXT NOT NULL,
    generation INTEGER NOT NULL,
    event_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_audit_events_run_seq ON audit_events (run_id, seq);

CREATE TABLE IF NOT EXISTS telemetry_orders (
    seq INTEGER PRIMARY KEY,
    recorded_at_unix_ms INTEGER NOT NULL,
    run_id TEXT NOT NULL,
    generation INTEGER NOT NULL,
    event_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_telemetry_orders_run ON telemetry_orders (run_id, generation, seq);

CREATE TABLE IF NOT EXISTS telemetry_fills (
    seq INTEGER PRIMARY KEY,
    recorded_at_unix_ms INTEGER NOT NULL,
    run_id TEXT NOT NULL,
    generation INTEGER NOT NULL,
    event_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_telemetry_fills_run ON telemetry_fills (run_id, generation, seq);
