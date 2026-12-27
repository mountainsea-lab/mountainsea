-- MountainSea Control Plane SQLite Schema Migration 0003 (v1 Equity Curve History)
-- Persists compact mark-to-market equity samples per run/generation so monitoring
-- clients always observe continuous 24x7 equity & drawdown curves even while offline.

CREATE TABLE IF NOT EXISTS telemetry_equity_samples (
    seq INTEGER PRIMARY KEY,
    recorded_at_unix_ms INTEGER NOT NULL,
    run_id TEXT NOT NULL,
    generation INTEGER NOT NULL,
    currency TEXT NOT NULL,
    equity REAL NOT NULL,
    locked_balance REAL NOT NULL,
    unrealized_pnl REAL NOT NULL,
    realized_pnl REAL NOT NULL,
    total_pnl REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_telemetry_equity_run
    ON telemetry_equity_samples (run_id, generation, seq);
