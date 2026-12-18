-- MountainSea Control Plane SQLite Schema Migration 0002 (v1 Live Approvals)
-- Persists versioned Live execution approval records bound to (run_id, generation, spec_hash).

CREATE TABLE IF NOT EXISTS live_approvals (
    approval_ref TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    generation INTEGER NOT NULL,
    expires_at_unix_ms INTEGER NOT NULL,
    record_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_live_approvals_run ON live_approvals (run_id, generation);
