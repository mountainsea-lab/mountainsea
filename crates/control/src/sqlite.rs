//! Optional WAL-mode SQLite persistence adapters for [`RunStore`], [`AuditLog`], and
//! [`TelemetryStore`]. Enabled via the `sqlite` Cargo feature; zero Nautilus dependencies.

use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use rusqlite::{Connection, TransactionBehavior, params};

use crate::{
    AUDIT_SCHEMA_VERSION_V1, AuditEventDraft, AuditEventV1, AuditLog, AuditQuery,
    CONTROL_STATE_SCHEMA_VERSION_V1, CommandOutboxEntry, ControlEquitySampleRecord, ControlError,
    ControlFillRecord, ControlOrderEventRecord, ControlStateSnapshot, EquitySampleInput,
    FillEventInput, IdempotencyEntry, LiveApprovalRecordV1, OrderEventInput, RunRecord, RunStore,
    TELEMETRY_SCHEMA_VERSION_V1, TelemetryQuery, TelemetryStore,
    telemetry::should_persist_equity_sample,
};

const SQLITE_BUSY_TIMEOUT: Duration = Duration::from_secs(5);
const MIGRATION_0001_SQL: &str = include_str!("../migrations/0001_control_plane_v1.sql");
const MIGRATION_0002_SQL: &str = include_str!("../migrations/0002_live_approvals_v1.sql");
const MIGRATION_0003_SQL: &str = include_str!("../migrations/0003_equity_history_v1.sql");

/// Versioned embedded SQL migrations applied atomically on database open.
pub const SQLITE_MIGRATIONS: &[(i64, &str, &str)] = &[
    (1, "0001_control_plane_v1", MIGRATION_0001_SQL),
    (2, "0002_live_approvals_v1", MIGRATION_0002_SQL),
    (3, "0003_equity_history_v1", MIGRATION_0003_SQL),
];

/// Shared handle to a WAL-mode SQLite control-plane database with versioned migrations.
#[derive(Clone, Debug)]
pub struct SqliteControlDatabase {
    conn: Arc<Mutex<Connection>>,
    path: Option<PathBuf>,
}

impl SqliteControlDatabase {
    /// Opens or creates `<state_dir>/control.sqlite3`, enables WAL mode, and applies migrations.
    pub fn in_state_dir(state_dir: impl AsRef<Path>) -> Result<Self, ControlError> {
        Self::open_file(state_dir.as_ref().join("control.sqlite3"))
    }

    /// Opens or creates an explicit SQLite database path, enables WAL mode, and applies migrations.
    pub fn open_file(path: impl AsRef<Path>) -> Result<Self, ControlError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent).map_err(|_| {
                ControlError::Storage("failed to create sqlite database parent directory".into())
            })?;
        }
        let mut conn = Connection::open(&path)
            .map_err(|_| ControlError::Storage("failed to open sqlite control database".into()))?;
        configure_and_migrate(&mut conn, true)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            path: Some(path),
        })
    }

    /// Opens an ephemeral in-memory SQLite database with all versioned migrations applied.
    pub fn open_in_memory() -> Result<Self, ControlError> {
        let mut conn = Connection::open_in_memory().map_err(|_| {
            ControlError::Storage("failed to open in-memory sqlite control database".into())
        })?;
        configure_and_migrate(&mut conn, false)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            path: None,
        })
    }

    #[must_use]
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// Returns the list of applied migration version numbers in ascending order.
    pub fn applied_migrations(&self) -> Result<Vec<i64>, ControlError> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| ControlError::Storage("sqlite connection lock poisoned".into()))?;
        let mut stmt = conn
            .prepare("SELECT version FROM schema_migrations ORDER BY version ASC")
            .map_err(|_| ControlError::Storage("failed to query schema_migrations".into()))?;
        let rows = stmt
            .query_map([], |row| row.get::<_, i64>(0))
            .map_err(|_| ControlError::Storage("failed to iterate schema_migrations".into()))?;
        let mut versions = Vec::new();
        for row in rows {
            versions.push(
                row.map_err(|_| {
                    ControlError::Storage("failed to decode migration version".into())
                })?,
            );
        }
        Ok(versions)
    }

    #[must_use]
    pub fn run_store(&self) -> SqliteRunStore {
        SqliteRunStore { db: self.clone() }
    }

    #[must_use]
    pub fn audit_log(&self) -> SqliteAuditLog {
        SqliteAuditLog { db: self.clone() }
    }

    #[must_use]
    pub fn telemetry_store(&self) -> SqliteTelemetryStore {
        SqliteTelemetryStore { db: self.clone() }
    }
}

fn configure_and_migrate(conn: &mut Connection, enable_wal: bool) -> Result<(), ControlError> {
    conn.busy_timeout(SQLITE_BUSY_TIMEOUT)
        .map_err(|_| ControlError::Storage("failed to set sqlite busy_timeout".into()))?;
    if enable_wal {
        conn.pragma_update(None, "journal_mode", "WAL")
            .map_err(|_| ControlError::Storage("failed to enable sqlite WAL mode".into()))?;
    }
    conn.pragma_update(None, "synchronous", "NORMAL")
        .map_err(|_| ControlError::Storage("failed to set sqlite synchronous=NORMAL".into()))?;
    conn.pragma_update(None, "foreign_keys", "ON")
        .map_err(|_| ControlError::Storage("failed to enable sqlite foreign_keys".into()))?;

    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS schema_migrations (
            version INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            applied_at_unix_ms INTEGER NOT NULL
        );",
    )
    .map_err(|_| ControlError::Storage("failed to initialize schema_migrations table".into()))?;

    let now_ms = current_unix_ms_i64();
    for &(version, name, sql) in SQLITE_MIGRATIONS {
        let already_applied: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version = ?1)",
                params![version],
                |row| row.get::<_, i64>(0),
            )
            .map(|flag| flag != 0)
            .map_err(|_| ControlError::Storage("failed to check sqlite migration state".into()))?;
        if already_applied {
            continue;
        }
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| ControlError::Storage("failed to begin sqlite migration tx".into()))?;
        tx.execute_batch(sql)
            .map_err(|_| ControlError::Storage(format!("failed to apply migration {name}")))?;
        tx.execute(
            "INSERT INTO schema_migrations (version, name, applied_at_unix_ms) VALUES (?1, ?2, ?3)",
            params![version, name, now_ms],
        )
        .map_err(|_| ControlError::Storage(format!("failed to record migration {name}")))?;
        tx.commit()
            .map_err(|_| ControlError::Storage(format!("failed to commit migration {name}")))?;
    }
    Ok(())
}

/// Transactional SQLite-backed [`RunStore`] persisting normalized run, idempotency, and outbox rows.
#[derive(Clone, Debug)]
pub struct SqliteRunStore {
    db: SqliteControlDatabase,
}

impl SqliteRunStore {
    pub fn in_state_dir(state_dir: impl AsRef<Path>) -> Result<Self, ControlError> {
        Ok(SqliteControlDatabase::in_state_dir(state_dir)?.run_store())
    }
}

impl RunStore for SqliteRunStore {
    fn load_snapshot(&self) -> Result<ControlStateSnapshot, ControlError> {
        let conn = self
            .db
            .conn
            .lock()
            .map_err(|_| ControlError::Storage("sqlite run store lock poisoned".into()))?;
        let meta: Option<(i64, i64)> = match conn.query_row(
            "SELECT schema_version, next_command_seq FROM control_meta WHERE id = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ) {
            Ok(pair) => Some(pair),
            Err(rusqlite::Error::QueryReturnedNoRows) => None,
            Err(_) => {
                return Err(ControlError::Storage(
                    "failed to read sqlite control_meta row".into(),
                ));
            }
        };

        let Some((schema_version, next_command_seq)) = meta else {
            return Ok(ControlStateSnapshot::default());
        };
        let schema_version = u32::try_from(schema_version).map_err(|_| {
            ControlError::Storage("invalid sqlite control schema_version value".into())
        })?;
        if schema_version != CONTROL_STATE_SCHEMA_VERSION_V1 {
            return Err(ControlError::Storage(format!(
                "unsupported control state schema version: {schema_version}"
            )));
        }
        let next_command_seq = u64::try_from(next_command_seq)
            .map_err(|_| ControlError::Storage("invalid sqlite next_command_seq value".into()))?;

        let mut runs = BTreeMap::new();
        {
            let mut stmt = conn
                .prepare("SELECT run_id, record_json FROM runs ORDER BY run_id ASC")
                .map_err(|_| ControlError::Storage("failed to query sqlite runs table".into()))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })
                .map_err(|_| ControlError::Storage("failed to iterate sqlite runs".into()))?;
            for row in rows {
                let (run_id, raw_json) = row
                    .map_err(|_| ControlError::Storage("failed to decode sqlite run row".into()))?;
                let record: RunRecord = serde_json::from_str(&raw_json).map_err(|_| {
                    ControlError::Storage("corrupt run record JSON in sqlite store".into())
                })?;
                runs.insert(run_id, record);
            }
        }

        let mut idempotency_index = BTreeMap::new();
        {
            let mut stmt = conn
                .prepare(
                    "SELECT idempotency_key, entry_json FROM idempotency_index ORDER BY idempotency_key ASC",
                )
                .map_err(|_| {
                    ControlError::Storage("failed to query sqlite idempotency_index".into())
                })?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })
                .map_err(|_| {
                    ControlError::Storage("failed to iterate sqlite idempotency_index".into())
                })?;
            for row in rows {
                let (key, raw_json) = row.map_err(|_| {
                    ControlError::Storage("failed to decode sqlite idempotency row".into())
                })?;
                let entry: IdempotencyEntry = serde_json::from_str(&raw_json).map_err(|_| {
                    ControlError::Storage("corrupt idempotency JSON in sqlite store".into())
                })?;
                idempotency_index.insert(key, entry);
            }
        }

        let mut outbox = Vec::new();
        {
            let mut stmt = conn
                .prepare("SELECT entry_json FROM outbox ORDER BY seq ASC")
                .map_err(|_| ControlError::Storage("failed to query sqlite outbox".into()))?;
            let rows = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(|_| ControlError::Storage("failed to iterate sqlite outbox".into()))?;
            for row in rows {
                let raw_json = row.map_err(|_| {
                    ControlError::Storage("failed to decode sqlite outbox row".into())
                })?;
                let entry: CommandOutboxEntry = serde_json::from_str(&raw_json).map_err(|_| {
                    ControlError::Storage("corrupt outbox entry JSON in sqlite store".into())
                })?;
                outbox.push(entry);
            }
        }

        let mut approvals = BTreeMap::new();
        {
            let mut stmt = conn
                .prepare("SELECT approval_ref, record_json FROM live_approvals ORDER BY approval_ref ASC")
                .map_err(|_| {
                    ControlError::Storage("failed to query sqlite live_approvals".into())
                })?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })
                .map_err(|_| {
                    ControlError::Storage("failed to iterate sqlite live_approvals".into())
                })?;
            for row in rows {
                let (approval_ref, raw_json) = row.map_err(|_| {
                    ControlError::Storage("failed to decode sqlite live_approval row".into())
                })?;
                let record: LiveApprovalRecordV1 =
                    serde_json::from_str(&raw_json).map_err(|_| {
                        ControlError::Storage("corrupt live approval JSON in sqlite store".into())
                    })?;
                approvals.insert(approval_ref, record);
            }
        }

        Ok(ControlStateSnapshot {
            schema_version,
            next_command_seq,
            runs,
            idempotency_index,
            outbox,
            approvals,
        })
    }

    fn save_snapshot(&self, snapshot: &ControlStateSnapshot) -> Result<(), ControlError> {
        if snapshot.schema_version != CONTROL_STATE_SCHEMA_VERSION_V1 {
            return Err(ControlError::Storage(format!(
                "unsupported control state schema version: {}",
                snapshot.schema_version
            )));
        }
        let next_seq = i64::try_from(snapshot.next_command_seq).map_err(|_| {
            ControlError::Storage("next_command_seq exceeds sqlite integer range".into())
        })?;
        let mut conn = self
            .db
            .conn
            .lock()
            .map_err(|_| ControlError::Storage("sqlite run store lock poisoned".into()))?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| ControlError::Storage("failed to begin sqlite save transaction".into()))?;

        tx.execute(
            "INSERT INTO control_meta (id, schema_version, next_command_seq)
             VALUES (1, ?1, ?2)
             ON CONFLICT(id) DO UPDATE SET
               schema_version = excluded.schema_version,
               next_command_seq = excluded.next_command_seq",
            params![i64::from(snapshot.schema_version), next_seq],
        )
        .map_err(|_| ControlError::Storage("failed to upsert sqlite control_meta".into()))?;

        tx.execute("DELETE FROM runs", [])
            .map_err(|_| ControlError::Storage("failed to refresh sqlite runs table".into()))?;
        {
            let mut insert_run = tx
                .prepare(
                    "INSERT INTO runs (
                        run_id, kind, trading_profile, generation, observed_state,
                        desired_state, worker_lease_expired, updated_at_unix_ms, record_json
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                )
                .map_err(|_| ControlError::Storage("failed to prepare sqlite run insert".into()))?;
            for (run_id, record) in &snapshot.runs {
                let record_json = serde_json::to_string(record).map_err(|_| {
                    ControlError::Storage("failed to serialize run record for sqlite".into())
                })?;
                let generation = i64::try_from(record.generation).map_err(|_| {
                    ControlError::Storage("generation exceeds sqlite integer range".into())
                })?;
                let updated_at = i64::try_from(record.updated_at_unix_ms).map_err(|_| {
                    ControlError::Storage("timestamp exceeds sqlite integer range".into())
                })?;
                insert_run
                    .execute(params![
                        run_id,
                        format!("{:?}", record.kind),
                        format!("{:?}", record.trading_profile),
                        generation,
                        record.observed_state.as_str(),
                        record.desired_state.as_str(),
                        i64::from(record.worker_lease_expired),
                        updated_at,
                        record_json,
                    ])
                    .map_err(|_| ControlError::Storage("failed to insert sqlite run row".into()))?;
            }
        }

        tx.execute("DELETE FROM idempotency_index", [])
            .map_err(|_| {
                ControlError::Storage("failed to refresh sqlite idempotency_index".into())
            })?;
        {
            let mut insert_idem = tx
                .prepare(
                    "INSERT INTO idempotency_index (
                        idempotency_key, run_id, generation, recorded_at_unix_ms, entry_json
                    ) VALUES (?1, ?2, ?3, ?4, ?5)",
                )
                .map_err(|_| {
                    ControlError::Storage("failed to prepare sqlite idempotency insert".into())
                })?;
            for (key, entry) in &snapshot.idempotency_index {
                let entry_json = serde_json::to_string(entry).map_err(|_| {
                    ControlError::Storage("failed to serialize idempotency entry for sqlite".into())
                })?;
                let generation = i64::try_from(entry.generation).map_err(|_| {
                    ControlError::Storage("generation exceeds sqlite integer range".into())
                })?;
                let recorded_at = i64::try_from(entry.recorded_at_unix_ms).map_err(|_| {
                    ControlError::Storage("timestamp exceeds sqlite integer range".into())
                })?;
                insert_idem
                    .execute(params![
                        key,
                        &entry.run_id.0,
                        generation,
                        recorded_at,
                        entry_json
                    ])
                    .map_err(|_| {
                        ControlError::Storage("failed to insert sqlite idempotency row".into())
                    })?;
            }
        }

        tx.execute("DELETE FROM outbox", [])
            .map_err(|_| ControlError::Storage("failed to refresh sqlite outbox table".into()))?;
        {
            let mut insert_outbox = tx
                .prepare(
                    "INSERT INTO outbox (
                        command_id, run_id, generation, status, created_at_unix_ms, entry_json
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                )
                .map_err(|_| {
                    ControlError::Storage("failed to prepare sqlite outbox insert".into())
                })?;
            for entry in &snapshot.outbox {
                let entry_json = serde_json::to_string(entry).map_err(|_| {
                    ControlError::Storage("failed to serialize outbox entry for sqlite".into())
                })?;
                let generation = i64::try_from(entry.generation).map_err(|_| {
                    ControlError::Storage("generation exceeds sqlite integer range".into())
                })?;
                let created_at = i64::try_from(entry.created_at_unix_ms).map_err(|_| {
                    ControlError::Storage("timestamp exceeds sqlite integer range".into())
                })?;
                insert_outbox
                    .execute(params![
                        &entry.command_id,
                        &entry.run_id.0,
                        generation,
                        entry.status.as_str(),
                        created_at,
                        entry_json,
                    ])
                    .map_err(|_| {
                        ControlError::Storage("failed to insert sqlite outbox row".into())
                    })?;
            }
        }

        tx.execute("DELETE FROM live_approvals", []).map_err(|_| {
            ControlError::Storage("failed to refresh sqlite live_approvals table".into())
        })?;
        {
            let mut insert_approval = tx
                .prepare(
                    "INSERT INTO live_approvals (
                        approval_ref, run_id, generation, expires_at_unix_ms, record_json
                    ) VALUES (?1, ?2, ?3, ?4, ?5)",
                )
                .map_err(|_| {
                    ControlError::Storage("failed to prepare sqlite live_approval insert".into())
                })?;
            for (approval_ref, record) in &snapshot.approvals {
                let record_json = serde_json::to_string(record).map_err(|_| {
                    ControlError::Storage("failed to serialize live approval for sqlite".into())
                })?;
                let generation = i64::try_from(record.generation).map_err(|_| {
                    ControlError::Storage("generation exceeds sqlite integer range".into())
                })?;
                let expires_at = i64::try_from(record.expires_at_unix_ms).map_err(|_| {
                    ControlError::Storage("timestamp exceeds sqlite integer range".into())
                })?;
                insert_approval
                    .execute(params![
                        approval_ref,
                        &record.run_id,
                        generation,
                        expires_at,
                        record_json,
                    ])
                    .map_err(|_| {
                        ControlError::Storage("failed to insert sqlite live_approval row".into())
                    })?;
            }
        }

        tx.commit()
            .map_err(|_| ControlError::Storage("failed to commit sqlite snapshot".into()))?;
        Ok(())
    }
}

/// Append-only SQLite-backed [`AuditLog`] with monotonic sequence numbering and indexed queries.
#[derive(Clone, Debug)]
pub struct SqliteAuditLog {
    db: SqliteControlDatabase,
}

impl AuditLog for SqliteAuditLog {
    fn append(&self, draft: AuditEventDraft) -> Result<AuditEventV1, ControlError> {
        let mut conn = self
            .db
            .conn
            .lock()
            .map_err(|_| ControlError::Storage("sqlite audit log lock poisoned".into()))?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| ControlError::Storage("failed to begin sqlite audit tx".into()))?;
        let next_seq_i64: i64 = tx
            .query_row(
                "SELECT COALESCE(MAX(seq), 0) + 1 FROM audit_events",
                [],
                |row| row.get(0),
            )
            .map_err(|_| ControlError::Storage("failed to allocate sqlite audit seq".into()))?;
        let seq = u64::try_from(next_seq_i64)
            .map_err(|_| ControlError::Storage("invalid sqlite audit seq".into()))?;
        let event = AuditEventV1 {
            schema_version: AUDIT_SCHEMA_VERSION_V1,
            seq,
            timestamp_unix_ms: draft.timestamp_unix_ms,
            kind: draft.kind,
            run_id: draft.run_id,
            generation: draft.generation,
            spec_hash_hex: draft.spec_hash_hex,
            command_id: draft.command_id,
            from_state: draft.from_state,
            to_state: draft.to_state,
            detail: draft.detail,
        };
        let event_json = serde_json::to_string(&event)
            .map_err(|_| ControlError::Storage("failed to serialize audit event".into()))?;
        let ts = i64::try_from(event.timestamp_unix_ms)
            .map_err(|_| ControlError::Storage("timestamp exceeds sqlite integer range".into()))?;
        let generation = i64::try_from(event.generation)
            .map_err(|_| ControlError::Storage("generation exceeds sqlite integer range".into()))?;
        tx.execute(
            "INSERT INTO audit_events (seq, timestamp_unix_ms, kind, run_id, generation, event_json)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                next_seq_i64,
                ts,
                event.kind.as_str(),
                &event.run_id,
                generation,
                event_json,
            ],
        )
        .map_err(|_| ControlError::Storage("failed to insert sqlite audit event".into()))?;
        tx.commit()
            .map_err(|_| ControlError::Storage("failed to commit sqlite audit event".into()))?;
        Ok(event)
    }

    fn list(&self, query: &AuditQuery) -> Result<Vec<AuditEventV1>, ControlError> {
        let conn = self
            .db
            .conn
            .lock()
            .map_err(|_| ControlError::Storage("sqlite audit log lock poisoned".into()))?;
        let mut events = Vec::new();
        if let Some(ref run_id) = query.run_id {
            let mut stmt = conn
                .prepare("SELECT event_json FROM audit_events WHERE run_id = ?1 ORDER BY seq ASC")
                .map_err(|_| {
                    ControlError::Storage("failed to prepare sqlite audit query".into())
                })?;
            let rows = stmt
                .query_map(params![run_id], |row| row.get::<_, String>(0))
                .map_err(|_| ControlError::Storage("failed to query sqlite audit events".into()))?;
            for row in rows {
                let raw = row.map_err(|_| {
                    ControlError::Storage("failed to decode sqlite audit row".into())
                })?;
                let event: AuditEventV1 = serde_json::from_str(&raw).map_err(|_| {
                    ControlError::Storage("corrupt audit event JSON in sqlite store".into())
                })?;
                events.push(event);
            }
        } else {
            let mut stmt = conn
                .prepare("SELECT event_json FROM audit_events ORDER BY seq ASC")
                .map_err(|_| {
                    ControlError::Storage("failed to prepare sqlite audit query".into())
                })?;
            let rows = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(|_| ControlError::Storage("failed to query sqlite audit events".into()))?;
            for row in rows {
                let raw = row.map_err(|_| {
                    ControlError::Storage("failed to decode sqlite audit row".into())
                })?;
                let event: AuditEventV1 = serde_json::from_str(&raw).map_err(|_| {
                    ControlError::Storage("corrupt audit event JSON in sqlite store".into())
                })?;
                events.push(event);
            }
        }
        if let Some(limit) = query.limit
            && events.len() > limit
        {
            let start = events.len() - limit;
            events.drain(..start);
        }
        Ok(events)
    }
}

/// Append-only SQLite-backed [`TelemetryStore`] persisting order and fill event streams.
#[derive(Clone, Debug)]
pub struct SqliteTelemetryStore {
    db: SqliteControlDatabase,
}

impl TelemetryStore for SqliteTelemetryStore {
    fn append_order(
        &self,
        recorded_at_unix_ms: u64,
        run_id: &str,
        generation: u64,
        spec_hash_hex: &str,
        input: OrderEventInput,
    ) -> Result<ControlOrderEventRecord, ControlError> {
        let mut conn = self
            .db
            .conn
            .lock()
            .map_err(|_| ControlError::Storage("sqlite telemetry lock poisoned".into()))?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| ControlError::Storage("failed to begin sqlite telemetry tx".into()))?;
        let next_seq_i64: i64 = tx
            .query_row(
                "SELECT COALESCE(MAX(seq), 0) + 1 FROM telemetry_orders",
                [],
                |row| row.get(0),
            )
            .map_err(|_| ControlError::Storage("failed to allocate sqlite order seq".into()))?;
        let seq = u64::try_from(next_seq_i64)
            .map_err(|_| ControlError::Storage("invalid sqlite order seq".into()))?;
        let record = ControlOrderEventRecord {
            schema_version: TELEMETRY_SCHEMA_VERSION_V1,
            seq,
            recorded_at_unix_ms,
            run_id: run_id.to_owned(),
            generation,
            spec_hash_hex: spec_hash_hex.to_owned(),
            client_order_id: input.client_order_id,
            venue_order_id: input.venue_order_id,
            instrument_id: input.instrument_id,
            status: input.status,
            side: input.side,
            quantity: input.quantity,
            price: input.price,
            reason: input.reason,
            ts_event_ns: input.ts_event_ns,
        };
        let event_json = serde_json::to_string(&record)
            .map_err(|_| ControlError::Storage("failed to serialize order telemetry".into()))?;
        let ts = i64::try_from(recorded_at_unix_ms)
            .map_err(|_| ControlError::Storage("timestamp exceeds sqlite integer range".into()))?;
        let gen_i64 = i64::try_from(generation)
            .map_err(|_| ControlError::Storage("generation exceeds sqlite integer range".into()))?;
        tx.execute(
            "INSERT INTO telemetry_orders (seq, recorded_at_unix_ms, run_id, generation, event_json)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![next_seq_i64, ts, run_id, gen_i64, event_json],
        )
        .map_err(|_| ControlError::Storage("failed to insert sqlite order telemetry".into()))?;
        tx.commit()
            .map_err(|_| ControlError::Storage("failed to commit sqlite order telemetry".into()))?;
        Ok(record)
    }

    fn append_fill(
        &self,
        recorded_at_unix_ms: u64,
        run_id: &str,
        generation: u64,
        spec_hash_hex: &str,
        input: FillEventInput,
    ) -> Result<ControlFillRecord, ControlError> {
        let mut conn = self
            .db
            .conn
            .lock()
            .map_err(|_| ControlError::Storage("sqlite telemetry lock poisoned".into()))?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| ControlError::Storage("failed to begin sqlite telemetry tx".into()))?;
        let next_seq_i64: i64 = tx
            .query_row(
                "SELECT COALESCE(MAX(seq), 0) + 1 FROM telemetry_fills",
                [],
                |row| row.get(0),
            )
            .map_err(|_| ControlError::Storage("failed to allocate sqlite fill seq".into()))?;
        let seq = u64::try_from(next_seq_i64)
            .map_err(|_| ControlError::Storage("invalid sqlite fill seq".into()))?;
        let record = ControlFillRecord {
            schema_version: TELEMETRY_SCHEMA_VERSION_V1,
            seq,
            recorded_at_unix_ms,
            run_id: run_id.to_owned(),
            generation,
            spec_hash_hex: spec_hash_hex.to_owned(),
            client_order_id: input.client_order_id,
            venue_order_id: input.venue_order_id,
            trade_id: input.trade_id,
            instrument_id: input.instrument_id,
            side: input.side,
            quantity: input.quantity,
            price: input.price,
            commission: input.commission,
            liquidity_side: input.liquidity_side,
            ts_event_ns: input.ts_event_ns,
        };
        let event_json = serde_json::to_string(&record)
            .map_err(|_| ControlError::Storage("failed to serialize fill telemetry".into()))?;
        let ts = i64::try_from(recorded_at_unix_ms)
            .map_err(|_| ControlError::Storage("timestamp exceeds sqlite integer range".into()))?;
        let gen_i64 = i64::try_from(generation)
            .map_err(|_| ControlError::Storage("generation exceeds sqlite integer range".into()))?;
        tx.execute(
            "INSERT INTO telemetry_fills (seq, recorded_at_unix_ms, run_id, generation, event_json)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![next_seq_i64, ts, run_id, gen_i64, event_json],
        )
        .map_err(|_| ControlError::Storage("failed to insert sqlite fill telemetry".into()))?;
        tx.commit()
            .map_err(|_| ControlError::Storage("failed to commit sqlite fill telemetry".into()))?;
        Ok(record)
    }

    fn list_orders(
        &self,
        query: &TelemetryQuery,
    ) -> Result<Vec<ControlOrderEventRecord>, ControlError> {
        list_telemetry_table(&self.db, "telemetry_orders", query)
    }

    fn list_fills(&self, query: &TelemetryQuery) -> Result<Vec<ControlFillRecord>, ControlError> {
        list_telemetry_table(&self.db, "telemetry_fills", query)
    }

    fn record_equity_sample(
        &self,
        recorded_at_unix_ms: u64,
        run_id: &str,
        generation: u64,
        input: EquitySampleInput,
    ) -> Result<Option<ControlEquitySampleRecord>, ControlError> {
        let mut conn = self
            .db
            .conn
            .lock()
            .map_err(|_| ControlError::Storage("sqlite telemetry lock poisoned".into()))?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| ControlError::Storage("failed to begin sqlite equity tx".into()))?;
        let gen_i64 = i64::try_from(generation)
            .map_err(|_| ControlError::Storage("generation exceeds sqlite integer range".into()))?;

        let prev: Option<ControlEquitySampleRecord> = match tx.query_row(
            "SELECT seq, recorded_at_unix_ms, run_id, generation, currency, equity,
                    locked_balance, unrealized_pnl, realized_pnl, total_pnl
             FROM telemetry_equity_samples
             WHERE run_id = ?1 AND generation = ?2
             ORDER BY seq DESC
             LIMIT 1",
            params![run_id, gen_i64],
            decode_sqlite_equity_row,
        ) {
            Ok(row) => Some(row),
            Err(rusqlite::Error::QueryReturnedNoRows) => None,
            Err(_) => {
                return Err(ControlError::Storage(
                    "failed to query latest sqlite equity sample".into(),
                ));
            }
        };

        if !should_persist_equity_sample(prev.as_ref(), recorded_at_unix_ms, &input) {
            return Ok(None);
        }

        let next_seq_i64: i64 = tx
            .query_row(
                "SELECT COALESCE(MAX(seq), 0) + 1 FROM telemetry_equity_samples",
                [],
                |row| row.get(0),
            )
            .map_err(|_| ControlError::Storage("failed to allocate sqlite equity seq".into()))?;
        let seq = u64::try_from(next_seq_i64)
            .map_err(|_| ControlError::Storage("invalid sqlite equity seq".into()))?;
        let ts = i64::try_from(recorded_at_unix_ms)
            .map_err(|_| ControlError::Storage("timestamp exceeds sqlite integer range".into()))?;

        let record = ControlEquitySampleRecord {
            schema_version: TELEMETRY_SCHEMA_VERSION_V1,
            seq,
            recorded_at_unix_ms,
            run_id: run_id.to_owned(),
            generation,
            currency: input.currency,
            equity: input.equity,
            locked_balance: input.locked_balance,
            unrealized_pnl: input.unrealized_pnl,
            realized_pnl: input.realized_pnl,
            total_pnl: input.total_pnl,
        };
        tx.execute(
            "INSERT INTO telemetry_equity_samples
               (seq, recorded_at_unix_ms, run_id, generation, currency, equity,
                locked_balance, unrealized_pnl, realized_pnl, total_pnl)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            params![
                next_seq_i64,
                ts,
                &record.run_id,
                gen_i64,
                &record.currency,
                record.equity,
                record.locked_balance,
                record.unrealized_pnl,
                record.realized_pnl,
                record.total_pnl,
            ],
        )
        .map_err(|_| ControlError::Storage("failed to insert sqlite equity sample".into()))?;
        tx.commit()
            .map_err(|_| ControlError::Storage("failed to commit sqlite equity sample".into()))?;
        Ok(Some(record))
    }

    fn list_equity_samples(
        &self,
        query: &TelemetryQuery,
    ) -> Result<Vec<ControlEquitySampleRecord>, ControlError> {
        let conn = self
            .db
            .conn
            .lock()
            .map_err(|_| ControlError::Storage("sqlite telemetry lock poisoned".into()))?;
        let limit_i64 = query
            .limit
            .map(|l| i64::try_from(l.clamp(1, 5_000)).unwrap_or(5_000));
        let mut rows_out = Vec::new();
        match (query.run_id.as_deref(), query.generation, limit_i64) {
            (Some(run_id), Some(generation), Some(lim)) => {
                let gen_i64 = i64::try_from(generation).map_err(|_| {
                    ControlError::Storage("generation exceeds sqlite integer range".into())
                })?;
                let mut stmt = conn
                    .prepare(
                        "SELECT seq, recorded_at_unix_ms, run_id, generation, currency, equity,
                                locked_balance, unrealized_pnl, realized_pnl, total_pnl
                         FROM telemetry_equity_samples
                         WHERE run_id = ?1 AND generation = ?2
                         ORDER BY seq DESC
                         LIMIT ?3",
                    )
                    .map_err(|_| ControlError::Storage("failed to prepare equity query".into()))?;
                let rows = stmt
                    .query_map(params![run_id, gen_i64, lim], decode_sqlite_equity_row)
                    .map_err(|_| ControlError::Storage("failed to query equity rows".into()))?;
                for row in rows {
                    rows_out.push(row.map_err(|_| {
                        ControlError::Storage("failed to decode sqlite equity row".into())
                    })?);
                }
                rows_out.reverse();
            }
            (Some(run_id), None, Some(lim)) => {
                let mut stmt = conn
                    .prepare(
                        "SELECT seq, recorded_at_unix_ms, run_id, generation, currency, equity,
                                locked_balance, unrealized_pnl, realized_pnl, total_pnl
                         FROM telemetry_equity_samples
                         WHERE run_id = ?1
                         ORDER BY seq DESC
                         LIMIT ?2",
                    )
                    .map_err(|_| ControlError::Storage("failed to prepare equity query".into()))?;
                let rows = stmt
                    .query_map(params![run_id, lim], decode_sqlite_equity_row)
                    .map_err(|_| ControlError::Storage("failed to query equity rows".into()))?;
                for row in rows {
                    rows_out.push(row.map_err(|_| {
                        ControlError::Storage("failed to decode sqlite equity row".into())
                    })?);
                }
                rows_out.reverse();
            }
            (Some(run_id), Some(generation), None) => {
                let gen_i64 = i64::try_from(generation).map_err(|_| {
                    ControlError::Storage("generation exceeds sqlite integer range".into())
                })?;
                let mut stmt = conn
                    .prepare(
                        "SELECT seq, recorded_at_unix_ms, run_id, generation, currency, equity,
                                locked_balance, unrealized_pnl, realized_pnl, total_pnl
                         FROM telemetry_equity_samples
                         WHERE run_id = ?1 AND generation = ?2
                         ORDER BY seq ASC",
                    )
                    .map_err(|_| ControlError::Storage("failed to prepare equity query".into()))?;
                let rows = stmt
                    .query_map(params![run_id, gen_i64], decode_sqlite_equity_row)
                    .map_err(|_| ControlError::Storage("failed to query equity rows".into()))?;
                for row in rows {
                    rows_out.push(row.map_err(|_| {
                        ControlError::Storage("failed to decode sqlite equity row".into())
                    })?);
                }
            }
            (Some(run_id), None, None) => {
                let mut stmt = conn
                    .prepare(
                        "SELECT seq, recorded_at_unix_ms, run_id, generation, currency, equity,
                                locked_balance, unrealized_pnl, realized_pnl, total_pnl
                         FROM telemetry_equity_samples
                         WHERE run_id = ?1
                         ORDER BY seq ASC",
                    )
                    .map_err(|_| ControlError::Storage("failed to prepare equity query".into()))?;
                let rows = stmt
                    .query_map(params![run_id], decode_sqlite_equity_row)
                    .map_err(|_| ControlError::Storage("failed to query equity rows".into()))?;
                for row in rows {
                    rows_out.push(row.map_err(|_| {
                        ControlError::Storage("failed to decode sqlite equity row".into())
                    })?);
                }
            }
            (None, _, _) => {
                let mut stmt = conn
                    .prepare(
                        "SELECT seq, recorded_at_unix_ms, run_id, generation, currency, equity,
                                locked_balance, unrealized_pnl, realized_pnl, total_pnl
                         FROM telemetry_equity_samples
                         ORDER BY seq ASC",
                    )
                    .map_err(|_| ControlError::Storage("failed to prepare equity query".into()))?;
                let rows = stmt
                    .query_map([], decode_sqlite_equity_row)
                    .map_err(|_| ControlError::Storage("failed to query equity rows".into()))?;
                for row in rows {
                    rows_out.push(row.map_err(|_| {
                        ControlError::Storage("failed to decode sqlite equity row".into())
                    })?);
                }
                if let Some(limit) = query.limit
                    && rows_out.len() > limit
                {
                    let start = rows_out.len() - limit;
                    rows_out.drain(..start);
                }
            }
        }
        Ok(rows_out)
    }

    fn equity_peak_baseline(
        &self,
        run_id: &str,
        generation: Option<u64>,
        before_seq: u64,
    ) -> Result<f64, ControlError> {
        let conn = self
            .db
            .conn
            .lock()
            .map_err(|_| ControlError::Storage("sqlite telemetry lock poisoned".into()))?;
        let before_i64 = i64::try_from(before_seq).unwrap_or(i64::MAX);
        let (prior_max, earliest): (Option<f64>, Option<(f64, f64)>) = match generation {
            Some(target_gen) => {
                let gen_i64 = i64::try_from(target_gen).map_err(|_| {
                    ControlError::Storage("generation exceeds sqlite integer range".into())
                })?;
                let prior: Option<f64> = conn
                    .query_row(
                        "SELECT MAX(equity) FROM telemetry_equity_samples
                         WHERE run_id = ?1 AND generation = ?2 AND seq < ?3",
                        params![run_id, gen_i64, before_i64],
                        |r| r.get(0),
                    )
                    .map_err(|_| ControlError::Storage("failed to query prior equity max".into()))?;
                let first = match conn.query_row(
                    "SELECT equity, total_pnl FROM telemetry_equity_samples
                     WHERE run_id = ?1 AND generation = ?2
                     ORDER BY seq ASC LIMIT 1",
                    params![run_id, gen_i64],
                    |r| Ok((r.get::<_, f64>(0)?, r.get::<_, f64>(1)?)),
                ) {
                    Ok(pair) => Some(pair),
                    Err(rusqlite::Error::QueryReturnedNoRows) => None,
                    Err(_) => {
                        return Err(ControlError::Storage(
                            "failed to query earliest equity sample".into(),
                        ));
                    }
                };
                (prior, first)
            }
            None => {
                let prior: Option<f64> = conn
                    .query_row(
                        "SELECT MAX(equity) FROM telemetry_equity_samples
                         WHERE run_id = ?1 AND seq < ?2",
                        params![run_id, before_i64],
                        |r| r.get(0),
                    )
                    .map_err(|_| ControlError::Storage("failed to query prior equity max".into()))?;
                let first = match conn.query_row(
                    "SELECT equity, total_pnl FROM telemetry_equity_samples
                     WHERE run_id = ?1
                     ORDER BY seq ASC LIMIT 1",
                    params![run_id],
                    |r| Ok((r.get::<_, f64>(0)?, r.get::<_, f64>(1)?)),
                ) {
                    Ok(pair) => Some(pair),
                    Err(rusqlite::Error::QueryReturnedNoRows) => None,
                    Err(_) => {
                        return Err(ControlError::Storage(
                            "failed to query earliest equity sample".into(),
                        ));
                    }
                };
                (prior, first)
            }
        };

        let mut peak = prior_max.filter(|v| v.is_finite() && *v > 0.0).unwrap_or(0.0);
        if let Some((first_eq, first_tpnl)) = earliest
            && first_eq.is_finite()
            && first_tpnl.is_finite()
        {
            let implied_start = first_eq - first_tpnl;
            if implied_start.is_finite() && implied_start > peak {
                peak = implied_start;
            }
            if first_eq > peak {
                peak = first_eq;
            }
        }
        Ok(peak)
    }
}

fn decode_sqlite_equity_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<ControlEquitySampleRecord> {
    let seq_i64: i64 = row.get(0)?;
    let ts_i64: i64 = row.get(1)?;
    let gen_i64: i64 = row.get(3)?;
    Ok(ControlEquitySampleRecord {
        schema_version: TELEMETRY_SCHEMA_VERSION_V1,
        seq: u64::try_from(seq_i64).unwrap_or(0),
        recorded_at_unix_ms: u64::try_from(ts_i64).unwrap_or(0),
        run_id: row.get(2)?,
        generation: u64::try_from(gen_i64).unwrap_or(0),
        currency: row.get(4)?,
        equity: row.get(5)?,
        locked_balance: row.get(6)?,
        unrealized_pnl: row.get(7)?,
        realized_pnl: row.get(8)?,
        total_pnl: row.get(9)?,
    })
}

fn list_telemetry_table<T>(
    db: &SqliteControlDatabase,
    table: &'static str,
    query: &TelemetryQuery,
) -> Result<Vec<T>, ControlError>
where
    T: serde::de::DeserializeOwned,
{
    let conn = db
        .conn
        .lock()
        .map_err(|_| ControlError::Storage("sqlite telemetry lock poisoned".into()))?;
    let mut records = Vec::new();
    match (query.run_id.as_deref(), query.generation) {
        (Some(run_id), Some(generation)) => {
            let gen_i64 = i64::try_from(generation).map_err(|_| {
                ControlError::Storage("generation exceeds sqlite integer range".into())
            })?;
            let sql = format!(
                "SELECT event_json FROM {table} WHERE run_id = ?1 AND generation = ?2 ORDER BY seq ASC"
            );
            let mut stmt = conn
                .prepare(&sql)
                .map_err(|_| ControlError::Storage("failed to prepare telemetry query".into()))?;
            let rows = stmt
                .query_map(params![run_id, gen_i64], |row| row.get::<_, String>(0))
                .map_err(|_| ControlError::Storage("failed to query telemetry rows".into()))?;
            for row in rows {
                let raw = row.map_err(|_| {
                    ControlError::Storage("failed to decode sqlite telemetry row".into())
                })?;
                records.push(serde_json::from_str(&raw).map_err(|_| {
                    ControlError::Storage("corrupt telemetry JSON in sqlite store".into())
                })?);
            }
        }
        (Some(run_id), None) => {
            let sql = format!("SELECT event_json FROM {table} WHERE run_id = ?1 ORDER BY seq ASC");
            let mut stmt = conn
                .prepare(&sql)
                .map_err(|_| ControlError::Storage("failed to prepare telemetry query".into()))?;
            let rows = stmt
                .query_map(params![run_id], |row| row.get::<_, String>(0))
                .map_err(|_| ControlError::Storage("failed to query telemetry rows".into()))?;
            for row in rows {
                let raw = row.map_err(|_| {
                    ControlError::Storage("failed to decode sqlite telemetry row".into())
                })?;
                records.push(serde_json::from_str(&raw).map_err(|_| {
                    ControlError::Storage("corrupt telemetry JSON in sqlite store".into())
                })?);
            }
        }
        (None, Some(generation)) => {
            let gen_i64 = i64::try_from(generation).map_err(|_| {
                ControlError::Storage("generation exceeds sqlite integer range".into())
            })?;
            let sql =
                format!("SELECT event_json FROM {table} WHERE generation = ?1 ORDER BY seq ASC");
            let mut stmt = conn
                .prepare(&sql)
                .map_err(|_| ControlError::Storage("failed to prepare telemetry query".into()))?;
            let rows = stmt
                .query_map(params![gen_i64], |row| row.get::<_, String>(0))
                .map_err(|_| ControlError::Storage("failed to query telemetry rows".into()))?;
            for row in rows {
                let raw = row.map_err(|_| {
                    ControlError::Storage("failed to decode sqlite telemetry row".into())
                })?;
                records.push(serde_json::from_str(&raw).map_err(|_| {
                    ControlError::Storage("corrupt telemetry JSON in sqlite store".into())
                })?);
            }
        }
        (None, None) => {
            let sql = format!("SELECT event_json FROM {table} ORDER BY seq ASC");
            let mut stmt = conn
                .prepare(&sql)
                .map_err(|_| ControlError::Storage("failed to prepare telemetry query".into()))?;
            let rows = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(|_| ControlError::Storage("failed to query telemetry rows".into()))?;
            for row in rows {
                let raw = row.map_err(|_| {
                    ControlError::Storage("failed to decode sqlite telemetry row".into())
                })?;
                records.push(serde_json::from_str(&raw).map_err(|_| {
                    ControlError::Storage("corrupt telemetry JSON in sqlite store".into())
                })?);
            }
        }
    }
    if let Some(limit) = query.limit
        && records.len() > limit
    {
        let start = records.len() - limit;
        records.drain(..start);
    }
    Ok(records)
}

fn current_unix_ms_i64() -> i64 {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| {
            u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
        });
    i64::try_from(ms).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        AuditEventKind, AuditLog, FixedClock, JsonFileRunStore, JsonlAuditLog, JsonlTelemetryStore,
        LocalRunControl, PaperTelemetryProjection, RunStore, StartRunCommand,
        WorkerHeartbeatCommand, WorkerStateProjection,
    };
    use mountainsea_core::{
        AccountBinding, ClientId, DataClientSpec, DataEnvironment, DataSubscription, ExecutionSpec,
        InstrumentId, MarketDataProfile, Product, RunId, RunKind, RunSpec, RunState, StrategyRef,
        TradingProfile, Venue,
    };

    fn sample_spec(run_id: &str) -> RunSpec {
        RunSpec {
            schema_version: 1,
            run_id: RunId(run_id.into()),
            kind: RunKind::Trading,
            trading_profile: TradingProfile::Paper,
            strategy: StrategyRef {
                key: "smoke.exec-tester".into(),
                version: "1.0.0".into(),
            },
            strategy_parameters: mountainsea_core::empty_strategy_parameters(),
            data_clients: vec![DataClientSpec {
                id: ClientId("binance-md".into()),
                venue: Venue::Binance,
                product: Product::UsdM,
                environment: DataEnvironment::Live,
                market_data_profile: MarketDataProfile::PublicStream,
                instruments: vec![InstrumentId("BTCUSDT-PERP.BINANCE".into())],
                subscriptions: vec![DataSubscription::Quotes],
                credential_ref: None,
                polymarket_discovery: None,
            }],
            execution: ExecutionSpec::sandbox(
                ClientId("binance-paper".into()),
                Venue::Binance,
                Product::UsdM,
                AccountBinding("paper:btc".into()),
            ),
            risk_profile: "paper-conservative".into(),
            risk_limits: None,
        }
    }

    fn exercise_control_contract<S: RunStore, A: AuditLog>(
        control: &LocalRunControl<S, A, Arc<FixedClock>>,
    ) -> (
        RunRecord,
        Vec<AuditEventV1>,
        Vec<ControlOrderEventRecord>,
        Vec<ControlFillRecord>,
    ) {
        let submitted = control
            .submit_paper_run(
                StartRunCommand {
                    idempotency_key: "contract-start-1".into(),
                    generation: 1,
                    spec: sample_spec("paper-contract"),
                },
                vec![],
            )
            .unwrap();
        let claimed = control
            .claim_paper_start(Some(&RunId("paper-contract".into())))
            .unwrap()
            .unwrap();
        assert_eq!(claimed.generation, 1);
        for next_state in [RunState::Starting, RunState::Ready, RunState::Running] {
            control
                .record_worker_state(WorkerStateProjection {
                    run_id: RunId("paper-contract".into()),
                    generation: 1,
                    spec_hash: submitted.spec_hash,
                    next_state,
                    detail: None,
                    failure_reason: None,
                })
                .unwrap();
        }
        control
            .record_worker_heartbeat(WorkerHeartbeatCommand {
                run_id: RunId("paper-contract".into()),
                generation: 1,
                spec_hash: submitted.spec_hash,
                worker_instance_id: "worker-contract-1".into(),
                lease_ttl_ms: Some(10_000),
                telemetry: Some(PaperTelemetryProjection {
                    run_id: RunId("paper-contract".into()),
                    generation: 1,
                    spec_hash: submitted.spec_hash,
                    quotes_received: 5,
                    trades_received: 2,
                    bars_received: 1,
                    orders_submitted: 1,
                    orders_accepted: 1,
                    orders_rejected: 0,
                    orders_canceled: 0,
                    fills_observed: 1,
                    last_quote_bid: Some("50000.00".into()),
                    last_quote_ask: Some("50000.50".into()),
                    last_trade_price: Some("50000.20".into()),
                    last_bar_close: Some("50000.10".into()),
                    last_market_data_ts_ns: Some(1_000_000_000),
                    account: None,
                    positions: vec![],
                    strategy_paused: false,
                    risk_kill_switch_tripped: false,
                    risk_denials: 0,
                    strategy_metrics: None,
                    new_orders: vec![OrderEventInput {
                        client_order_id: "O-1".into(),
                        venue_order_id: Some("V-1".into()),
                        instrument_id: "BTCUSDT-PERP.BINANCE".into(),
                        status: "ACCEPTED".into(),
                        side: Some("BUY".into()),
                        quantity: Some("0.002".into()),
                        price: Some("50000.00".into()),
                        reason: None,
                        ts_event_ns: 1_000_000_000,
                    }],
                    new_fills: vec![FillEventInput {
                        client_order_id: "O-1".into(),
                        venue_order_id: Some("V-1".into()),
                        trade_id: Some("T-1".into()),
                        instrument_id: "BTCUSDT-PERP.BINANCE".into(),
                        side: "BUY".into(),
                        quantity: "0.002".into(),
                        price: "50000.00".into(),
                        commission: "0.04".into(),
                        liquidity_side: "TAKER".into(),
                        ts_event_ns: 1_000_000_100,
                    }],
                }),
            })
            .unwrap();

        control.clock().advance_ms(11_000);
        let record = control.get_run(&RunId("paper-contract".into())).unwrap();
        assert_eq!(record.observed_state, RunState::Degraded);
        assert!(record.worker_lease_expired);

        let audits = control
            .list_audit(&AuditQuery {
                run_id: Some("paper-contract".into()),
                limit: Some(5),
            })
            .unwrap();
        assert!(
            audits
                .iter()
                .any(|ev| ev.kind == AuditEventKind::WorkerLeaseExpired)
        );
        let orders = control
            .list_orders(&TelemetryQuery {
                run_id: Some("paper-contract".into()),
                generation: Some(1),
                limit: Some(10),
            })
            .unwrap();
        let fills = control
            .list_fills(&TelemetryQuery {
                run_id: Some("paper-contract".into()),
                generation: Some(1),
                limit: Some(10),
            })
            .unwrap();
        (record, audits, orders, fills)
    }

    #[test]
    fn sqlite_and_json_backends_produce_identical_control_plane_contract_results() {
        let json_dir = tempfile::tempdir().unwrap();
        let json_clock = Arc::new(FixedClock::new(20_000));
        let json_control = LocalRunControl::new(
            JsonFileRunStore::in_state_dir(json_dir.path()),
            JsonlAuditLog::in_state_dir(json_dir.path()),
            json_clock,
        )
        .with_telemetry_store(Arc::new(JsonlTelemetryStore::in_state_dir(json_dir.path())));

        let sqlite_dir = tempfile::tempdir().unwrap();
        let sqlite_db = SqliteControlDatabase::in_state_dir(sqlite_dir.path()).unwrap();
        assert_eq!(sqlite_db.applied_migrations().unwrap(), vec![1, 2, 3]);
        let sqlite_clock = Arc::new(FixedClock::new(20_000));
        let sqlite_control =
            LocalRunControl::new(sqlite_db.run_store(), sqlite_db.audit_log(), sqlite_clock)
                .with_telemetry_store(Arc::new(sqlite_db.telemetry_store()));

        let json_out = exercise_control_contract(&json_control);
        let sqlite_out = exercise_control_contract(&sqlite_control);
        assert_eq!(json_out, sqlite_out);

        // Reopen the same SQLite database file and verify durable persistence + idempotent migrations.
        let reopened = SqliteControlDatabase::in_state_dir(sqlite_dir.path()).unwrap();
        assert_eq!(reopened.applied_migrations().unwrap(), vec![1, 2, 3]);
        let persisted_snapshot = reopened.run_store().load_snapshot().unwrap();
        assert_eq!(
            persisted_snapshot.runs.get("paper-contract"),
            Some(&sqlite_out.0)
        );
        assert_eq!(
            reopened
                .audit_log()
                .list(&AuditQuery {
                    run_id: Some("paper-contract".into()),
                    limit: Some(5),
                })
                .unwrap(),
            sqlite_out.1
        );
    }
}
