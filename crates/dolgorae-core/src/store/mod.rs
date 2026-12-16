//! Dedicated single-writer SQLite persistence layer for `dolgorae-core`.
//!
//! All `rusqlite::Connection` operations execute exclusively on a single
//! background OS thread communicating over a bounded `tokio::sync::mpsc`
//! channel and `tokio::sync::oneshot` replies. No SQLite call ever runs on a
//! Tokio worker thread and no transaction is ever held across an `.await`
//! point.

mod artifacts;
mod events;
mod helpers;
mod interactions;
mod leases;
mod mailbox;
mod sessions;
mod tokens;
mod turns;

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::mpsc as std_mpsc;
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};

use dolgorae_spi::{AccessMode, ApprovalPolicy, DriverErrorKind, ExitProof, SessionConstraints};
use rusqlite::{Connection, Transaction, TransactionBehavior};
use serde_json::Value;
use tokio::sync::{mpsc as tokio_mpsc, oneshot};

use crate::activity::{
    ActivityStatus, ActivityTracker, blocked_kind_for_interaction_json, derive_activity_status,
};
use crate::artifacts::ensure_dir_0700;
use crate::error::CoreError;
use crate::types::{
    ArtifactRef, MailboxMessageKind, MailboxSenderKind, MailboxToolProfile,
    SessionEffectiveSettings, SessionPolicy, SessionSnapshot,
};

use self::helpers::db_err;

pub(crate) use self::tokens::generate_actor_token;

const SCHEMA_VERSION: i32 = 8;
const DB_CHANNEL_CAPACITY: usize = 1024;

type DbJob = Box<dyn FnOnce(&mut Connection) + Send + 'static>;

/// Full persisted session metadata row used internally by `CoreEngine`.
#[derive(Debug, Clone)]
pub(crate) struct SessionRecord {
    pub snapshot: SessionSnapshot,
    pub activity_status: ActivityStatus,
    pub activity_tracker: ActivityTracker,
    pub allow_delegation: bool,
    pub mailbox_tool_profile: MailboxToolProfile,
    pub provider_session_id: String,
    pub role_instructions: Option<String>,
    pub output_schema: Option<Value>,
    pub earliest_retained_cursor: u64,
    pub constraints: SessionConstraints,
}

/// Input bundle for inserting a new durable session row.
#[derive(Debug, Clone)]
pub(crate) struct NewSessionRow {
    pub session_id: String,
    pub root_session_id: String,
    pub parent_session_id: Option<String>,
    pub depth: u8,
    pub policy: SessionPolicy,
    pub allow_delegation: bool,
    pub mailbox_tool_profile: MailboxToolProfile,
    pub role: Option<String>,
    pub instruction_name: Option<String>,
    pub role_snapshot_sha256: Option<String>,
    pub role_instructions: Option<String>,
    pub driver: String,
    pub provider_session_id: String,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub workspace: String,
    pub access: AccessMode,
    pub approval_policy: ApprovalPolicy,
    pub output_schema: Option<Value>,
    pub actor_token_hash: Option<String>,
    pub context_refs: Vec<String>,
    pub constraints: SessionConstraints,
    pub effective_settings: SessionEffectiveSettings,
}

/// Input bundle for updating a resumed session row.
#[derive(Debug, Clone)]
pub(crate) struct ResumeSessionUpdate {
    pub session_id: String,
    pub provider_session_id: String,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub access: AccessMode,
    pub approval_policy: ApprovalPolicy,
    pub new_actor_token_hash: Option<String>,
    pub effective_settings: SessionEffectiveSettings,
}

/// Input bundle for inserting a durable mailbox message.
#[derive(Debug, Clone)]
pub(crate) struct NewMailboxRow {
    pub message_id: String,
    pub session_id: String,
    pub from_session_id: Option<String>,
    pub kind: MailboxMessageKind,
    pub sender_kind: MailboxSenderKind,
    pub subject: Option<String>,
    pub inline_body: Option<String>,
    pub artifact: Option<ArtifactRef>,
    pub artifact_ids: Vec<String>,
}

/// Input bundle for recording a durable session event.
#[derive(Debug, Clone)]
pub(crate) struct NewDurableEvent {
    pub session_id: String,
    pub event_type: String,
    pub turn_id: Option<String>,
    pub inline_text: Option<String>,
    pub payload: Value,
    pub artifact: Option<ArtifactRef>,
    pub bump_interaction_revision: bool,
}

/// Stored metadata for an immutable artifact.
#[derive(Debug, Clone)]
pub(crate) struct ArtifactMeta {
    pub artifact_ref: ArtifactRef,
}

/// Outcome of inspecting a session for `wait_sessions` settlement.
#[derive(Debug, Clone)]
pub(crate) struct WaitTargetState {
    pub snapshot: SessionSnapshot,
    pub completed_turn_count: u64,
    pub has_new_mailbox_for_waiter: bool,
}

struct StoreInner {
    tx: Mutex<Option<tokio_mpsc::Sender<DbJob>>>,
    handle: Mutex<Option<JoinHandle<()>>>,
    max_retained_events: u64,
}

impl Drop for StoreInner {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.tx.lock() {
            let _ = guard.take();
        }
        if let Ok(mut guard) = self.handle.lock()
            && let Some(handle) = guard.take()
            && handle.thread().id() != thread::current().id()
        {
            let _ = handle.join();
        }
    }
}

/// Asynchronous handle to the single-writer SQLite persistence thread.
#[derive(Clone)]
pub struct Store {
    inner: Arc<StoreInner>,
}

impl Store {
    /// Opens `<home_dir>/state.db` on a dedicated single-writer OS thread.
    pub fn open(home_dir: &Path, max_retained_events: u64) -> Result<Self, CoreError> {
        ensure_dir_0700(home_dir)?;
        let db_path = home_dir.join("state.db");
        let (tx, mut rx) = tokio_mpsc::channel::<DbJob>(DB_CHANNEL_CAPACITY);
        let (ready_tx, ready_rx) = std_mpsc::sync_channel::<Result<(), CoreError>>(1);

        let handle = thread::Builder::new()
            .name("dolgorae-sqlite-writer".to_owned())
            .spawn(move || {
                let mut conn = match open_and_init_db(&db_path) {
                    Ok(c) => {
                        let _ = ready_tx.send(Ok(()));
                        c
                    }
                    Err(e) => {
                        let _ = ready_tx.send(Err(e));
                        return;
                    }
                };
                while let Some(job) = rx.blocking_recv() {
                    job(&mut conn);
                }
            })
            .map_err(|e| {
                CoreError::internal(format!("failed to spawn sqlite writer thread: {e}"))
            })?;

        match ready_rx.recv() {
            Ok(Ok(())) => Ok(Self {
                inner: Arc::new(StoreInner {
                    tx: Mutex::new(Some(tx)),
                    handle: Mutex::new(Some(handle)),
                    max_retained_events,
                }),
            }),
            Ok(Err(err)) => {
                let _ = handle.join();
                Err(err)
            }
            Err(_) => {
                let _ = handle.join();
                Err(CoreError::internal(
                    "sqlite writer thread exited before initialization completed",
                ))
            }
        }
    }

    pub(super) fn max_retained_events(&self) -> u64 {
        self.inner.max_retained_events
    }

    pub(super) async fn call<F, R>(&self, f: F) -> Result<R, CoreError>
    where
        F: FnOnce(&mut Connection) -> Result<R, CoreError> + Send + 'static,
        R: Send + 'static,
    {
        let sender = {
            let guard = self
                .inner
                .tx
                .lock()
                .map_err(|_| CoreError::internal("sqlite writer lock poisoned"))?;
            guard
                .as_ref()
                .cloned()
                .ok_or_else(|| CoreError::internal("sqlite store is closed"))?
        };

        let (reply_tx, reply_rx) = oneshot::channel();
        let job: DbJob = Box::new(move |conn| {
            let res = f(conn);
            let _ = reply_tx.send(res);
        });

        sender
            .send(job)
            .await
            .map_err(|_| CoreError::internal("sqlite writer thread terminated"))?;

        reply_rx
            .await
            .map_err(|_| CoreError::internal("sqlite writer dropped reply channel"))?
    }

    /// Runs `f` inside an `IMMEDIATE` write transaction on the dedicated writer
    /// thread and commits when `f` returns `Ok`. Errors roll back on drop.
    pub(super) async fn with_tx<F, R>(&self, f: F) -> Result<R, CoreError>
    where
        F: FnOnce(&Transaction<'_>) -> Result<R, CoreError> + Send + 'static,
        R: Send + 'static,
    {
        self.call(move |conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(db_err)?;
            let out = f(&tx)?;
            tx.commit().map_err(db_err)?;
            Ok(out)
        })
        .await
    }

    /// Runs `f` inside a `DEFERRED` read-only snapshot transaction on the
    /// dedicated writer thread.
    pub(super) async fn with_read_tx<F, R>(&self, f: F) -> Result<R, CoreError>
    where
        F: FnOnce(&Transaction<'_>) -> Result<R, CoreError> + Send + 'static,
        R: Send + 'static,
    {
        self.call(move |conn| {
            let tx = conn.transaction().map_err(db_err)?;
            f(&tx)
        })
        .await
    }
}

fn open_and_init_db(db_path: &Path) -> Result<Connection, CoreError> {
    let mut conn = Connection::open(db_path).map_err(db_err)?;
    chmod_0600_if_exists(db_path)?;

    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA foreign_keys = ON;
         PRAGMA busy_timeout = 5000;
         PRAGMA synchronous = NORMAL;",
    )
    .map_err(db_err)?;

    chmod_0600_if_exists(db_path)?;
    let wal_path = PathBuf::from(format!("{}-wal", db_path.display()));
    let shm_path = PathBuf::from(format!("{}-shm", db_path.display()));
    chmod_0600_if_exists(&wal_path)?;
    chmod_0600_if_exists(&shm_path)?;

    let version: i32 = conn
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .map_err(db_err)?;

    if version > SCHEMA_VERSION {
        return Err(CoreError::internal(format!(
            "unsupported state.db schema version {version} (max supported {SCHEMA_VERSION})"
        )));
    }

    if version < SCHEMA_VERSION {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_err)?;
        match version {
            0 => tx.execute_batch(SCHEMA_SQL).map_err(db_err)?,
            1 => {
                tx.execute_batch(MIGRATION_V1_TO_V2_SQL).map_err(db_err)?;
                migrate_v2_to_v3(&tx)?;
                migrate_v3_to_v4(&tx)?;
                migrate_v4_to_v5(&tx)?;
                migrate_v5_to_v6(&tx)?;
                migrate_v6_to_v7(&tx)?;
                migrate_v7_to_v8(&tx)?;
            }
            2 => {
                migrate_v2_to_v3(&tx)?;
                migrate_v3_to_v4(&tx)?;
                migrate_v4_to_v5(&tx)?;
                migrate_v5_to_v6(&tx)?;
                migrate_v6_to_v7(&tx)?;
                migrate_v7_to_v8(&tx)?;
            }
            3 => {
                migrate_v3_to_v4(&tx)?;
                migrate_v4_to_v5(&tx)?;
                migrate_v5_to_v6(&tx)?;
                migrate_v6_to_v7(&tx)?;
                migrate_v7_to_v8(&tx)?;
            }
            4 => {
                migrate_v4_to_v5(&tx)?;
                migrate_v5_to_v6(&tx)?;
                migrate_v6_to_v7(&tx)?;
                migrate_v7_to_v8(&tx)?;
            }
            5 => {
                migrate_v5_to_v6(&tx)?;
                migrate_v6_to_v7(&tx)?;
                migrate_v7_to_v8(&tx)?;
            }
            6 => {
                migrate_v6_to_v7(&tx)?;
                migrate_v7_to_v8(&tx)?;
            }
            7 => migrate_v7_to_v8(&tx)?,
            _ => {}
        }
        tx.execute_batch(&format!("PRAGMA user_version = {SCHEMA_VERSION};"))
            .map_err(db_err)?;
        tx.commit().map_err(db_err)?;
    }

    Ok(conn)
}

fn has_table(tx: &Transaction<'_>, table: &str) -> Result<bool, CoreError> {
    let exists: i64 = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)",
            rusqlite::params![table],
            |r| r.get(0),
        )
        .map_err(db_err)?;
    Ok(exists != 0)
}

fn has_column(tx: &Transaction<'_>, table: &str, column: &str) -> Result<bool, CoreError> {
    let exists: i64 = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info(?1) WHERE name = ?2)",
            rusqlite::params![table, column],
            |r| r.get(0),
        )
        .map_err(db_err)?;
    Ok(exists != 0)
}

fn migrate_v2_to_v3(tx: &Transaction<'_>) -> Result<(), CoreError> {
    if !has_column(tx, "sessions", "effective_settings_json")? {
        tx.execute_batch("ALTER TABLE sessions ADD COLUMN effective_settings_json TEXT;")
            .map_err(db_err)?;
    }
    if !has_column(tx, "sessions", "constraints_json")? {
        tx.execute_batch("ALTER TABLE sessions ADD COLUMN constraints_json TEXT;")
            .map_err(db_err)?;
    }
    if !has_column(tx, "interactions", "is_denied")? {
        tx.execute_batch(
            "ALTER TABLE interactions ADD COLUMN is_denied INTEGER NOT NULL DEFAULT 0;",
        )
        .map_err(db_err)?;
    }
    if !has_column(tx, "interactions", "decisions_json")?
        || !has_column(tx, "interactions", "decision_id")?
    {
        return Ok(());
    }
    let to_backfill: Vec<(String, String)> = {
        let mut stmt = tx
            .prepare(
                "SELECT session_id, interaction_id, decisions_json, decision_id
                 FROM interactions
                 WHERE decision_id IS NOT NULL AND is_denied = 0",
            )
            .map_err(db_err)?;
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                ))
            })
            .map_err(db_err)?;
        let mut denied = Vec::new();
        for row in rows {
            let (sid, iid, decisions_json, decision_id) = row.map_err(db_err)?;
            if interactions::decision_is_denied(&decisions_json, Some(&decision_id)) {
                denied.push((sid, iid));
            }
        }
        denied
    };
    if !to_backfill.is_empty() {
        let mut upd = tx
            .prepare(
                "UPDATE interactions SET is_denied = 1
                 WHERE session_id = ?1 AND interaction_id = ?2",
            )
            .map_err(db_err)?;
        for (sid, iid) in to_backfill {
            upd.execute(rusqlite::params![sid, iid]).map_err(db_err)?;
        }
    }
    Ok(())
}

fn migrate_v3_to_v4(tx: &Transaction<'_>) -> Result<(), CoreError> {
    tx.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_interactions_session_turn_denied
            ON interactions(session_id, turn_id, is_denied);",
    )
    .map_err(db_err)?;
    if !has_table(tx, "turns")? {
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS turns (
                turn_id TEXT NOT NULL,
                session_id TEXT NOT NULL,
                session_generation INTEGER NOT NULL,
                status TEXT NOT NULL,
                input_text TEXT,
                input_artifact_json TEXT,
                output_schema_json TEXT,
                error_code TEXT,
                error_message TEXT,
                error_details_json TEXT,
                delivered_mailbox_message_ids_json TEXT NOT NULL DEFAULT '[]',
                created_at TEXT NOT NULL,
                completed_at TEXT,
                PRIMARY KEY (session_id, turn_id),
                FOREIGN KEY (session_id) REFERENCES sessions(session_id) ON DELETE CASCADE
            );",
        )
        .map_err(db_err)?;
        return Ok(());
    }
    if !has_column(tx, "turns", "error_code")? {
        tx.execute_batch("ALTER TABLE turns ADD COLUMN error_code TEXT;")
            .map_err(db_err)?;
    }
    if !has_column(tx, "turns", "error_details_json")? {
        tx.execute_batch("ALTER TABLE turns ADD COLUMN error_details_json TEXT;")
            .map_err(db_err)?;
    }
    if !has_column(tx, "turns", "delivered_mailbox_message_ids_json")? {
        tx.execute_batch(
            "ALTER TABLE turns ADD COLUMN delivered_mailbox_message_ids_json TEXT NOT NULL DEFAULT '[]';",
        )
        .map_err(db_err)?;
    }
    Ok(())
}

fn extract_artifact_id_from_ref_json(raw: &str) -> Option<String> {
    serde_json::from_str::<Value>(raw).ok().and_then(|v| {
        v.get("artifact_id")
            .and_then(Value::as_str)
            .map(str::to_owned)
    })
}

fn migrate_v4_to_v5(tx: &Transaction<'_>) -> Result<(), CoreError> {
    if !has_column(tx, "sessions", "exit_proof_json")? {
        tx.execute_batch("ALTER TABLE sessions ADD COLUMN exit_proof_json TEXT;")
            .map_err(db_err)?;
    }
    let unknown_proof_json =
        serde_json::to_string(&ExitProof::unknown()).map_err(helpers::ser_err)?;
    tx.execute(
        "UPDATE sessions
         SET exit_proof_json = ?1
         WHERE status IN ('closed', 'failed') AND exit_proof_json IS NULL",
        rusqlite::params![unknown_proof_json],
    )
    .map_err(db_err)?;

    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS session_artifacts (
            session_id TEXT NOT NULL,
            artifact_id TEXT NOT NULL,
            PRIMARY KEY (session_id, artifact_id),
            FOREIGN KEY (session_id) REFERENCES sessions(session_id) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS idx_session_artifacts_artifact
            ON session_artifacts(artifact_id);",
    )
    .map_err(db_err)?;

    let mut links: Vec<(String, String)> = Vec::new();

    if has_table(tx, "session_events")? && has_column(tx, "session_events", "artifact_json")? {
        let mut stmt = tx
            .prepare(
                "SELECT session_id, artifact_json
                 FROM session_events
                 WHERE artifact_json IS NOT NULL",
            )
            .map_err(db_err)?;
        let rows = stmt
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
            .map_err(db_err)?;
        for row in rows {
            let (sid, raw) = row.map_err(db_err)?;
            if let Some(aid) = extract_artifact_id_from_ref_json(&raw) {
                links.push((sid, aid));
            }
        }
    }

    if has_table(tx, "turns")? && has_column(tx, "turns", "input_artifact_json")? {
        let mut stmt = tx
            .prepare(
                "SELECT session_id, input_artifact_json
                 FROM turns
                 WHERE input_artifact_json IS NOT NULL",
            )
            .map_err(db_err)?;
        let rows = stmt
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
            .map_err(db_err)?;
        for row in rows {
            let (sid, raw) = row.map_err(db_err)?;
            if let Some(aid) = extract_artifact_id_from_ref_json(&raw) {
                links.push((sid, aid));
            }
        }
    }

    if has_table(tx, "mailbox_messages")? {
        let has_art = has_column(tx, "mailbox_messages", "artifact_json")?;
        let has_ids = has_column(tx, "mailbox_messages", "artifact_ids_json")?;
        if has_art || has_ids {
            let query = match (has_art, has_ids) {
                (true, true) => {
                    "SELECT session_id, artifact_json, artifact_ids_json FROM mailbox_messages"
                }
                (true, false) => "SELECT session_id, artifact_json, NULL FROM mailbox_messages",
                (false, true) => "SELECT session_id, NULL, artifact_ids_json FROM mailbox_messages",
                (false, false) => unreachable!(),
            };
            let mut stmt = tx.prepare(query).map_err(db_err)?;
            let rows = stmt
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, Option<String>>(1)?,
                        r.get::<_, Option<String>>(2)?,
                    ))
                })
                .map_err(db_err)?;
            for row in rows {
                let (sid, art_json, ids_json) = row.map_err(db_err)?;
                if let Some(raw) = art_json
                    && let Some(aid) = extract_artifact_id_from_ref_json(&raw)
                {
                    links.push((sid.clone(), aid));
                }
                if let Some(raw_ids) = ids_json
                    && let Ok(ids) = serde_json::from_str::<Vec<String>>(&raw_ids)
                {
                    for aid in ids {
                        if !aid.is_empty() {
                            links.push((sid.clone(), aid));
                        }
                    }
                }
            }
        }
    }

    if !links.is_empty() {
        let mut ins = tx
            .prepare(
                "INSERT OR IGNORE INTO session_artifacts (session_id, artifact_id)
                 VALUES (?1, ?2)",
            )
            .map_err(db_err)?;
        for (sid, aid) in links {
            ins.execute(rusqlite::params![sid, aid]).map_err(db_err)?;
        }
    }

    if has_table(tx, "artifact_scopes")? {
        tx.execute(
            "INSERT OR IGNORE INTO session_artifacts (session_id, artifact_id)
             SELECT sc.root_session_id, sc.artifact_id
             FROM artifact_scopes sc
             INNER JOIN sessions s ON s.session_id = sc.root_session_id
             WHERE NOT EXISTS (
                 SELECT 1
                 FROM session_artifacts sa
                 INNER JOIN sessions s2 ON s2.session_id = sa.session_id
                 WHERE sa.artifact_id = sc.artifact_id
                   AND s2.root_session_id = sc.root_session_id
             )",
            [],
        )
        .map_err(db_err)?;
    }

    Ok(())
}

fn migrate_v5_to_v6(tx: &Transaction<'_>) -> Result<(), CoreError> {
    if !has_column(tx, "sessions", "instruction_name")? {
        tx.execute_batch("ALTER TABLE sessions ADD COLUMN instruction_name TEXT;")
            .map_err(db_err)?;
    }
    tx.execute(
        "UPDATE sessions
         SET instruction_name = role
         WHERE instruction_name IS NULL AND role IS NOT NULL",
        [],
    )
    .map_err(db_err)?;
    Ok(())
}

fn migrate_v6_to_v7(tx: &Transaction<'_>) -> Result<(), CoreError> {
    if !has_column(tx, "sessions", "mailbox_tool_profile")? {
        tx.execute_batch(
            "ALTER TABLE sessions ADD COLUMN mailbox_tool_profile TEXT NOT NULL DEFAULT 'none';",
        )
        .map_err(db_err)?;
    }
    tx.execute(
        "UPDATE sessions
         SET mailbox_tool_profile = 'full'
         WHERE mailbox_tool_profile = 'none'
           AND (allow_delegation = 1 OR parent_session_id IS NOT NULL)",
        [],
    )
    .map_err(db_err)?;

    if has_table(tx, "mailbox_messages")? {
        if !has_column(tx, "mailbox_messages", "kind")? {
            tx.execute_batch(
                "ALTER TABLE mailbox_messages ADD COLUMN kind TEXT NOT NULL DEFAULT 'message';",
            )
            .map_err(db_err)?;
        }
        if !has_column(tx, "mailbox_messages", "sender_kind")? {
            tx.execute_batch(
                "ALTER TABLE mailbox_messages ADD COLUMN sender_kind TEXT NOT NULL DEFAULT 'host';",
            )
            .map_err(db_err)?;
        }
        tx.execute(
            "UPDATE mailbox_messages
             SET sender_kind = CASE
                 WHEN from_session_id = session_id THEN 'self'
                 ELSE 'actor'
             END
             WHERE sender_kind = 'host' AND from_session_id IS NOT NULL",
            [],
        )
        .map_err(db_err)?;
        if !has_column(tx, "mailbox_messages", "delivered_in_turn_id")? {
            tx.execute_batch("ALTER TABLE mailbox_messages ADD COLUMN delivered_in_turn_id TEXT;")
                .map_err(db_err)?;
        }
    }
    Ok(())
}

fn migrate_v7_to_v8(tx: &Transaction<'_>) -> Result<(), CoreError> {
    if !has_column(tx, "sessions", "activity_state")? {
        tx.execute_batch(
            "ALTER TABLE sessions ADD COLUMN activity_state TEXT NOT NULL DEFAULT 'idle';",
        )
        .map_err(db_err)?;
    }
    if !has_column(tx, "sessions", "activity_blocked_kind")? {
        tx.execute_batch("ALTER TABLE sessions ADD COLUMN activity_blocked_kind TEXT;")
            .map_err(db_err)?;
    }
    if !has_column(tx, "sessions", "activity_tracker_json")? {
        tx.execute_batch(
            "ALTER TABLE sessions ADD COLUMN activity_tracker_json TEXT NOT NULL DEFAULT '{}';",
        )
        .map_err(db_err)?;
    }

    let sessions_rows: Vec<(String, String, i64)> = {
        let mut stmt = tx
            .prepare("SELECT session_id, status, session_generation FROM sessions")
            .map_err(db_err)?;
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)?,
                ))
            })
            .map_err(db_err)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(db_err)?
    };

    let has_turns = has_table(tx, "turns")?;
    let has_interactions = has_table(tx, "interactions")?;
    let has_events = has_table(tx, "session_events")?;

    for (sid, status_str, session_gen) in sessions_rows {
        let mut tracker = ActivityTracker::default();

        // 1. Replay retained durable events from the latest `session_resumed` boundary
        //    so unrecovered classified errors without a failed turn row are preserved
        //    while pre-resume generations never leak into a resumed session.
        let mut active_replay_turn: Option<String> = None;
        if has_events {
            let boundary_cursor: i64 = tx
                .query_row(
                    "SELECT COALESCE(MAX(cursor), 0)
                     FROM session_events
                     WHERE session_id = ?1
                       AND event_type = 'session_resumed'",
                    rusqlite::params![sid],
                    |r| r.get(0),
                )
                .map_err(db_err)?;

            let mut stmt = tx
                .prepare(
                    "SELECT event_type, turn_id, payload_json
                     FROM session_events
                     WHERE session_id = ?1 AND cursor > ?2
                     ORDER BY cursor ASC",
                )
                .map_err(db_err)?;
            let ev_rows = stmt
                .query_map(rusqlite::params![sid, boundary_cursor], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, Option<String>>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                })
                .map_err(db_err)?;
            let mut completed_replay_turns = std::collections::HashSet::<String>::new();
            for ev_row in ev_rows {
                let (ev_type, ev_turn_id, payload_json) = ev_row.map_err(db_err)?;
                match ev_type.as_str() {
                    "turn_started" => {
                        active_replay_turn = ev_turn_id;
                        tracker.on_turn_started();
                    }
                    "session_recovered" => {
                        active_replay_turn = None;
                        tracker.on_session_detached();
                    }
                    "error" => {
                        if let Ok(val) = serde_json::from_str::<Value>(&payload_json) {
                            let will_retry = val
                                .get("will_retry")
                                .and_then(Value::as_bool)
                                .unwrap_or(false);
                            let kind = val
                                .get("error_kind")
                                .cloned()
                                .and_then(|k| serde_json::from_value::<DriverErrorKind>(k).ok())
                                .unwrap_or(DriverErrorKind::ProviderErrorUnknown);
                            tracker.on_classified_error(kind, will_retry);
                        }
                    }
                    "turn_completed" => {
                        let is_fresh = match ev_turn_id.as_deref() {
                            Some(tid) => {
                                !completed_replay_turns.contains(tid)
                                    && (active_replay_turn.is_none()
                                        || active_replay_turn.as_deref() == Some(tid))
                            }
                            None => true,
                        };
                        if is_fresh {
                            if let Some(tid) = ev_turn_id {
                                if active_replay_turn.as_deref() == Some(tid.as_str()) {
                                    active_replay_turn = None;
                                }
                                completed_replay_turns.insert(tid);
                            }
                            let failed = serde_json::from_str::<Value>(&payload_json)
                                .ok()
                                .is_some_and(|v| {
                                    v.get("record_status").and_then(Value::as_str) == Some("failed")
                                        || v.get("status").and_then(Value::as_str) == Some("failed")
                                });
                            if failed {
                                tracker.on_turn_failed();
                            } else {
                                tracker.on_turn_completed_clean();
                            }
                        }
                    }
                    _ => {}
                }
            }
        }

        // 2. Reconcile against current-generation `turns` rows (handles pruned events
        //    while ignoring turns from older pre-resume generations). Note that
        //    `finalize_closed_or_failed_tx` bumps `session_generation` by +1 on close,
        //    so closed sessions' final turns live at `session_gen - 1`.
        let effective_turn_gen = if status_str == "closed" && session_gen > 1 {
            session_gen - 1
        } else {
            session_gen
        };
        let mut has_running_turn = false;
        if has_turns {
            let running: i64 = tx
                .query_row(
                    "SELECT EXISTS(
                         SELECT 1 FROM turns
                         WHERE session_id = ?1
                           AND session_generation = ?2
                           AND status = 'running'
                     )",
                    rusqlite::params![sid, effective_turn_gen],
                    |r| r.get(0),
                )
                .map_err(db_err)?;
            has_running_turn = running != 0 && status_str == "active";

            let latest_turn: Option<String> = {
                use rusqlite::OptionalExtension;
                tx.query_row(
                    "SELECT status FROM turns
                     WHERE session_id = ?1
                       AND session_generation IN (?2, ?3)
                       AND status != 'reserved'
                     ORDER BY rowid DESC LIMIT 1",
                    rusqlite::params![sid, session_gen, effective_turn_gen],
                    |r| r.get(0),
                )
                .optional()
                .map_err(db_err)?
            };
            if latest_turn.as_deref() == Some("failed") {
                tracker.on_turn_failed();
            }
            if status_str != "idle" && !tracker.unrecovered_error {
                let clean: i64 = tx
                    .query_row(
                        "SELECT EXISTS(
                             SELECT 1 FROM turns
                             WHERE session_id = ?1
                               AND session_generation IN (?2, ?3)
                               AND status IN ('completed', 'completed_after_denial', 'interrupted')
                         )",
                        rusqlite::params![sid, session_gen, effective_turn_gen],
                        |r| r.get(0),
                    )
                    .map_err(db_err)?;
                if clean != 0 {
                    tracker.has_clean_turn = true;
                }
            }
        }

        match status_str.as_str() {
            "failed" => tracker.on_session_failed(),
            "idle" => tracker.on_session_detached(),
            "closed" => {
                let pre_close = derive_activity_status(
                    &tracker,
                    &[],
                    has_running_turn || active_replay_turn.is_some(),
                );
                tracker.on_clean_close(pre_close);
            }
            _ => {}
        }

        let pending_kinds = if has_interactions && status_str == "active" {
            let mut stmt = tx
                .prepare(
                    "SELECT kind_json FROM interactions
                     WHERE session_id = ?1
                       AND session_generation = ?2
                       AND status = 'pending'",
                )
                .map_err(db_err)?;
            let rows = stmt
                .query_map(rusqlite::params![sid, session_gen], |r| {
                    r.get::<_, String>(0)
                })
                .map_err(db_err)?;
            let mut kinds = Vec::new();
            for row in rows {
                kinds.push(blocked_kind_for_interaction_json(&row.map_err(db_err)?));
            }
            kinds
        } else {
            Vec::new()
        };

        let derived = derive_activity_status(&tracker, &pending_kinds, has_running_turn);
        let tracker_json = serde_json::to_string(&tracker).map_err(helpers::ser_err)?;
        tx.execute(
            "UPDATE sessions
             SET activity_state = ?1,
                 activity_blocked_kind = ?2,
                 activity_tracker_json = ?3
             WHERE session_id = ?4",
            rusqlite::params![
                derived.state.as_str(),
                derived.blocked_kind.map(|k| k.as_str()),
                tracker_json,
                sid,
            ],
        )
        .map_err(db_err)?;
    }
    Ok(())
}

fn chmod_0600_if_exists(path: &Path) -> Result<(), CoreError> {
    if path.exists() {
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
}

const MIGRATION_V1_TO_V2_SQL: &str = "
CREATE INDEX IF NOT EXISTS idx_sessions_workspace ON sessions(workspace);
CREATE TABLE IF NOT EXISTS session_context_refs (
    session_id TEXT NOT NULL,
    position INTEGER NOT NULL,
    context_ref TEXT NOT NULL,
    PRIMARY KEY (session_id, position),
    UNIQUE (session_id, context_ref),
    FOREIGN KEY (session_id) REFERENCES sessions(session_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_session_context_refs_ref
    ON session_context_refs(context_ref, session_id);
";

const SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS sessions (
    session_id TEXT PRIMARY KEY,
    root_session_id TEXT NOT NULL,
    parent_session_id TEXT,
    depth INTEGER NOT NULL,
    max_delegation_depth INTEGER NOT NULL,
    allow_actor_collaboration INTEGER NOT NULL,
    allow_delegation INTEGER NOT NULL DEFAULT 0,
    mailbox_tool_profile TEXT NOT NULL DEFAULT 'none',
    role TEXT,
    instruction_name TEXT,
    role_snapshot_sha256 TEXT,
    role_instructions TEXT,
    driver TEXT NOT NULL,
    provider_session_id TEXT NOT NULL,
    model TEXT,
    effort TEXT,
    workspace TEXT NOT NULL,
    status TEXT NOT NULL,
    activity_state TEXT NOT NULL DEFAULT 'idle',
    activity_blocked_kind TEXT,
    activity_tracker_json TEXT NOT NULL DEFAULT '{}',
    access TEXT NOT NULL,
    approval_policy TEXT NOT NULL,
    output_schema_json TEXT,
    constraints_json TEXT,
    effective_settings_json TEXT,
    exit_proof_json TEXT,
    session_generation INTEGER NOT NULL,
    revision INTEGER NOT NULL,
    interaction_revision INTEGER NOT NULL,
    earliest_retained_cursor INTEGER NOT NULL,
    active_turn_id TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_sessions_root ON sessions(root_session_id);
CREATE INDEX IF NOT EXISTS idx_sessions_parent ON sessions(parent_session_id);
CREATE INDEX IF NOT EXISTS idx_sessions_workspace ON sessions(workspace);

CREATE TABLE IF NOT EXISTS session_context_refs (
    session_id TEXT NOT NULL,
    position INTEGER NOT NULL,
    context_ref TEXT NOT NULL,
    PRIMARY KEY (session_id, position),
    UNIQUE (session_id, context_ref),
    FOREIGN KEY (session_id) REFERENCES sessions(session_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_session_context_refs_ref
    ON session_context_refs(context_ref, session_id);

CREATE TABLE IF NOT EXISTS session_events (
    session_id TEXT NOT NULL,
    cursor INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    turn_id TEXT,
    inline_text TEXT,
    payload_json TEXT NOT NULL,
    artifact_json TEXT,
    created_at TEXT NOT NULL,
    PRIMARY KEY (session_id, cursor),
    FOREIGN KEY (session_id) REFERENCES sessions(session_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS turns (
    turn_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    session_generation INTEGER NOT NULL,
    status TEXT NOT NULL,
    input_text TEXT,
    input_artifact_json TEXT,
    output_schema_json TEXT,
    error_code TEXT,
    error_message TEXT,
    error_details_json TEXT,
    delivered_mailbox_message_ids_json TEXT NOT NULL DEFAULT '[]',
    created_at TEXT NOT NULL,
    completed_at TEXT,
    PRIMARY KEY (session_id, turn_id),
    FOREIGN KEY (session_id) REFERENCES sessions(session_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS interactions (
    session_id TEXT NOT NULL,
    interaction_id TEXT NOT NULL,
    turn_id TEXT NOT NULL,
    session_generation INTEGER NOT NULL,
    interaction_revision INTEGER NOT NULL,
    session_revision INTEGER NOT NULL,
    kind_json TEXT NOT NULL,
    original_kind TEXT NOT NULL,
    title TEXT NOT NULL,
    decisions_json TEXT NOT NULL,
    protected INTEGER NOT NULL,
    response_schema_json TEXT,
    max_response_bytes INTEGER,
    status TEXT NOT NULL,
    decision_id TEXT,
    is_denied INTEGER NOT NULL DEFAULT 0,
    answer_json TEXT,
    created_at TEXT NOT NULL,
    resolved_at TEXT,
    PRIMARY KEY (session_id, interaction_id),
    FOREIGN KEY (session_id) REFERENCES sessions(session_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_interactions_status ON interactions(session_id, status);
CREATE INDEX IF NOT EXISTS idx_interactions_session_turn_denied
    ON interactions(session_id, turn_id, is_denied);

CREATE TABLE IF NOT EXISTS mailbox_messages (
    message_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    cursor INTEGER NOT NULL,
    from_session_id TEXT,
    kind TEXT NOT NULL DEFAULT 'message',
    sender_kind TEXT NOT NULL DEFAULT 'host',
    subject TEXT,
    inline_body TEXT,
    artifact_json TEXT,
    artifact_ids_json TEXT NOT NULL,
    delivered_in_turn_id TEXT,
    created_at TEXT NOT NULL,
    FOREIGN KEY (session_id) REFERENCES sessions(session_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_mailbox_session_cursor ON mailbox_messages(session_id, cursor);

CREATE TABLE IF NOT EXISTS artifacts (
    artifact_id TEXT PRIMARY KEY,
    sha256 TEXT NOT NULL,
    media_type TEXT NOT NULL,
    byte_len INTEGER NOT NULL,
    root_session_id TEXT,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_artifacts_sha256 ON artifacts(sha256);

CREATE TABLE IF NOT EXISTS artifact_scopes (
    artifact_id TEXT NOT NULL,
    root_session_id TEXT NOT NULL,
    PRIMARY KEY (artifact_id, root_session_id),
    FOREIGN KEY (artifact_id) REFERENCES artifacts(artifact_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS session_artifacts (
    session_id TEXT NOT NULL,
    artifact_id TEXT NOT NULL,
    PRIMARY KEY (session_id, artifact_id),
    FOREIGN KEY (session_id) REFERENCES sessions(session_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_session_artifacts_artifact
    ON session_artifacts(artifact_id);

CREATE TABLE IF NOT EXISTS actor_tokens (
    token_hash TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    root_session_id TEXT NOT NULL,
    created_at TEXT NOT NULL,
    revoked_at TEXT,
    FOREIGN KEY (session_id) REFERENCES sessions(session_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_actor_tokens_session ON actor_tokens(session_id);

CREATE TABLE IF NOT EXISTS writer_leases (
    workspace TEXT PRIMARY KEY,
    holder_session_id TEXT NOT NULL,
    acquired_at TEXT NOT NULL,
    FOREIGN KEY (holder_session_id) REFERENCES sessions(session_id) ON DELETE CASCADE
);
";
