//! Durable turn reservation, start reconciliation, schema lookup, and exact completion.

use dolgorae_spi::TurnTerminalStatus;
use rusqlite::{OptionalExtension, Transaction, params};
use serde_json::{Value, json};

use crate::error::CoreError;
use crate::schema::validate_json_schema;
use crate::types::{
    ArtifactRef, Cursor, MailboxMessage, MailboxMessageKind, MailboxSenderKind,
    SchemaValidationResult, SessionEvent, SessionStatus, TurnListResponse, TurnRecord,
    TurnRecordStatus, now_rfc3339,
};

use super::events::append_event_tx;
use super::helpers::{db_err, de_err, ser_err};
use super::sessions::{
    load_activity_tracker_tx, load_session_record_tx, reconcile_activity_status_tx,
};
use super::{NewDurableEvent, Store};

struct ReservedTurnMeta {
    turn_id: String,
    input_text: Option<String>,
    input_artifact_json: Option<String>,
    output_schema_json: Option<String>,
    delivered_mailbox_message_ids_json: String,
}

fn load_reserved_turn_by_id_tx(
    tx: &Transaction<'_>,
    session_id: &str,
    placeholder_turn_id: &str,
) -> Result<Option<ReservedTurnMeta>, CoreError> {
    tx.query_row(
        "SELECT turn_id, input_text, input_artifact_json, output_schema_json,
                delivered_mailbox_message_ids_json
         FROM turns WHERE session_id = ?1 AND turn_id = ?2 AND status = 'reserved'",
        params![session_id, placeholder_turn_id],
        |r| {
            Ok(ReservedTurnMeta {
                turn_id: r.get(0)?,
                input_text: r.get(1)?,
                input_artifact_json: r.get(2)?,
                output_schema_json: r.get(3)?,
                delivered_mailbox_message_ids_json: r.get(4)?,
            })
        },
    )
    .optional()
    .map_err(db_err)
}

fn load_latest_reserved_turn_tx(
    tx: &Transaction<'_>,
    session_id: &str,
) -> Result<Option<ReservedTurnMeta>, CoreError> {
    tx.query_row(
        "SELECT turn_id, input_text, input_artifact_json, output_schema_json,
                delivered_mailbox_message_ids_json
         FROM turns WHERE session_id = ?1 AND status = 'reserved'
         ORDER BY created_at DESC LIMIT 1",
        params![session_id],
        |r| {
            Ok(ReservedTurnMeta {
                turn_id: r.get(0)?,
                input_text: r.get(1)?,
                input_artifact_json: r.get(2)?,
                output_schema_json: r.get(3)?,
                delivered_mailbox_message_ids_json: r.get(4)?,
            })
        },
    )
    .optional()
    .map_err(db_err)
}

impl Store {
    /// Reserves the single active turn slot AND persists input metadata on the
    /// placeholder turn row BEFORE invoking `driver.send_turn(...)`, so early
    /// `TurnStarted` / `AssistantMessage` events see the exact prompt & schema.
    pub(crate) async fn reserve_active_turn(
        &self,
        session_id: &str,
        placeholder_turn_id: &str,
        inline_text: Option<String>,
        input_artifact: Option<ArtifactRef>,
        attachment_artifact_ids: Vec<String>,
        output_schema_override: Option<Value>,
    ) -> Result<Vec<MailboxMessage>, CoreError> {
        let sid = session_id.to_owned();
        let placeholder = placeholder_turn_id.to_owned();
        self.with_tx(move |tx| {
            let rec = load_session_record_tx(tx, &sid)?;
            if rec.snapshot.status != SessionStatus::Active {
                return Err(CoreError::snapshot_conflict(format!(
                    "session '{sid}' is {} and cannot accept turns",
                    rec.snapshot.status.as_str()
                )));
            }
            if rec.snapshot.active_turn_id.is_some() {
                return Err(CoreError::snapshot_conflict(format!(
                    "session '{sid}' already has an active turn"
                )));
            }
            let now = now_rfc3339();
            let input_art_json = input_artifact
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(ser_err)?;
            let schema_json = output_schema_override
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(ser_err)?;

            let prior_turns: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM turns WHERE session_id = ?1",
                    params![sid],
                    |r| r.get(0),
                )
                .map_err(db_err)?;

            let mut claimed_messages = Vec::new();
            let mut delivered_ids = Vec::new();
            if prior_turns == 0 {
                let rows = {
                    let mut stmt = tx
                        .prepare(
                            "SELECT message_id, cursor, from_session_id, kind, sender_kind,
                                    subject, inline_body, artifact_json, created_at
                             FROM mailbox_messages
                             WHERE session_id = ?1 AND delivered_in_turn_id IS NULL
                             ORDER BY cursor ASC",
                        )
                        .map_err(db_err)?;
                    let mapped = stmt
                        .query_map(params![sid], |r| {
                            Ok((
                                r.get::<_, String>(0)?,
                                r.get::<_, i64>(1)?,
                                r.get::<_, Option<String>>(2)?,
                                r.get::<_, String>(3)?,
                                r.get::<_, String>(4)?,
                                r.get::<_, Option<String>>(5)?,
                                r.get::<_, Option<String>>(6)?,
                                r.get::<_, Option<String>>(7)?,
                                r.get::<_, String>(8)?,
                            ))
                        })
                        .map_err(db_err)?;
                    mapped.collect::<Result<Vec<_>, _>>().map_err(db_err)?
                };
                for (
                    message_id,
                    cursor,
                    from_session_id,
                    kind_str,
                    sender_kind_str,
                    subject,
                    inline_body,
                    artifact_json,
                    created_at,
                ) in rows
                {
                    let artifact: Option<ArtifactRef> = artifact_json
                        .map(|s| serde_json::from_str(&s).map_err(de_err))
                        .transpose()?;
                    delivered_ids.push(message_id.clone());
                    claimed_messages.push(MailboxMessage {
                        message_id,
                        cursor: Cursor(cursor as u64),
                        session_id: sid.clone(),
                        from_session_id,
                        kind: MailboxMessageKind::parse_db_str(&kind_str)?,
                        sender_kind: MailboxSenderKind::parse_db_str(&sender_kind_str)?,
                        subject,
                        inline_body,
                        artifact,
                        delivered_in_turn_id: Some(placeholder.clone()),
                        created_at,
                    });
                }
                if !claimed_messages.is_empty() {
                    tx.execute(
                        "UPDATE mailbox_messages
                         SET delivered_in_turn_id = ?1
                         WHERE session_id = ?2 AND delivered_in_turn_id IS NULL",
                        params![placeholder, sid],
                    )
                    .map_err(db_err)?;
                }
            }
            let delivered_ids_json = serde_json::to_string(&delivered_ids).map_err(ser_err)?;

            tx.execute(
                "INSERT INTO turns (
                    turn_id, session_id, session_generation, status,
                    input_text, input_artifact_json, output_schema_json,
                    delivered_mailbox_message_ids_json,
                    error_message, created_at, completed_at
                 ) VALUES (?1, ?2, ?3, 'reserved', ?4, ?5, ?6, ?7, NULL, ?8, NULL)",
                params![
                    placeholder,
                    sid,
                    rec.snapshot.session_generation as i64,
                    inline_text,
                    input_art_json,
                    schema_json,
                    delivered_ids_json,
                    now,
                ],
            )
            .map_err(db_err)?;

            if let Some(ref art) = input_artifact {
                tx.execute(
                    "INSERT OR IGNORE INTO session_artifacts (session_id, artifact_id)
                     VALUES (?1, ?2)",
                    params![sid, art.artifact_id],
                )
                .map_err(db_err)?;
            }
            for aid in &attachment_artifact_ids {
                tx.execute(
                    "INSERT OR IGNORE INTO session_artifacts (session_id, artifact_id)
                     VALUES (?1, ?2)",
                    params![sid, aid],
                )
                .map_err(db_err)?;
            }

            tx.execute(
                "UPDATE sessions SET active_turn_id = ?1, updated_at = ?2 WHERE session_id = ?3",
                params![placeholder, now, sid],
            )
            .map_err(db_err)?;
            Ok(claimed_messages)
        })
        .await
    }

    pub(crate) async fn abandon_post_send_turn_reservation(
        &self,
        session_id: &str,
        placeholder_turn_id: &str,
        error_code: &str,
        error_message: &str,
    ) -> Result<Vec<SessionEvent>, CoreError> {
        let sid = session_id.to_owned();
        let placeholder = placeholder_turn_id.to_owned();
        let code = error_code.to_owned();
        let message = error_message.to_owned();
        let max_ret = self.max_retained_events();
        self.with_tx(move |tx| {
            let now = now_rfc3339();
            let updated = tx
                .execute(
                    "UPDATE turns
                     SET status = 'failed', completed_at = ?1, error_code = ?2, error_message = ?3
                     WHERE session_id = ?4 AND turn_id = ?5 AND status = 'reserved'",
                    params![now, code, message, sid, placeholder],
                )
                .map_err(db_err)?;
            tx.execute(
                "UPDATE sessions SET active_turn_id = NULL, updated_at = ?1
                 WHERE session_id = ?2 AND active_turn_id = ?3",
                params![now, sid, placeholder],
            )
            .map_err(db_err)?;
            let mut emitted = Vec::new();
            if updated > 0 {
                let rec = load_session_record_tx(tx, &sid)?;
                if rec.snapshot.status != SessionStatus::Closed {
                    let mut tracker = rec.activity_tracker;
                    tracker.on_turn_failed();
                    if let (_, Some((act_ev, _))) = reconcile_activity_status_tx(
                        tx,
                        max_ret,
                        &sid,
                        &tracker,
                        Some(placeholder),
                        "turn_finalize_failed",
                    )? {
                        emitted.push(act_ev);
                    }
                }
            }
            Ok(emitted)
        })
        .await
    }

    pub(crate) async fn release_turn_reservation(
        &self,
        session_id: &str,
        placeholder_turn_id: &str,
    ) -> Result<(), CoreError> {
        let sid = session_id.to_owned();
        let placeholder = placeholder_turn_id.to_owned();
        self.with_tx(move |tx| {
            // Delete only while still `'reserved'`; if a concurrent close, fail,
            // detach, or resume already moved the turn out of `'reserved'`,
            // keep `delivered_in_turn_id` intact so claim and turn stay consistent.
            let deleted = tx
                .execute(
                    "DELETE FROM turns WHERE session_id = ?1 AND turn_id = ?2 AND status = 'reserved'",
                    params![sid, placeholder],
                )
                .map_err(db_err)?;
            if deleted > 0 {
                tx.execute(
                    "UPDATE mailbox_messages SET delivered_in_turn_id = NULL
                     WHERE session_id = ?1 AND delivered_in_turn_id = ?2",
                    params![sid, placeholder],
                )
                .map_err(db_err)?;
                tx.execute(
                    "UPDATE sessions SET active_turn_id = NULL, updated_at = ?1
                     WHERE session_id = ?2 AND active_turn_id = ?3",
                    params![now_rfc3339(), sid, placeholder],
                )
                .map_err(db_err)?;
            }
            Ok(())
        })
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn finalize_turn_start(
        &self,
        session_id: &str,
        turn_id: &str,
        placeholder_turn_id: Option<&str>,
        inline_text: Option<String>,
        input_artifact: Option<ArtifactRef>,
        output_schema_override: Option<Value>,
        requested_effort: Option<String>,
        effort_applied: Option<bool>,
    ) -> Result<(u64, Cursor, Vec<SessionEvent>), CoreError> {
        let sid = session_id.to_owned();
        let tid = turn_id.to_owned();
        let placeholder = placeholder_turn_id.map(str::to_owned);
        let max_ret = self.max_retained_events();
        // Return `Result<Result<..., CoreError>, CoreError>` from `with_tx` so
        // committing a reserved-row cleanup before returning `409 SnapshotConflict`
        // is not rolled back when the inner logical conflict is surfaced.
        self.with_tx(move |tx| {
            let rec = load_session_record_tx(tx, &sid)?;
            let now = now_rfc3339();
            if matches!(
                rec.snapshot.status,
                SessionStatus::Closed | SessionStatus::Failed | SessionStatus::Idle
            ) {
                if let Some(ref ph) = placeholder {
                    let next_status = if rec.snapshot.status == SessionStatus::Idle {
                        "interrupted_unknown"
                    } else {
                        "interrupted"
                    };
                    tx.execute(
                        "UPDATE turns SET status = ?1, completed_at = ?2
                         WHERE session_id = ?3 AND turn_id = ?4 AND status = 'reserved'",
                        params![next_status, now, sid, ph],
                    )
                    .map_err(db_err)?;
                    tx.execute(
                        "UPDATE sessions SET active_turn_id = NULL, updated_at = ?1
                         WHERE session_id = ?2 AND active_turn_id = ?3",
                        params![now, sid, ph],
                    )
                    .map_err(db_err)?;
                    return Ok(Err(CoreError::snapshot_conflict(
                        "cannot start turn on closed, failed, or detached session",
                    )));
                }
                return Ok(Ok((rec.snapshot.revision, rec.snapshot.head_cursor, Vec::new())));
            }

            let supplied_art_json = input_artifact
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(ser_err)?;
            let supplied_schema_json = output_schema_override
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(ser_err)?;

            let existing_status: Option<String> = tx
                .query_row(
                    "SELECT status FROM turns WHERE session_id = ?1 AND turn_id = ?2",
                    params![sid, tid],
                    |r| r.get(0),
                )
                .optional()
                .map_err(db_err)?;

            // Pull reserved placeholder metadata:
            // - When `placeholder == Some(ph)`, always match that exact `(sid, ph)` row
            //   so no orphan reservation can remain even if `tid` already exists.
            // - When `placeholder == None` (drain `TurnStarted`), look up the reserved row
            //   ONLY for a newly observed turn (`existing_status.is_none()`), so a duplicate
            //   `TurnStarted` never consumes or clears another turn's reservation.
            let reserved_row = match placeholder.as_deref() {
                Some(ph) => load_reserved_turn_by_id_tx(tx, &sid, ph)?,
                None if existing_status.is_none() => load_latest_reserved_turn_tx(tx, &sid)?,
                None => None,
            };

            let (
                reserved_ph_id,
                res_text,
                res_art_json,
                res_schema_json,
                res_delivered_ids_json,
            ) = match reserved_row {
                Some(m) => (
                    Some(m.turn_id),
                    m.input_text,
                    m.input_artifact_json,
                    m.output_schema_json,
                    m.delivered_mailbox_message_ids_json,
                ),
                None => (None, None, None, None, "[]".to_owned()),
            };

            if let Some(ref ph_id) = reserved_ph_id {
                tx.execute(
                    "UPDATE mailbox_messages SET delivered_in_turn_id = ?1
                     WHERE session_id = ?2 AND delivered_in_turn_id = ?3",
                    params![tid, sid, ph_id],
                )
                .map_err(db_err)?;
                tx.execute(
                    "DELETE FROM turns WHERE session_id = ?1 AND turn_id = ?2 AND status = 'reserved'",
                    params![sid, ph_id],
                )
                .map_err(db_err)?;
            }

            let effective_text = inline_text.or(res_text);
            let effective_art_json = supplied_art_json.or(res_art_json);
            let effective_schema_json = supplied_schema_json.or(res_schema_json);
            let effective_artifact: Option<ArtifactRef> = match input_artifact {
                Some(a) => Some(a),
                None => effective_art_json
                    .as_deref()
                    .map(|raw| serde_json::from_str(raw).map_err(de_err))
                    .transpose()?,
            };

            // Exact placeholder matching only (DF-V2-004): never match an unrelated
            // `pending-*` reservation belonging to a subsequent turn.
            let active_is_placeholder = |cur: Option<&str>| -> bool {
                match (cur, placeholder.as_deref(), reserved_ph_id.as_deref()) {
                    (Some(c), Some(ph), _) if c == ph => true,
                    (Some(c), _, Some(ph)) if c == ph => true,
                    _ => false,
                }
            };

            if let Some(status_str) = existing_status {
                // Idempotent & monotonic: enrich input metadata only, never downgrade
                // terminal status, and never emit a duplicate `turn_started` event.
                tx.execute(
                    "UPDATE turns
                     SET input_text = COALESCE(?1, input_text),
                         input_artifact_json = COALESCE(?2, input_artifact_json),
                         output_schema_json = COALESCE(?3, output_schema_json),
                         delivered_mailbox_message_ids_json = CASE
                             WHEN delivered_mailbox_message_ids_json = '[]' THEN ?4
                             ELSE delivered_mailbox_message_ids_json
                         END
                     WHERE session_id = ?5 AND turn_id = ?6",
                    params![
                        effective_text,
                        effective_art_json,
                        effective_schema_json,
                        res_delivered_ids_json,
                        sid,
                        tid
                    ],
                )
                .map_err(db_err)?;

                if status_str == "running" {
                    if active_is_placeholder(rec.snapshot.active_turn_id.as_deref()) {
                        tx.execute(
                            "UPDATE sessions SET active_turn_id = ?1, updated_at = ?2 WHERE session_id = ?3",
                            params![tid, now, sid],
                        )
                        .map_err(db_err)?;
                    }
                } else if active_is_placeholder(rec.snapshot.active_turn_id.as_deref()) {
                    tx.execute(
                        "UPDATE sessions SET active_turn_id = NULL, updated_at = ?1 WHERE session_id = ?2",
                        params![now, sid],
                    )
                    .map_err(db_err)?;
                }

                // Reconcile authoritative requested_effort / effort_applied on the persisted
                // `turn_started` event when an early drain committed before `send_turn` returned.
                if placeholder.is_some()
                    && let Some(ref eff) = requested_effort
                    && let Some(raw_payload) = tx
                        .query_row(
                            "SELECT payload_json FROM session_events
                             WHERE session_id = ?1 AND turn_id = ?2 AND event_type = 'turn_started'
                             ORDER BY cursor DESC LIMIT 1",
                            params![sid, tid],
                            |r| r.get::<_, String>(0),
                        )
                        .optional()
                        .map_err(db_err)?
                {
                    let mut payload_val: Value =
                        serde_json::from_str(&raw_payload).map_err(de_err)?;
                    if let Some(obj) = payload_val.as_object_mut() {
                        obj.insert("requested_effort".to_owned(), json!(eff));
                        match effort_applied {
                            Some(applied) => {
                                obj.insert("effort_applied".to_owned(), json!(applied));
                            }
                            None => {
                                obj.remove("effort_applied");
                            }
                        }
                        let updated_json = serde_json::to_string(&payload_val).map_err(ser_err)?;
                        tx.execute(
                            "UPDATE session_events SET payload_json = ?1
                             WHERE session_id = ?2 AND turn_id = ?3 AND event_type = 'turn_started'",
                            params![updated_json, sid, tid],
                        )
                        .map_err(db_err)?;
                    }
                }

                return Ok(Ok((rec.snapshot.revision, rec.snapshot.head_cursor, Vec::new())));
            }

            if placeholder.is_some() && reserved_ph_id.is_none() {
                return Ok(Err(CoreError::snapshot_conflict(
                    "turn reservation was revoked before start",
                )));
            }

            tx.execute(
                "INSERT INTO turns (
                    turn_id, session_id, session_generation, status,
                    input_text, input_artifact_json, output_schema_json,
                    delivered_mailbox_message_ids_json,
                    error_message, created_at, completed_at
                 ) VALUES (?1, ?2, ?3, 'running', ?4, ?5, ?6, ?7, NULL, ?8, NULL)",
                params![
                    tid,
                    sid,
                    rec.snapshot.session_generation as i64,
                    effective_text,
                    effective_art_json,
                    effective_schema_json,
                    res_delivered_ids_json,
                    now,
                ],
            )
            .map_err(db_err)?;

            if rec.snapshot.active_turn_id.is_none()
                || active_is_placeholder(rec.snapshot.active_turn_id.as_deref())
            {
                tx.execute(
                    "UPDATE sessions SET active_turn_id = ?1, updated_at = ?2 WHERE session_id = ?3",
                    params![tid, now, sid],
                )
                .map_err(db_err)?;
            }

            let mut started_payload = json!({
                "turn_id": tid,
                "session_generation": rec.snapshot.session_generation,
            });
            if let Some(ref eff) = requested_effort {
                started_payload["requested_effort"] = json!(eff);
                if let Some(applied) = effort_applied {
                    started_payload["effort_applied"] = json!(applied);
                }
            }

            let (ev, mut final_rev, _) = append_event_tx(
                tx,
                max_ret,
                &NewDurableEvent {
                    session_id: sid.clone(),
                    event_type: "turn_started".to_owned(),
                    turn_id: Some(tid.clone()),
                    inline_text: effective_text,
                    payload: started_payload,
                    artifact: effective_artifact,
                    bump_interaction_revision: false,
                },
            )?;

            let mut emitted = vec![ev];
            let mut tracker = load_activity_tracker_tx(tx, &sid)?;
            tracker.on_turn_started();
            if let (_, Some((act_ev, act_rev))) = reconcile_activity_status_tx(
                tx,
                max_ret,
                &sid,
                &tracker,
                Some(tid),
                "turn_started",
            )? {
                final_rev = act_rev;
                emitted.push(act_ev);
            }

            Ok(Ok((final_rev, Cursor(final_rev), emitted)))
        })
        .await?
    }

    pub(crate) async fn get_turn_output_schema(
        &self,
        session_id: &str,
        turn_id: &str,
    ) -> Result<Option<Value>, CoreError> {
        let sid = session_id.to_owned();
        let tid = turn_id.to_owned();
        self.call(move |conn| {
            let turn_row: Option<Option<String>> = conn
                .query_row(
                    "SELECT output_schema_json FROM turns WHERE session_id = ?1 AND turn_id = ?2",
                    params![sid, tid],
                    |r| r.get::<_, Option<String>>(0),
                )
                .optional()
                .map_err(db_err)?;

            let turn_schema = match turn_row {
                Some(schema) => schema,
                None => conn
                    .query_row(
                        "SELECT output_schema_json FROM turns
                         WHERE session_id = ?1 AND status = 'reserved'
                         ORDER BY created_at DESC LIMIT 1",
                        params![sid],
                        |r| r.get::<_, Option<String>>(0),
                    )
                    .optional()
                    .map_err(db_err)?
                    .flatten(),
            };

            if let Some(raw) = turn_schema {
                let parsed: Value = serde_json::from_str(&raw).map_err(de_err)?;
                return Ok(Some(parsed));
            }

            let session_schema: Option<String> = conn
                .query_row(
                    "SELECT output_schema_json FROM sessions WHERE session_id = ?1",
                    params![sid],
                    |r| r.get::<_, Option<String>>(0),
                )
                .optional()
                .map_err(db_err)?
                .flatten();

            session_schema
                .map(|raw| serde_json::from_str(&raw).map_err(de_err))
                .transpose()
        })
        .await
    }

    pub(crate) async fn list_turns(&self, session_id: &str) -> Result<TurnListResponse, CoreError> {
        let sid = session_id.to_owned();
        self.with_read_tx(move |tx| {
            let rec = load_session_record_tx(tx, &sid)?;
            let mut stmt = tx
                .prepare(
                    "SELECT t.turn_id, t.session_id, t.session_generation, t.status,
                            t.created_at, t.completed_at, t.error_code, t.error_message,
                            t.error_details_json, t.delivered_mailbox_message_ids_json,
                            (SELECT COUNT(*) FROM interactions i
                             WHERE i.session_id = t.session_id
                               AND i.turn_id = t.turn_id
                               AND i.is_denied = 1) AS denied_count
                     FROM turns t
                     WHERE t.session_id = ?1 AND t.status != 'reserved'
                     ORDER BY t.rowid ASC",
                )
                .map_err(db_err)?;
            let rows = stmt
                .query_map(params![sid], row_to_raw_turn)
                .map_err(db_err)?;
            let mut turns = Vec::new();
            for row in rows {
                turns.push(parse_raw_turn(row.map_err(db_err)?)?);
            }
            Ok(TurnListResponse {
                session_id: sid,
                revision: rec.snapshot.revision,
                head_cursor: rec.snapshot.head_cursor,
                turns,
            })
        })
        .await
    }

    pub(crate) async fn get_turn(
        &self,
        session_id: &str,
        turn_id: &str,
    ) -> Result<TurnRecord, CoreError> {
        let sid = session_id.to_owned();
        let tid = turn_id.to_owned();
        self.with_read_tx(move |tx| {
            let _ = load_session_record_tx(tx, &sid)?;
            let row = tx
                .query_row(
                    "SELECT t.turn_id, t.session_id, t.session_generation, t.status,
                            t.created_at, t.completed_at, t.error_code, t.error_message,
                            t.error_details_json, t.delivered_mailbox_message_ids_json,
                            (SELECT COUNT(*) FROM interactions i
                             WHERE i.session_id = t.session_id
                               AND i.turn_id = t.turn_id
                               AND i.is_denied = 1) AS denied_count
                     FROM turns t
                     WHERE t.session_id = ?1 AND t.turn_id = ?2 AND t.status != 'reserved'",
                    params![sid, tid],
                    row_to_raw_turn,
                )
                .optional()
                .map_err(db_err)?;
            let Some(raw) = row else {
                return Err(CoreError::not_found(format!(
                    "turn '{tid}' not found on session '{sid}'"
                )));
            };
            parse_raw_turn(raw)
        })
        .await
    }

    /// Marks `turn_id` terminal and clears `sessions.active_turn_id` ONLY when
    /// it matches `turn_id` or (for direct completion without a prior
    /// `TurnStarted`) the exact reserved `placeholder_turn_id` bound to this
    /// turn (DF-V2-004).
    pub(crate) async fn complete_turn(
        &self,
        session_id: &str,
        turn_id: &str,
        placeholder_turn_id: Option<&str>,
        status: TurnTerminalStatus,
        error: Option<String>,
        requires_core_validation: bool,
    ) -> Result<Vec<SessionEvent>, CoreError> {
        let sid = session_id.to_owned();
        let tid = turn_id.to_owned();
        let placeholder = placeholder_turn_id.map(str::to_owned);
        let max_ret = self.max_retained_events();
        self.with_tx(move |tx| {
            let now = now_rfc3339();
            let rec = load_session_record_tx(tx, &sid)?;

            let existing_turn: Option<(Option<String>, String, i64)> = tx
                .query_row(
                    "SELECT output_schema_json, status, session_generation
                     FROM turns WHERE session_id = ?1 AND turn_id = ?2",
                    params![sid, tid],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()
                .map_err(db_err)?;

            let is_fresh_current_gen_completion = match existing_turn.as_ref() {
                Some((_, st, turn_gen)) => {
                    (st == "running" || st == "reserved")
                        && (*turn_gen as u64) == rec.snapshot.session_generation
                }
                None => true,
            };

            let reserved = if existing_turn.is_none() {
                match placeholder.as_deref() {
                    Some(ph) => load_reserved_turn_by_id_tx(tx, &sid, ph)?,
                    None => None,
                }
            } else {
                None
            };

            let turn_schema_json = existing_turn
                .as_ref()
                .and_then(|(s, _, _)| s.clone())
                .or_else(|| reserved.as_ref().and_then(|m| m.output_schema_json.clone()));
            let effective_schema: Option<Value> = match turn_schema_json {
                Some(raw) => Some(serde_json::from_str(&raw).map_err(de_err)?),
                None => rec.output_schema.clone(),
            };

            let denied_count = tx
                .query_row(
                    "SELECT COUNT(*) FROM interactions
                     WHERE session_id = ?1 AND turn_id = ?2 AND is_denied = 1",
                    params![sid, tid],
                    |r| r.get::<_, i64>(0),
                )
                .map_err(db_err)?
                .max(0) as u64;

            let provider_error_for_event = error.clone();
            let derived = derive_turn_completion_tx(
                tx,
                &sid,
                &tid,
                status,
                error,
                requires_core_validation,
                effective_schema.as_ref(),
                denied_count,
            )?;
            let status_str = derived.status.as_str();
            let error_details_json = derived
                .error_details
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(ser_err)?;

            let mut matched_placeholder: Option<String> = None;
            if existing_turn.is_some() {
                tx.execute(
                    "UPDATE turns
                     SET status = ?1,
                         error_code = ?2,
                         error_message = ?3,
                         error_details_json = ?4,
                         completed_at = ?5
                     WHERE session_id = ?6 AND turn_id = ?7",
                    params![
                        status_str,
                        derived.error_code,
                        derived.error_message,
                        error_details_json,
                        now,
                        sid,
                        tid,
                    ],
                )
                .map_err(db_err)?;
            } else {
                let (res_text, res_art_json, res_schema_json, res_delivered_ids_json) =
                    match reserved {
                        Some(m) => {
                            tx.execute(
                                "UPDATE mailbox_messages SET delivered_in_turn_id = ?1
                                 WHERE session_id = ?2 AND delivered_in_turn_id = ?3",
                                params![tid, sid, m.turn_id],
                            )
                            .map_err(db_err)?;
                            tx.execute(
                                "DELETE FROM turns WHERE session_id = ?1 AND turn_id = ?2 AND status = 'reserved'",
                                params![sid, m.turn_id],
                            )
                            .map_err(db_err)?;
                            matched_placeholder = Some(m.turn_id);
                            (
                                m.input_text,
                                m.input_artifact_json,
                                m.output_schema_json,
                                m.delivered_mailbox_message_ids_json,
                            )
                        }
                        None => (None, None, None, "[]".to_owned()),
                    };

                tx.execute(
                    "INSERT INTO turns (
                        turn_id, session_id, session_generation, status,
                        input_text, input_artifact_json, output_schema_json,
                        delivered_mailbox_message_ids_json,
                        error_code, error_message, error_details_json,
                        created_at, completed_at
                     ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?12)",
                    params![
                        tid,
                        sid,
                        rec.snapshot.session_generation as i64,
                        status_str,
                        res_text,
                        res_art_json,
                        res_schema_json,
                        res_delivered_ids_json,
                        derived.error_code,
                        derived.error_message,
                        error_details_json,
                        now,
                    ],
                )
                .map_err(db_err)?;
            }

            if let Some(ref ph) = matched_placeholder {
                tx.execute(
                    "UPDATE sessions SET active_turn_id = NULL, updated_at = ?1
                     WHERE session_id = ?2 AND (active_turn_id = ?3 OR active_turn_id = ?4)",
                    params![now, sid, tid, ph],
                )
                .map_err(db_err)?;
            } else {
                tx.execute(
                    "UPDATE sessions SET active_turn_id = NULL, updated_at = ?1
                     WHERE session_id = ?2 AND active_turn_id = ?3",
                    params![now, sid, tid],
                )
                .map_err(db_err)?;
            }

            let mut event_payload = json!({
                "turn_id": tid,
                "status": status,
                "error": provider_error_for_event,
                "record_status": derived.status,
                "denied_interactions_count": denied_count,
            });
            if let Some(ref code) = derived.error_code {
                event_payload["error_code"] = json!(code);
            }
            if let Some(ref msg) = derived.error_message
                && event_payload["error"].as_str() != Some(msg.as_str())
            {
                event_payload["record_error_message"] = json!(msg);
            }
            if let Some(ref details) = derived.error_details {
                event_payload["error_details"] = details.clone();
            }

            let (ev, _, _) = append_event_tx(
                tx,
                max_ret,
                &NewDurableEvent {
                    session_id: sid.clone(),
                    event_type: "turn_completed".to_owned(),
                    turn_id: Some(tid.clone()),
                    inline_text: None,
                    payload: event_payload,
                    artifact: None,
                    bump_interaction_revision: false,
                },
            )?;

            let mut emitted = vec![ev];
            if is_fresh_current_gen_completion
                && !matches!(
                    rec.snapshot.status,
                    SessionStatus::Closed | SessionStatus::Failed
                )
            {
                let mut tracker = rec.activity_tracker;
                match derived.status {
                    TurnRecordStatus::Completed
                    | TurnRecordStatus::CompletedAfterDenial
                    | TurnRecordStatus::Interrupted => tracker.on_turn_completed_clean(),
                    TurnRecordStatus::Failed => tracker.on_turn_failed(),
                    TurnRecordStatus::Running
                    | TurnRecordStatus::InterruptedUnknown
                    | TurnRecordStatus::Unknown => {}
                }
                if let (_, Some((act_ev, _))) = reconcile_activity_status_tx(
                    tx,
                    max_ret,
                    &sid,
                    &tracker,
                    Some(tid),
                    "turn_completed",
                )? {
                    emitted.push(act_ev);
                }
            }

            Ok(emitted)
        })
        .await
    }
}

struct RawTurnRow {
    turn_id: String,
    session_id: String,
    session_generation: i64,
    status: String,
    created_at: String,
    completed_at: Option<String>,
    error_code: Option<String>,
    error_message: Option<String>,
    error_details_json: Option<String>,
    delivered_mailbox_message_ids_json: String,
    denied_count: i64,
}

fn row_to_raw_turn(r: &rusqlite::Row<'_>) -> rusqlite::Result<RawTurnRow> {
    Ok(RawTurnRow {
        turn_id: r.get(0)?,
        session_id: r.get(1)?,
        session_generation: r.get(2)?,
        status: r.get(3)?,
        created_at: r.get(4)?,
        completed_at: r.get(5)?,
        error_code: r.get(6)?,
        error_message: r.get(7)?,
        error_details_json: r.get(8)?,
        delivered_mailbox_message_ids_json: r.get(9)?,
        denied_count: r.get(10)?,
    })
}

fn parse_raw_turn(raw: RawTurnRow) -> Result<TurnRecord, CoreError> {
    let error_details = raw
        .error_details_json
        .map(|s| serde_json::from_str(&s).map_err(de_err))
        .transpose()?;
    let delivered_mailbox_message_ids: Vec<String> =
        serde_json::from_str(&raw.delivered_mailbox_message_ids_json).map_err(de_err)?;
    Ok(TurnRecord {
        turn_id: raw.turn_id,
        session_id: raw.session_id,
        session_generation: raw.session_generation.max(0) as u64,
        status: TurnRecordStatus::parse_str(&raw.status)?,
        created_at: raw.created_at,
        completed_at: raw.completed_at,
        error_code: raw.error_code,
        error_message: raw.error_message,
        error_details,
        denied_interactions_count: raw.denied_count.max(0) as u64,
        delivered_mailbox_message_ids,
    })
}

struct DerivedCompletion {
    status: TurnRecordStatus,
    error_code: Option<String>,
    error_message: Option<String>,
    error_details: Option<Value>,
}

#[allow(clippy::too_many_arguments)]
fn derive_turn_completion_tx(
    tx: &Transaction<'_>,
    session_id: &str,
    turn_id: &str,
    provider_status: TurnTerminalStatus,
    provider_error: Option<String>,
    requires_core_validation: bool,
    effective_schema: Option<&Value>,
    denied_count: u64,
) -> Result<DerivedCompletion, CoreError> {
    let bounded_provider_error = || {
        provider_error
            .as_deref()
            .map(|msg| truncate_chars(msg, MAX_TURN_ERROR_MESSAGE_CHARS))
    };
    match provider_status {
        TurnTerminalStatus::Interrupted => Ok(DerivedCompletion {
            status: TurnRecordStatus::Interrupted,
            error_code: None,
            error_message: bounded_provider_error(),
            error_details: None,
        }),
        TurnTerminalStatus::Failed => Ok(DerivedCompletion {
            status: TurnRecordStatus::Failed,
            error_code: None,
            error_message: bounded_provider_error(),
            error_details: None,
        }),
        TurnTerminalStatus::Unknown => Ok(DerivedCompletion {
            status: TurnRecordStatus::Unknown,
            error_code: None,
            error_message: bounded_provider_error(),
            error_details: None,
        }),
        TurnTerminalStatus::Completed => {
            let latest_assistant: Option<(i64, Option<String>, Option<String>, String)> = tx
                .query_row(
                    "SELECT cursor, inline_text, artifact_json, payload_json
                     FROM session_events
                     WHERE session_id = ?1 AND turn_id = ?2 AND event_type = 'assistant_message'
                     ORDER BY cursor DESC LIMIT 1",
                    params![session_id, turn_id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )
                .optional()
                .map_err(db_err)?;

            let max_denied_cursor: Option<i64> = if denied_count > 0 {
                // Compare against the interaction_requested / denied tool_activity cursor so
                // resolution timing never overtakes a post-denial assistant_message.
                tx.query_row(
                    "SELECT MAX(c) FROM (
                        SELECT session_revision AS c
                        FROM interactions
                        WHERE session_id = ?1 AND turn_id = ?2 AND is_denied = 1
                        UNION ALL
                        SELECT cursor AS c
                        FROM session_events
                        WHERE session_id = ?1
                          AND turn_id = ?2
                          AND event_type = 'tool_activity'
                          AND COALESCE(json_extract(payload_json, '$.item_id'), '') NOT LIKE 'interaction:%'
                          AND (json_extract(payload_json, '$.outcome') = 'denied'
                               OR json_extract(payload_json, '$.denied') IS NOT NULL)
                    )",
                    params![session_id, turn_id],
                    |r| r.get::<_, Option<i64>>(0),
                )
                .map_err(db_err)?
            } else {
                None
            };

            let (has_answer, parsed_payload, inline_text) = match latest_assistant {
                Some((assistant_cursor, inline_text, artifact_json, payload_json)) => {
                    let payload: Value = serde_json::from_str(&payload_json).map_err(de_err)?;
                    let non_empty = inline_text.as_deref().is_some_and(|s| !s.trim().is_empty())
                        || artifact_json.is_some()
                        || payload
                            .get("structured_output")
                            .is_some_and(|v| !v.is_null());
                    let pre_denial_message = max_denied_cursor
                        .is_some_and(|denied_cursor| assistant_cursor < denied_cursor);
                    let buffered_pre_denial_only = payload
                        .get("buffered_pre_denial_only")
                        .and_then(Value::as_bool)
                        == Some(true);
                    let has_post_denial_answer = non_empty
                        && (denied_count == 0
                            || (!pre_denial_message && !buffered_pre_denial_only));
                    (has_post_denial_answer, Some(payload), inline_text)
                }
                None => (false, None, None),
            };

            if has_answer {
                if requires_core_validation && let Some(schema) = effective_schema {
                    let validation = parsed_payload
                        .as_ref()
                        .and_then(|p| p.get("schema_validation"))
                        .and_then(|v| {
                            serde_json::from_value::<SchemaValidationResult>(v.clone()).ok()
                        })
                        .or_else(|| {
                            let structured = parsed_payload
                                .as_ref()
                                .and_then(|p| p.get("structured_output"))
                                .filter(|v| !v.is_null())
                                .cloned();
                            let candidate = structured.or_else(|| {
                                inline_text
                                    .as_deref()
                                    .and_then(|t| serde_json::from_str::<Value>(t).ok())
                            });
                            Some(match candidate {
                                Some(val) => validate_json_schema(schema, &val),
                                None => SchemaValidationResult {
                                    validated: false,
                                    errors: vec![
                                        "assistant message is not valid JSON for requested output_schema"
                                            .to_owned(),
                                    ],
                                },
                            })
                        });
                    if let Some(res) = validation
                        && !res.validated
                    {
                        let bounded_errors = bound_validation_errors(&res.errors);
                        let raw_msg = if bounded_errors.is_empty() {
                            "assistant output failed output_schema validation".to_owned()
                        } else {
                            format!(
                                "assistant output failed output_schema validation: {}",
                                bounded_errors.join("; ")
                            )
                        };
                        return Ok(DerivedCompletion {
                            status: TurnRecordStatus::Failed,
                            error_code: Some("OUTPUT_SCHEMA_MISMATCH".to_owned()),
                            error_message: Some(truncate_chars(
                                &raw_msg,
                                MAX_TURN_ERROR_MESSAGE_CHARS,
                            )),
                            error_details: Some(json!({ "validation_errors": bounded_errors })),
                        });
                    }
                }
                return Ok(DerivedCompletion {
                    status: TurnRecordStatus::Completed,
                    error_code: None,
                    error_message: bounded_provider_error(),
                    error_details: None,
                });
            }

            if denied_count > 0 {
                return Ok(DerivedCompletion {
                    status: TurnRecordStatus::CompletedAfterDenial,
                    error_code: Some("DENIED_INTERACTION".to_owned()),
                    error_message: bounded_provider_error().or_else(|| {
                        Some(format!(
                            "turn completed without a final assistant answer after {denied_count} denied interaction(s)"
                        ))
                    }),
                    error_details: None,
                });
            }

            if requires_core_validation && effective_schema.is_some() {
                let msg =
                    "turn completed without a final assistant answer for requested output_schema"
                        .to_owned();
                return Ok(DerivedCompletion {
                    status: TurnRecordStatus::Failed,
                    error_code: Some("OUTPUT_SCHEMA_MISMATCH".to_owned()),
                    error_message: Some(msg.clone()),
                    error_details: Some(json!({ "validation_errors": [msg] })),
                });
            }

            Ok(DerivedCompletion {
                status: TurnRecordStatus::Completed,
                error_code: None,
                error_message: bounded_provider_error(),
                error_details: None,
            })
        }
    }
}

const MAX_VALIDATION_ERRORS_COUNT: usize = 16;
const MAX_VALIDATION_ERROR_CHARS: usize = 200;
const MAX_TURN_ERROR_MESSAGE_CHARS: usize = 1024;

fn truncate_chars(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_owned();
    }
    let keep = max_chars.saturating_sub(3);
    let mut out: String = text.chars().take(keep).collect();
    out.push_str("...");
    out
}

fn bound_validation_errors(errors: &[String]) -> Vec<String> {
    errors
        .iter()
        .take(MAX_VALIDATION_ERRORS_COUNT)
        .map(|err| truncate_chars(err, MAX_VALIDATION_ERROR_CHARS))
        .collect()
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;

    use dolgorae_spi::{AccessMode, ApprovalPolicy};
    use uuid::Uuid;

    use super::*;
    use crate::error::ErrorCode;
    use crate::store::NewSessionRow;
    use crate::types::SessionPolicy;

    struct TestHome(PathBuf);

    impl TestHome {
        fn new(label: &str) -> Self {
            let dir = std::env::temp_dir()
                .join(format!("dolgorae-store-turns-{label}-{}", Uuid::now_v7()));
            fs::create_dir_all(&dir).expect("create temp dir");
            Self(dir)
        }
    }

    impl Drop for TestHome {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    async fn setup_store_with_session(label: &str) -> (TestHome, Store, String) {
        let home = TestHome::new(label);
        let store = Store::open(&home.0, 200).expect("open store");
        let sid = "sess-turn-test".to_owned();
        let _ = store
            .insert_session(NewSessionRow {
                session_id: sid.clone(),
                root_session_id: sid.clone(),
                parent_session_id: None,
                depth: 0,
                policy: SessionPolicy::default(),
                allow_delegation: false,
                mailbox_tool_profile: crate::types::MailboxToolProfile::None,
                role: None,
                instruction_name: None,
                role_snapshot_sha256: None,
                role_instructions: None,
                driver: "mock".to_owned(),
                provider_session_id: "prov-1".to_owned(),
                model: None,
                effort: None,
                workspace: home.0.to_string_lossy().into_owned(),
                access: AccessMode::ReadOnly,
                approval_policy: ApprovalPolicy::Interactive,
                output_schema: None,
                actor_token_hash: None,
                context_refs: Vec::new(),
                constraints: dolgorae_spi::SessionConstraints::default(),
                effective_settings: crate::types::SessionEffectiveSettings::default(),
            })
            .await
            .expect("insert session");
        (home, store, sid)
    }

    #[tokio::test]
    async fn complete_turn_clears_only_exact_placeholder_and_preserves_subsequent_reservation() {
        let (_home, store, sid) = setup_store_with_session("exact-complete").await;

        // Direct completion (no prior TurnStarted) with exact matching placeholder clears it
        // and inherits reserved metadata.
        let schema = json!({"type": "object"});
        store
            .reserve_active_turn(
                &sid,
                "pending-turn-1",
                Some("hello".to_owned()),
                None,
                Vec::new(),
                Some(schema.clone()),
            )
            .await
            .expect("reserve turn 1");
        let _ = store
            .complete_turn(
                &sid,
                "turn-1",
                Some("pending-turn-1"),
                TurnTerminalStatus::Completed,
                None,
                false,
            )
            .await
            .expect("complete turn 1");

        let rec = store.get_session_record(&sid).await.expect("get session");
        assert_eq!(rec.snapshot.active_turn_id, None);
        assert_eq!(
            store
                .get_turn_output_schema(&sid, "turn-1")
                .await
                .expect("schema"),
            Some(schema)
        );

        // Now reserve Turn 2 with `pending-turn-2`.
        store
            .reserve_active_turn(
                &sid,
                "pending-turn-2",
                Some("second".to_owned()),
                None,
                Vec::new(),
                None,
            )
            .await
            .expect("reserve turn 2");

        // Late/duplicate completion for `turn-1` (even if passed `pending-turn-2` or `None`)
        // must NEVER clear Turn 2's active reservation.
        let _ = store
            .complete_turn(
                &sid,
                "turn-1",
                Some("pending-turn-2"),
                TurnTerminalStatus::Completed,
                None,
                false,
            )
            .await
            .expect("duplicate complete turn 1");
        let rec_after_dup = store.get_session_record(&sid).await.expect("get session");
        assert_eq!(
            rec_after_dup.snapshot.active_turn_id.as_deref(),
            Some("pending-turn-2")
        );

        // Unrelated unknown turn completion with mismatched placeholder must also preserve `pending-turn-2`.
        let _ = store
            .complete_turn(
                &sid,
                "turn-stray",
                Some("pending-other"),
                TurnTerminalStatus::Completed,
                None,
                false,
            )
            .await
            .expect("stray complete");
        let rec_after_stray = store.get_session_record(&sid).await.expect("get session");
        assert_eq!(
            rec_after_stray.snapshot.active_turn_id.as_deref(),
            Some("pending-turn-2")
        );
    }

    #[tokio::test]
    async fn finalize_turn_start_preserves_new_placeholder_and_commits_closed_cleanup() {
        let (_home, store, sid) = setup_store_with_session("exact-finalize").await;

        // Turn 1 starts via drain (`placeholder = None`) and completes.
        store
            .reserve_active_turn(
                &sid,
                "pending-a",
                Some("prompt-1".to_owned()),
                None,
                Vec::new(),
                None,
            )
            .await
            .expect("reserve a");
        let _ = store
            .finalize_turn_start(&sid, "turn-1", None, None, None, None, None, None)
            .await
            .expect("drain start turn-1");
        let _ = store
            .complete_turn(
                &sid,
                "turn-1",
                None,
                TurnTerminalStatus::Completed,
                None,
                false,
            )
            .await
            .expect("complete turn-1");

        // Turn 2 reserves `pending-b`.
        store
            .reserve_active_turn(
                &sid,
                "pending-b",
                Some("prompt-2".to_owned()),
                None,
                Vec::new(),
                None,
            )
            .await
            .expect("reserve b");

        // Delayed `submit_turn` #1 calling `finalize_turn_start("turn-1", Some("pending-a"))`
        // AND duplicate drain `TurnStarted` (`placeholder = None`) must both preserve `pending-b`.
        let _ = store
            .finalize_turn_start(
                &sid,
                "turn-1",
                Some("pending-a"),
                Some("prompt-1".to_owned()),
                None,
                None,
                None,
                None,
            )
            .await
            .expect("delayed finalize turn-1");
        let _ = store
            .finalize_turn_start(&sid, "turn-1", None, None, None, None, None, None)
            .await
            .expect("dup drain finalize turn-1");

        let rec = store.get_session_record(&sid).await.expect("get session");
        assert_eq!(rec.snapshot.active_turn_id.as_deref(), Some("pending-b"));

        // Verify `pending-b` reserved row is still intact so Turn 2 can finalize normally.
        let _ = store
            .finalize_turn_start(
                &sid,
                "turn-2",
                Some("pending-b"),
                Some("prompt-2".to_owned()),
                None,
                None,
                None,
                None,
            )
            .await
            .expect("finalize turn-2");
        let rec2 = store.get_session_record(&sid).await.expect("get session");
        assert_eq!(rec2.snapshot.active_turn_id.as_deref(), Some("turn-2"));

        // Closed-session finalize must commit reserved->interrupted transition before returning 409
        // (preserving post-send_turn turn history and mailbox claims).
        let _ = store
            .close_or_fail_session(&sid, SessionStatus::Closed, None, None, None)
            .await
            .expect("close");
        store
            .with_tx({
                let sid = sid.clone();
                move |tx| {
                    tx.execute(
                        "INSERT INTO turns (turn_id, session_id, session_generation, status, created_at)
                         VALUES ('pending-stale', ?1, 1, 'reserved', '2026-01-01T00:00:00Z')",
                        params![sid],
                    )
                    .map_err(db_err)?;
                    Ok(())
                }
            })
            .await
            .expect("seed stale reserved row");

        let err = store
            .finalize_turn_start(
                &sid,
                "turn-3",
                Some("pending-stale"),
                None,
                None,
                None,
                None,
                None,
            )
            .await
            .expect_err("must reject closed session");
        assert_eq!(err.code, ErrorCode::SnapshotConflict);

        let (reserved_leftover, interrupted_status): (i64, Option<String>) = store
            .call({
                let sid = sid.clone();
                move |conn| {
                    let res_cnt: i64 = conn
                        .query_row(
                            "SELECT COUNT(*) FROM turns WHERE session_id = ?1 AND turn_id = 'pending-stale' AND status = 'reserved'",
                            params![sid],
                            |r| r.get(0),
                        )
                        .map_err(db_err)?;
                    let st: Option<String> = conn
                        .query_row(
                            "SELECT status FROM turns WHERE session_id = ?1 AND turn_id = 'pending-stale'",
                            params![sid],
                            |r| r.get(0),
                        )
                        .optional()
                        .map_err(db_err)?;
                    Ok((res_cnt, st))
                }
            })
            .await
            .expect("count stale");
        assert_eq!(
            reserved_leftover, 0,
            "reserved status must transition before returning SnapshotConflict"
        );
        assert_eq!(interrupted_status.as_deref(), Some("interrupted"));
    }

    #[tokio::test]
    async fn abandon_post_send_turn_reservation_marks_failed_and_preserves_claim() {
        let (_home, store, sid) = setup_store_with_session("abandon-ph").await;

        store
            .post_mailbox_message(
                crate::store::NewMailboxRow {
                    message_id: "msg-abandon-1".to_owned(),
                    session_id: sid.clone(),
                    from_session_id: None,
                    kind: crate::MailboxMessageKind::Note,
                    sender_kind: crate::MailboxSenderKind::Host,
                    subject: None,
                    inline_body: Some("note".to_owned()),
                    artifact: None,
                    artifact_ids: Vec::new(),
                },
                256,
            )
            .await
            .expect("post note");

        let claimed = store
            .reserve_active_turn(
                &sid,
                "pending-abandon",
                Some("p1".to_owned()),
                None,
                Vec::new(),
                None,
            )
            .await
            .expect("reserve turn 1");
        assert_eq!(claimed.len(), 1);

        store
            .abandon_post_send_turn_reservation(
                &sid,
                "pending-abandon",
                "TURN_FINALIZE_FAILED",
                "finalize turn failed",
            )
            .await
            .expect("abandon");

        let rec = store.get_session_record(&sid).await.expect("session");
        assert_eq!(rec.snapshot.active_turn_id, None);
        let turns = store.list_turns(&sid).await.expect("list turns");
        assert_eq!(turns.turns.len(), 1);
        assert_eq!(turns.turns[0].turn_id, "pending-abandon");
        assert_eq!(turns.turns[0].status, crate::TurnRecordStatus::Failed);
        assert_eq!(
            turns.turns[0].error_code.as_deref(),
            Some("TURN_FINALIZE_FAILED")
        );
        assert_eq!(
            turns.turns[0].error_message.as_deref(),
            Some("finalize turn failed")
        );
        assert!(turns.turns[0].completed_at.is_some());
        assert_eq!(
            turns.turns[0].delivered_mailbox_message_ids,
            vec!["msg-abandon-1".to_owned()]
        );
        let mb = store
            .list_mailbox_messages(&sid, None, 10)
            .await
            .expect("mailbox");
        assert_eq!(
            mb.messages[0].delivered_in_turn_id.as_deref(),
            Some("pending-abandon")
        );
    }

    #[tokio::test]
    async fn finalize_turn_start_on_idle_session_marks_reserved_interrupted_unknown_and_preserves_claim()
     {
        let (_home, store, sid) = setup_store_with_session("idle-finalize").await;
        store
            .detach_session_on_shutdown(&sid)
            .await
            .expect("detach to idle");

        store
            .post_mailbox_message(
                crate::store::NewMailboxRow {
                    message_id: "msg-idle-1".to_owned(),
                    session_id: sid.clone(),
                    from_session_id: None,
                    kind: crate::MailboxMessageKind::Note,
                    sender_kind: crate::MailboxSenderKind::Host,
                    subject: None,
                    inline_body: Some("idle-note".to_owned()),
                    artifact: None,
                    artifact_ids: Vec::new(),
                },
                256,
            )
            .await
            .expect("post idle note");

        store
            .with_tx({
                let sid = sid.clone();
                move |tx| {
                    tx.execute(
                        "INSERT INTO turns (turn_id, session_id, session_generation, status, created_at, delivered_mailbox_message_ids_json)
                         VALUES ('pending-idle', ?1, 2, 'reserved', '2026-01-01T00:00:00Z', '[\"msg-idle-1\"]')",
                        params![sid],
                    )
                    .map_err(db_err)?;
                    tx.execute(
                        "UPDATE mailbox_messages SET delivered_in_turn_id = 'pending-idle' WHERE message_id = 'msg-idle-1'",
                        [],
                    )
                    .map_err(db_err)?;
                    tx.execute(
                        "UPDATE sessions SET active_turn_id = 'pending-idle' WHERE session_id = ?1",
                        params![sid],
                    )
                    .map_err(db_err)?;
                    Ok(())
                }
            })
            .await
            .expect("seed reserved row on idle session");

        let err = store
            .finalize_turn_start(
                &sid,
                "turn-idle",
                Some("pending-idle"),
                None,
                None,
                None,
                None,
                None,
            )
            .await
            .expect_err("idle finalize must return 409");
        assert_eq!(err.code, ErrorCode::SnapshotConflict);

        let rec = store.get_session_record(&sid).await.expect("session");
        assert_eq!(rec.snapshot.active_turn_id, None);
        let turns = store.list_turns(&sid).await.expect("list turns");
        assert_eq!(turns.turns.len(), 1);
        assert_eq!(turns.turns[0].turn_id, "pending-idle");
        assert_eq!(
            turns.turns[0].status,
            crate::TurnRecordStatus::InterruptedUnknown
        );
        assert_eq!(
            turns.turns[0].delivered_mailbox_message_ids,
            vec!["msg-idle-1".to_owned()]
        );
        let mb = store
            .list_mailbox_messages(&sid, None, 10)
            .await
            .expect("mailbox");
        assert_eq!(
            mb.messages[0].delivered_in_turn_id.as_deref(),
            Some("pending-idle")
        );
    }
}
