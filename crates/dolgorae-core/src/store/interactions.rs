//! Durable interaction lifecycle, optimistic concurrency validation, and expiry.

use dolgorae_spi::{DecisionKind, DecisionOption, InteractionKind, InteractionRequest};
use rusqlite::{OptionalExtension, Transaction, params};
use serde_json::json;

use crate::MAX_INLINE_BYTES;
use crate::error::CoreError;
use crate::types::{
    AnswerInteractionRequest, AnswerInteractionResponse, Cursor, InteractionList,
    InteractionRecord, InteractionStatus, SessionEvent, SessionStatus, now_rfc3339,
};

use super::events::append_event_tx;
use super::helpers::{db_err, de_err, ser_err};
use super::sessions::load_session_record_tx;
use super::{NewDurableEvent, Store};

pub(super) fn decision_is_denied(decisions_json: &str, decision_id: Option<&str>) -> bool {
    let Some(did) = decision_id else {
        return false;
    };
    if let Ok(options) = serde_json::from_str::<Vec<DecisionOption>>(decisions_json)
        && let Some(opt) = options.iter().find(|o| o.decision_id == did)
    {
        return matches!(opt.kind, DecisionKind::DenyOnce | DecisionKind::DenySession);
    }
    matches!(did, "deny_once" | "deny_session" | "deny" | "decline")
}

impl Store {
    pub(crate) async fn record_interaction_requested(
        &self,
        session_id: &str,
        request: InteractionRequest,
    ) -> Result<Option<(InteractionRecord, SessionEvent)>, CoreError> {
        let sid = session_id.to_owned();
        let max_ret = self.max_retained_events();
        self.with_tx(move |tx| {
            let rec = load_session_record_tx(tx, &sid)?;
            let now = now_rfc3339();
            let kind_json = serde_json::to_string(&request.kind).map_err(ser_err)?;
            let decisions_json = serde_json::to_string(&request.decisions).map_err(ser_err)?;
            let schema_json = request
                .response_schema
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(ser_err)?;

            let next_rev = rec.snapshot.revision + 1;
            let record = InteractionRecord {
                interaction_id: request.interaction_id.clone(),
                turn_id: request.turn_id.clone(),
                session_generation: rec.snapshot.session_generation,
                interaction_revision: next_rev,
                session_revision: next_rev,
                kind: request.kind.clone(),
                original_kind: request.original_kind.clone(),
                title: request.title.clone(),
                decisions: request.decisions.clone(),
                protected: request.protected,
                response_schema: request.response_schema.clone(),
                max_response_bytes: request.max_response_bytes,
                status: InteractionStatus::Pending,
            };

            let inserted = tx
                .execute(
                    "INSERT OR IGNORE INTO interactions (
                        session_id, interaction_id, turn_id, session_generation,
                        interaction_revision, session_revision, kind_json, original_kind,
                        title, decisions_json, protected, response_schema_json,
                        max_response_bytes, status, decision_id, answer_json,
                        created_at, resolved_at
                     ) VALUES (
                        ?1, ?2, ?3, ?4,
                        ?5, ?6, ?7, ?8,
                        ?9, ?10, ?11, ?12,
                        ?13, 'pending', NULL, NULL,
                        ?14, NULL
                     )",
                    params![
                        sid,
                        request.interaction_id,
                        request.turn_id,
                        rec.snapshot.session_generation as i64,
                        next_rev as i64,
                        next_rev as i64,
                        kind_json,
                        request.original_kind,
                        request.title,
                        decisions_json,
                        if request.protected { 1i64 } else { 0i64 },
                        schema_json,
                        request.max_response_bytes.map(|v| v as i64),
                        now,
                    ],
                )
                .map_err(db_err)?;

            if inserted == 0 {
                // Duplicate interaction_id from driver: do NOT reset a resolved/pending entry.
                return Ok(None);
            }

            let payload = serde_json::to_value(&record).map_err(ser_err)?;
            let (ev, _, _) = append_event_tx(
                tx,
                max_ret,
                &NewDurableEvent {
                    session_id: sid,
                    event_type: "interaction_requested".to_owned(),
                    turn_id: Some(request.turn_id),
                    inline_text: None,
                    payload,
                    artifact: None,
                    bump_interaction_revision: true,
                },
            )?;

            Ok(Some((record, ev)))
        })
        .await
    }

    pub(crate) async fn resolve_interaction_from_driver(
        &self,
        session_id: &str,
        interaction_id: &str,
        turn_id: &str,
        decision_id: Option<String>,
    ) -> Result<Option<SessionEvent>, CoreError> {
        let sid = session_id.to_owned();
        let iid = interaction_id.to_owned();
        let tid = turn_id.to_owned();
        let max_ret = self.max_retained_events();
        self.with_tx(move |tx| {
            let now = now_rfc3339();
            let current: Option<(String, String)> = tx
                .query_row(
                    "SELECT status, decisions_json FROM interactions WHERE session_id = ?1 AND interaction_id = ?2",
                    params![sid, iid],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()
                .map_err(db_err)?;

            let Some((status_str, decisions_json)) = current else {
                return Ok(None);
            };
            if status_str != "pending" {
                return Ok(None);
            }

            let is_denied = i64::from(decision_is_denied(&decisions_json, decision_id.as_deref()));
            tx.execute(
                "UPDATE interactions
                 SET status = 'resolved',
                     decision_id = COALESCE(?1, decision_id),
                     is_denied = CASE WHEN ?2 = 1 THEN 1 ELSE is_denied END,
                     resolved_at = ?3
                 WHERE session_id = ?4 AND interaction_id = ?5",
                params![decision_id, is_denied, now, sid, iid],
            )
            .map_err(db_err)?;

            let (ev, _, _) = append_event_tx(
                tx,
                max_ret,
                &NewDurableEvent {
                    session_id: sid,
                    event_type: "interaction_resolved".to_owned(),
                    turn_id: Some(tid.clone()),
                    inline_text: None,
                    payload: json!({
                        "interaction_id": iid,
                        "turn_id": tid,
                        "decision_id": decision_id,
                    }),
                    artifact: None,
                    bump_interaction_revision: true,
                },
            )?;

            Ok(Some(ev))
        })
        .await
    }

    /// Read-only validation of an interaction answer BEFORE delivering it to the driver.
    pub(crate) async fn validate_interaction_answer(
        &self,
        session_id: &str,
        interaction_id: &str,
        req: AnswerInteractionRequest,
    ) -> Result<String, CoreError> {
        let sid = session_id.to_owned();
        let iid = interaction_id.to_owned();
        self.with_read_tx(move |tx| validate_interaction_answer_tx(tx, &sid, &iid, &req))
            .await
    }

    /// Commits a delivered interaction answer AFTER the driver accepted it.
    pub(crate) async fn commit_interaction_answer(
        &self,
        session_id: &str,
        interaction_id: &str,
        req: AnswerInteractionRequest,
        answer_json: String,
    ) -> Result<(AnswerInteractionResponse, Option<SessionEvent>), CoreError> {
        let sid = session_id.to_owned();
        let iid = interaction_id.to_owned();
        let max_ret = self.max_retained_events();
        self.with_tx(move |tx| {
            let session = load_session_record_tx(tx, &sid)?;
            let current: Option<(String, String, Option<String>)> = tx
                .query_row(
                    "SELECT status, decisions_json, decision_id FROM interactions WHERE session_id = ?1 AND interaction_id = ?2",
                    params![sid, iid],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()
                .map_err(db_err)?;

            let Some((status_str, decisions_json, existing_decision_id)) = current else {
                return Err(CoreError::not_found(format!(
                    "interaction '{iid}' not found on session '{sid}'"
                )));
            };
            let status = InteractionStatus::parse_str(&status_str)?;
            let is_denied = i64::from(decision_is_denied(
                &decisions_json,
                Some(req.decision_id.as_str()),
            ));
            let now = now_rfc3339();

            match status {
                InteractionStatus::Pending => {
                    tx.execute(
                        "UPDATE interactions
                         SET status = 'resolved', decision_id = ?1, is_denied = ?2, answer_json = ?3, resolved_at = ?4
                         WHERE session_id = ?5 AND interaction_id = ?6",
                        params![req.decision_id, is_denied, answer_json, now, sid, iid],
                    )
                    .map_err(db_err)?;

                    let (ev, new_rev, new_int_rev) = append_event_tx(
                        tx,
                        max_ret,
                        &NewDurableEvent {
                            session_id: sid,
                            event_type: "interaction_resolved".to_owned(),
                            turn_id: Some(req.turn_id),
                            inline_text: None,
                            payload: json!({
                                "interaction_id": iid,
                                "decision_id": req.decision_id,
                            }),
                            artifact: None,
                            bump_interaction_revision: true,
                        },
                    )?;

                    let resp = AnswerInteractionResponse {
                        interaction_id: iid,
                        status: InteractionStatus::Resolved,
                        session_revision: new_rev,
                        interaction_revision: new_int_rev,
                        head_cursor: Cursor(new_rev),
                    };
                    Ok((resp, Some(ev)))
                }
                InteractionStatus::Resolved => {
                    // Driver emitted `InteractionResolved` concurrently while `answer_interaction`
                    // returned Ok(()): record answer_json and denial status if missing without double-emitting.
                    let update_denied = i64::from(existing_decision_id.is_none() && is_denied == 1);
                    tx.execute(
                        "UPDATE interactions
                         SET decision_id = COALESCE(decision_id, ?1),
                             is_denied = CASE WHEN ?2 = 1 THEN 1 ELSE is_denied END,
                             answer_json = COALESCE(answer_json, ?3)
                         WHERE session_id = ?4 AND interaction_id = ?5",
                        params![req.decision_id, update_denied, answer_json, sid, iid],
                    )
                    .map_err(db_err)?;
                    Ok((
                        AnswerInteractionResponse {
                            interaction_id: iid,
                            status: InteractionStatus::Resolved,
                            session_revision: session.snapshot.revision,
                            interaction_revision: session.snapshot.interaction_revision,
                            head_cursor: session.snapshot.head_cursor,
                        },
                        None,
                    ))
                }
                InteractionStatus::Expired => {
                    tracing::warn!(
                        session_id = %sid,
                        interaction_id = %iid,
                        "interaction expired before post-delivery commit"
                    );
                    Err(CoreError::snapshot_conflict(format!(
                        "interaction '{iid}' expired before commit"
                    )))
                }
            }
        })
        .await
    }

    pub(crate) async fn list_interactions(
        &self,
        session_id: &str,
        status_filter: Option<InteractionStatus>,
    ) -> Result<InteractionList, CoreError> {
        let sid = session_id.to_owned();
        self.with_read_tx(move |tx| {
            let session = load_session_record_tx(tx, &sid)?;
            let mut sql = String::from(
                "SELECT interaction_id, turn_id, session_generation, interaction_revision,
                        session_revision, kind_json, original_kind, title, decisions_json,
                        protected, response_schema_json, max_response_bytes, status
                 FROM interactions WHERE session_id = ?1",
            );
            let mut params_vec: Vec<String> = vec![sid.clone()];
            if let Some(st) = status_filter {
                sql.push_str(" AND status = ?2");
                params_vec.push(st.as_str().to_owned());
            }
            sql.push_str(" ORDER BY interaction_revision ASC, interaction_id ASC");

            let mut stmt = tx.prepare(&sql).map_err(db_err)?;
            let rows = stmt
                .query_map(rusqlite::params_from_iter(params_vec.iter()), |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, i64>(3)?,
                        r.get::<_, i64>(4)?,
                        r.get::<_, String>(5)?,
                        r.get::<_, String>(6)?,
                        r.get::<_, String>(7)?,
                        r.get::<_, String>(8)?,
                        r.get::<_, i64>(9)?,
                        r.get::<_, Option<String>>(10)?,
                        r.get::<_, Option<i64>>(11)?,
                        r.get::<_, String>(12)?,
                    ))
                })
                .map_err(db_err)?;

            let mut interactions = Vec::new();
            for row in rows {
                let (
                    interaction_id,
                    turn_id,
                    session_generation,
                    interaction_revision,
                    session_revision,
                    kind_json,
                    original_kind,
                    title,
                    decisions_json,
                    protected,
                    response_schema_json,
                    max_response_bytes,
                    status_str,
                ) = row.map_err(db_err)?;

                let kind: InteractionKind = serde_json::from_str(&kind_json).map_err(de_err)?;
                let decisions: Vec<DecisionOption> =
                    serde_json::from_str(&decisions_json).map_err(de_err)?;
                let response_schema = response_schema_json
                    .map(|s| serde_json::from_str(&s).map_err(de_err))
                    .transpose()?;
                interactions.push(InteractionRecord {
                    interaction_id,
                    turn_id,
                    session_generation: session_generation as u64,
                    interaction_revision: interaction_revision as u64,
                    session_revision: session_revision as u64,
                    kind,
                    original_kind,
                    title,
                    decisions,
                    protected: protected != 0,
                    response_schema,
                    max_response_bytes: max_response_bytes.and_then(|v| usize::try_from(v).ok()),
                    status: InteractionStatus::parse_str(&status_str)?,
                });
            }

            Ok(InteractionList {
                session_revision: session.snapshot.revision,
                interaction_revision: session.snapshot.interaction_revision,
                head_cursor: session.snapshot.head_cursor,
                interactions,
            })
        })
        .await
    }
}

pub(super) fn expire_pending_interactions_tx(
    tx: &Transaction<'_>,
    max_retained_events: u64,
    session_id: &str,
    now: &str,
    reason: &str,
) -> Result<Vec<SessionEvent>, CoreError> {
    let pending: Vec<(String, String)> = {
        let mut stmt = tx
            .prepare(
                "SELECT interaction_id, turn_id FROM interactions
                 WHERE session_id = ?1 AND status = 'pending'
                 ORDER BY interaction_revision ASC, interaction_id ASC",
            )
            .map_err(db_err)?;
        let rows = stmt
            .query_map(params![session_id], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })
            .map_err(db_err)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(db_err)?
    };

    if pending.is_empty() {
        return Ok(Vec::new());
    }

    tx.execute(
        "UPDATE interactions SET status = 'expired', resolved_at = ?1
         WHERE session_id = ?2 AND status = 'pending'",
        params![now, session_id],
    )
    .map_err(db_err)?;

    let mut emitted = Vec::with_capacity(pending.len());
    for (interaction_id, turn_id) in pending {
        let (ev, _, _) = append_event_tx(
            tx,
            max_retained_events,
            &NewDurableEvent {
                session_id: session_id.to_owned(),
                event_type: "interaction_expired".to_owned(),
                turn_id: Some(turn_id),
                inline_text: None,
                payload: json!({
                    "interaction_id": interaction_id,
                    "reason": reason,
                }),
                artifact: None,
                bump_interaction_revision: true,
            },
        )?;
        emitted.push(ev);
    }
    Ok(emitted)
}

fn validate_interaction_answer_tx(
    tx: &Transaction<'_>,
    sid: &str,
    iid: &str,
    req: &AnswerInteractionRequest,
) -> Result<String, CoreError> {
    if req.turn_id.trim().is_empty() || req.session_generation == 0 {
        return Err(CoreError::bad_request(
            "turn_id must be non-empty and session_generation must be >= 1",
        ));
    }
    if req.decision_id.trim().is_empty() {
        return Err(CoreError::bad_request("decision_id must not be empty"));
    }

    let session = load_session_record_tx(tx, sid)?;
    if session.snapshot.status != SessionStatus::Active {
        return Err(CoreError::snapshot_conflict(
            "cannot answer interaction on non-active session",
        ));
    }

    let row: Option<(String, i64, String, Option<i64>)> = tx
        .query_row(
            "SELECT turn_id, session_generation, status, max_response_bytes
             FROM interactions WHERE session_id = ?1 AND interaction_id = ?2",
            params![sid, iid],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()
        .map_err(db_err)?;

    let Some((stored_turn_id, stored_gen, status_str, max_resp)) = row else {
        return Err(CoreError::not_found(format!(
            "interaction '{iid}' not found on session '{sid}'"
        )));
    };

    let status = InteractionStatus::parse_str(&status_str)?;
    if status != InteractionStatus::Pending {
        return Err(CoreError::snapshot_conflict(format!(
            "interaction '{iid}' is already {}",
            status.as_str()
        )));
    }
    if req.turn_id != stored_turn_id {
        return Err(CoreError::snapshot_conflict(format!(
            "turn_id mismatch: expected '{stored_turn_id}', got '{}'",
            req.turn_id
        )));
    }
    let stored_gen_u64 = stored_gen as u64;
    if req.session_generation != session.snapshot.session_generation
        || req.session_generation != stored_gen_u64
    {
        return Err(CoreError::snapshot_conflict(format!(
            "session_generation mismatch: current {}, got {}",
            session.snapshot.session_generation, req.session_generation
        )));
    }
    if req.expected_interaction_revision != session.snapshot.interaction_revision {
        return Err(CoreError::snapshot_conflict(format!(
            "expected_interaction_revision mismatch: current {}, got {}",
            session.snapshot.interaction_revision, req.expected_interaction_revision
        )));
    }
    if req.expected_session_revision != session.snapshot.revision {
        return Err(CoreError::snapshot_conflict(format!(
            "expected_session_revision mismatch: current {}, got {}",
            session.snapshot.revision, req.expected_session_revision
        )));
    }

    let answer_blob = serde_json::to_vec(&json!({
        "decision_id": req.decision_id,
        "answers": req.answers,
        "payload": req.payload,
    }))
    .map_err(ser_err)?;
    let limit = max_resp
        .and_then(|v| usize::try_from(v).ok())
        .unwrap_or(MAX_INLINE_BYTES);
    if answer_blob.len() > limit {
        return Err(CoreError::payload_too_large(format!(
            "interaction response ({} bytes) exceeds limit ({limit} bytes)",
            answer_blob.len()
        )));
    }
    String::from_utf8(answer_blob).map_err(|_| CoreError::internal("non-utf8 serialized json"))
}
