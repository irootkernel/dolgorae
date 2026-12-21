//! Durable interaction lifecycle, optimistic concurrency validation, and expiry.

use dolgorae_spi::{
    DecisionKind, DecisionOption, DeniedToolRequest, InteractionKind, InteractionRequest,
    ToolActivityOutcome, ToolActivityStatus,
};
use rusqlite::{OptionalExtension, Transaction, params};
use serde_json::{Value, json};

use crate::MAX_INLINE_BYTES;
use crate::error::CoreError;
use crate::types::{
    AnswerInteractionRequest, AnswerInteractionResponse, Cursor, InteractionList,
    InteractionRecord, InteractionStatus, SessionEvent, SessionStatus, now_rfc3339,
};

use super::events::append_event_tx;
use super::helpers::{db_err, de_err, ser_err};
use super::sessions::{
    load_activity_tracker_tx, load_session_record_tx, preview_activity_status_tx,
    reconcile_activity_status_tx,
};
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

fn non_empty_str(s: &str) -> Option<String> {
    let trimmed = s.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

fn push_unique_path(out: &mut Vec<String>, path: &str) {
    let trimmed = path.trim();
    if !trimmed.is_empty() && !out.iter().any(|existing| existing == trimmed) {
        out.push(trimmed.to_owned());
    }
}

/// Builds a durable `tool_activity` record summarizing a denied interaction
/// without exposing user answers, MCP secrets, file diffs, or raw unsupported
/// provider payloads (`specs` §13.7).
fn build_denied_tool_activity(
    session_id: String,
    interaction_id: &str,
    turn_id: String,
    kind_json: &str,
    original_kind: &str,
    title: &str,
    protected: bool,
) -> NewDurableEvent {
    let kind: InteractionKind =
        serde_json::from_str(kind_json).unwrap_or_else(|_| InteractionKind::Unsupported {
            original_kind: original_kind.to_owned(),
            reason: None,
            payload: Value::Null,
        });
    let title_opt = non_empty_str(title);
    let mut command: Option<String> = None;
    let mut paths_written: Vec<String> = Vec::new();
    let mut mcp_server: Option<String> = None;

    let (tool_name, denied) = match kind {
        InteractionKind::CommandApproval {
            command: argv,
            cwd,
            reason,
        } => {
            let cmd = (!argv.is_empty()).then(|| argv.join(" "));
            let requested = match (&cmd, cwd.as_deref().and_then(non_empty_str)) {
                (Some(c), Some(d)) => Some(format!("{c} (cwd={d})")),
                (Some(c), None) => Some(c.clone()),
                (None, Some(d)) => Some(format!("cwd={d}")),
                (None, None) => None,
            };
            command = cmd;
            (
                "command_execution".to_owned(),
                DeniedToolRequest {
                    kind: "command_approval".to_owned(),
                    title: title_opt.clone(),
                    requested,
                    reason,
                },
            )
        }
        InteractionKind::FileChangeApproval { changes, reason } => {
            for change in &changes {
                push_unique_path(&mut paths_written, &change.path);
                if let Some(mv) = change.move_path.as_deref() {
                    push_unique_path(&mut paths_written, mv);
                }
            }
            let requested = (!paths_written.is_empty()).then(|| paths_written.join(", "));
            (
                "file_change".to_owned(),
                DeniedToolRequest {
                    kind: "file_change_approval".to_owned(),
                    title: title_opt.clone(),
                    requested,
                    reason,
                },
            )
        }
        InteractionKind::PermissionRequest {
            permissions,
            reason,
        } => {
            let requested = (!permissions.is_empty()).then(|| permissions.join(", "));
            (
                "permission_request".to_owned(),
                DeniedToolRequest {
                    kind: "permission_request".to_owned(),
                    title: title_opt.clone(),
                    requested,
                    reason,
                },
            )
        }
        InteractionKind::McpElicitation {
            server_name,
            message,
            ..
        } => {
            mcp_server = non_empty_str(&server_name);
            (
                "mcp_elicitation".to_owned(),
                DeniedToolRequest {
                    kind: "mcp_elicitation".to_owned(),
                    title: title_opt.clone(),
                    requested: non_empty_str(&message),
                    reason: None,
                },
            )
        }
        InteractionKind::UserQuestion { questions } => {
            let labels: Vec<String> = questions
                .iter()
                .map(|q| {
                    if protected || q.is_secret {
                        "[secret prompt]".to_owned()
                    } else {
                        q.header
                            .as_deref()
                            .and_then(non_empty_str)
                            .unwrap_or_else(|| q.question.clone())
                    }
                })
                .collect();
            let requested = (!labels.is_empty()).then(|| labels.join("; "));
            (
                "user_question".to_owned(),
                DeniedToolRequest {
                    kind: "user_question".to_owned(),
                    title: title_opt.clone(),
                    requested,
                    reason: None,
                },
            )
        }
        InteractionKind::Unsupported {
            original_kind: orig,
            reason,
            ..
        } => {
            let tool = non_empty_str(&orig).unwrap_or_else(|| "unsupported".to_owned());
            (
                tool,
                DeniedToolRequest {
                    kind: "unsupported".to_owned(),
                    title: title_opt.clone(),
                    requested: non_empty_str(&orig),
                    reason,
                },
            )
        }
    };

    let summary = title_opt
        .or_else(|| denied.requested.clone())
        .or_else(|| denied.reason.clone());
    let paths = paths_written.clone();

    NewDurableEvent {
        session_id,
        event_type: "tool_activity".to_owned(),
        turn_id: Some(turn_id),
        inline_text: summary.clone(),
        payload: json!({
            "item_id": format!("interaction:{interaction_id}"),
            "tool_name": tool_name,
            "status": ToolActivityStatus::Failed,
            "summary": summary,
            "command": command,
            "exit_status": Value::Null,
            "paths": paths,
            "mcp_server": mcp_server,
            "paths_read": Vec::<String>::new(),
            "paths_written": paths_written,
            "query": Value::Null,
            "urls": Vec::<String>::new(),
            "outcome": ToolActivityOutcome::Denied,
            "timestamp": Value::Null,
            "denied": denied,
        }),
        artifact: None,
        bump_interaction_revision: false,
    }
}

impl Store {
    pub(crate) async fn record_interaction_requested(
        &self,
        session_id: &str,
        request: InteractionRequest,
    ) -> Result<Option<(InteractionRecord, Vec<SessionEvent>)>, CoreError> {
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

            let next_int_rev = rec.snapshot.revision + 1;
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
                        next_int_rev as i64,
                        next_int_rev as i64,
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

            // Predict whether this transaction will also append `activity_status_changed`
            // so `InteractionRecord.session_revision` (persisted row + SSE payload) matches
            // the final transaction revision (`F-PLAN-02`, preserving `interaction_revision <= revision`).
            let will_emit_activity = rec.snapshot.status != SessionStatus::Closed && {
                let (prev, next) = preview_activity_status_tx(tx, &sid, &rec.activity_tracker)?;
                prev != next
            };
            let final_session_rev = if will_emit_activity {
                next_int_rev + 1
            } else {
                next_int_rev
            };
            if final_session_rev != next_int_rev {
                tx.execute(
                    "UPDATE interactions SET session_revision = ?1
                     WHERE session_id = ?2 AND interaction_id = ?3",
                    params![final_session_rev as i64, sid, request.interaction_id],
                )
                .map_err(db_err)?;
            }

            let record = InteractionRecord {
                interaction_id: request.interaction_id.clone(),
                turn_id: request.turn_id.clone(),
                session_generation: rec.snapshot.session_generation,
                interaction_revision: next_int_rev,
                session_revision: final_session_rev,
                kind: request.kind.clone(),
                original_kind: request.original_kind.clone(),
                title: request.title.clone(),
                decisions: request.decisions.clone(),
                protected: request.protected,
                response_schema: request.response_schema.clone(),
                max_response_bytes: request.max_response_bytes,
                status: InteractionStatus::Pending,
            };

            let payload = serde_json::to_value(&record).map_err(ser_err)?;
            let (ev, _, _) = append_event_tx(
                tx,
                max_ret,
                &NewDurableEvent {
                    session_id: sid.clone(),
                    event_type: "interaction_requested".to_owned(),
                    turn_id: Some(request.turn_id.clone()),
                    inline_text: None,
                    payload,
                    artifact: None,
                    bump_interaction_revision: true,
                },
            )?;

            let mut emitted = vec![ev];
            if rec.snapshot.status != SessionStatus::Closed
                && let (_, Some((act_ev, _))) = reconcile_activity_status_tx(
                    tx,
                    max_ret,
                    &sid,
                    &rec.activity_tracker,
                    Some(request.turn_id),
                    "interaction_requested",
                )?
            {
                emitted.push(act_ev);
            }

            Ok(Some((record, emitted)))
        })
        .await
    }

    pub(crate) async fn resolve_interaction_from_driver(
        &self,
        session_id: &str,
        interaction_id: &str,
        turn_id: &str,
        decision_id: Option<String>,
    ) -> Result<Vec<SessionEvent>, CoreError> {
        let sid = session_id.to_owned();
        let iid = interaction_id.to_owned();
        let tid = turn_id.to_owned();
        let max_ret = self.max_retained_events();
        self.with_tx(move |tx| {
            let now = now_rfc3339();
            let current: Option<(String, String, String, String, String, i64)> = tx
                .query_row(
                    "SELECT status, decisions_json, kind_json, original_kind, title, protected
                     FROM interactions WHERE session_id = ?1 AND interaction_id = ?2",
                    params![sid, iid],
                    |r| {
                        Ok((
                            r.get(0)?,
                            r.get(1)?,
                            r.get(2)?,
                            r.get(3)?,
                            r.get(4)?,
                            r.get(5)?,
                        ))
                    },
                )
                .optional()
                .map_err(db_err)?;

            let Some((status_str, decisions_json, kind_json, original_kind, title, protected)) =
                current
            else {
                return Ok(Vec::new());
            };
            if status_str != "pending" {
                return Ok(Vec::new());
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
                    session_id: sid.clone(),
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

            let mut emitted = vec![ev];
            if is_denied == 1 {
                let denied_ev = build_denied_tool_activity(
                    sid.clone(),
                    &iid,
                    tid.clone(),
                    &kind_json,
                    &original_kind,
                    &title,
                    protected != 0,
                );
                let (tool_ev, _, _) = append_event_tx(tx, max_ret, &denied_ev)?;
                emitted.push(tool_ev);
            }

            let sess = load_session_record_tx(tx, &sid)?;
            if sess.snapshot.status != SessionStatus::Closed
                && let (_, Some((act_ev, _))) = reconcile_activity_status_tx(
                    tx,
                    max_ret,
                    &sid,
                    &sess.activity_tracker,
                    Some(tid),
                    "interaction_resolved",
                )?
            {
                emitted.push(act_ev);
            }

            Ok(emitted)
        })
        .await
    }

    /// Read-only validation of an interaction answer BEFORE delivering it to the driver.
    pub(crate) async fn validate_interaction_answer(
        &self,
        session_id: &str,
        interaction_id: &str,
        req: AnswerInteractionRequest,
    ) -> Result<(String, bool), CoreError> {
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
    ) -> Result<(AnswerInteractionResponse, Vec<SessionEvent>), CoreError> {
        let sid = session_id.to_owned();
        let iid = interaction_id.to_owned();
        let max_ret = self.max_retained_events();
        self.with_tx(move |tx| {
            let session = load_session_record_tx(tx, &sid)?;
            type Row = (
                String,
                String,
                Option<String>,
                i64,
                String,
                String,
                String,
                i64,
            );
            let current: Option<Row> = tx
                .query_row(
                    "SELECT status, decisions_json, decision_id, is_denied,
                            kind_json, original_kind, title, protected
                     FROM interactions WHERE session_id = ?1 AND interaction_id = ?2",
                    params![sid, iid],
                    |r| {
                        Ok((
                            r.get(0)?,
                            r.get(1)?,
                            r.get(2)?,
                            r.get(3)?,
                            r.get(4)?,
                            r.get(5)?,
                            r.get(6)?,
                            r.get(7)?,
                        ))
                    },
                )
                .optional()
                .map_err(db_err)?;

            let Some((
                status_str,
                decisions_json,
                existing_decision_id,
                existing_is_denied,
                kind_json,
                original_kind,
                title,
                protected,
            )) = current
            else {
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

                    let (ev, mut final_rev, new_int_rev) = append_event_tx(
                        tx,
                        max_ret,
                        &NewDurableEvent {
                            session_id: sid.clone(),
                            event_type: "interaction_resolved".to_owned(),
                            turn_id: Some(req.turn_id.clone()),
                            inline_text: None,
                            payload: json!({
                                "interaction_id": iid,
                                "decision_id": req.decision_id,
                            }),
                            artifact: None,
                            bump_interaction_revision: true,
                        },
                    )?;

                    let mut emitted = vec![ev];
                    if is_denied == 1 {
                        let denied_ev = build_denied_tool_activity(
                            sid.clone(),
                            &iid,
                            req.turn_id.clone(),
                            &kind_json,
                            &original_kind,
                            &title,
                            protected != 0,
                        );
                        let (tool_ev, tool_rev, _) = append_event_tx(tx, max_ret, &denied_ev)?;
                        final_rev = tool_rev;
                        emitted.push(tool_ev);
                    }

                    if session.snapshot.status != SessionStatus::Closed {
                        let tracker = load_activity_tracker_tx(tx, &sid)?;
                        if let (_, Some((act_ev, act_rev))) = reconcile_activity_status_tx(
                            tx,
                            max_ret,
                            &sid,
                            &tracker,
                            Some(req.turn_id),
                            "interaction_resolved",
                        )? {
                            final_rev = act_rev;
                            emitted.push(act_ev);
                        }
                    }

                    let resp = AnswerInteractionResponse {
                        interaction_id: iid,
                        status: InteractionStatus::Resolved,
                        session_revision: final_rev,
                        interaction_revision: new_int_rev,
                        head_cursor: Cursor(final_rev),
                    };
                    Ok((resp, emitted))
                }
                InteractionStatus::Resolved => {
                    // Driver emitted `InteractionResolved` concurrently while `answer_interaction`
                    // returned Ok(()): record answer_json and denial status if missing without double-emitting.
                    let update_denied = i64::from(
                        existing_decision_id.is_none()
                            && existing_is_denied == 0
                            && is_denied == 1,
                    );
                    tx.execute(
                        "UPDATE interactions
                         SET decision_id = COALESCE(decision_id, ?1),
                             is_denied = CASE WHEN ?2 = 1 THEN 1 ELSE is_denied END,
                             answer_json = COALESCE(answer_json, ?3)
                         WHERE session_id = ?4 AND interaction_id = ?5",
                        params![req.decision_id, update_denied, answer_json, sid, iid],
                    )
                    .map_err(db_err)?;

                    let mut final_rev = session.snapshot.revision;
                    let mut emitted = Vec::new();
                    if update_denied == 1 {
                        let denied_ev = build_denied_tool_activity(
                            sid,
                            &iid,
                            req.turn_id,
                            &kind_json,
                            &original_kind,
                            &title,
                            protected != 0,
                        );
                        let (tool_ev, tool_rev, _) = append_event_tx(tx, max_ret, &denied_ev)?;
                        final_rev = tool_rev;
                        emitted.push(tool_ev);
                    }

                    Ok((
                        AnswerInteractionResponse {
                            interaction_id: iid,
                            status: InteractionStatus::Resolved,
                            session_revision: final_rev,
                            interaction_revision: session.snapshot.interaction_revision,
                            head_cursor: Cursor(final_rev),
                        },
                        emitted,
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
) -> Result<(String, bool), CoreError> {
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

    let row: Option<(String, i64, i64, String, String, Option<i64>)> = tx
        .query_row(
            "SELECT turn_id, session_generation, interaction_revision, status, decisions_json, max_response_bytes
             FROM interactions WHERE session_id = ?1 AND interaction_id = ?2",
            params![sid, iid],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            },
        )
        .optional()
        .map_err(db_err)?;

    let Some((
        stored_turn_id,
        stored_gen,
        stored_interaction_rev,
        status_str,
        decisions_json,
        max_resp,
    )) = row
    else {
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
    if let Some(expected_srev) = req.expected_session_revision {
        let stored_interaction_rev_u64 = u64::try_from(stored_interaction_rev).unwrap_or(0);
        if expected_srev < stored_interaction_rev_u64 || expected_srev > session.snapshot.revision {
            return Err(CoreError::snapshot_conflict(format!(
                "expected_session_revision out of range [{stored_interaction_rev_u64}, {}], got {expected_srev}",
                session.snapshot.revision
            )));
        }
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
    let is_denied = decision_is_denied(&decisions_json, Some(req.decision_id.as_str()));
    let json_text = String::from_utf8(answer_blob)
        .map_err(|_| CoreError::internal("non-utf8 serialized json"))?;
    Ok((json_text, is_denied))
}
