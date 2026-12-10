//! Durable actor mailbox messages and `wait_sessions` settlement queries.

use rusqlite::{OptionalExtension, params};
use serde_json::json;

use crate::MAX_PAGE_BYTES;
use crate::error::CoreError;
use crate::types::{
    ArtifactRef, Cursor, MailboxMessage, MailboxMessageKind, MailboxPage, MailboxSenderKind,
    SessionEvent, now_rfc3339,
};

use super::events::append_event_tx;
use super::helpers::{db_err, de_err, format_page_token, parse_page_token, ser_err};
use super::sessions::load_session_record_tx;
use super::{NewDurableEvent, NewMailboxRow, Store, WaitTargetState};

fn mailbox_count_for_sender_tx(
    tx: &rusqlite::Transaction<'_>,
    session_id: &str,
    sender_kind: MailboxSenderKind,
    from_session_id: Option<&str>,
) -> Result<u64, CoreError> {
    let count: i64 = match sender_kind {
        MailboxSenderKind::Host => tx
            .query_row(
                "SELECT COUNT(*) FROM mailbox_messages
                 WHERE session_id = ?1 AND sender_kind = 'host' AND delivered_in_turn_id IS NULL",
                params![session_id],
                |r| r.get(0),
            )
            .map_err(db_err)?,
        MailboxSenderKind::Self_ | MailboxSenderKind::Actor => match from_session_id {
            Some(sender_id) => tx
                .query_row(
                    "SELECT COUNT(*) FROM mailbox_messages
                     WHERE session_id = ?1 AND sender_kind != 'host' AND from_session_id = ?2",
                    params![session_id, sender_id],
                    |r| r.get(0),
                )
                .map_err(db_err)?,
            None => tx
                .query_row(
                    "SELECT COUNT(*) FROM mailbox_messages
                     WHERE session_id = ?1 AND sender_kind != 'host' AND from_session_id IS NULL",
                    params![session_id],
                    |r| r.get(0),
                )
                .map_err(db_err)?,
        },
    };
    Ok(count.max(0) as u64)
}

impl Store {
    pub(crate) async fn mailbox_message_count(
        &self,
        session_id: &str,
        sender_kind: MailboxSenderKind,
        from_session_id: Option<&str>,
    ) -> Result<u64, CoreError> {
        let sid = session_id.to_owned();
        let from_sid = from_session_id.map(str::to_owned);
        self.with_read_tx(move |tx| {
            mailbox_count_for_sender_tx(tx, &sid, sender_kind, from_sid.as_deref())
        })
        .await
    }

    pub(crate) async fn post_mailbox_message(
        &self,
        row: NewMailboxRow,
        max_messages_per_session: u64,
    ) -> Result<(MailboxMessage, SessionEvent), CoreError> {
        let max_ret = self.max_retained_events();
        self.with_tx(move |tx| {
            let target = load_session_record_tx(tx, &row.session_id)?;
            let actual = mailbox_count_for_sender_tx(
                tx,
                &row.session_id,
                row.sender_kind,
                row.from_session_id.as_deref(),
            )?;
            if actual >= max_messages_per_session {
                return Err(CoreError::payload_too_large(format!(
                    "session '{}' mailbox reached maximum message limit ({max_messages_per_session})",
                    row.session_id
                ))
                .with_details(json!({
                    "limit_kind": "mailbox_message_count",
                    "limit": max_messages_per_session,
                    "actual": actual,
                })));
            }

            let now = now_rfc3339();
            let artifact_json = row
                .artifact
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(ser_err)?;
            let artifact_ids_json = serde_json::to_string(&row.artifact_ids).map_err(ser_err)?;

            let (ev, new_rev, _) = append_event_tx(
                tx,
                max_ret,
                &NewDurableEvent {
                    session_id: row.session_id.clone(),
                    event_type: "mailbox_received".to_owned(),
                    turn_id: None,
                    inline_text: row.inline_body.clone(),
                    payload: json!({
                        "message_id": row.message_id,
                        "from_session_id": row.from_session_id,
                        "kind": row.kind,
                        "sender_kind": row.sender_kind,
                        "subject": row.subject,
                        "artifact_ids": row.artifact_ids,
                    }),
                    artifact: row.artifact.clone(),
                    bump_interaction_revision: false,
                },
            )?;

            tx.execute(
                "INSERT INTO mailbox_messages (
                    message_id, session_id, cursor, from_session_id, kind, sender_kind, subject,
                    inline_body, artifact_json, artifact_ids_json, delivered_in_turn_id, created_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, NULL, ?11)",
                params![
                    row.message_id,
                    row.session_id,
                    new_rev as i64,
                    row.from_session_id,
                    row.kind.as_str(),
                    row.sender_kind.as_str(),
                    row.subject,
                    row.inline_body,
                    artifact_json,
                    artifact_ids_json,
                    now,
                ],
            )
            .map_err(db_err)?;

            if let Some(ref art) = row.artifact {
                tx.execute(
                    "INSERT OR IGNORE INTO session_artifacts (session_id, artifact_id)
                     VALUES (?1, ?2)",
                    params![row.session_id, art.artifact_id],
                )
                .map_err(db_err)?;
            }
            for aid in &row.artifact_ids {
                if row.sender_kind == MailboxSenderKind::Host {
                    tx.execute(
                        "INSERT OR IGNORE INTO artifact_scopes (artifact_id, root_session_id)
                         VALUES (?1, ?2)",
                        params![aid, target.snapshot.root_session_id],
                    )
                    .map_err(db_err)?;
                }
                tx.execute(
                    "INSERT OR IGNORE INTO session_artifacts (session_id, artifact_id)
                     VALUES (?1, ?2)",
                    params![row.session_id, aid],
                )
                .map_err(db_err)?;
            }

            let msg = MailboxMessage {
                message_id: row.message_id,
                cursor: Cursor(new_rev),
                session_id: row.session_id,
                from_session_id: row.from_session_id,
                kind: row.kind,
                sender_kind: row.sender_kind,
                subject: row.subject,
                inline_body: row.inline_body,
                artifact: row.artifact,
                delivered_in_turn_id: None,
                created_at: now,
            };
            Ok((msg, ev))
        })
        .await
    }

    pub(crate) async fn list_mailbox_messages(
        &self,
        session_id: &str,
        page_token: Option<String>,
        limit: usize,
    ) -> Result<MailboxPage, CoreError> {
        let sid = session_id.to_owned();
        let after_cursor = parse_page_token(page_token.as_deref())?;
        let capped_limit = limit.clamp(1, 500);

        self.with_read_tx(move |tx| {
            let _ = load_session_record_tx(tx, &sid)?;

            let highest: i64 = tx
                .query_row(
                    "SELECT COALESCE(MAX(cursor), 0) FROM mailbox_messages WHERE session_id = ?1",
                    params![sid],
                    |r| r.get(0),
                )
                .map_err(db_err)?;

            let fetch_limit = (capped_limit + 1) as i64;
            let mut stmt = tx
                .prepare(
                    "SELECT message_id, cursor, from_session_id, kind, sender_kind, subject,
                            inline_body, artifact_json, delivered_in_turn_id, created_at
                     FROM mailbox_messages
                     WHERE session_id = ?1 AND cursor > ?2
                     ORDER BY cursor ASC
                     LIMIT ?3",
                )
                .map_err(db_err)?;

            let rows = stmt
                .query_map(params![sid, after_cursor as i64, fetch_limit], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, Option<String>>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, String>(4)?,
                        r.get::<_, Option<String>>(5)?,
                        r.get::<_, Option<String>>(6)?,
                        r.get::<_, Option<String>>(7)?,
                        r.get::<_, Option<String>>(8)?,
                        r.get::<_, String>(9)?,
                    ))
                })
                .map_err(db_err)?;

            let mut messages = Vec::new();
            let mut accumulated_bytes = 512usize;
            let mut has_more = false;

            for row in rows {
                let (
                    message_id,
                    cursor,
                    from_session_id,
                    kind_str,
                    sender_kind_str,
                    subject,
                    inline_body,
                    artifact_json,
                    delivered_in_turn_id,
                    created_at,
                ) = row.map_err(db_err)?;

                if messages.len() >= capped_limit {
                    has_more = true;
                    break;
                }
                let artifact: Option<ArtifactRef> = artifact_json
                    .map(|s| serde_json::from_str(&s).map_err(de_err))
                    .transpose()?;
                let msg = MailboxMessage {
                    message_id,
                    cursor: Cursor(cursor as u64),
                    session_id: sid.clone(),
                    from_session_id,
                    kind: MailboxMessageKind::parse_db_str(&kind_str)?,
                    sender_kind: MailboxSenderKind::parse_db_str(&sender_kind_str)?,
                    subject,
                    inline_body,
                    artifact,
                    delivered_in_turn_id,
                    created_at,
                };
                let msg_bytes = serde_json::to_vec(&msg).map_err(ser_err)?.len();
                if !messages.is_empty() && accumulated_bytes + msg_bytes > MAX_PAGE_BYTES {
                    has_more = true;
                    break;
                }
                accumulated_bytes += msg_bytes;
                messages.push(msg);
            }

            let next_page_token = if has_more {
                messages.last().map(|m| format_page_token(m.cursor.value()))
            } else {
                None
            };

            Ok(MailboxPage {
                highest_cursor: Cursor(highest as u64),
                next_page_token,
                messages,
            })
        })
        .await
    }

    pub(crate) async fn get_waiter_mailbox_cursor(
        &self,
        waiter_session_id: &str,
    ) -> Result<u64, CoreError> {
        let sid = waiter_session_id.to_owned();
        self.call(move |conn| {
            let max_cursor: i64 = conn
                .query_row(
                    "SELECT COALESCE(MAX(cursor), 0) FROM mailbox_messages WHERE session_id = ?1",
                    params![sid],
                    |r| r.get(0),
                )
                .map_err(db_err)?;
            Ok(max_cursor as u64)
        })
        .await
    }

    pub(crate) async fn get_wait_target_states(
        &self,
        session_ids: Vec<String>,
        waiter_and_baseline: Option<(String, u64)>,
    ) -> Result<Vec<WaitTargetState>, CoreError> {
        self.with_read_tx(move |tx| {
            let mut out = Vec::with_capacity(session_ids.len());
            for sid in session_ids {
                let rec = load_session_record_tx(tx, &sid)?;
                let completed: i64 = tx
                    .query_row(
                        "SELECT COUNT(*) FROM turns WHERE session_id = ?1 AND status NOT IN ('running', 'reserved')",
                        params![sid],
                        |r| r.get(0),
                    )
                    .map_err(db_err)?;
                let has_new_mailbox_for_waiter = match &waiter_and_baseline {
                    Some((waiter_sid, baseline)) => tx
                        .query_row(
                            "SELECT 1 FROM mailbox_messages
                             WHERE session_id = ?1 AND from_session_id = ?2 AND cursor > ?3
                             LIMIT 1",
                            params![waiter_sid, sid, *baseline as i64],
                            |r| r.get::<_, i64>(0),
                        )
                        .optional()
                        .map_err(db_err)?
                        .is_some(),
                    None => false,
                };
                out.push(WaitTargetState {
                    snapshot: rec.snapshot,
                    completed_turn_count: completed as u64,
                    has_new_mailbox_for_waiter,
                });
            }
            Ok(out)
        })
        .await
    }
}
