//! Durable session event log, replay gap detection, and bounded timeline queries.

use dolgorae_spi::DriverErrorKind;
use rusqlite::{OptionalExtension, Transaction, params};
use serde_json::{Value, json};

use crate::MAX_PAGE_BYTES;
use crate::error::CoreError;
use crate::types::{
    ArtifactRef, Cursor, ReplayResult, SessionEvent, SessionStatus, TimelineItem, TimelinePage,
    is_valid_rfc3339, now_rfc3339,
};

use super::helpers::{db_err, de_err, format_page_token, parse_page_token, ser_err};
use super::sessions::{load_session_record_tx, reconcile_activity_status_tx};
use super::{NewDurableEvent, Store};

impl Store {
    pub(crate) async fn append_durable_event(
        &self,
        event: NewDurableEvent,
    ) -> Result<SessionEvent, CoreError> {
        let max_ret = self.max_retained_events();
        self.with_tx(move |tx| {
            let (ev, _, _) = append_event_tx(tx, max_ret, &event)?;
            Ok(ev)
        })
        .await
    }

    pub(crate) async fn record_session_error(
        &self,
        session_id: &str,
        turn_id: Option<String>,
        message: String,
        will_retry: bool,
        error_kind: DriverErrorKind,
        native_code: Option<String>,
    ) -> Result<Vec<SessionEvent>, CoreError> {
        let sid = session_id.to_owned();
        let max_ret = self.max_retained_events();
        self.with_tx(move |tx| {
            let rec = load_session_record_tx(tx, &sid)?;
            let (ev, _, _) = append_event_tx(
                tx,
                max_ret,
                &NewDurableEvent {
                    session_id: sid.clone(),
                    event_type: "error".to_owned(),
                    turn_id: turn_id.clone(),
                    inline_text: Some(message.clone()),
                    payload: json!({
                        "message": message,
                        "will_retry": will_retry,
                        "error_kind": error_kind,
                        "native_code": native_code,
                    }),
                    artifact: None,
                    bump_interaction_revision: false,
                },
            )?;
            let mut emitted = vec![ev];
            if rec.snapshot.status != SessionStatus::Closed {
                let mut tracker = rec.activity_tracker;
                tracker.on_classified_error(error_kind, will_retry);
                if let (_, Some((act_ev, _))) =
                    reconcile_activity_status_tx(tx, max_ret, &sid, &tracker, turn_id, "error")?
                {
                    emitted.push(act_ev);
                }
            }
            Ok(emitted)
        })
        .await
    }

    pub(crate) async fn replay_events(
        &self,
        session_id: &str,
        after: Cursor,
    ) -> Result<ReplayResult, CoreError> {
        let sid = session_id.to_owned();
        self.with_read_tx(move |tx| {
            let rec = load_session_record_tx(tx, &sid)?;
            let current_rev = rec.snapshot.revision;
            let earliest = rec.earliest_retained_cursor;

            if (earliest > 0 && after.0.saturating_add(1) < earliest) || after.0 > current_rev {
                return Ok(ReplayResult::RefreshRequired {
                    scopes: default_refresh_scopes(),
                });
            }

            let mut stmt = tx
                .prepare(
                    "SELECT cursor, event_type, turn_id, payload_json, created_at
                     FROM session_events
                     WHERE session_id = ?1 AND cursor > ?2
                     ORDER BY cursor ASC",
                )
                .map_err(db_err)?;

            let rows = stmt
                .query_map(params![sid, after.0 as i64], |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, Option<String>>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, String>(4)?,
                    ))
                })
                .map_err(db_err)?;

            let mut events = Vec::new();
            for row in rows {
                let (cursor, event_type, turn_id, payload_json, created_at) =
                    row.map_err(db_err)?;
                let payload: Value = serde_json::from_str(&payload_json).map_err(de_err)?;
                events.push(SessionEvent {
                    cursor: Some(Cursor(cursor as u64)),
                    event_type,
                    turn_id,
                    created_at,
                    payload,
                });
            }
            Ok(ReplayResult::Events(events))
        })
        .await
    }

    pub(crate) async fn list_timeline(
        &self,
        session_id: &str,
        page_token: Option<String>,
        limit: usize,
    ) -> Result<TimelinePage, CoreError> {
        let sid = session_id.to_owned();
        let after_cursor = parse_page_token(page_token.as_deref())?;
        let capped_limit = limit.clamp(1, 500);

        self.with_read_tx(move |tx| {
            let rec = load_session_record_tx(tx, &sid)?;
            let fetch_limit = (capped_limit + 1) as i64;

            let mut stmt = tx
                .prepare(
                    "SELECT cursor, turn_id, event_type, created_at, inline_text,
                            payload_json, artifact_json
                     FROM session_events
                     WHERE session_id = ?1 AND cursor > ?2
                     ORDER BY cursor ASC
                     LIMIT ?3",
                )
                .map_err(db_err)?;

            let rows = stmt
                .query_map(params![sid, after_cursor as i64, fetch_limit], |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, Option<String>>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, Option<String>>(4)?,
                        r.get::<_, String>(5)?,
                        r.get::<_, Option<String>>(6)?,
                    ))
                })
                .map_err(db_err)?;

            let mut items = Vec::new();
            let mut accumulated_bytes = 512usize;
            let mut has_more = false;

            for row in rows {
                let (cursor, turn_id, kind, created_at, inline_text, payload_json, artifact_json) =
                    row.map_err(db_err)?;
                if items.len() >= capped_limit {
                    has_more = true;
                    break;
                }
                let payload: Value = serde_json::from_str(&payload_json).map_err(de_err)?;
                let artifact: Option<ArtifactRef> = artifact_json
                    .map(|s| serde_json::from_str(&s).map_err(de_err))
                    .transpose()?;
                let item = TimelineItem {
                    cursor: Cursor(cursor as u64),
                    turn_id,
                    kind,
                    created_at,
                    inline_text,
                    payload: Some(payload),
                    artifact,
                };
                let item_bytes = serde_json::to_vec(&item).map_err(ser_err)?.len();
                if !items.is_empty() && accumulated_bytes + item_bytes > MAX_PAGE_BYTES {
                    has_more = true;
                    break;
                }
                accumulated_bytes += item_bytes;
                items.push(item);
            }

            let next_page_token = if has_more {
                items.last().map(|it| format_page_token(it.cursor.value()))
            } else {
                None
            };

            Ok(TimelinePage {
                session_id: sid,
                revision: rec.snapshot.revision,
                head_cursor: rec.snapshot.head_cursor,
                highest_cursor: rec.snapshot.head_cursor,
                next_page_token,
                items,
            })
        })
        .await
    }
}

pub(super) fn append_event_tx(
    tx: &Transaction<'_>,
    max_retained_events: u64,
    event: &NewDurableEvent,
) -> Result<(SessionEvent, u64, u64), CoreError> {
    let (rev, int_rev, earliest): (i64, i64, i64) = tx
        .query_row(
            "SELECT revision, interaction_revision, earliest_retained_cursor
             FROM sessions WHERE session_id = ?1",
            params![event.session_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(db_err)?
        .ok_or_else(|| CoreError::not_found(format!("session '{}' not found", event.session_id)))?;

    let new_rev = (rev as u64) + 1;
    let new_int_rev = if event.bump_interaction_revision {
        new_rev
    } else {
        int_rev as u64
    };
    let created_at = now_rfc3339();
    let mut payload = event.payload.clone();
    if event.event_type == "tool_activity"
        && let Some(obj) = payload.as_object_mut()
        && obj
            .get("timestamp")
            .and_then(Value::as_str)
            .is_none_or(|ts| !is_valid_rfc3339(ts))
    {
        obj.insert("timestamp".to_owned(), Value::String(created_at.clone()));
    }
    let payload_json = serde_json::to_string(&payload).map_err(ser_err)?;
    let artifact_json = event
        .artifact
        .as_ref()
        .map(serde_json::to_string)
        .transpose()
        .map_err(ser_err)?;

    tx.execute(
        "INSERT INTO session_events (
            session_id, cursor, event_type, turn_id,
            inline_text, payload_json, artifact_json, created_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![
            event.session_id,
            new_rev as i64,
            event.event_type,
            event.turn_id,
            event.inline_text,
            payload_json,
            artifact_json,
            created_at,
        ],
    )
    .map_err(db_err)?;

    if let Some(ref art) = event.artifact {
        tx.execute(
            "INSERT OR IGNORE INTO session_artifacts (session_id, artifact_id)
             VALUES (?1, ?2)",
            params![event.session_id, art.artifact_id],
        )
        .map_err(db_err)?;
    }

    let mut new_earliest = earliest as u64;
    if new_earliest == 0 {
        new_earliest = new_rev;
    }
    if max_retained_events > 0 && new_rev > max_retained_events {
        let prune_up_to = new_rev - max_retained_events;
        tx.execute(
            "DELETE FROM session_events WHERE session_id = ?1 AND cursor <= ?2",
            params![event.session_id, prune_up_to as i64],
        )
        .map_err(db_err)?;
        new_earliest = new_earliest.max(prune_up_to + 1);
    }

    tx.execute(
        "UPDATE sessions
         SET revision = ?1,
             interaction_revision = ?2,
             earliest_retained_cursor = ?3,
             updated_at = ?4
         WHERE session_id = ?5",
        params![
            new_rev as i64,
            new_int_rev as i64,
            new_earliest as i64,
            created_at,
            event.session_id,
        ],
    )
    .map_err(db_err)?;

    let emitted = SessionEvent {
        cursor: Some(Cursor(new_rev)),
        event_type: event.event_type.clone(),
        turn_id: event.turn_id.clone(),
        created_at,
        payload,
    };
    Ok((emitted, new_rev, new_int_rev))
}

fn default_refresh_scopes() -> Vec<String> {
    vec![
        "session".to_owned(),
        "interaction".to_owned(),
        "timeline".to_owned(),
        "artifacts".to_owned(),
        "mailbox".to_owned(),
    ]
}
