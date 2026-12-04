//! Workspace single-writer lease conflict checks, acquisition, transfer, and release.

use rusqlite::{OptionalExtension, params};

use crate::error::CoreError;
use crate::types::{SessionStatus, WriterLease, now_rfc3339};

use super::Store;
use super::helpers::db_err;
use super::sessions::load_session_record_tx;

impl Store {
    pub(crate) async fn check_writer_lease_conflict(
        &self,
        workspace: &str,
        candidate_session_id: Option<&str>,
    ) -> Result<(), CoreError> {
        let ws = workspace.to_owned();
        let cand = candidate_session_id.map(str::to_owned);
        self.call(move |conn| {
            let holder: Option<String> = conn
                .query_row(
                    "SELECT holder_session_id FROM writer_leases WHERE workspace = ?1",
                    params![ws],
                    |r| r.get(0),
                )
                .optional()
                .map_err(db_err)?;

            if let Some(holder_id) = holder
                && cand.as_deref() != Some(holder_id.as_str())
            {
                return Err(CoreError::snapshot_conflict(format!(
                    "workspace '{ws}' writer lease is currently held by session '{holder_id}'"
                )));
            }
            Ok(())
        })
        .await
    }

    pub(crate) async fn acquire_writer_lease(
        &self,
        workspace: &str,
        session_id: &str,
    ) -> Result<WriterLease, CoreError> {
        let ws = workspace.to_owned();
        let sid = session_id.to_owned();
        self.with_tx(move |tx| {
            let rec = load_session_record_tx(tx, &sid)?;
            if matches!(
                rec.snapshot.status,
                SessionStatus::Closed | SessionStatus::Failed
            ) {
                return Err(CoreError::snapshot_conflict(
                    "closed or failed session cannot acquire a writer lease",
                ));
            }
            let existing: Option<(String, String)> = tx
                .query_row(
                    "SELECT holder_session_id, acquired_at FROM writer_leases WHERE workspace = ?1",
                    params![ws],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()
                .map_err(db_err)?;

            if let Some((holder, acquired_at)) = existing {
                if holder == sid {
                    return Ok(WriterLease {
                        workspace: ws,
                        holder_session_id: holder,
                        acquired_at,
                    });
                }
                return Err(CoreError::snapshot_conflict(format!(
                    "workspace '{ws}' writer lease is already held by session '{holder}'"
                )));
            }

            let now = now_rfc3339();
            tx.execute(
                "INSERT INTO writer_leases (workspace, holder_session_id, acquired_at)
                 VALUES (?1, ?2, ?3)",
                params![ws, sid, now],
            )
            .map_err(db_err)?;
            Ok(WriterLease {
                workspace: ws,
                holder_session_id: sid,
                acquired_at: now,
            })
        })
        .await
    }

    pub(crate) async fn transfer_writer_lease(
        &self,
        workspace: &str,
        from_session_id: &str,
        to_session_id: &str,
    ) -> Result<WriterLease, CoreError> {
        let ws = workspace.to_owned();
        let from_sid = from_session_id.to_owned();
        let to_sid = to_session_id.to_owned();
        self.with_tx(move |tx| {
            let target = load_session_record_tx(tx, &to_sid)?;
            if matches!(
                target.snapshot.status,
                SessionStatus::Closed | SessionStatus::Failed
            ) {
                return Err(CoreError::snapshot_conflict(
                    "cannot transfer writer lease to a closed or failed session",
                ));
            }

            let holder: Option<String> = tx
                .query_row(
                    "SELECT holder_session_id FROM writer_leases WHERE workspace = ?1",
                    params![ws],
                    |r| r.get(0),
                )
                .optional()
                .map_err(db_err)?;

            match holder {
                Some(h) if h == from_sid => {
                    let now = now_rfc3339();
                    tx.execute(
                        "UPDATE writer_leases SET holder_session_id = ?1, acquired_at = ?2
                         WHERE workspace = ?3",
                        params![to_sid, now, ws],
                    )
                    .map_err(db_err)?;
                    Ok(WriterLease {
                        workspace: ws,
                        holder_session_id: to_sid,
                        acquired_at: now,
                    })
                }
                Some(other) => Err(CoreError::snapshot_conflict(format!(
                    "workspace '{ws}' writer lease is held by '{other}', not '{from_sid}'"
                ))),
                None => Err(CoreError::snapshot_conflict(format!(
                    "workspace '{ws}' has no active writer lease to transfer"
                ))),
            }
        })
        .await
    }

    pub(crate) async fn release_writer_lease(
        &self,
        workspace: &str,
        session_id: &str,
    ) -> Result<bool, CoreError> {
        let ws = workspace.to_owned();
        let sid = session_id.to_owned();
        self.with_tx(move |tx| {
            let holder: Option<String> = tx
                .query_row(
                    "SELECT holder_session_id FROM writer_leases WHERE workspace = ?1",
                    params![ws],
                    |r| r.get(0),
                )
                .optional()
                .map_err(db_err)?;

            match holder {
                Some(h) if h == sid => {
                    tx.execute(
                        "DELETE FROM writer_leases WHERE workspace = ?1",
                        params![ws],
                    )
                    .map_err(db_err)?;
                    Ok(true)
                }
                Some(other) => Err(CoreError::snapshot_conflict(format!(
                    "workspace '{ws}' writer lease is held by '{other}', not '{sid}'"
                ))),
                None => Ok(false),
            }
        })
        .await
    }
}
