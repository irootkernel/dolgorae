//! Immutable artifact metadata persistence and root-tree scope grants.

use rusqlite::{OptionalExtension, params};

use crate::error::CoreError;
use crate::types::{ArtifactRef, now_rfc3339};

use super::helpers::db_err;
use super::{ArtifactMeta, Store};

impl Store {
    pub(crate) async fn record_artifact(
        &self,
        art: ArtifactRef,
        root_session_id: Option<String>,
        session_id: Option<String>,
    ) -> Result<(), CoreError> {
        self.with_tx(move |tx| {
            let now = now_rfc3339();
            tx.execute(
                "INSERT OR IGNORE INTO artifacts (
                    artifact_id, sha256, media_type, byte_len, root_session_id, created_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    art.artifact_id,
                    art.sha256,
                    art.media_type,
                    art.byte_len as i64,
                    root_session_id,
                    now,
                ],
            )
            .map_err(db_err)?;

            if let Some(root) = root_session_id {
                tx.execute(
                    "INSERT OR IGNORE INTO artifact_scopes (artifact_id, root_session_id)
                     VALUES (?1, ?2)",
                    params![art.artifact_id, root],
                )
                .map_err(db_err)?;
            }
            if let Some(sid) = session_id {
                tx.execute(
                    "INSERT OR IGNORE INTO session_artifacts (session_id, artifact_id)
                     VALUES (?1, ?2)",
                    params![sid, art.artifact_id],
                )
                .map_err(db_err)?;
            }
            Ok(())
        })
        .await
    }

    pub(crate) async fn grant_artifact_scope(
        &self,
        artifact_id: &str,
        root_session_id: &str,
    ) -> Result<(), CoreError> {
        let aid = artifact_id.to_owned();
        let root = root_session_id.to_owned();
        self.call(move |conn| {
            conn.execute(
                "INSERT OR IGNORE INTO artifact_scopes (artifact_id, root_session_id)
                 VALUES (?1, ?2)",
                params![aid, root],
            )
            .map_err(db_err)?;
            Ok(())
        })
        .await
    }

    pub(crate) async fn get_artifact_meta(
        &self,
        artifact_id: &str,
        required_root_session_id: Option<&str>,
    ) -> Result<ArtifactMeta, CoreError> {
        let aid = artifact_id.to_owned();
        let req_root = required_root_session_id.map(str::to_owned);
        self.call(move |conn| {
            let row: Option<(String, String, i64)> = conn
                .query_row(
                    "SELECT sha256, media_type, byte_len FROM artifacts WHERE artifact_id = ?1",
                    params![aid],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()
                .map_err(db_err)?;

            let Some((sha256, media_type, byte_len)) = row else {
                return Err(CoreError::not_found(format!("artifact '{aid}' not found")));
            };

            if let Some(root) = req_root {
                let allowed: Option<i64> = conn
                    .query_row(
                        "SELECT 1 FROM artifact_scopes
                         WHERE artifact_id = ?1 AND root_session_id = ?2",
                        params![aid, root],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(db_err)?;
                if allowed.is_none() {
                    return Err(CoreError::forbidden_scope(format!(
                        "artifact '{aid}' does not belong to actor session tree"
                    )));
                }
            }

            Ok(ArtifactMeta {
                artifact_ref: ArtifactRef {
                    artifact_id: aid,
                    sha256,
                    media_type,
                    byte_len: byte_len as u64,
                },
            })
        })
        .await
    }
}
