//! Scoped actor bearer token minting, constant-time digest verification, and CSPRNG helpers.

use std::fs::File;
use std::io::Read;
use std::path::PathBuf;

use rusqlite::{OptionalExtension, params};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use crate::error::CoreError;
use crate::roles::hex_lower;
use crate::types::{ActorScope, MailboxToolProfile, SessionStatus, now_rfc3339};

use super::Store;
use super::helpers::{db_err, parse_access};
use super::sessions::load_session_record_tx;

impl Store {
    pub(crate) async fn mint_actor_token_for_session(
        &self,
        session_id: &str,
    ) -> Result<Zeroizing<String>, CoreError> {
        let (raw_token, token_hash) = generate_actor_token()?;
        let sid = session_id.to_owned();
        self.with_tx(move |tx| {
            let rec = load_session_record_tx(tx, &sid)?;
            if rec.snapshot.status != SessionStatus::Active {
                return Err(CoreError::snapshot_conflict(
                    "cannot mint actor token for non-active session",
                ));
            }
            tx.execute(
                "INSERT INTO actor_tokens (token_hash, session_id, root_session_id, created_at, revoked_at)
                 VALUES (?1, ?2, ?3, ?4, NULL)",
                params![token_hash, sid, rec.snapshot.root_session_id, now_rfc3339()],
            )
            .map_err(db_err)?;
            Ok(())
        })
        .await?;
        Ok(raw_token)
    }

    pub(crate) async fn verify_actor_token(
        &self,
        raw_token: &str,
    ) -> Result<ActorScope, CoreError> {
        if raw_token.is_empty() {
            return Err(CoreError::unauthorized("missing actor token"));
        }
        let candidate_hash = sha256_hex(raw_token.as_bytes());
        self.call(move |conn| {
            struct TokenRow {
                stored_hash: String,
                session_id: String,
                token_root: String,
                revoked_at: Option<String>,
                session_root: String,
                access_str: String,
                workspace: String,
                status_str: String,
                mailbox_profile_str: String,
            }

            let row: Option<TokenRow> = conn
                .query_row(
                    "SELECT t.token_hash, t.session_id, t.root_session_id, t.revoked_at,
                            s.root_session_id, s.access, s.workspace, s.status,
                            s.mailbox_tool_profile
                     FROM actor_tokens t
                     JOIN sessions s ON s.session_id = t.session_id
                     WHERE t.token_hash = ?1",
                    params![candidate_hash],
                    |r| {
                        Ok(TokenRow {
                            stored_hash: r.get(0)?,
                            session_id: r.get(1)?,
                            token_root: r.get(2)?,
                            revoked_at: r.get(3)?,
                            session_root: r.get(4)?,
                            access_str: r.get(5)?,
                            workspace: r.get(6)?,
                            status_str: r.get(7)?,
                            mailbox_profile_str: r.get(8)?,
                        })
                    },
                )
                .optional()
                .map_err(db_err)?;

            let Some(TokenRow {
                stored_hash,
                session_id,
                token_root,
                revoked_at,
                session_root,
                access_str,
                workspace,
                status_str,
                mailbox_profile_str,
            }) = row
            else {
                return Err(CoreError::unauthorized("invalid actor token"));
            };

            if !constant_time_eq(stored_hash.as_bytes(), candidate_hash.as_bytes()) {
                return Err(CoreError::unauthorized("invalid actor token"));
            }
            if revoked_at.is_some() {
                return Err(CoreError::unauthorized("actor token has been revoked"));
            }
            if token_root != session_root {
                return Err(CoreError::unauthorized(
                    "actor token scope binding mismatch",
                ));
            }
            let status = SessionStatus::parse_str(&status_str)?;
            if status != SessionStatus::Active {
                return Err(CoreError::unauthorized("actor token session is not active"));
            }
            let access = parse_access(&access_str)?;
            let mailbox_tool_profile = MailboxToolProfile::parse_db_str(&mailbox_profile_str)?;
            Ok(ActorScope {
                session_id,
                root_session_id: token_root,
                access,
                workspace: PathBuf::from(workspace),
                mailbox_tool_profile,
            })
        })
        .await
    }
}

pub(crate) fn generate_actor_token() -> Result<(Zeroizing<String>, String), CoreError> {
    let mut raw = Zeroizing::new([0u8; 32]);
    let mut file = File::open("/dev/urandom")
        .map_err(|e| CoreError::internal(format!("failed to open /dev/urandom: {e}")))?;
    file.read_exact(raw.as_mut())
        .map_err(|e| CoreError::internal(format!("failed to read random token bytes: {e}")))?;
    let hex_token = Zeroizing::new(hex_lower(raw.as_ref()));
    let hash = sha256_hex(hex_token.as_bytes());
    Ok((hex_token, hash))
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex_lower(&hasher.finalize())
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}
