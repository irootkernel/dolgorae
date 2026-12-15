//! Durable session lifecycle, startup recovery, graceful detach, and resume rollback.

use dolgorae_spi::{
    ApprovalBehaviorValue, DriverErrorKind, EffectiveSetting, EffectiveSettings, ExitProof,
    OutputSchemaReport, SessionConstraints, TurnTerminalStatus,
};
use rusqlite::{OptionalExtension, Transaction, params};
use serde_json::json;

use crate::activity::{
    ActivityStatus, ActivityTracker, blocked_kind_for_interaction_json, derive_activity_status,
};
use crate::error::CoreError;
use crate::types::{
    Cursor, MailboxToolProfile, PurgeSessionResponse, SessionEffectiveSettings, SessionEvent,
    SessionFilter, SessionPolicy, SessionSnapshot, SessionStatus, now_rfc3339,
};

use super::events::append_event_tx;
use super::helpers::{
    access_to_str, approval_to_str, db_err, de_err, parse_access, parse_approval, ser_err,
};
use super::interactions::expire_pending_interactions_tx;
use super::{NewDurableEvent, NewSessionRow, ResumeSessionUpdate, SessionRecord, Store};

impl Store {
    /// Runs daemon startup crash recovery: transitions previously active
    /// sessions to `idle`, marks in-flight turns `interrupted_unknown`, expires
    /// pending interactions (emitting durable `interaction_expired` events),
    /// bumps `session_generation`, revokes active actor tokens, releases stale
    /// writer leases, and appends `session_recovered`.
    pub async fn recover_on_startup(&self) -> Result<u64, CoreError> {
        let max_ret = self.max_retained_events();
        self.with_tx(move |tx| {
            let now = now_rfc3339();

            let active_ids: Vec<String> = {
                let mut stmt = tx
                    .prepare("SELECT session_id FROM sessions WHERE status = 'active'")
                    .map_err(db_err)?;
                let rows = stmt
                    .query_map([], |r| r.get::<_, String>(0))
                    .map_err(db_err)?;
                rows.collect::<Result<Vec<_>, _>>().map_err(db_err)?
            };

            let mut recovered = 0u64;
            for sid in &active_ids {
                let _ = detach_active_session_tx(
                    tx,
                    max_ret,
                    sid,
                    &now,
                    "daemon_startup_recovery",
                    None,
                )?;
                recovered += 1;
            }

            // Revoke any tokens or leases belonging to non-active sessions.
            tx.execute(
                "UPDATE actor_tokens SET revoked_at = ?1
                 WHERE revoked_at IS NULL
                   AND session_id IN (SELECT session_id FROM sessions WHERE status != 'active')",
                params![now],
            )
            .map_err(db_err)?;
            tx.execute(
                "DELETE FROM writer_leases
                 WHERE holder_session_id IN (
                     SELECT session_id FROM sessions WHERE status IN ('closed', 'failed')
                 )",
                [],
            )
            .map_err(db_err)?;

            Ok(recovered)
        })
        .await
    }

    pub(crate) async fn insert_session(
        &self,
        row: NewSessionRow,
    ) -> Result<(SessionSnapshot, SessionEvent), CoreError> {
        let max_ret = self.max_retained_events();
        self.with_tx(move |tx| {
            let now = now_rfc3339();
            let output_schema_json = row
                .output_schema
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(ser_err)?;
            let constraints_json = serde_json::to_string(&row.constraints).map_err(ser_err)?;
            let effective_settings_json =
                serde_json::to_string(&row.effective_settings).map_err(ser_err)?;

            tx.execute(
                "INSERT INTO sessions (
                    session_id, root_session_id, parent_session_id, depth,
                    max_delegation_depth, allow_actor_collaboration, allow_delegation,
                    mailbox_tool_profile,
                    role, instruction_name, role_snapshot_sha256, role_instructions,
                    driver, provider_session_id, model, effort, workspace,
                    status, access, approval_policy, output_schema_json,
                    constraints_json, effective_settings_json,
                    session_generation, revision, interaction_revision,
                    earliest_retained_cursor, active_turn_id, created_at, updated_at
                 ) VALUES (
                    ?1, ?2, ?3, ?4,
                    ?5, ?6, ?7,
                    ?8,
                    ?9, ?10, ?11, ?12,
                    ?13, ?14, ?15, ?16, ?17,
                    'active', ?18, ?19, ?20,
                    ?21, ?22,
                    1, 0, 0,
                    0, NULL, ?23, ?23
                 )",
                params![
                    row.session_id,
                    row.root_session_id,
                    row.parent_session_id,
                    i64::from(row.depth),
                    i64::from(row.policy.max_delegation_depth),
                    if row.policy.allow_actor_collaboration {
                        1i64
                    } else {
                        0i64
                    },
                    if row.allow_delegation { 1i64 } else { 0i64 },
                    row.mailbox_tool_profile.as_str(),
                    row.role,
                    row.instruction_name,
                    row.role_snapshot_sha256,
                    row.role_instructions,
                    row.driver,
                    row.provider_session_id,
                    row.model,
                    row.effort,
                    row.workspace,
                    access_to_str(row.access),
                    approval_to_str(row.approval_policy),
                    output_schema_json,
                    constraints_json,
                    effective_settings_json,
                    now,
                ],
            )
            .map_err(db_err)?;

            if let Some(ref hash) = row.actor_token_hash {
                tx.execute(
                    "INSERT INTO actor_tokens (token_hash, session_id, root_session_id, created_at, revoked_at)
                     VALUES (?1, ?2, ?3, ?4, NULL)",
                    params![hash, row.session_id, row.root_session_id, now],
                )
                .map_err(db_err)?;
            }

            for (pos, ctx_ref) in row.context_refs.iter().enumerate() {
                tx.execute(
                    "INSERT INTO session_context_refs (session_id, position, context_ref)
                     VALUES (?1, ?2, ?3)",
                    params![row.session_id, pos as i64, ctx_ref],
                )
                .map_err(db_err)?;
            }

            let (ev, _, _) = append_event_tx(
                tx,
                max_ret,
                &NewDurableEvent {
                    session_id: row.session_id.clone(),
                    event_type: "session_created".to_owned(),
                    turn_id: None,
                    inline_text: None,
                    payload: json!({
                        "session_id": row.session_id,
                        "root_session_id": row.root_session_id,
                        "parent_session_id": row.parent_session_id,
                        "driver": row.driver,
                        "role": row.role,
                        "workspace": row.workspace,
                    }),
                    artifact: None,
                    bump_interaction_revision: false,
                },
            )?;

            let snap = load_session_record_tx(tx, &row.session_id)?.snapshot;
            Ok((snap, ev))
        })
        .await
    }

    pub(crate) async fn get_session_record(
        &self,
        session_id: &str,
    ) -> Result<SessionRecord, CoreError> {
        let sid = session_id.to_owned();
        self.with_read_tx(move |tx| load_session_record_tx(tx, &sid))
            .await
    }

    pub(crate) async fn list_sessions(
        &self,
        filter: SessionFilter,
    ) -> Result<Vec<SessionSnapshot>, CoreError> {
        self.with_read_tx(move |tx| {
            let mut sql = if filter.context_ref.is_some() {
                String::from(
                    "SELECT s.session_id FROM sessions s \
                     INNER JOIN session_context_refs r ON r.session_id = s.session_id \
                     WHERE r.context_ref = ?",
                )
            } else {
                String::from("SELECT s.session_id FROM sessions s WHERE 1=1")
            };
            let mut args: Vec<String> = Vec::new();
            if let Some(context_ref) = filter.context_ref {
                args.push(context_ref);
            }
            if let Some(parent) = filter.parent_session_id {
                sql.push_str(" AND s.parent_session_id = ?");
                args.push(parent);
            }
            if let Some(root) = filter.root_session_id {
                sql.push_str(" AND s.root_session_id = ?");
                args.push(root);
            }
            if let Some(status) = filter.status {
                sql.push_str(" AND s.status = ?");
                args.push(status.as_str().to_owned());
            }
            if let Some(workspace) = filter.workspace {
                sql.push_str(" AND s.workspace = ?");
                args.push(workspace);
            }
            sql.push_str(" ORDER BY s.created_at ASC, s.session_id ASC");

            let ids: Vec<String> = {
                let mut stmt = tx.prepare(&sql).map_err(db_err)?;
                let rows = stmt
                    .query_map(rusqlite::params_from_iter(args.iter()), |r| {
                        r.get::<_, String>(0)
                    })
                    .map_err(db_err)?;
                rows.collect::<Result<Vec<_>, _>>().map_err(db_err)?
            };

            let mut out = Vec::with_capacity(ids.len());
            for id in ids {
                out.push(load_session_record_tx(tx, &id)?.snapshot);
            }
            Ok(out)
        })
        .await
    }

    pub(crate) async fn get_ancestors(
        &self,
        start_session_id: &str,
    ) -> Result<Vec<SessionSnapshot>, CoreError> {
        let mut cursor_id = Some(start_session_id.to_owned());
        self.with_read_tx(move |tx| {
            let mut chain = Vec::new();
            let mut visited = std::collections::HashSet::new();
            while let Some(id) = cursor_id.take() {
                if !visited.insert(id.clone()) {
                    break;
                }
                let rec = load_session_record_tx(tx, &id)?;
                cursor_id = rec.snapshot.parent_session_id.clone();
                chain.push(rec.snapshot);
            }
            Ok(chain)
        })
        .await
    }

    pub(crate) async fn update_session_resumed(
        &self,
        upd: ResumeSessionUpdate,
    ) -> Result<(SessionSnapshot, Vec<SessionEvent>), CoreError> {
        let max_ret = self.max_retained_events();
        self.with_tx(move |tx| {
            let now = now_rfc3339();
            let current = load_session_record_tx(tx, &upd.session_id)?;
            if current.snapshot.status == SessionStatus::Closed {
                return Err(CoreError::snapshot_conflict(
                    "cannot resume a closed session",
                ));
            }

            tx.execute(
                "UPDATE turns SET status = 'interrupted', completed_at = ?1
                 WHERE session_id = ?2 AND status IN ('reserved', 'running')",
                params![now, upd.session_id],
            )
            .map_err(db_err)?;

            let mut events = expire_pending_interactions_tx(
                tx,
                max_ret,
                &upd.session_id,
                &now,
                "session_resumed",
            )?;

            let effective_settings_json =
                serde_json::to_string(&upd.effective_settings).map_err(ser_err)?;
            tx.execute(
                "UPDATE sessions
                 SET provider_session_id = ?1,
                     model = ?2,
                     effort = ?3,
                     access = ?4,
                     approval_policy = ?5,
                     effective_settings_json = ?6,
                     exit_proof_json = NULL,
                     status = 'active',
                     active_turn_id = NULL,
                     session_generation = session_generation + 1,
                     updated_at = ?7
                 WHERE session_id = ?8",
                params![
                    upd.provider_session_id,
                    upd.model,
                    upd.effort,
                    access_to_str(upd.access),
                    approval_to_str(upd.approval_policy),
                    effective_settings_json,
                    now,
                    upd.session_id,
                ],
            )
            .map_err(db_err)?;

            tx.execute(
                "UPDATE actor_tokens SET revoked_at = ?1
                 WHERE session_id = ?2 AND revoked_at IS NULL",
                params![now, upd.session_id],
            )
            .map_err(db_err)?;

            if let Some(ref hash) = upd.new_actor_token_hash {
                tx.execute(
                    "INSERT INTO actor_tokens (token_hash, session_id, root_session_id, created_at, revoked_at)
                     VALUES (?1, ?2, ?3, ?4, NULL)",
                    params![hash, upd.session_id, current.snapshot.root_session_id, now],
                )
                .map_err(db_err)?;
            }

            let mut tracker = current.activity_tracker;
            tracker.on_session_resumed();
            let new_gen = current.snapshot.session_generation + 1;
            let (ev, _, _) = append_event_tx(
                tx,
                max_ret,
                &NewDurableEvent {
                    session_id: upd.session_id.clone(),
                    event_type: "session_resumed".to_owned(),
                    turn_id: None,
                    inline_text: None,
                    payload: json!({
                        "session_id": upd.session_id,
                        "session_generation": new_gen,
                    }),
                    artifact: None,
                    bump_interaction_revision: false,
                },
            )?;
            events.push(ev);
            if let (_, Some((act_ev, _))) = reconcile_activity_status_tx(
                tx,
                max_ret,
                &upd.session_id,
                &tracker,
                None,
                "session_resumed",
            )? {
                events.push(act_ev);
            }

            let snap = load_session_record_tx(tx, &upd.session_id)?.snapshot;
            Ok((snap, events))
        })
        .await
    }

    pub(crate) async fn update_session_effective_settings(
        &self,
        session_id: &str,
        session_generation: u64,
        latest: &EffectiveSettings,
    ) -> Result<(), CoreError> {
        use dolgorae_spi::{AuthMode, SettingEvidence};
        let sid = session_id.to_owned();
        let latest = latest.clone();
        let gen_i64 = session_generation as i64;
        self.with_tx(move |tx| {
            let existing: Option<String> = tx
                .query_row(
                    "SELECT effective_settings_json
                     FROM sessions
                     WHERE session_id = ?1 AND session_generation = ?2",
                    params![sid, gen_i64],
                    |row| row.get(0),
                )
                .optional()
                .map_err(db_err)?;
            let Some(existing_json) = existing else {
                return Ok(());
            };
            let mut merged: SessionEffectiveSettings =
                serde_json::from_str(&existing_json).map_err(ser_err)?;
            if latest.auth_mode.value == AuthMode::UsageBilled
                || latest.auth_mode.evidence != SettingEvidence::Unverified
            {
                merged.driver.auth_mode = latest.auth_mode;
            }
            if latest.model.evidence == SettingEvidence::ProviderReported
                && latest.model.value.is_some()
            {
                merged.driver.model = latest.model.clone();
            }
            if let (Some(dst), Some(src)) = (
                merged.driver.approval_behavior.value.as_mut(),
                latest.approval_behavior.value.as_ref(),
            ) && src.provider_policy.is_some()
            {
                dst.provider_policy = src.provider_policy.clone();
            }
            if let (Some(dst), Some(src)) = (
                merged.driver.mcp_servers.value.as_mut(),
                latest.mcp_servers.value.as_ref(),
            ) {
                for d in dst.iter_mut() {
                    if let Some(s) = src.iter().find(|s| s.name == d.name && s.tool_count > 0) {
                        d.tool_count = s.tool_count;
                    }
                }
            }
            if latest.web_search.evidence == SettingEvidence::Unverified
                && latest.web_search.value == Some(true)
                && merged.driver.web_search.value == Some(false)
            {
                merged.driver.web_search = latest.web_search.clone();
            }
            if latest.tool_surface.evidence == SettingEvidence::Unverified
                && merged.driver.tool_surface.evidence != SettingEvidence::Unverified
                && latest.tool_surface.value.is_some()
            {
                merged.driver.tool_surface.evidence = SettingEvidence::Unverified;
            }
            if latest.write_scope.evidence == SettingEvidence::Unverified
                && merged.driver.write_scope.evidence != SettingEvidence::Unverified
                && latest.write_scope.value.is_some()
            {
                merged.driver.write_scope.evidence = SettingEvidence::Unverified;
            }
            if latest.read_scope.evidence == SettingEvidence::Unverified
                && merged.driver.read_scope.evidence != SettingEvidence::Unverified
                && latest.read_scope.value.is_some()
            {
                merged.driver.read_scope.evidence = SettingEvidence::Unverified;
            }
            if latest.network_access.evidence == SettingEvidence::Unverified
                && merged.driver.network_access.evidence != SettingEvidence::Unverified
                && latest.network_access.value.is_some()
            {
                merged.driver.network_access.evidence = SettingEvidence::Unverified;
            }
            if latest.read_roots.evidence == SettingEvidence::Unverified
                && merged.driver.read_roots.evidence != SettingEvidence::Unverified
                && latest.read_roots.value.is_some()
            {
                merged.driver.read_roots.evidence = SettingEvidence::Unverified;
            }
            if latest.config_isolation.group_1.evidence == SettingEvidence::Unverified
                && merged.driver.config_isolation.group_1.evidence != SettingEvidence::Unverified
                && latest.config_isolation.group_1.value.is_some()
            {
                merged.driver.config_isolation.group_1 = latest.config_isolation.group_1.clone();
            }
            let effective_settings_json = serde_json::to_string(&merged).map_err(ser_err)?;
            let now = now_rfc3339();
            tx.execute(
                "UPDATE sessions
                 SET effective_settings_json = ?1,
                     updated_at = ?2
                 WHERE session_id = ?3 AND session_generation = ?4",
                params![effective_settings_json, now, sid, gen_i64],
            )
            .map_err(db_err)?;
            Ok(())
        })
        .await
    }

    pub(crate) async fn close_or_fail_session(
        &self,
        session_id: &str,
        target_status: SessionStatus,
        reason: Option<String>,
        exit_proof: Option<ExitProof>,
        expected_generation: Option<u64>,
    ) -> Result<(SessionSnapshot, Vec<SessionEvent>), CoreError> {
        let sid = session_id.to_owned();
        let max_ret = self.max_retained_events();
        self.with_tx(move |tx| {
            let now = now_rfc3339();
            let current = load_session_record_tx(tx, &sid)?;
            if matches!(
                current.snapshot.status,
                SessionStatus::Closed | SessionStatus::Failed
            ) || expected_generation
                .is_some_and(|exp| current.snapshot.session_generation != exp)
            {
                return Ok((current.snapshot, Vec::new()));
            }

            let events = finalize_closed_or_failed_tx(
                tx,
                max_ret,
                &sid,
                &now,
                target_status,
                reason,
                exit_proof,
            )?;
            let snap = load_session_record_tx(tx, &sid)?.snapshot;
            Ok((snap, events))
        })
        .await
    }

    /// Permanently deletes a closed or failed session's durable records, events,
    /// turns, interactions, mailbox messages, and unshared artifact metadata,
    /// returning the confirmation payload plus SHA-256 digests of blobs that are
    /// no longer referenced by any remaining `artifacts` row.
    pub(crate) async fn purge_session(
        &self,
        session_id: &str,
    ) -> Result<(PurgeSessionResponse, Vec<String>), CoreError> {
        let sid = session_id.to_owned();
        self.with_tx(move |tx| {
            let rec = load_session_record_tx(tx, &sid)?;
            if !matches!(
                rec.snapshot.status,
                SessionStatus::Closed | SessionStatus::Failed
            ) {
                return Err(CoreError::snapshot_conflict(format!(
                    "cannot purge session '{sid}' while status is '{}' (must be closed or failed)",
                    rec.snapshot.status.as_str()
                )));
            }

            let has_child: Option<i64> = tx
                .query_row(
                    "SELECT 1 FROM sessions WHERE parent_session_id = ?1 LIMIT 1",
                    params![sid],
                    |r| r.get(0),
                )
                .optional()
                .map_err(db_err)?;
            if has_child.is_some() {
                return Err(CoreError::snapshot_conflict(format!(
                    "cannot purge session '{sid}' while child sessions remain unpurged"
                )));
            }

            let deleted_events: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM session_events WHERE session_id = ?1",
                    params![sid],
                    |r| r.get(0),
                )
                .map_err(db_err)?;
            let deleted_turns: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM turns WHERE session_id = ?1",
                    params![sid],
                    |r| r.get(0),
                )
                .map_err(db_err)?;
            let deleted_interactions: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM interactions WHERE session_id = ?1",
                    params![sid],
                    |r| r.get(0),
                )
                .map_err(db_err)?;
            let deleted_mailbox_messages: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM mailbox_messages WHERE session_id = ?1",
                    params![sid],
                    |r| r.get(0),
                )
                .map_err(db_err)?;

            let root_session_id = rec.snapshot.root_session_id.clone();
            let root_session_count: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM sessions WHERE root_session_id = ?1",
                    params![root_session_id],
                    |r| r.get(0),
                )
                .map_err(db_err)?;
            let is_last_in_root = root_session_count <= 1;

            let mut candidates = std::collections::BTreeSet::new();
            {
                let mut stmt = tx
                    .prepare("SELECT artifact_id FROM session_artifacts WHERE session_id = ?1")
                    .map_err(db_err)?;
                let rows = stmt
                    .query_map(params![sid], |r| r.get::<_, String>(0))
                    .map_err(db_err)?;
                for row in rows {
                    candidates.insert(row.map_err(db_err)?);
                }
            }
            if is_last_in_root {
                let mut stmt = tx
                    .prepare("SELECT artifact_id FROM artifact_scopes WHERE root_session_id = ?1")
                    .map_err(db_err)?;
                let rows = stmt
                    .query_map(params![root_session_id], |r| r.get::<_, String>(0))
                    .map_err(db_err)?;
                for row in rows {
                    candidates.insert(row.map_err(db_err)?);
                }
            }

            tx.execute("DELETE FROM sessions WHERE session_id = ?1", params![sid])
                .map_err(db_err)?;

            if is_last_in_root {
                tx.execute(
                    "DELETE FROM artifact_scopes WHERE root_session_id = ?1",
                    params![root_session_id],
                )
                .map_err(db_err)?;
            }

            let mut deleted_artifacts = 0u64;
            let mut preserved_shared_artifacts = 0u64;
            let mut unreferenced_sha256s = Vec::new();

            for aid in candidates {
                let referenced_by_other_session: Option<i64> = tx
                    .query_row(
                        "SELECT 1 FROM session_artifacts WHERE artifact_id = ?1 LIMIT 1",
                        params![aid],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(db_err)?;
                let referenced_by_other_root: Option<i64> = if referenced_by_other_session.is_some()
                {
                    Some(1)
                } else {
                    tx.query_row(
                        "SELECT 1 FROM artifact_scopes
                         WHERE artifact_id = ?1 AND root_session_id != ?2 LIMIT 1",
                        params![aid, root_session_id],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(db_err)?
                };

                if referenced_by_other_session.is_some() || referenced_by_other_root.is_some() {
                    preserved_shared_artifacts += 1;
                    continue;
                }

                // No surviving session in this root or another root references `aid`; drop any
                // same-root scope grant alongside its metadata row so child purges reclaim blobs.
                tx.execute(
                    "DELETE FROM artifact_scopes WHERE artifact_id = ?1 AND root_session_id = ?2",
                    params![aid, root_session_id],
                )
                .map_err(db_err)?;

                let sha256: Option<String> = tx
                    .query_row(
                        "SELECT sha256 FROM artifacts WHERE artifact_id = ?1",
                        params![aid],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(db_err)?;
                if let Some(sha) = sha256 {
                    tx.execute("DELETE FROM artifacts WHERE artifact_id = ?1", params![aid])
                        .map_err(db_err)?;
                    deleted_artifacts += 1;
                    let sha_still_used: Option<i64> = tx
                        .query_row(
                            "SELECT 1 FROM artifacts WHERE sha256 = ?1 LIMIT 1",
                            params![sha],
                            |r| r.get(0),
                        )
                        .optional()
                        .map_err(db_err)?;
                    if sha_still_used.is_none() {
                        unreferenced_sha256s.push(sha);
                    }
                }
            }

            let resp = PurgeSessionResponse {
                session_id: sid,
                purged: true,
                purged_at: now_rfc3339(),
                deleted_events: deleted_events.max(0) as u64,
                deleted_turns: deleted_turns.max(0) as u64,
                deleted_interactions: deleted_interactions.max(0) as u64,
                deleted_mailbox_messages: deleted_mailbox_messages.max(0) as u64,
                deleted_artifacts,
                preserved_shared_artifacts,
            };
            Ok((resp, unreferenced_sha256s))
        })
        .await
    }

    /// Atomically fails a session after a turn-submission timeout only if
    /// `session_generation` still matches `expected_generation` and the session
    /// has not already closed/failed. Distinguishes post-start timeouts
    /// (`active_turn_id` refers to a `'running'` turn row) from ambiguous timeouts.
    pub(crate) async fn fail_session_on_timeout(
        &self,
        session_id: &str,
        expected_generation: u64,
        error_message: &str,
        native_code: Option<&str>,
        exit_proof: Option<ExitProof>,
    ) -> Result<Vec<SessionEvent>, CoreError> {
        let sid = session_id.to_owned();
        let err_msg = error_message.to_owned();
        let native = native_code.map(str::to_owned);
        let max_ret = self.max_retained_events();
        self.with_tx(move |tx| {
            let now = now_rfc3339();
            let current = load_session_record_tx(tx, &sid)?;
            if current.snapshot.session_generation != expected_generation
                || matches!(
                    current.snapshot.status,
                    SessionStatus::Closed | SessionStatus::Failed
                )
            {
                return Ok(Vec::new());
            }

            let started_turn_id = match current.snapshot.active_turn_id.as_deref() {
                Some(tid) => {
                    let turn_status: Option<String> = tx
                        .query_row(
                            "SELECT status FROM turns WHERE session_id = ?1 AND turn_id = ?2",
                            params![sid, tid],
                            |r| r.get(0),
                        )
                        .optional()
                        .map_err(db_err)?;
                    if turn_status.as_deref() == Some("running") {
                        Some(tid.to_owned())
                    } else {
                        None
                    }
                }
                None => None,
            };

            let mut events = Vec::new();
            let (err_ev, _, _) = append_event_tx(
                tx,
                max_ret,
                &NewDurableEvent {
                    session_id: sid.clone(),
                    event_type: "error".to_owned(),
                    turn_id: started_turn_id.clone(),
                    inline_text: Some(err_msg.clone()),
                    payload: json!({
                        "message": err_msg,
                        "will_retry": false,
                        "error_kind": DriverErrorKind::Timeout,
                        "native_code": native,
                    }),
                    artifact: None,
                    bump_interaction_revision: false,
                },
            )?;
            events.push(err_ev);

            if let Some(ref tid) = started_turn_id {
                tx.execute(
                    "UPDATE turns SET status = 'failed', error_message = ?1, completed_at = ?2
                     WHERE session_id = ?3 AND turn_id = ?4",
                    params![err_msg, now, sid, tid],
                )
                .map_err(db_err)?;

                let (tc_ev, _, _) = append_event_tx(
                    tx,
                    max_ret,
                    &NewDurableEvent {
                        session_id: sid.clone(),
                        event_type: "turn_completed".to_owned(),
                        turn_id: Some(tid.clone()),
                        inline_text: None,
                        payload: json!({
                            "turn_id": tid,
                            "status": TurnTerminalStatus::Failed,
                            "error": Some(err_msg.clone()),
                        }),
                        artifact: None,
                        bump_interaction_revision: false,
                    },
                )?;
                events.push(tc_ev);
            }

            let mut closed_events = finalize_closed_or_failed_tx(
                tx,
                max_ret,
                &sid,
                &now,
                SessionStatus::Failed,
                Some(format!("turn submission timeout: {err_msg}")),
                exit_proof,
            )?;
            events.append(&mut closed_events);

            Ok(events)
        })
        .await
    }

    /// Gracefully detaches a live session on daemon shutdown (SIGINT/SIGTERM):
    /// transitions `Active` -> `Idle` (resumable!), marks running turns
    /// `interrupted_unknown`, expires pending interactions with durable
    /// `interaction_expired` events, bumps `session_generation`, revokes active
    /// actor tokens, releases writer leases, and appends `session_recovered`.
    pub(crate) async fn detach_session_on_shutdown(
        &self,
        session_id: &str,
    ) -> Result<(SessionSnapshot, Vec<SessionEvent>), CoreError> {
        let sid = session_id.to_owned();
        let max_ret = self.max_retained_events();
        self.with_tx(move |tx| {
            let now = now_rfc3339();
            let current = load_session_record_tx(tx, &sid)?;
            if current.snapshot.status != SessionStatus::Active {
                return Ok((current.snapshot, Vec::new()));
            }

            let events = detach_active_session_tx(
                tx,
                max_ret,
                &sid,
                &now,
                "daemon_shutdown",
                Some("daemon_shutdown"),
            )?;
            let snap = load_session_record_tx(tx, &sid)?.snapshot;
            Ok((snap, events))
        })
        .await
    }

    /// Rolls back a previously active session whose live driver was closed
    /// during `resume_session` before driver resume or persistence failed.
    ///
    /// Transitions `Active` -> `Idle` ONLY when `status == Active` AND
    /// `session_generation == expected_generation`, preserving `Closed`,
    /// `Failed`, `Idle`, or any newer concurrent resume generation untouched.
    pub(crate) async fn detach_session_on_resume_failure(
        &self,
        session_id: &str,
        expected_generation: u64,
    ) -> Result<(SessionSnapshot, Vec<SessionEvent>), CoreError> {
        let sid = session_id.to_owned();
        let max_ret = self.max_retained_events();
        self.with_tx(move |tx| {
            let now = now_rfc3339();
            let current = load_session_record_tx(tx, &sid)?;
            if current.snapshot.status != SessionStatus::Active
                || current.snapshot.session_generation != expected_generation
            {
                return Ok((current.snapshot, Vec::new()));
            }

            let events = detach_active_session_tx(
                tx,
                max_ret,
                &sid,
                &now,
                "resume_failed",
                Some("resume_failed"),
            )?;
            let snap = load_session_record_tx(tx, &sid)?.snapshot;
            Ok((snap, events))
        })
        .await
    }
}

/// Shared transaction helper (DF-V2-005) transitioning one `active` session to
/// resumable `idle`: marks reserved and running turns `interrupted_unknown`
/// (preserving reserved/running mailbox delivery claims), expires pending
/// interactions, revokes active actor tokens, releases writer leases, bumps
/// `session_generation`, and appends `session_recovered`.
pub(super) fn detach_active_session_tx(
    tx: &Transaction<'_>,
    max_retained_events: u64,
    session_id: &str,
    now: &str,
    interaction_expire_reason: &str,
    recovery_reason: Option<&str>,
) -> Result<Vec<SessionEvent>, CoreError> {
    let interrupted_turns = tx
        .execute(
            "UPDATE turns SET status = 'interrupted_unknown', completed_at = ?1
             WHERE session_id = ?2 AND status IN ('reserved', 'running')",
            params![now, session_id],
        )
        .map_err(db_err)?;

    let mut events = expire_pending_interactions_tx(
        tx,
        max_retained_events,
        session_id,
        now,
        interaction_expire_reason,
    )?;
    let expired_interactions = events.len();

    tx.execute(
        "UPDATE actor_tokens SET revoked_at = ?1
         WHERE session_id = ?2 AND revoked_at IS NULL",
        params![now, session_id],
    )
    .map_err(db_err)?;

    tx.execute(
        "DELETE FROM writer_leases WHERE holder_session_id = ?1",
        params![session_id],
    )
    .map_err(db_err)?;

    tx.execute(
        "UPDATE sessions
         SET status = 'idle',
             active_turn_id = NULL,
             exit_proof_json = NULL,
             session_generation = session_generation + 1,
             updated_at = ?1
         WHERE session_id = ?2",
        params![now, session_id],
    )
    .map_err(db_err)?;

    let mut tracker = load_activity_tracker_tx(tx, session_id)?;
    tracker.on_session_detached();

    let mut payload = json!({
        "interrupted_turns": interrupted_turns,
        "expired_interactions": expired_interactions,
        "recovery_status": "interrupted_unknown",
    });
    if let Some(reason) = recovery_reason {
        payload["reason"] = json!(reason);
    }

    let (ev, _, _) = append_event_tx(
        tx,
        max_retained_events,
        &NewDurableEvent {
            session_id: session_id.to_owned(),
            event_type: "session_recovered".to_owned(),
            turn_id: None,
            inline_text: None,
            payload,
            artifact: None,
            bump_interaction_revision: false,
        },
    )?;
    events.push(ev);

    if let (_, Some((act_ev, _))) = reconcile_activity_status_tx(
        tx,
        max_retained_events,
        session_id,
        &tracker,
        None,
        recovery_reason.unwrap_or("session_recovered"),
    )? {
        events.push(act_ev);
    }
    Ok(events)
}

pub(super) fn finalize_closed_or_failed_tx(
    tx: &Transaction<'_>,
    max_retained_events: u64,
    session_id: &str,
    now: &str,
    target_status: SessionStatus,
    reason: Option<String>,
    exit_proof: Option<ExitProof>,
) -> Result<Vec<SessionEvent>, CoreError> {
    let current_before = load_session_record_tx(tx, session_id)?;

    tx.execute(
        "UPDATE turns SET status = 'interrupted', completed_at = ?1
         WHERE session_id = ?2 AND status IN ('reserved', 'running')",
        params![now, session_id],
    )
    .map_err(db_err)?;

    let mut events =
        expire_pending_interactions_tx(tx, max_retained_events, session_id, now, "session_closed")?;

    tx.execute(
        "UPDATE actor_tokens SET revoked_at = ?1
         WHERE session_id = ?2 AND revoked_at IS NULL",
        params![now, session_id],
    )
    .map_err(db_err)?;

    tx.execute(
        "DELETE FROM writer_leases WHERE holder_session_id = ?1",
        params![session_id],
    )
    .map_err(db_err)?;

    let effective_proof = exit_proof.unwrap_or_else(ExitProof::unknown);
    let exit_proof_json = serde_json::to_string(&effective_proof).map_err(ser_err)?;

    tx.execute(
        "UPDATE sessions
         SET status = ?1,
             active_turn_id = NULL,
             exit_proof_json = ?2,
             session_generation = session_generation + 1,
             updated_at = ?3
         WHERE session_id = ?4",
        params![target_status.as_str(), exit_proof_json, now, session_id],
    )
    .map_err(db_err)?;

    let mut tracker = current_before.activity_tracker;
    let transition_reason = match target_status {
        SessionStatus::Closed => {
            tracker.on_clean_close(current_before.activity_status);
            "session_closed"
        }
        SessionStatus::Failed => {
            tracker.on_session_failed();
            "session_failed"
        }
        _ => "session_closed",
    };
    // Emit durable `activity_status_changed` BEFORE `session_closed` (`specs` §12.2).
    if let (_, Some((act_ev, _))) = reconcile_activity_status_tx(
        tx,
        max_retained_events,
        session_id,
        &tracker,
        None,
        transition_reason,
    )? {
        events.push(act_ev);
    }

    let (ev, _, _) = append_event_tx(
        tx,
        max_retained_events,
        &NewDurableEvent {
            session_id: session_id.to_owned(),
            event_type: "session_closed".to_owned(),
            turn_id: None,
            inline_text: None,
            payload: json!({
                "session_id": session_id,
                "status": target_status,
                "reason": reason,
                "exit_proof": effective_proof,
            }),
            artifact: None,
            bump_interaction_revision: false,
        },
    )?;
    events.push(ev);
    Ok(events)
}

pub(super) fn load_activity_tracker_tx(
    tx: &Transaction<'_>,
    session_id: &str,
) -> Result<ActivityTracker, CoreError> {
    let raw: String = tx
        .query_row(
            "SELECT activity_tracker_json FROM sessions WHERE session_id = ?1",
            params![session_id],
            |r| r.get(0),
        )
        .map_err(db_err)?;
    serde_json::from_str(&raw).map_err(de_err)
}

/// Re-derives and persists `activity_status` and its minimal internal tracker
/// inside the current SQLite transaction, returning `(previous, next)`.
pub(super) fn persist_activity_status_tx(
    tx: &Transaction<'_>,
    session_id: &str,
    tracker: &ActivityTracker,
) -> Result<(ActivityStatus, ActivityStatus), CoreError> {
    let (prev_state, prev_blocked): (String, Option<String>) = tx
        .query_row(
            "SELECT activity_state, activity_blocked_kind FROM sessions WHERE session_id = ?1",
            params![session_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(db_err)?;
    let previous = ActivityStatus::from_db(&prev_state, prev_blocked.as_deref())?;

    let running: i64 = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM turns WHERE session_id = ?1 AND status = 'running')",
            params![session_id],
            |r| r.get(0),
        )
        .map_err(db_err)?;
    let has_running_turn = running != 0;

    let pending_kinds = {
        let mut stmt = tx
            .prepare(
                "SELECT kind_json FROM interactions
                 WHERE session_id = ?1 AND status = 'pending'",
            )
            .map_err(db_err)?;
        let rows = stmt
            .query_map(params![session_id], |r| r.get::<_, String>(0))
            .map_err(db_err)?;
        let mut kinds = Vec::new();
        for row in rows {
            kinds.push(blocked_kind_for_interaction_json(&row.map_err(db_err)?));
        }
        kinds
    };

    let next = derive_activity_status(tracker, &pending_kinds, has_running_turn);
    let tracker_json = serde_json::to_string(tracker).map_err(ser_err)?;
    tx.execute(
        "UPDATE sessions
         SET activity_state = ?1,
             activity_blocked_kind = ?2,
             activity_tracker_json = ?3
         WHERE session_id = ?4",
        params![
            next.state.as_str(),
            next.blocked_kind.map(|k| k.as_str()),
            tracker_json,
            session_id,
        ],
    )
    .map_err(db_err)?;
    Ok((previous, next))
}

/// Re-derives and persists `activity_status` inside the current SQLite transaction,
/// and emits a durable `activity_status_changed` event whenever `previous != next`.
pub(super) fn reconcile_activity_status_tx(
    tx: &Transaction<'_>,
    max_retained_events: u64,
    session_id: &str,
    tracker: &ActivityTracker,
    turn_id: Option<String>,
    reason: &str,
) -> Result<(ActivityStatus, Option<(SessionEvent, u64)>), CoreError> {
    let (previous, next) = persist_activity_status_tx(tx, session_id, tracker)?;
    if previous == next {
        return Ok((next, None));
    }
    let (ev, new_rev, _) = append_event_tx(
        tx,
        max_retained_events,
        &NewDurableEvent {
            session_id: session_id.to_owned(),
            event_type: "activity_status_changed".to_owned(),
            turn_id,
            inline_text: None,
            payload: json!({
                "session_id": session_id,
                "previous": previous,
                "current": next,
                "reason": reason,
            }),
            artifact: None,
            bump_interaction_revision: false,
        },
    )?;
    Ok((next, Some((ev, new_rev))))
}

/// Computes the next `activity_status` without mutating the database (used to align
/// `InteractionRecord.session_revision` when a single transaction emits both
/// `interaction_requested` and `activity_status_changed`).
pub(super) fn preview_activity_status_tx(
    tx: &Transaction<'_>,
    session_id: &str,
    tracker: &ActivityTracker,
) -> Result<(ActivityStatus, ActivityStatus), CoreError> {
    let (prev_state, prev_blocked): (String, Option<String>) = tx
        .query_row(
            "SELECT activity_state, activity_blocked_kind FROM sessions WHERE session_id = ?1",
            params![session_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(db_err)?;
    let previous = ActivityStatus::from_db(&prev_state, prev_blocked.as_deref())?;

    let running: i64 = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM turns WHERE session_id = ?1 AND status = 'running')",
            params![session_id],
            |r| r.get(0),
        )
        .map_err(db_err)?;
    let has_running_turn = running != 0;

    let pending_kinds = {
        let mut stmt = tx
            .prepare(
                "SELECT kind_json FROM interactions
                 WHERE session_id = ?1 AND status = 'pending'",
            )
            .map_err(db_err)?;
        let rows = stmt
            .query_map(params![session_id], |r| r.get::<_, String>(0))
            .map_err(db_err)?;
        let mut kinds = Vec::new();
        for row in rows {
            kinds.push(blocked_kind_for_interaction_json(&row.map_err(db_err)?));
        }
        kinds
    };

    let next = derive_activity_status(tracker, &pending_kinds, has_running_turn);
    Ok((previous, next))
}

pub(super) fn load_session_record_tx(
    tx: &Transaction<'_>,
    session_id: &str,
) -> Result<SessionRecord, CoreError> {
    struct SessionDbRow {
        session_id: String,
        root_session_id: String,
        parent_session_id: Option<String>,
        depth: i64,
        max_delegation_depth: i64,
        allow_actor_collaboration: i64,
        allow_delegation: i64,
        mailbox_tool_profile_str: String,
        role: Option<String>,
        instruction_name: Option<String>,
        role_snapshot_sha256: Option<String>,
        role_instructions: Option<String>,
        driver: String,
        provider_session_id: String,
        model: Option<String>,
        effort: Option<String>,
        workspace: String,
        status_str: String,
        activity_state_str: String,
        activity_blocked_kind_str: Option<String>,
        activity_tracker_json: String,
        access_str: String,
        approval_str: String,
        output_schema_json: Option<String>,
        constraints_json: Option<String>,
        effective_settings_json: Option<String>,
        exit_proof_json: Option<String>,
        session_generation: i64,
        revision: i64,
        interaction_revision: i64,
        earliest_retained_cursor: i64,
        active_turn_id: Option<String>,
    }

    let row = tx
        .query_row(
            "SELECT session_id, root_session_id, parent_session_id, depth,
                    max_delegation_depth, allow_actor_collaboration, allow_delegation,
                    mailbox_tool_profile,
                    role, instruction_name, role_snapshot_sha256, role_instructions,
                    driver, provider_session_id,
                    model, effort, workspace, status,
                    activity_state, activity_blocked_kind, activity_tracker_json,
                    access, approval_policy,
                    output_schema_json, constraints_json, effective_settings_json,
                    exit_proof_json, session_generation, revision,
                    interaction_revision, earliest_retained_cursor, active_turn_id
             FROM sessions WHERE session_id = ?1",
            params![session_id],
            |r| {
                Ok(SessionDbRow {
                    session_id: r.get(0)?,
                    root_session_id: r.get(1)?,
                    parent_session_id: r.get(2)?,
                    depth: r.get(3)?,
                    max_delegation_depth: r.get(4)?,
                    allow_actor_collaboration: r.get(5)?,
                    allow_delegation: r.get(6)?,
                    mailbox_tool_profile_str: r.get(7)?,
                    role: r.get(8)?,
                    instruction_name: r.get(9)?,
                    role_snapshot_sha256: r.get(10)?,
                    role_instructions: r.get(11)?,
                    driver: r.get(12)?,
                    provider_session_id: r.get(13)?,
                    model: r.get(14)?,
                    effort: r.get(15)?,
                    workspace: r.get(16)?,
                    status_str: r.get(17)?,
                    activity_state_str: r.get(18)?,
                    activity_blocked_kind_str: r.get(19)?,
                    activity_tracker_json: r.get(20)?,
                    access_str: r.get(21)?,
                    approval_str: r.get(22)?,
                    output_schema_json: r.get(23)?,
                    constraints_json: r.get(24)?,
                    effective_settings_json: r.get(25)?,
                    exit_proof_json: r.get(26)?,
                    session_generation: r.get(27)?,
                    revision: r.get(28)?,
                    interaction_revision: r.get(29)?,
                    earliest_retained_cursor: r.get(30)?,
                    active_turn_id: r.get(31)?,
                })
            },
        )
        .optional()
        .map_err(db_err)?;

    let Some(r) = row else {
        return Err(CoreError::not_found(format!(
            "session '{session_id}' not found"
        )));
    };

    let pending_count: i64 = tx
        .query_row(
            "SELECT COUNT(*) FROM interactions WHERE session_id = ?1 AND status = 'pending'",
            params![r.session_id],
            |row| row.get(0),
        )
        .map_err(db_err)?;

    let denied_count: i64 = tx
        .query_row(
            "SELECT COUNT(*) FROM interactions WHERE session_id = ?1 AND is_denied = 1",
            params![r.session_id],
            |row| row.get(0),
        )
        .map_err(db_err)?;

    let context_refs: Vec<String> = {
        let mut stmt = tx
            .prepare(
                "SELECT context_ref FROM session_context_refs
                 WHERE session_id = ?1
                 ORDER BY position ASC",
            )
            .map_err(db_err)?;
        let rows = stmt
            .query_map(params![r.session_id], |row| row.get::<_, String>(0))
            .map_err(db_err)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(db_err)?
    };

    let output_schema = r
        .output_schema_json
        .map(|s| serde_json::from_str(&s).map_err(de_err))
        .transpose()?;
    let constraints: SessionConstraints = r
        .constraints_json
        .map(|s| serde_json::from_str(&s).map_err(de_err))
        .transpose()?
        .unwrap_or_default();
    let approval_policy = parse_approval(&r.approval_str)?;
    let mailbox_tool_profile = MailboxToolProfile::parse_db_str(&r.mailbox_tool_profile_str)?;
    let mut effective_settings: SessionEffectiveSettings = match r.effective_settings_json {
        Some(s) => serde_json::from_str(&s).map_err(de_err)?,
        None => SessionEffectiveSettings::from(EffectiveSettings {
            working_directory: EffectiveSetting::unverified(Some(r.workspace.clone())),
            model: EffectiveSetting::unverified(r.model.clone()),
            effort: EffectiveSetting::unverified(r.effort.clone()),
            output_schema: if output_schema.is_some() {
                EffectiveSetting::unverified(Some(OutputSchemaReport {
                    configured: true,
                    native_enforcement: false,
                }))
            } else {
                OutputSchemaReport::effective(false, false)
            },
            ..EffectiveSettings::default()
        }),
    };
    if effective_settings.mailbox_output_available.value.is_none()
        && mailbox_tool_profile == MailboxToolProfile::None
    {
        effective_settings.mailbox_output_available = EffectiveSetting::dolgorae_enforced(false);
    }
    let denied_u64 = denied_count.max(0) as u64;
    match effective_settings.driver.approval_behavior.value {
        Some(ref mut ab) => ab.denied_interactions_count = denied_u64,
        None => {
            let mut ab = ApprovalBehaviorValue::new(approval_policy, None);
            ab.denied_interactions_count = denied_u64;
            effective_settings.driver.approval_behavior = EffectiveSetting::unverified(Some(ab));
        }
    }
    let rev_u64 = r.revision as u64;
    let status = SessionStatus::parse_str(&r.status_str)?;
    let activity_status = ActivityStatus::from_db(
        &r.activity_state_str,
        r.activity_blocked_kind_str.as_deref(),
    )?;
    let activity_tracker: ActivityTracker =
        serde_json::from_str(&r.activity_tracker_json).map_err(de_err)?;
    let exit_proof: Option<ExitProof> = match r.exit_proof_json {
        Some(s) => Some(serde_json::from_str(&s).map_err(de_err)?),
        None if matches!(status, SessionStatus::Closed | SessionStatus::Failed) => {
            Some(ExitProof::unknown())
        }
        None => None,
    };

    Ok(SessionRecord {
        snapshot: SessionSnapshot {
            session_id: r.session_id,
            root_session_id: r.root_session_id,
            parent_session_id: r.parent_session_id,
            depth: r.depth as u8,
            policy: SessionPolicy {
                max_delegation_depth: r.max_delegation_depth as u8,
                allow_actor_collaboration: r.allow_actor_collaboration != 0,
            },
            role: r.role,
            instruction_name: r.instruction_name,
            instruction_sha256: r.role_snapshot_sha256,
            driver: r.driver,
            model: r.model,
            effort: r.effort,
            workspace: r.workspace,
            status,
            activity_status,
            access: parse_access(&r.access_str)?,
            approval_policy,
            session_generation: r.session_generation as u64,
            revision: rev_u64,
            head_cursor: Cursor(rev_u64),
            interaction_revision: r.interaction_revision as u64,
            active_turn_id: r.active_turn_id,
            pending_interaction_count: pending_count as u64,
            context_refs,
            mailbox_tools: mailbox_tool_profile,
            effective_settings,
            exit_proof,
        },
        activity_status,
        activity_tracker,
        allow_delegation: r.allow_delegation != 0,
        mailbox_tool_profile,
        provider_session_id: r.provider_session_id,
        role_instructions: r.role_instructions,
        output_schema,
        earliest_retained_cursor: r.earliest_retained_cursor as u64,
        constraints,
    })
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;

    use dolgorae_spi::{AccessMode, ApprovalPolicy};
    use uuid::Uuid;

    use super::*;

    struct TestHome(PathBuf);

    impl TestHome {
        fn new(label: &str) -> Self {
            let dir = std::env::temp_dir()
                .join(format!("dolgorae-store-sess-{label}-{}", Uuid::now_v7()));
            fs::create_dir_all(&dir).expect("create temp dir");
            Self(dir)
        }
    }

    impl Drop for TestHome {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn sample_row(session_id: &str, workspace: &str) -> NewSessionRow {
        NewSessionRow {
            session_id: session_id.to_owned(),
            root_session_id: session_id.to_owned(),
            parent_session_id: None,
            depth: 0,
            policy: SessionPolicy::default(),
            allow_delegation: false,
            mailbox_tool_profile: MailboxToolProfile::None,
            role: None,
            instruction_name: None,
            role_snapshot_sha256: None,
            role_instructions: None,
            driver: "mock".to_owned(),
            provider_session_id: "prov-1".to_owned(),
            model: None,
            effort: None,
            workspace: workspace.to_owned(),
            access: AccessMode::WorkspaceWrite,
            approval_policy: ApprovalPolicy::Interactive,
            output_schema: None,
            actor_token_hash: None,
            context_refs: Vec::new(),
            constraints: SessionConstraints::default(),
            effective_settings: SessionEffectiveSettings::default(),
        }
    }

    #[tokio::test]
    async fn detach_on_resume_failure_respects_generation_and_status_guards() {
        let home = TestHome::new("detach-guards");
        let store = Store::open(&home.0, 200).expect("open store");
        let ws = home.0.to_string_lossy().into_owned();
        let (snap, _) = store
            .insert_session(sample_row("sess-1", &ws))
            .await
            .expect("insert session");
        assert_eq!(snap.status, SessionStatus::Active);
        assert_eq!(snap.session_generation, 1);

        // Mismatched generation must be a no-op.
        let (unchanged, evs) = store
            .detach_session_on_resume_failure("sess-1", 99)
            .await
            .expect("mismatched gen");
        assert_eq!(unchanged.status, SessionStatus::Active);
        assert_eq!(unchanged.session_generation, 1);
        assert!(evs.is_empty());

        // Matching generation transitions Active -> Idle and bumps generation.
        let (detached, evs) = store
            .detach_session_on_resume_failure("sess-1", 1)
            .await
            .expect("matching gen");
        assert_eq!(detached.status, SessionStatus::Idle);
        assert_eq!(detached.session_generation, 2);
        assert_eq!(evs.len(), 1);
        assert_eq!(evs[0].event_type, "session_recovered");
        assert_eq!(evs[0].payload["reason"], json!("resume_failed"));

        // Calling again while already Idle is a no-op.
        let (still_idle, evs2) = store
            .detach_session_on_resume_failure("sess-1", 2)
            .await
            .expect("idle no-op");
        assert_eq!(still_idle.status, SessionStatus::Idle);
        assert_eq!(still_idle.session_generation, 2);
        assert!(evs2.is_empty());

        // Closed session is preserved cleanly.
        let _ = store
            .close_or_fail_session(
                "sess-1",
                SessionStatus::Closed,
                Some("done".to_owned()),
                None,
                None,
            )
            .await
            .expect("close");
        let (still_closed, evs3) = store
            .detach_session_on_resume_failure("sess-1", 3)
            .await
            .expect("closed no-op");
        assert_eq!(still_closed.status, SessionStatus::Closed);
        assert!(evs3.is_empty());
    }

    #[tokio::test]
    async fn recover_on_startup_and_shutdown_share_detach_semantics_with_exact_payloads() {
        let home = TestHome::new("shared-detach");
        let store = Store::open(&home.0, 200).expect("open store");
        let ws = home.0.to_string_lossy().into_owned();

        let _ = store
            .insert_session(sample_row("sess-a", &ws))
            .await
            .expect("insert a");
        let _ = store
            .insert_session(sample_row("sess-b", &ws))
            .await
            .expect("insert b");

        // Shutdown detach emits `reason: "daemon_shutdown"`.
        let (snap_a, evs_a) = store
            .detach_session_on_shutdown("sess-a")
            .await
            .expect("detach a");
        assert_eq!(snap_a.status, SessionStatus::Idle);
        assert_eq!(evs_a.len(), 1);
        assert_eq!(evs_a[0].payload["reason"], json!("daemon_shutdown"));

        // Startup recovery detaches remaining active `sess-b` without adding `"reason"`.
        let recovered = store.recover_on_startup().await.expect("recover");
        assert_eq!(recovered, 1);
        let page_b = store
            .list_timeline("sess-b", None, 20)
            .await
            .expect("timeline b");
        let rec_ev = page_b
            .items
            .iter()
            .find(|it| it.kind == "session_recovered")
            .expect("session_recovered on sess-b");
        assert!(rec_ev.payload.as_ref().unwrap().get("reason").is_none());
        assert_eq!(
            rec_ev.payload.as_ref().unwrap()["recovery_status"],
            json!("interrupted_unknown")
        );
    }
}
