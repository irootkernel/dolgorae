//! Starts or resumes a session: login and signature checks, launch, and handshake.
//!
//! The order matters. Nothing from the app bundle is read or run before its signature was
//! checked, and every constraint that cannot be met fails before the key is read.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use dolgorae_driver_runtime::{
    binary_identity_setting, canonicalize_longest_ancestor, resolve_abs_cwd, spawn_process_group,
    validate_read_roots,
};
use dolgorae_spi::{
    AccessMode, AuthMode, DriverError, EffectiveAuthMode, EffectiveSetting, EffectiveSettings,
    McpAllowEnforcer, McpServerInjection, OutputSchemaReport, OutputSchemaSupport,
    SessionCapabilities, SessionSpec, SettingScope, event_channel, mcp_allow_rule_servers,
};
use serde_json::json;
use tokio::sync::{Mutex as AsyncMutex, OnceCell};

use crate::ZcodeAppDriver;
use crate::catalog::PrivateProviderFiles;
use crate::constraints::SessionPlan;
use crate::credentials::CredentialSource;
use crate::protocol::{
    MODE, SessionSnapshot, account_config, model_ref, open_session_params, requested_model,
};
use crate::redaction::session_secrets;
use crate::session::{
    SessionInstructions, SessionPolicy, SessionShared, ZcodeSession, run_stderr_reader,
    run_stdout_reader,
};

const EVENT_CHANNEL_CAPACITY: usize = 256;
pub(crate) const CLOSE_GRACE: Duration = Duration::from_millis(500);

pub(crate) async fn launch_session(
    driver: &ZcodeAppDriver,
    resume_id: Option<String>,
    spec: SessionSpec,
) -> Result<ZcodeSession, DriverError> {
    let requested_model = requested_model(spec.model.as_deref())?;
    validate_mcp_server_names(&spec.mcp_servers)?;
    if resume_id.is_some() && spec.constraints.isolates_config() {
        return Err(DriverError::Unsupported(
            "a ZCode session with config_isolation cannot be resumed, because its history was \
             removed with its private HOME"
                .into(),
        ));
    }
    let read_roots = match &spec.constraints.read_roots {
        Some(roots) => validate_read_roots(&roots.value)?.1,
        None => Vec::new(),
    };
    let writes_constrained = spec.constraints.is_read_only(spec.access)
        || spec.constraints.write_scope.is_some()
        || !read_roots.is_empty();
    let instructions = SessionInstructions::new(&spec, writes_constrained)?;
    let secrets = session_secrets(&spec);
    let install = match driver.install.resolve() {
        Ok(install) => install,
        Err(err) => {
            driver.signature.invalidate();
            return Err(err);
        }
    };

    let credentials = CredentialSource::new(&install, driver.signature.clone());
    credentials.check_login()?;
    let script_sha256 = credentials.verify_bundle().await?;
    let known_sha256 = script_sha256.filter(|_| install.command.is_from_bundle());
    let identity = driver.binary_identity(&install, known_sha256).await?;
    let version = identity.version.as_deref().unwrap_or_default();
    let plan = SessionPlan::new(&spec, read_roots, version)?;
    let key = credentials.read_key().await?;
    let files = PrivateProviderFiles::create(&install.bundle.catalog, plan.isolated)?;

    let workspace = canonicalize_longest_ancestor(&spec.workspace);
    let mut cmd = install
        .command
        .app_server(&workspace, &spec.env, &install.home);
    files.apply_to(&mut cmd);
    let (process, stdio) = spawn_process_group(&mut cmd)?;
    let (event_tx, event_rx) = event_channel(EVENT_CHANNEL_CAPACITY);
    let policy = SessionPolicy {
        workspace,
        access: if spec.constraints.is_read_only(spec.access) {
            AccessMode::ReadOnly
        } else {
            spec.access
        },
        approval: spec.approval_policy,
        allowed_mcp_servers: mcp_allow_rule_servers(&spec.mcp_servers),
        writes: plan.writes.clone(),
        writes_constrained,
        tool_limit: plan.tool_limit(),
    };
    let handshake = Handshake {
        spec: &spec,
        plan: &plan,
        workspace: policy.workspace.clone(),
        overlay_revision: files.overlay_revision.clone(),
        requested_model: requested_model.clone(),
        default_model: files.default_model.clone(),
        resume_id,
    };
    let shared = Arc::new(SessionShared::new(
        stdio.stdin,
        event_tx,
        key,
        secrets,
        credentials,
        instructions,
        driver.answer_limit,
        policy,
    ));
    let mut tasks = vec![tokio::spawn(run_stdout_reader(
        stdio.stdout,
        Arc::clone(&shared),
    ))];
    if let Some(stderr) = stdio.stderr {
        tasks.push(tokio::spawn(run_stderr_reader(stderr, Arc::clone(&shared))));
    } else {
        shared.mark_stderr_done();
    }

    let (session_id, snapshot) = match handshake.run(&shared).await {
        Ok(opened) => opened,
        Err(err) => {
            shared.mark_closed();
            shared.close_stdin();
            let _ = process.shutdown(CLOSE_GRACE).await;
            shared.wait_stderr_done().await;
            let err = shared.with_stderr(err);
            tasks.iter().for_each(|task| task.abort());
            shared.zeroize_secrets();
            return Err(err);
        }
    };
    shared.open(&session_id, &snapshot);
    let mut settings = plan.settings;
    settings.driver_binary = binary_identity_setting(identity);
    report_snapshot(&mut settings, &spec, requested_model, &snapshot);
    Ok(ZcodeSession {
        session_id,
        capabilities: session_capabilities(snapshot, !plan.isolated),
        settings,
        events: Some(event_rx),
        shared,
        process: Arc::new(process),
        provider_files: Mutex::new(files),
        close_limit: driver.close_limit,
        close_requested: OnceCell::new(),
        tasks: AsyncMutex::new(tasks),
    })
}

struct Handshake<'a> {
    spec: &'a SessionSpec,
    plan: &'a SessionPlan,
    workspace: std::path::PathBuf,
    overlay_revision: String,
    requested_model: Option<String>,
    default_model: String,
    resume_id: Option<String>,
}

impl Handshake<'_> {
    async fn run(&self, shared: &SessionShared) -> Result<(String, SessionSnapshot), DriverError> {
        shared
            .call(
                "provider/updateAccountConfig",
                account_config(&self.overlay_revision),
            )
            .await?;
        let resume_id = self.resume_id.as_deref();
        let model = self.requested_model.as_ref().unwrap_or(&self.default_model);
        let method = match resume_id {
            Some(_) => "session/resume",
            None => "session/create",
        };
        let params = open_session_params(self.spec, self.plan, &self.workspace, model, resume_id);
        let mut snapshot = SessionSnapshot::parse(&shared.call(method, params).await?);
        let session_id = snapshot
            .session_id
            .clone()
            .or_else(|| self.resume_id.clone())
            .ok_or_else(|| DriverError::Protocol(format!("'{method}' returned no session id")))?;
        self.ensure_build_mode(shared, &session_id, &mut snapshot)
            .await?;
        shared
            .call(
                "session/subscribe",
                json!({"sessionId": session_id, "deliveryKind": "desktop-continuous"}),
            )
            .await?;
        if resume_id.is_some() {
            self.restore_model_and_level(shared, &session_id, &mut snapshot)
                .await?;
        }
        Ok((session_id, snapshot))
    }

    /// `session/resume` restores the mode in which the session was last used, so a session continued
    /// in ZCode Desktop can come back in a mode that skips approvals. The session opens only after
    /// ZCode confirms `build`.
    async fn ensure_build_mode(
        &self,
        shared: &SessionShared,
        session_id: &str,
        snapshot: &mut SessionSnapshot,
    ) -> Result<(), DriverError> {
        if self.resume_id.is_some() && snapshot.mode.as_deref() != Some(MODE) {
            let params = json!({"sessionId": session_id, "mode": MODE});
            let updated = shared.call("session/setMode", params).await?;
            snapshot.mode = SessionSnapshot::parse(&updated).mode;
        }
        if snapshot.mode.as_deref() == Some(MODE) {
            return Ok(());
        }
        Err(DriverError::Protocol(format!(
            "ZCode did not confirm the permission mode '{MODE}'"
        )))
    }

    /// `session/resume` keeps the stored model, which can belong to another provider when the
    /// session was last used in ZCode Desktop. It accepts a reasoning level but ignores it.
    async fn restore_model_and_level(
        &self,
        shared: &SessionShared,
        session_id: &str,
        snapshot: &mut SessionSnapshot,
    ) -> Result<(), DriverError> {
        let requested = self.requested_model.as_ref().or(snapshot.model.as_ref());
        let wanted = requested.unwrap_or(&self.default_model);
        let keeps_model = snapshot.model.as_ref() == Some(wanted);
        if keeps_model && (self.spec.effort.is_none() || self.spec.effort == snapshot.effort) {
            return Ok(());
        }
        let level = self.level_for(wanted, snapshot).ok_or_else(|| {
            DriverError::InvalidConfig(match &self.spec.effort {
                Some(effort) => format!(
                    "the Coding Plan model '{wanted}' does not offer the reasoning level '{effort}'"
                ),
                None => format!(
                    "ZCode reports no usable reasoning level for the Coding Plan model '{wanted}'"
                ),
            })
        })?;
        if keeps_model {
            let params = json!({
                "sessionId": session_id,
                "thoughtLevel": level,
                "persistAsWorkspaceLastUsed": false,
            });
            let updated = shared.call("session/setThoughtLevel", params).await?;
            snapshot.effort = SessionSnapshot::parse(&updated).effort;
            return Ok(());
        }
        let result = shared
            .call(
                "session/setModel",
                json!({
                    "sessionId": session_id,
                    "model": model_ref(wanted, level),
                    "persistAsWorkspaceLastUsed": false,
                }),
            )
            .await?;
        let updated = SessionSnapshot::parse(&result);
        if updated.model.as_ref() != Some(wanted) {
            return Err(DriverError::InvalidConfig(format!(
                "ZCode did not select the Coding Plan model '{wanted}'"
            )));
        }
        *snapshot = SessionSnapshot {
            session_id: snapshot.session_id.take(),
            workspace_path: snapshot.workspace_path.take(),
            ..updated
        };
        Ok(())
    }

    /// Reasoning level for the model `wanted`, which `session/setModel` requires. A
    /// requested level must be one of that model. Otherwise the session keeps its level if the
    /// model has it, and gets the default of the model if not.
    fn level_for<'s>(&'s self, wanted: &str, snapshot: &'s SessionSnapshot) -> Option<&'s str> {
        let target = snapshot
            .models
            .iter()
            .find(|model| model.descriptor.id == wanted)?;
        let offered = |level: &&String| target.descriptor.efforts.contains(level);
        match &self.spec.effort {
            Some(requested) => Some(requested).filter(offered),
            None => snapshot
                .effort
                .as_ref()
                .filter(offered)
                .or(target.default_effort.as_ref().filter(offered)),
        }
        .map(String::as_str)
    }
}

/// Accepts only names that ZCode keeps unchanged and that end unambiguously in
/// `mcp__<server>__<tool>`. The silent allow rule compares the caller's name with that text.
fn validate_mcp_server_names(servers: &[McpServerInjection]) -> Result<(), DriverError> {
    let is_usable = |name: &str| {
        !name.is_empty()
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
            && !name.contains("__")
            && !name.starts_with('_')
            && !name.ends_with('_')
    };
    match servers.iter().find(|server| !is_usable(&server.name)) {
        None => Ok(()),
        Some(server) => Err(DriverError::InvalidConfig(format!(
            "MCP server name '{}' cannot be used with ZCode: use letters, digits, '-', and single \
             '_' between them",
            server.name
        ))),
    }
}

fn report_snapshot(
    settings: &mut EffectiveSettings,
    spec: &SessionSpec,
    requested_model: Option<String>,
    snapshot: &SessionSnapshot,
) {
    // ZCode got the canonical path. The report keeps the caller's spelling of the same directory.
    let requested_path = resolve_abs_cwd(&spec.workspace);
    let workspace = canonicalize_longest_ancestor(&spec.workspace);
    let reported_path = snapshot.workspace_path.as_ref().map(|path| {
        let is_same = canonicalize_longest_ancestor(path.as_ref()) == workspace;
        if is_same { &requested_path } else { path }.clone()
    });
    settings.working_directory =
        EffectiveSetting::reported_or_unverified(reported_path, Some(requested_path));
    settings.model =
        EffectiveSetting::reported_or_unverified(snapshot.model.clone(), requested_model);
    settings.effort =
        EffectiveSetting::for_effort(spec.effort.as_deref(), snapshot.effort.as_deref());
    // The login that ZCode's own settings select, plus a matching stored credential. The protocol
    // has no login report, and this does not prove that the plan is still valid.
    settings.auth_mode = EffectiveAuthMode::provider_reported(AuthMode::Subscription);
    settings.approval_behavior = EffectiveSetting::for_approval_with_mcp(
        spec.approval_policy,
        snapshot.mode.clone(),
        McpAllowEnforcer::Dolgorae,
    );
    settings.output_schema = OutputSchemaReport::effective(spec.output_schema.is_some(), false);
}

fn session_capabilities(snapshot: SessionSnapshot, can_resume: bool) -> SessionCapabilities {
    SessionCapabilities {
        resume: Some(can_resume),
        model_scope: SettingScope::Session,
        effort_scope: SettingScope::Session,
        output_schema: OutputSchemaSupport::PromptValidated,
        models: snapshot
            .models
            .into_iter()
            .map(|model| model.descriptor)
            .collect(),
        modes: vec![MODE.to_owned()],
        default_effort: snapshot.default_effort,
    }
}
