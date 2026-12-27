//! Subprocess launch, child environment hygiene, constraint wiring, and ACP v1 handshake.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use dolgorae_driver_runtime::*;
use dolgorae_spi::*;
use serde_json::json;
use tokio::process::Command;
use tokio::sync::{Mutex as AsyncMutex, OnceCell};

use crate::protocol::*;
use crate::session::{AgySession, EffortRpcError, EffortState, SessionShared, run_stdout_reader};
use crate::{DRIVER_ID, MINIMUM_VERSION};

const EVENT_CHANNEL_CAPACITY: usize = 256;
pub(crate) const CLOSE_GRACE: Duration = Duration::from_millis(500);
pub(crate) const AGY_ENV_DENYLIST: [&str; 3] = [
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "GOOGLE_GENAI_USE_VERTEXAI",
];

pub(crate) fn agy_env_policy(session_env: Option<&BTreeMap<String, String>>) -> ChildEnvPolicy {
    let base = session_env.map_or_else(ChildEnvPolicy::for_probe, ChildEnvPolicy::from_session_env);
    base.deny_keys(AGY_ENV_DENYLIST)
}

fn is_mcp_attach_rpc_error(err: &DriverError) -> bool {
    use DriverErrorKind as K;
    let DriverError::Classified {
        kind,
        message,
        native_code,
    } = err
    else {
        return false;
    };
    !matches!(
        kind,
        K::Auth | K::Quota | K::RateLimit | K::Timeout | K::ProcessExit
    ) && (message.to_ascii_lowercase().contains("mcp")
        || native_code
            .as_deref()
            .is_some_and(|c| c.to_ascii_lowercase().contains("mcp")))
}

fn build_tool_surface(spec: &SessionSpec) -> EffectiveSetting<ToolSurfaceReport> {
    use ToolSurfaceForm::{Contained, Unrestricted};
    let Some(req) = spec.constraints.tool_surface.as_ref() else {
        return EffectiveSetting::unverified_null();
    };
    let mcps: Vec<String> = spec
        .mcp_servers
        .iter()
        .filter(|s| s.name != INTERNAL_MAILBOX_MCP_SERVER)
        .map(|s| s.name.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let (form, tools): (ToolSurfaceForm, &[&str]) = match req.value.native_tools {
        NativeToolGroup::Full => (
            Unrestricted,
            &["execute", "read", "edit", "search_web", "invoke_subagent"],
        ),
        NativeToolGroup::WorkspaceFiles => (
            Contained,
            &["read", "edit", "search_web", "invoke_subagent"],
        ),
        NativeToolGroup::None => (Contained, &["read", "search_web", "invoke_subagent"]),
    };
    let rep = ToolSurfaceReport {
        native_tools: Some(req.value.native_tools),
        allowed_mcp_servers: mcps,
        form,
        enforcer: ToolSurfaceEnforcer::Dolgorae,
        remaining_native_tools: tools.iter().map(|s| (*s).to_owned()).collect(),
    };
    EffectiveSetting::unverified(Some(rep))
}

fn is_auth_32000(method: &str, err: &DriverError) -> bool {
    matches!(err, DriverError::Classified { kind: DriverErrorKind::Auth, message, .. }
        if message.starts_with(&format!("rpc '{method}': JSON-RPC error -32000:")))
}

pub(crate) async fn launch_session(
    binary: &Path,
    resume_id: Option<String>,
    cached_version: Option<String>,
    spec: SessionSpec,
) -> Result<AgySession, DriverError> {
    let (_, rr_canon) = match spec.constraints.read_roots.as_ref() {
        Some(rr) if !rr.value.is_empty() => validate_read_roots(&rr.value)?,
        _ => (Vec::new(), Vec::new()),
    };
    let mut use_iso = spec.constraints.isolates_config();
    let opt_iso = spec
        .constraints
        .config_isolation
        .is_some_and(|c| c.value && !c.required);
    loop {
        let mut iso_guard = PrivateTempDir(
            use_iso
                .then(|| create_private_temp_dir("dolgorae-agy-gemini"))
                .transpose()?,
        );

        let mut cmd = Command::new(binary);
        cmd.current_dir(&spec.workspace)
            .args(["acp", "--stdio", "--process-per-session"]);
        if let Some(ref dir) = iso_guard.0 {
            cmd.args(["--gemini-dir"])
                .arg(dir)
                .arg("--include-default-customizations=false");
        }
        for root in &rr_canon {
            cmd.arg("--add-dir").arg(root);
        }
        if spec.constraints.write_scope.is_some()
            || spec.constraints.network_access.is_some_and(|n| !n.value)
        {
            cmd.arg("--sandbox");
        }
        agy_env_policy(Some(&spec.env)).apply_to_tokio(&mut cmd);

        let (process, stdio) = spawn_process_group(&mut cmd)?;
        let (event_tx, event_rx) = event_channel(EVENT_CHANNEL_CAPACITY);
        let stderr_tail = StderrTail::new();
        let shared = Arc::new(SessionShared {
            writer: SharedNdjsonWriter::new(stdio.stdin, "session stdin is closed"),
            rpc: RpcCorrelator::new(),
            pending: StdMutex::new(PendingInteractionTable::default()),
            active_turn: StdMutex::new(None),
            effort: StdMutex::new(EffortState::default()),
            emit_mu: AsyncMutex::new(()),
            submitting: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            event_tx,
            workspace: canonicalize_longest_ancestor(&spec.workspace),
            access: spec.access,
            read_only: spec.constraints.is_read_only(spec.access),
            approval_policy: spec.approval_policy,
            native_tools: spec
                .constraints
                .tool_surface
                .as_ref()
                .map(|t| t.value.native_tools),
            allowed_mcp_servers: mcp_allow_rule_servers(&spec.mcp_servers),
            read_roots: rr_canon.clone(),
            stderr_tail: stderr_tail.clone(),
        });

        let mut tasks = Vec::new();
        if let Some(stderr) = stdio.stderr {
            tasks.push(stderr_tail.spawn_drain(stderr, DRIVER_ID));
        }
        tasks.push(tokio::spawn(run_stdout_reader(
            stdio.stdout,
            Arc::clone(&shared),
        )));

        let mut can_retry = false;
        let hs = run_handshake(
            &shared,
            binary,
            &spec,
            resume_id.as_deref(),
            cached_version.clone(),
            rr_canon.is_empty(),
            use_iso,
            &mut can_retry,
        );
        match hs.await {
            Ok((provider_session_id, caps, session_caps, effective_settings)) => {
                return Ok(AgySession {
                    provider_session_id,
                    supports_close: caps.supports_close,
                    session_caps,
                    effective_settings,
                    events: Some(event_rx),
                    shared,
                    process,
                    close_rpc_done: OnceCell::new(),
                    tasks: AsyncMutex::new(tasks),
                    isolated_config_dir: iso_guard.0.take(),
                });
            }
            Err(err) => {
                shared.writer.try_close();
                let proof = process.shutdown(CLOSE_GRACE).await;
                tasks.into_iter().for_each(|t| t.abort());
                let ok = iso_guard.remove_now() && proof.pgid_empty != PgidEmptyStatus::NotEmpty;
                if use_iso && opt_iso && can_retry && ok {
                    use_iso = false;
                    continue;
                }
                return Err(err);
            }
        }
    }
}

type HandshakeOut = (
    String,
    AgentSessionCaps,
    SessionCapabilities,
    EffectiveSettings,
);

#[allow(clippy::too_many_arguments)]
async fn run_handshake(
    shared: &SessionShared,
    binary: &Path,
    spec: &SessionSpec,
    resume_id: Option<&str>,
    cached_version: Option<String>,
    no_read_roots: bool,
    isolated: bool,
    can_retry: &mut bool,
) -> Result<HandshakeOut, DriverError> {
    let init = shared.rpc("initialize", build_initialize_params()).await?;
    let caps = parse_session_caps(&init);
    let (method, fallback_sid) = match resume_id {
        Some(_) if !caps.supports_resume => {
            return Err(DriverError::Unsupported("ACP agent lacks resume".into()));
        }
        Some(rid) => ("session/resume", Some(rid)),
        None => ("session/new", None),
    };
    let has_caller_mcps = spec
        .mcp_servers
        .iter()
        .any(|s| s.name != INTERNAL_MAILBOX_MCP_SERVER);
    let session_res = match shared
        .rpc(method, build_session_params(spec, resume_id))
        .await
    {
        Ok(res) => res,
        Err(e) if has_caller_mcps && is_mcp_attach_rpc_error(&e) => {
            return Err(DriverError::Unsupported(e.to_string()));
        }
        Err(e) => {
            *can_retry = isolated && is_auth_32000(method, &e);
            return Err(e);
        }
    };
    let sid = json_str(&session_res, &["sessionId"])
        .filter(|s| !s.is_empty())
        .or(fallback_sid)
        .map(str::to_owned)
        .ok_or_else(|| DriverError::Protocol("session/new missing sessionId".into()))?;

    let (auth_mode, auth_code) = parse_auth_mode(&session_res);
    enforce_required_auth(&auth_mode, auth_code.as_deref())?;
    let mcp_servers = parse_attached_mcps(&session_res, &spec.mcp_servers)?;

    let session_caps = parse_session_capabilities(caps, &session_res);
    let mut mode = extract_current_mode(&session_res);
    let mut model = extract_current_model(&session_res);

    if spec.constraints.is_read_only(spec.access) {
        let mid = select_readonly_mode(&session_res).ok_or_else(|| {
            DriverError::Unsupported("no read-only or ask mode for ReadOnly".into())
        })?;
        let r = shared
            .rpc("session/set_mode", json!({"sessionId": sid, "modeId": mid}))
            .await?;
        mode = extract_current_mode(&r).or(Some(mid));
    }
    if let Some(m) = spec.model.as_deref() {
        let r = shared
            .rpc("session/set_model", json!({"sessionId": sid, "modelId": m}))
            .await?;
        model = extract_current_model(&r);
    }

    let effort_ok = session_caps.effort_scope != SettingScope::Unsupported;
    let base_effort = if let Some(eff) = spec.effort.as_deref() {
        match shared.set_effort(&sid, eff).await {
            Ok(a) => a,
            Err(EffortRpcError::Ignorable) => {
                return Err(DriverError::InvalidConfig(format!(
                    "rejected effort '{eff}'"
                )));
            }
            Err(EffortRpcError::Fatal(e)) => return Err(e),
        }
    } else {
        session_caps.default_effort.clone()
    };
    shared.init_effort(
        effort_ok,
        base_effort.clone().or_else(|| spec.effort.clone()),
    );

    let ver = init
        .get("agentInfo")
        .and_then(|i| json_str(i, &["version"]))
        .filter(|v| !v.trim().is_empty())
        .map(|v| v.trim().to_owned())
        .or(cached_version);
    let bin_id = binary_identity_for_path(binary, ver, MINIMUM_VERSION).await;
    let read_roots = if no_read_roots {
        EffectiveSetting::dolgorae_enforced(Vec::new())
    } else {
        EffectiveSetting::unverified_null()
    };
    let (mut g1, mut g2): (ConfigIsolationGroup1, ConfigIsolationGroup2) = Default::default();
    if isolated {
        (g1.plugins_removed, g1.user_mcp_servers_removed) = (true, true);
        (g2.instructions_removed, g2.skills_removed) = (true, true);
    }
    let mut eff = EffectiveSettings {
        working_directory: EffectiveSetting::reported_or_unverified(
            json_str_owned(&session_res, &["cwd"]),
            Some(resolve_abs_cwd(&spec.workspace)),
        ),
        read_roots,
        model: EffectiveSetting::reported_or_unverified(model, spec.model.clone()),
        effort: EffectiveSetting::for_effort(spec.effort.as_deref(), base_effort.as_deref()),
        auth_mode,
        tool_surface: build_tool_surface(spec),
        web_search: EffectiveSetting::provider_reported(true),
        config_isolation: ConfigIsolationReport::build(
            spec.constraints.config_isolation,
            g1,
            false,
            g2,
            false,
        ),
        mcp_servers,
        approval_behavior: EffectiveSetting::for_approval_with_mcp(
            spec.approval_policy,
            mode,
            McpAllowEnforcer::Dolgorae,
        ),
        driver_binary: binary_identity_setting(bin_id),
        output_schema: OutputSchemaReport::effective(spec.output_schema.is_some(), false),
        ..EffectiveSettings::default()
    };
    validate_constraints(&spec.constraints, &mut eff)?;
    Ok((sid, caps, session_caps, eff))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn is_mcp_attach_rpc_error_only_matches_non_lifecycle_classified_mcp_errors() {
        assert!(!is_mcp_attach_rpc_error(&DriverError::Timeout(
            "mcp timeout".into()
        )));
        assert!(!is_mcp_attach_rpc_error(&DriverError::ProcessExited(
            "mcp crashed".into()
        )));
        assert!(!is_mcp_attach_rpc_error(&DriverError::Io(
            std::io::Error::other("mcp broken pipe")
        )));
        for kind in [
            DriverErrorKind::Timeout,
            DriverErrorKind::Auth,
            DriverErrorKind::Quota,
            DriverErrorKind::RateLimit,
            DriverErrorKind::ProcessExit,
        ] {
            assert!(!is_mcp_attach_rpc_error(&DriverError::classified(
                kind,
                "mcp error",
                None
            )));
        }
        assert!(is_mcp_attach_rpc_error(&DriverError::classified(
            DriverErrorKind::Protocol,
            "rpc 'session/new': mcp attach failed",
            None,
        )));
        assert!(is_mcp_attach_rpc_error(&DriverError::classified(
            DriverErrorKind::ProviderErrorUnknown,
            "rpc failed",
            Some("MCP_CONNECT_FAILED".into()),
        )));
        assert!(!is_mcp_attach_rpc_error(&DriverError::classified(
            DriverErrorKind::Protocol,
            "unrelated error",
            None,
        )));
    }
}
