//! Subprocess launch, pre-creation auth check, child environment hygiene, constraint wiring,
//! and ACP v1 handshake for unified Grok Build CLI v2.0.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use dolgorae_driver_runtime::*;
use dolgorae_spi::*;
use serde_json::{Value, json};
use tokio::process::Command;
use tokio::sync::{Mutex as AsyncMutex, OnceCell};

use crate::protocol::*;
use crate::session::{EffortState, GrokSession, SessionShared, run_stdout_reader};
use crate::{DRIVER_ID, MINIMUM_VERSION, PROBE_TIMEOUT, normalize_grok_version};

const EVENT_CHANNEL_CAPACITY: usize = 256;
pub(crate) const CLOSE_GRACE: Duration = Duration::from_secs(2);
pub(crate) const DEFAULT_RESUME_RETRY_BACKOFF: Duration = Duration::from_millis(500);
const MAX_RESUME_RETRIES: u8 = 60;
pub(crate) const GROK_ENV_DENYLIST: [&str; 2] = ["XAI_API_KEY", "CURSOR_API_KEY"];

pub(crate) fn grok_env_policy(session_env: Option<&BTreeMap<String, String>>) -> ChildEnvPolicy {
    let base = session_env.map_or_else(ChildEnvPolicy::for_probe, ChildEnvPolicy::from_session_env);
    base.deny_keys(GROK_ENV_DENYLIST)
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
    let Some(req) = spec.constraints.tool_surface.as_ref() else {
        return EffectiveSetting::unverified_null();
    };
    let mcps: BTreeSet<_> = spec
        .mcp_servers
        .iter()
        .filter(|s| s.name != INTERNAL_MAILBOX_MCP_SERVER)
        .map(|s| s.name.clone())
        .collect();
    EffectiveSetting::unverified(Some(ToolSurfaceReport {
        native_tools: Some(req.value.native_tools),
        allowed_mcp_servers: mcps.into_iter().collect(),
        form: if req.value.native_tools == NativeToolGroup::Full {
            ToolSurfaceForm::Unrestricted
        } else {
            ToolSurfaceForm::Contained
        },
        enforcer: ToolSurfaceEnforcer::Dolgorae,
        remaining_native_tools: ["Shell", "Read", "Write", "StrReplace", "SendToAgent"]
            .map(str::to_owned)
            .into(),
    }))
}

async fn probe_cli_auth(binary: &Path, ws: &Path) -> (EffectiveAuthMode, Option<String>) {
    let run = |args: &'static [&'static str]| async move {
        let mut cmd = Command::new(binary);
        cmd.current_dir(ws)
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        grok_env_policy(None).apply_to_tokio(&mut cmd);
        let out = tokio::time::timeout(PROBE_TIMEOUT, cmd.output())
            .await
            .ok()?
            .ok()?;
        out.status
            .success()
            .then(|| serde_json::from_slice(&out.stdout).ok())
            .flatten()
    };
    let (w, a) = tokio::join!(
        run(&["whoami", "--format", "json"]),
        run(&["about", "--json"])
    );
    parse_cli_auth_mode(w.as_ref(), a.as_ref())
}

pub(crate) async fn launch_session(
    binary: &Path,
    resume_id: Option<String>,
    cached_version: Option<String>,
    resume_retry_backoff: Duration,
    spec: SessionSpec,
) -> Result<GrokSession, DriverError> {
    let (_, rr_canon) = match spec.constraints.read_roots.as_ref() {
        Some(rr) if !rr.value.is_empty() => validate_read_roots(&rr.value)?,
        _ => (Vec::new(), Vec::new()),
    };

    let (auth_mode, auth_code) = probe_cli_auth(binary, &spec.workspace).await;
    enforce_required_auth(&auth_mode, auth_code.as_deref())?;
    let mut cmd = Command::new(binary);
    cmd.current_dir(&spec.workspace).args([
        "--permission-mode",
        "default",
        "agent",
        "--no-leader",
        "stdio",
    ]);
    grok_env_policy(Some(&spec.env)).apply_to_tokio(&mut cmd);

    let (process, stdio) = spawn_process_group(&mut cmd)?;
    let (event_tx, event_rx) = event_channel(EVENT_CHANNEL_CAPACITY);
    let stderr_tail = StderrTail::new();
    let preamble = build_first_turn_preamble(
        spec.role_instructions.as_deref(),
        spec.output_schema.as_ref(),
    );
    let shared = Arc::new(SessionShared {
        writer: SharedNdjsonWriter::new(stdio.stdin, "session stdin is closed"),
        rpc: RpcCorrelator::new(),
        pending: StdMutex::new(PendingInteractionTable::default()),
        active_turn: StdMutex::new(None),
        effort: StdMutex::new(EffortState::default()),
        first_turn_preamble: StdMutex::new(preamble),
        emit_mu: AsyncMutex::new(()),
        submitting: AtomicBool::new(false),
        closed: AtomicBool::new(false),
        event_tx,
        workspace: canonicalize_longest_ancestor(&spec.workspace),
        access: if spec.constraints.is_read_only(spec.access) {
            AccessMode::ReadOnly
        } else {
            spec.access
        },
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

    let mut tasks = stdio
        .stderr
        .map(|s| stderr_tail.spawn_drain(s, DRIVER_ID))
        .into_iter()
        .collect::<Vec<_>>();
    tasks.push(tokio::spawn(run_stdout_reader(
        stdio.stdout,
        Arc::clone(&shared),
    )));
    let (provider_session_id, caps, session_caps, effective_settings) = match run_handshake(
        &shared,
        binary,
        &spec,
        resume_id.as_deref(),
        cached_version,
        resume_retry_backoff,
        rr_canon.is_empty(),
        auth_mode,
    )
    .await
    {
        Ok(out) => out,
        Err(err) => {
            shared.writer.try_close();
            let _ = process.shutdown(CLOSE_GRACE).await;
            tasks.into_iter().for_each(|t| t.abort());
            return Err(err);
        }
    };
    Ok(GrokSession {
        provider_session_id,
        supports_close: caps.supports_close,
        session_caps,
        effective_settings,
        events: Some(event_rx),
        shared,
        process,
        close_rpc_done: OnceCell::new(),
        tasks: AsyncMutex::new(tasks),
    })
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
    resume_retry_backoff: Duration,
    no_read_roots: bool,
    auth_mode: EffectiveAuthMode,
) -> Result<HandshakeOut, DriverError> {
    let init_p = json!({"protocolVersion": 1, "clientCapabilities": {}, "clientInfo": {"name": "dolgorae", "version": env!("CARGO_PKG_VERSION")}});
    let init = shared.rpc("initialize", init_p).await?;
    let caps = parse_session_caps(&init);
    let (method, fallback_sid) = match resume_id {
        Some(_) if !caps.supports_resume => {
            return Err(DriverError::Unsupported("ACP agent lacks resume".into()));
        }
        Some(rid) => ("session/resume", Some(rid)),
        None => ("session/new", None),
    };
    let params = build_session_params(spec, resume_id);
    let mut attempt = 0u8;
    let res = loop {
        match shared.rpc(method, params.clone()).await {
            Ok(res) => break res,
            Err(e)
                if resume_id.is_some()
                    && e.native_code() == Some("held_by_other_process")
                    && attempt < MAX_RESUME_RETRIES =>
            {
                attempt += 1;
                tokio::time::sleep(resume_retry_backoff).await;
            }
            Err(e)
                if spec
                    .mcp_servers
                    .iter()
                    .any(|s| s.name != INTERNAL_MAILBOX_MCP_SERVER)
                    && is_mcp_attach_rpc_error(&e) =>
            {
                return Err(DriverError::Unsupported(e.to_string()));
            }
            Err(e) => return Err(e),
        }
    };
    let sid = json_str(&res, &["sessionId"])
        .filter(|s| !s.is_empty())
        .or(fallback_sid)
        .map(str::to_owned)
        .ok_or_else(|| DriverError::Protocol("session/new missing sessionId".into()))?;
    let mcp_node = res
        .get("mcpServers")
        .or_else(|| res.get("mcp_servers"))
        .or_else(|| res.pointer("/_meta/mcpServers"));
    let mcp_servers = verify_attached_mcps_from_value(mcp_node, &spec.mcp_servers)?;
    let session_caps = parse_session_capabilities(caps, &res);
    let (mut mode, mut model) = (extract_current_mode(&res), extract_current_model(&res));
    if spec.constraints.is_read_only(spec.access) {
        let mid = select_readonly_mode(&res)
            .ok_or_else(|| DriverError::Unsupported("no read-only/ask/plan mode".into()))?;
        mode = extract_current_mode(
            &shared
                .rpc("session/set_mode", json!({"sessionId": sid, "modeId": mid}))
                .await?,
        )
        .or(Some(mid));
    }
    if let Some(m) = spec.model.as_deref() {
        model = extract_current_model(
            &shared
                .rpc("session/set_model", json!({"sessionId": sid, "modelId": m}))
                .await?,
        )
        .or(model);
    }
    let effort_ok = session_caps.effort_scope != SettingScope::Unsupported;
    let base_effort = match spec.effort.as_deref() {
        Some(eff) => shared.set_effort(&sid, eff, true).await?,
        None => session_caps.default_effort.clone(),
    };
    shared.init_effort(
        effort_ok,
        base_effort.clone().or_else(|| spec.effort.clone()),
    );
    let ver = init
        .pointer("/_meta/agentVersion")
        .or_else(|| init.pointer("/agentInfo/version"))
        .and_then(Value::as_str)
        .and_then(normalize_grok_version)
        .or(cached_version);
    let bin_id = binary_identity_for_path(binary, ver, MINIMUM_VERSION).await;
    let cwd = res
        .pointer("/_meta/currentWorkingDirectory")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or_else(|| json_str_owned(&res, &["cwd"]));
    let mut eff = EffectiveSettings {
        working_directory: EffectiveSetting::reported_or_unverified(
            cwd,
            Some(resolve_abs_cwd(&spec.workspace)),
        ),
        read_roots: if no_read_roots {
            EffectiveSetting::dolgorae_enforced(Vec::new())
        } else {
            EffectiveSetting::unverified_null()
        },
        model: EffectiveSetting::reported_or_unverified(model, spec.model.clone()),
        effort: EffectiveSetting::for_effort(spec.effort.as_deref(), base_effort.as_deref()),
        auth_mode,
        tool_surface: build_tool_surface(spec),
        web_search: EffectiveSetting::provider_reported(true),
        config_isolation: ConfigIsolationReport::build(
            spec.constraints.config_isolation,
            Default::default(),
            false,
            Default::default(),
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
    fn is_mcp_attach_rpc_error_ignores_lifecycle_errors() {
        assert!(!is_mcp_attach_rpc_error(&DriverError::classified(
            DriverErrorKind::Auth,
            "mcp auth error",
            None
        )));
        assert!(is_mcp_attach_rpc_error(&DriverError::classified(
            DriverErrorKind::Protocol,
            "rpc 'session/new': mcp attach failed",
            None
        )));
    }
}
