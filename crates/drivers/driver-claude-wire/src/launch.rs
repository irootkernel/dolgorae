//! Subprocess launch, private `--mcp-config` lifecycle, child env hygiene, and constraint wiring.

use crate::session::{ClaudeSession, SharedState, lock_std, run_stdout_reader};
use crate::{CLAUDE_ENV_DENYLIST, DRIVER_ID, PROBE_TIMEOUT, QUALIFIED_VERSIONS};
use dolgorae_driver_runtime::*;
use dolgorae_spi::*;
use serde_json::{Map, Value, json};
#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Arc, Mutex as StdMutex, atomic::AtomicBool},
    time::Duration,
};
use tokio::process::Command;
use tokio::sync::{Mutex as AsyncMutex, oneshot};
const EVENT_CAP: usize = 256;
const INIT_TIMEOUT: Duration = Duration::from_secs(10);
const MCP_POLL_INTERVAL: Duration = Duration::from_millis(150);
const EARLY_SID_WAIT: Duration = Duration::from_millis(25);
const STDERR_FLUSH_WAIT: Duration = Duration::from_millis(100);
pub(crate) const CLOSE_GRACE: Duration = Duration::from_millis(500);
const READ_ONLY_DISALLOWED: [&str; 4] = ["Edit", "Write", "NotebookEdit", "MultiEdit"];
const WORKSPACE_RO_TOOLS: &str = "Read,Glob,Grep";
const WORKSPACE_RW_TOOLS: &str = "Read,Edit,Write,MultiEdit,NotebookEdit,Glob,Grep";
const FULL_NATIVE_TOOLS: &str =
    "Bash,Read,Edit,Write,MultiEdit,NotebookEdit,Glob,Grep,WebFetch,Agent";
const BASE_LAUNCH_ARGS: &str = "-p --verbose --input-format stream-json --output-format stream-json \
    --include-partial-messages --replay-user-messages --permission-prompts host \
    --permission-prompt-tool stdio --permission-mode manual";

async fn poll_caller_mcp_status(
    shared: &SharedState,
    servers: &[McpServerInjection],
) -> Result<EffectiveSetting<Vec<AttachedMcpServer>>, DriverError> {
    let is_caller =
        |n: &str| n != INTERNAL_MAILBOX_MCP_SERVER && servers.iter().any(|s| s.name == n);
    let is_p = |v: &Value| {
        json_str(v, &["status", "runtimeStatus"]).is_some_and(|s| s.eq_ignore_ascii_case("pending"))
    };
    let deadline = tokio::time::Instant::now() + INIT_TIMEOUT;
    loop {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        let body = shared
            .control_rpc("mcp_status", rem)
            .await
            .map_err(|e| match e {
                DriverError::Protocol(m) | DriverError::Timeout(m) => DriverError::Unsupported(m),
                other => other,
            })?;
        let node = ["mcpServers", "mcp_servers", "servers"]
            .into_iter()
            .find_map(|k| body.get(k))
            .or_else(|| body.is_array().then_some(&body))
            .ok_or_else(|| DriverError::Unsupported("mcp_status missing mcpServers".into()))?;
        let pend = if let Some(a) = node.as_array() {
            a.iter()
                .any(|e| json_str(e, &["name", "serverName"]).is_some_and(is_caller) && is_p(e))
        } else {
            node.as_object()
                .is_some_and(|m| m.iter().any(|(k, v)| is_caller(k) && is_p(v)))
        };
        if !pend || tokio::time::Instant::now() + MCP_POLL_INTERVAL * 2 >= deadline {
            return verify_attached_mcps_from_value(Some(node), servers);
        }
        tokio::time::sleep(MCP_POLL_INTERVAL).await;
    }
}
pub(crate) fn claude_env_policy(session_env: Option<&BTreeMap<String, String>>) -> ChildEnvPolicy {
    let base = session_env.map_or_else(ChildEnvPolicy::for_probe, ChildEnvPolicy::from_session_env);
    CLAUDE_ENV_DENYLIST
        .into_iter()
        .fold(base, |p, k| p.deny_key(k))
}
pub(crate) fn is_usage_billed_key_source(raw: Option<&str>) -> Option<String> {
    let s = raw?.trim();
    (!s.is_empty() && !s.eq_ignore_ascii_case("none")).then(|| s.to_owned())
}
pub(crate) fn parse_auth_status(v: &Value) -> (EffectiveAuthMode, Option<String>) {
    let rep = EffectiveAuthMode::provider_reported;
    if let Some(s) = is_usage_billed_key_source(json_str(v, &["apiKeySource", "api_key_source"])) {
        return (rep(AuthMode::UsageBilled), Some(s));
    }
    let method = json_str(v, &["authMethod", "auth_method"]).map(str::trim);
    let low = method.map(str::to_ascii_lowercase);
    if matches!(
        low.as_deref(),
        Some(
            "api_key"
                | "apikey"
                | "external_api_key"
                | "console"
                | "third_party"
                | "api_key_helper"
        )
    ) {
        return (rep(AuthMode::UsageBilled), method.map(str::to_owned));
    }
    if let Some(p) = json_str(v, &["apiProvider", "api_provider"])
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("firstparty"))
    {
        return (rep(AuthMode::UsageBilled), Some(p.to_owned()));
    }
    match json_opt_bool(v, &["loggedIn", "logged_in"]) {
        Some(true) if matches!(low.as_deref(), Some("claude.ai" | "oauth" | "subscription")) => {
            (rep(AuthMode::Subscription), None)
        }
        Some(false) => (rep(AuthMode::LoginRequired), None),
        _ => (EffectiveAuthMode::unknown(), None),
    }
}
async fn probe_auth_status(binary: &Path, workspace: &Path) -> (EffectiveAuthMode, Option<String>) {
    let mut cmd = Command::new(binary);
    cmd.args(["auth", "status", "--json"])
        .current_dir(workspace);
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    claude_env_policy(None).apply_to_tokio(&mut cmd);
    tokio::time::timeout(PROBE_TIMEOUT, cmd.output())
        .await
        .ok()
        .and_then(Result::ok)
        .and_then(|o| serde_json::from_slice::<Value>(&o.stdout).ok())
        .map_or((EffectiveAuthMode::unknown(), None), |v| {
            parse_auth_status(&v)
        })
}
fn validate_claude_mcp_names(servers: &[McpServerInjection]) -> Result<(), DriverError> {
    if let Some(bad) = servers.iter().find(|s| {
        let n = s.name.as_str();
        n.is_empty()
            || n.starts_with('_')
            || n.ends_with('_')
            || n.contains("__")
            || !n
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    }) {
        return Err(DriverError::InvalidConfig(format!(
            "invalid claude MCP server name '{}'",
            bad.name
        )));
    }
    Ok(())
}
pub(crate) enum SessionMode {
    Start(String),
    Resume(String),
}
/// Owns a `0700` private temporary directory containing a `0600` `--mcp-config` file.
pub(crate) struct McpConfigGuard {
    dir: StdMutex<PrivateTempDir>,
    pub(crate) file_path: PathBuf,
}
impl McpConfigGuard {
    pub(crate) fn create(servers: &[McpServerInjection]) -> Result<Self, DriverError> {
        let dir_path = create_private_temp_dir("dolgorae-claude-mcp")?;
        let dir = PrivateTempDir(Some(dir_path.clone()));
        let file_path = dir_path.join("mcp-config.json");
        let map: Map<String, Value> = servers
            .iter()
            .map(|s| {
                let c = s.command.to_string_lossy();
                (
                    s.name.clone(),
                    json!({"type": "stdio", "command": c, "args": s.args, "env": s.env}),
                )
            })
            .collect();
        let bytes = serde_json::to_vec(&json!({"mcpServers": map}))
            .map_err(|e| DriverError::InvalidConfig(format!("encode mcp config: {e}")))?;
        let mut oo = OpenOptions::new();
        oo.write(true).create_new(true);
        #[cfg(unix)]
        oo.mode(0o600);
        let mut f = oo.open(&file_path)?;
        f.write_all(&bytes)?;
        f.flush()?;
        #[cfg(unix)]
        fs::set_permissions(&file_path, fs::Permissions::from_mode(0o600))?;
        Ok(Self {
            dir: StdMutex::new(dir),
            file_path,
        })
    }
    pub(crate) fn cleanup(&self) {
        let _ = lock_std(&self.dir).remove_now();
    }
}
fn is_full_surface(c: &SessionConstraints) -> bool {
    c.tool_surface
        .as_ref()
        .is_some_and(|t| t.value.native_tools == NativeToolGroup::Full)
}
fn needs_restricted(spec: &SessionSpec, rr_canon: &[PathBuf]) -> bool {
    let c = &spec.constraints;
    !is_full_surface(c)
        && (c.write_scope.is_some()
            || c.read_scope
                .is_some_and(|r| r.value == ReadScope::WorkspaceOnly)
            || !rr_canon.is_empty()
            || c.network_access.is_some_and(|n| !n.value)
            || c.is_restricted_surface())
}
pub(crate) fn build_launch_args(
    spec: &SessionSpec,
    mode: &SessionMode,
    mcp_path: &Path,
    rr_canon: &[PathBuf],
) -> Result<Vec<String>, DriverError> {
    let (c, is_ro) = (
        &spec.constraints,
        spec.constraints.is_read_only(spec.access),
    );
    let mut args: Vec<String> = BASE_LAUNCH_ARGS
        .split_whitespace()
        .map(str::to_owned)
        .collect();
    let push2 = |a: &mut Vec<String>, k: &str, v: String| a.extend([k.into(), v]);
    for (flag, val) in [
        ("--model", spec.model.as_deref()),
        ("--effort", spec.effort.as_deref()),
        ("--append-system-prompt", spec.role_instructions.as_deref()),
    ] {
        if let Some(v) = val.filter(|s| !s.is_empty()) {
            push2(&mut args, flag, v.into());
        }
    }
    if let Some(schema) = &spec.output_schema {
        let enc = serde_json::to_string(schema)
            .map_err(|e| DriverError::InvalidConfig(format!("encode output_schema: {e}")))?;
        push2(&mut args, "--json-schema", enc);
    }
    match mode {
        SessionMode::Start(sid) => push2(&mut args, "--session-id", sid.clone()),
        SessionMode::Resume(rid) if !rid.is_empty() => push2(&mut args, "--resume", rid.clone()),
        SessionMode::Resume(_) => {
            return Err(DriverError::InvalidConfig(
                "empty provider_session_id".into(),
            ));
        }
    }
    if needs_restricted(spec, rr_canon) {
        args.push("--restricted".into());
    }
    if c.isolates_config() {
        push2(&mut args, "--setting-sources", String::new());
    }
    if c.non_persistent_history.is_some_and(|e| e.value) {
        args.push("--no-session-persistence".into());
    }
    args.push("--strict-mcp-config".into());
    push2(&mut args, "--mcp-config", mcp_path.to_string_lossy().into());
    for dir in rr_canon {
        push2(&mut args, "--add-dir", dir.to_string_lossy().into());
    }
    let mut tools_set = false;
    if let Some(ts) = c
        .tool_surface
        .as_ref()
        .filter(|t| t.value.native_tools != NativeToolGroup::Full)
    {
        tools_set = true;
        let base = match ts.value.native_tools {
            NativeToolGroup::None => "",
            NativeToolGroup::WorkspaceFiles if is_ro => WORKSPACE_RO_TOOLS,
            NativeToolGroup::WorkspaceFiles => WORKSPACE_RW_TOOLS,
            NativeToolGroup::Full => unreachable!(),
        };
        let csv = match (base.is_empty(), c.desired_web_search() == Some(true)) {
            (true, true) => "WebSearch".into(),
            (false, true) => format!("{base},WebSearch"),
            (_, false) => base.into(),
        };
        push2(&mut args, "--tools", csv);
    }
    let allowed = mcp_allow_rule_servers(&spec.mcp_servers);
    if !allowed.is_empty() {
        push2(
            &mut args,
            "--allowedTools",
            allowed
                .iter()
                .map(|s| format!("mcp__{s}__*"))
                .collect::<Vec<_>>()
                .join(","),
        );
    }
    let mut dis: Vec<String> = Vec::new();
    let mut add = |list: &[&str]| {
        list.iter()
            .for_each(|&t| push_unique_str(&mut dis, Some(t)))
    };
    if is_ro {
        add(&READ_ONLY_DISALLOWED);
    }
    if !tools_set {
        let net_off = c.network_access.is_some_and(|n| !n.value) && !is_full_surface(c);
        if net_off {
            add(&["Bash", "WebFetch", "Agent"]);
        }
        if c.desired_web_search() == Some(false)
            || (net_off && !c.web_search.is_some_and(|w| w.value))
        {
            add(&["WebSearch", "WebFetch"]);
        }
    }
    if !dis.is_empty() {
        args.push("--disallowedTools".into());
        args.extend(dis);
    }
    Ok(args)
}
fn build_effective_settings(
    spec: &SessionSpec,
    rr: (&[String], &[PathBuf]),
    auth_mode: EffectiveAuthMode,
    mcp_servers: EffectiveSetting<Vec<AttachedMcpServer>>,
    bin_id: DriverBinaryIdentity,
    faults: (bool, bool),
) -> EffectiveSettings {
    use EffectiveSetting as Es;
    let ((rr_display, rr_canon), (sb_fault, ws_forced)) = (rr, faults);
    let (c, is_ro) = (
        &spec.constraints,
        spec.constraints.is_read_only(spec.access),
    );
    let (full, restricted) = (is_full_surface(c), needs_restricted(spec, rr_canon));
    let shell_off = restricted && !sb_fault && !full;
    let net_off = c.network_access.is_some_and(|n| !n.value);
    let web_search = if ws_forced {
        Es::provider_reported(true)
    } else {
        match c.desired_web_search() {
            Some(v) => Es::dolgorae_enforced(v),
            None if net_off && shell_off => Es::dolgorae_enforced(false),
            None => Es::unverified_null(),
        }
    };
    let tool_surface = c
        .tool_surface
        .as_ref()
        .map_or_else(Es::unverified_null, |r| {
            let (form, csv) = match r.value.native_tools {
                NativeToolGroup::None => (ToolSurfaceForm::Removed, ""),
                NativeToolGroup::WorkspaceFiles if is_ro => {
                    (ToolSurfaceForm::Contained, WORKSPACE_RO_TOOLS)
                }
                NativeToolGroup::WorkspaceFiles => (ToolSurfaceForm::Contained, WORKSPACE_RW_TOOLS),
                NativeToolGroup::Full => (ToolSurfaceForm::Unrestricted, FULL_NATIVE_TOOLS),
            };
            let drop_wf = full && web_search.value == Some(false);
            let mut rem: Vec<String> = csv
                .split(',')
                .filter(|s| !s.is_empty() && !(drop_wf && *s == "WebFetch"))
                .map(str::to_owned)
                .collect();
            if web_search.value == Some(true) || (full && web_search.value != Some(false)) {
                rem.push("WebSearch".into());
            }
            let allowed_mcp_servers = spec
                .mcp_servers
                .iter()
                .filter(|s| s.name != INTERNAL_MAILBOX_MCP_SERVER)
                .map(|s| s.name.clone())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            let rep = ToolSurfaceReport {
                native_tools: Some(r.value.native_tools),
                allowed_mcp_servers,
                form,
                enforcer: ToolSurfaceEnforcer::Provider,
                remaining_native_tools: rem,
            };
            if full || !sb_fault {
                Es::dolgorae_enforced(rep)
            } else {
                Es::unverified(Some(rep))
            }
        });
    let iso = c.isolates_config();
    let (mut g1, mut g2): (ConfigIsolationGroup1, ConfigIsolationGroup2) = Default::default();
    if iso {
        (g1.isolated, g1.hooks_removed) = (true, true);
        (g1.plugins_removed, g1.user_mcp_servers_removed) = (true, true);
        (g2.isolated, g2.instructions_removed) = (true, true);
        (g2.memory_removed, g2.skills_removed) = (true, true);
    }
    fn enf<T>(ok: bool, v: T) -> EffectiveSetting<T> {
        if ok {
            EffectiveSetting::dolgorae_enforced(v)
        } else {
            EffectiveSetting::unverified_null()
        }
    }
    let ws_val = if is_ro {
        WriteScope::None
    } else {
        WriteScope::WorkspaceOnly
    };
    let ws_ok = !ws_forced
        || c.web_search.is_some_and(|w| w.value)
        || ToolSurfaceReport::web_search_decoupled(c);
    let net_ok = c
        .network_access
        .is_some_and(|n| n.value || (shell_off && ws_ok));
    let read_scope = match c.read_scope {
        Some(r) if r.value == ReadScope::Unrestricted && !restricted => {
            Es::dolgorae_enforced(ReadScope::Unrestricted)
        }
        Some(_) => enf(shell_off, ReadScope::WorkspaceOnly),
        None => Es::unverified_null(),
    };
    EffectiveSettings {
        working_directory: Es::dolgorae_enforced(resolve_abs_cwd(&spec.workspace)),
        write_scope: enf(c.write_scope.is_some() && shell_off, ws_val),
        read_scope,
        read_roots: enf(rr_display.is_empty() || shell_off, rr_display.to_vec()),
        network_access: enf(net_ok, c.network_access.is_some_and(|n| n.value)),
        model: Es::unverified(spec.model.clone().filter(|s| !s.is_empty())),
        effort: Es::for_effort(spec.effort.as_deref().filter(|s| !s.is_empty()), None),
        auth_mode,
        tool_surface,
        web_search,
        config_isolation: ConfigIsolationReport::build(c.config_isolation, g1, iso, g2, false),
        mcp_servers,
        approval_behavior: Es::for_approval_with_mcp(
            spec.approval_policy,
            None,
            McpAllowEnforcer::Provider,
        ),
        non_persistent_history: c
            .non_persistent_history
            .map_or_else(Es::unverified_null, |e| Es::dolgorae_enforced(e.value)),
        driver_binary: binary_identity_setting(bin_id),
        output_schema: OutputSchemaReport::effective(spec.output_schema.is_some(), true),
    }
}

pub(crate) async fn launch_session(
    binary: &Path,
    mode: SessionMode,
    probed_version: &StdMutex<Option<String>>,
    spec: SessionSpec,
) -> Result<ClaudeSession, DriverError> {
    validate_claude_mcp_names(&spec.mcp_servers)?;
    let (rr_display, rr_canon) = match spec.constraints.read_roots.as_ref() {
        Some(rr) if !rr.value.is_empty() => validate_read_roots(&rr.value)?,
        _ => (Vec::new(), Vec::new()),
    };
    let mcp_config = McpConfigGuard::create(&spec.mcp_servers)?;
    let restricted = needs_restricted(&spec, &rr_canon);
    let auth_dir = (spec.constraints.isolates_config() || restricted)
        .then(|| mcp_config.file_path.parent())
        .flatten()
        .unwrap_or(&spec.workspace);
    let (auth_mode, auth_code) = probe_auth_status(binary, auth_dir).await;
    enforce_required_auth(&auth_mode, auth_code.as_deref())?;

    let args = build_launch_args(&spec, &mode, &mcp_config.file_path, &rr_canon)?;
    let mut cmd = Command::new(binary);
    cmd.args(&args).current_dir(&spec.workspace);
    claude_env_policy(Some(&spec.env)).apply_to_tokio(&mut cmd);
    if spec.constraints.isolates_config() {
        cmd.env("CLAUDE_CODE_DISABLE_AUTO_MEMORY", "1");
    }
    let (process, stdio) = spawn_process_group(&mut cmd)?;

    let (event_tx, event_rx) = event_channel(EVENT_CAP);
    let stderr_tail = StderrTail::new();
    let requested_effort = spec.effort.clone().filter(|s| !s.is_empty());
    let (sid_tx, sid_rx) = oneshot::channel();
    let init_sid = match &mode {
        SessionMode::Start(id) | SessionMode::Resume(id) => id.clone(),
    };
    let access = if spec.constraints.is_read_only(spec.access) {
        AccessMode::ReadOnly
    } else {
        spec.access
    };
    let shared = Arc::new(SharedState {
        writer: SharedNdjsonWriter::new(stdio.stdin, "claude stdin closed"),
        event_tx,
        emit_mu: AsyncMutex::new(()),
        workspace: canonicalize_longest_ancestor(&spec.workspace),
        access,
        restricted,
        web_search_decoupled: ToolSurfaceReport::web_search_decoupled(&spec.constraints),
        approval_policy: spec.approval_policy,
        read_roots: rr_canon.clone(),
        allowed_mcp_servers: mcp_allow_rule_servers(&spec.mcp_servers),
        session_output_schema: spec.output_schema.clone(),
        session_id: StdMutex::new(init_sid),
        effective_settings: StdMutex::new(EffectiveSettings::default()),
        active_turn: StdMutex::new(None),
        pending: StdMutex::new(PendingInteractionTable::default()),
        control_waiters: StdMutex::new(HashMap::new()),
        sid_tx: StdMutex::new(Some(sid_tx)),
        submitting: AtomicBool::new(false),
        closed: AtomicBool::new(false),
        stderr_tail: stderr_tail.clone(),
        process,
        mcp_config,
    });
    let tasks: Vec<_> = std::iter::once(tokio::spawn(run_stdout_reader(
        stdio.stdout,
        Arc::clone(&shared),
    )))
    .chain(stdio.stderr.map(|p| stderr_tail.spawn_drain(p, DRIVER_ID)))
    .collect();
    let mut session = ClaudeSession {
        provider_session_id: String::new(),
        session_caps: SessionCapabilities {
            model_scope: SettingScope::Session,
            effort_scope: SettingScope::Session,
            output_schema: OutputSchemaSupport::NativeSessionOnly,
            default_effort: requested_effort,
            ..Default::default()
        },
        events: Some(event_rx),
        shared: Arc::clone(&shared),
        tasks: AsyncMutex::new(tasks),
    };
    let setup_billed = || {
        if lock_std(&shared.effective_settings).auth_mode.value == AuthMode::UsageBilled {
            Err(DriverError::classified(
                DriverErrorKind::Auth,
                "usage-billed authentication detected during setup",
                Some("usage_billed".into()),
            ))
        } else {
            Ok(())
        }
    };
    let setup_res: Result<EffectiveSettings, DriverError> = async {
        let init_body = match shared.control_rpc("initialize", INIT_TIMEOUT).await {
            Ok(v) => v,
            Err(DriverError::Io(_) | DriverError::ProcessExited(_)) => {
                let mut ts = session.tasks.lock().await;
                if ts.len() > 1 {
                    let _ = tokio::time::timeout(STDERR_FLUSH_WAIT, ts.remove(1)).await;
                }
                let msg = shared.stderr_tail.last_line().map_or_else(
                    || "claude exited before initialize".into(),
                    |t| format!("claude exited before initialize: {t}"),
                );
                return Err(DriverError::ProcessExited(msg));
            }
            Err(e) => return Err(e),
        };
        if let Some(s) = json_str(&init_body, &["session_id"]).filter(|s| !s.is_empty()) {
            *lock_std(&shared.session_id) = s.to_owned();
        } else if let Ok(Ok(early)) = tokio::time::timeout(EARLY_SID_WAIT, sid_rx).await {
            *lock_std(&shared.session_id) = early;
        }
        let sb_fault =
            json_opt_bool(&init_body, &["restricted", "sandbox_enforced"]) == Some(false);
        let ws_forced = json_opt_bool(&init_body, &["web_search_enabled"]) == Some(true)
            || json_arr(&init_body, "tools")
                .iter()
                .any(|v| v.as_str() == Some("WebSearch"));
        let mcp_servers = if spec
            .mcp_servers
            .iter()
            .any(|s| s.name != INTERNAL_MAILBOX_MCP_SERVER)
        {
            poll_caller_mcp_status(&shared, &spec.mcp_servers).await?
        } else {
            EffectiveSetting::dolgorae_enforced(Vec::new())
        };
        let mut ver = lock_std(probed_version).clone();
        if ver.is_none() {
            ver = probe_binary(
                binary,
                &["--version"],
                PROBE_TIMEOUT,
                &claude_env_policy(None),
            )
            .await
            .cli_version;
            if let Some(ref s) = ver {
                *lock_std(probed_version) = Some(s.clone());
            }
        }
        let bin_id = binary_identity_for_path(binary, ver, QUALIFIED_VERSIONS).await;
        let mut eff = build_effective_settings(
            &spec,
            (&rr_display, &rr_canon),
            auth_mode,
            mcp_servers,
            bin_id,
            (sb_fault, ws_forced),
        );
        validate_constraints(&spec.constraints, &mut eff)?;
        setup_billed()?;
        Ok(eff)
    }
    .await;
    let eff = match setup_res {
        Ok(eff) => eff,
        Err(err) => {
            let _ = session.close().await;
            return Err(setup_billed().err().unwrap_or(err));
        }
    };
    session.session_caps.resume = Some(eff.non_persistent_history.value != Some(true));
    *lock_std(&shared.effective_settings) = eff;
    session.provider_session_id = lock_std(&shared.session_id).clone();
    Ok(session)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use dolgorae_spi::ApprovalPolicy;

    use super::*;

    #[test]
    fn launch_args_never_pass_bare_and_add_disallowed_tools_for_readonly() {
        let spec = SessionSpec {
            workspace: PathBuf::from("/tmp/ws"),
            role_instructions: Some("be concise".to_owned()),
            model: Some("sonnet".to_owned()),
            effort: Some("high".to_owned()),
            access: AccessMode::ReadOnly,
            approval_policy: ApprovalPolicy::Interactive,
            output_schema: Some(json!({"type": "object"})),
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: Default::default(),
        };
        let args = build_launch_args(
            &spec,
            &SessionMode::Resume("sess-42".to_owned()),
            Path::new("/tmp/p/mcp.json"),
            &[],
        )
        .expect("args");
        assert!(!args.iter().any(|a| a == "--bare"));
        assert!(!args.iter().any(|a| a == "--session-id"));
        assert!(args.iter().any(|a| a == "-p"));
        assert!(args.iter().any(|a| a == "--verbose"));
        assert!(
            args.windows(2)
                .any(|w| w == ["--input-format", "stream-json"])
        );
        assert!(
            args.windows(2)
                .any(|w| w == ["--output-format", "stream-json"])
        );
        assert!(args.iter().any(|a| a == "--include-partial-messages"));
        assert!(args.iter().any(|a| a == "--replay-user-messages"));
        assert!(args.iter().any(|a| a == "--strict-mcp-config"));
        assert!(
            args.windows(2)
                .any(|w| w == ["--mcp-config", "/tmp/p/mcp.json"])
        );
        assert!(
            args.windows(2)
                .any(|w| w == ["--permission-mode", "manual"])
        );
        assert!(
            args.windows(2)
                .any(|w| w == ["--permission-prompts", "host"])
        );
        assert!(
            args.windows(2)
                .any(|w| w == ["--permission-prompt-tool", "stdio"])
        );
        assert!(args.windows(2).any(|w| w == ["--resume", "sess-42"]));
        assert!(args.iter().any(|a| a == "--disallowedTools"));
        for tool in READ_ONLY_DISALLOWED {
            assert!(args.iter().any(|a| a == tool));
        }

        let start_args = build_launch_args(
            &spec,
            &SessionMode::Start("uuid-start-1".to_owned()),
            Path::new("/tmp/p/mcp.json"),
            &[],
        )
        .expect("start args");
        assert!(
            start_args
                .windows(2)
                .any(|w| w == ["--session-id", "uuid-start-1"])
        );
        assert!(!start_args.iter().any(|a| a == "--resume"));
    }
}
