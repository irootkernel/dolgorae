//! Subprocess launch, child environment hygiene, and `codex app-server` handshake.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use dolgorae_driver_runtime::{
    ChildEnvPolicy, RpcCorrelator, SharedNdjsonWriter, StderrTail, binary_identity_for_path,
    binary_identity_setting, enforce_required_auth, json_arr, json_opt_bool, json_str,
    json_str_owned, json_str_vec, partition_ambient_mcps, spawn_process_group,
    validate_constraints, writable_roots_within_cwd,
};
use dolgorae_spi::*;
use serde_json::{Value, json};
use tokio::process::Command;
use tokio::sync::Mutex;

use crate::protocol::{build_initialize_params, build_thread_params};
use crate::session::{CodexSession, SessionState, SharedState, run_stdout_reader};
use crate::{DRIVER_ID, MINIMUM_VERSION};

const EVENT_CAP: usize = 256;
const MAX_MCP_STATUS_PAGES: usize = 16;
const RESTRICTED_TOOLS: &[&str] = &["apply_patch", "functions.exec"];
const FULL_TOOLS: &[&str] = &["shell", "apply_patch", "functions.exec", "sub_agents"];
pub(crate) const CLOSE_GRACE: Duration = Duration::from_millis(500);
pub(crate) const CODEX_ENV_DENYLIST: [&str; 1] = ["OPENAI_API_KEY"];

pub(crate) fn codex_env_policy(session_env: Option<&BTreeMap<String, String>>) -> ChildEnvPolicy {
    let base = session_env.map_or_else(ChildEnvPolicy::for_probe, ChildEnvPolicy::from_session_env);
    base.deny_keys(CODEX_ENV_DENYLIST)
}

fn parse_auth(res: &Value) -> (EffectiveAuthMode, Option<&'static str>) {
    let rep = EffectiveAuthMode::provider_reported;
    match res.get("account").and_then(|a| json_str(a, &["type"])) {
        Some("chatgpt" | "chatgptAuthTokens") => (rep(AuthMode::Subscription), None),
        Some("apiKey") => (rep(AuthMode::UsageBilled), Some("apiKey")),
        _ if res.get("account").is_none_or(Value::is_null)
            && json_opt_bool(res, &["requiresOpenaiAuth", "requires_openai_auth"])
                == Some(true) =>
        {
            (rep(AuthMode::LoginRequired), None)
        }
        _ => (EffectiveAuthMode::unknown(), None),
    }
}

fn parse_sandbox(
    sandbox: Option<&Value>,
    cwd: Option<&str>,
) -> (EffectiveSetting<WriteScope>, EffectiveSetting<bool>) {
    let Some(sb) = sandbox else {
        return Default::default();
    };
    let net_val = json_opt_bool(sb, &["networkAccess", "network_access"]);
    let net = EffectiveSetting::reported_or_unverified(net_val, None);
    let roots = sb
        .get("writableRoots")
        .or_else(|| sb.get("writable_roots"))
        .and_then(Value::as_array);
    let excl = json_opt_bool(sb, &["excludeSlashTmp", "exclude_slash_tmp"]) == Some(true)
        && json_opt_bool(sb, &["excludeTmpdirEnvVar", "exclude_tmpdir_env_var"]) == Some(true)
        && writable_roots_within_cwd(roots.map(Vec::as_slice), cwd);
    let ws = match json_str(sb, &["type"]) {
        Some("readOnly") => EffectiveSetting::provider_reported(WriteScope::None),
        Some("workspaceWrite") if excl => {
            EffectiveSetting::provider_reported(WriteScope::WorkspaceOnly)
        }
        _ => EffectiveSetting::unverified_null(),
    };
    (ws, net)
}

fn parse_web_search(res: &Value, desired: Option<bool>) -> EffectiveSetting<bool> {
    match res.get("webSearch").or_else(|| res.get("web_search")) {
        None | Some(Value::Null) => match desired {
            Some(val) => EffectiveSetting::dolgorae_enforced(val),
            None => EffectiveSetting::unverified_null(),
        },
        Some(Value::Bool(flag)) => EffectiveSetting::provider_reported(*flag),
        Some(Value::String(mode)) => match mode.as_str() {
            "disabled" => EffectiveSetting::provider_reported(false),
            "live" | "cached" | "indexed" => EffectiveSetting::provider_reported(true),
            _ => EffectiveSetting::unverified_null(),
        },
        Some(_) => EffectiveSetting::unverified_null(),
    }
}

async fn discover_ambient_mcps(
    shared: &SharedState,
    spec: &SessionSpec,
) -> Result<(bool, Vec<String>, Vec<String>), DriverError> {
    if !spec.constraints.isolates_config() && spec.constraints.tool_surface.is_none() {
        return Ok((true, Vec::new(), Vec::new()));
    }
    let mut names = BTreeSet::new();
    let mut complete = true;
    match shared
        .send_rpc(
            "config/read",
            json!({ "cwd": spec.workspace.to_string_lossy() }),
        )
        .await
    {
        Ok(val) if val.get("config").is_some_and(Value::is_object) => {
            if let Some(map) = val["config"].get("mcp_servers").and_then(Value::as_object) {
                names.extend(map.keys().cloned());
            }
            let (disabled, remaining) =
                partition_ambient_mcps(&spec.constraints, names, &spec.mcp_servers);
            return Ok((true, disabled, remaining));
        }
        Ok(_) => return Ok((false, Vec::new(), Vec::new())),
        Err(err) if err.native_code() == Some("-32601") => {}
        Err(DriverError::Classified { .. }) => return Ok((false, Vec::new(), Vec::new())),
        Err(err) => return Err(err),
    }
    let mut cursor = None::<String>;
    for page in 0..MAX_MCP_STATUS_PAGES {
        let params = cursor
            .as_ref()
            .map_or_else(|| json!({}), |c| json!({ "cursor": c }));
        let res = match shared.send_rpc("mcpServerStatus/list", params).await {
            Ok(val) => val,
            Err(DriverError::Classified { .. }) => {
                complete = false;
                break;
            }
            Err(err) => return Err(err),
        };
        names.extend(
            json_arr(&res, "data")
                .iter()
                .filter(|i| {
                    i.get("pluginId").is_none_or(Value::is_null)
                        && i.get("httpOrigin").is_none_or(Value::is_null)
                })
                .filter_map(|i| json_str(i, &["name"]).map(str::to_owned)),
        );
        cursor = json_str_owned(&res, &["nextCursor", "next_cursor"]);
        if cursor.is_none() {
            break;
        }
        if page + 1 == MAX_MCP_STATUS_PAGES {
            complete = false;
            break;
        }
    }
    let (disabled, remaining) = partition_ambient_mcps(&spec.constraints, names, &spec.mcp_servers);
    Ok((complete, disabled, remaining))
}

async fn list_skills_best_effort(
    shared: &SharedState,
    workspace: &Path,
) -> Result<Option<Vec<String>>, DriverError> {
    let params = json!({ "cwds": [workspace.to_string_lossy()] });
    let res = match shared.send_rpc("skills/list", params).await {
        Ok(val) => val,
        Err(DriverError::Classified { .. }) => return Ok(None),
        Err(err) => return Err(err),
    };
    let Some(data) = res.get("data").and_then(Value::as_array) else {
        return Ok(None);
    };
    let skills: BTreeSet<String> = data
        .iter()
        .flat_map(|e| json_arr(e, "skills"))
        .filter(|s| json_opt_bool(s, &["enabled"]) != Some(false))
        .filter_map(|s| json_str(s, &["name", "path"]).map(str::to_owned))
        .collect();
    Ok(Some(skills.into_iter().collect()))
}

struct ObservedMcpStatus {
    status: Option<String>,
    tools_err: Option<String>,
    tool_count: Option<usize>,
}

async fn verify_caller_mcps_attached(
    shared: &SharedState,
    thread_id: &str,
    spec: &SessionSpec,
) -> Result<EffectiveSetting<Vec<AttachedMcpServer>>, DriverError> {
    let caller_names: Vec<&str> = spec
        .mcp_servers
        .iter()
        .filter(|s| s.name != INTERNAL_MAILBOX_MCP_SERVER)
        .map(|s| s.name.as_str())
        .collect();
    if caller_names.is_empty() {
        return Ok(EffectiveSetting::dolgorae_enforced(Vec::new()));
    }
    let mut observed: BTreeMap<String, ObservedMcpStatus> = BTreeMap::new();
    let mut cursor = None::<String>;
    for page in 0..MAX_MCP_STATUS_PAGES {
        let mut params = json!({ "threadId": thread_id });
        if let Some(ref cur) = cursor {
            params["cursor"] = json!(cur);
        }
        let res = match shared.send_rpc("mcpServerStatus/list", params).await {
            Ok(val) => val,
            Err(DriverError::Classified { message, .. }) => {
                return Err(DriverError::Unsupported(format!(
                    "failed to verify caller MCP server attachment via mcpServerStatus/list: {message}"
                )));
            }
            Err(err) => return Err(err),
        };
        for item in json_arr(&res, "data") {
            if let Some(name) = json_str(item, &["name"]) {
                let status = json_str_owned(item, &["runtimeStatus", "runtime_status"]);
                let tools_err = item
                    .get("toolsError")
                    .or_else(|| item.get("tools_error"))
                    .filter(|v| !v.is_null())
                    .map(|v| {
                        v.as_str()
                            .map(str::to_owned)
                            .unwrap_or_else(|| v.to_string())
                    });
                let tool_count = item
                    .get("tools")
                    .and_then(Value::as_object)
                    .map(serde_json::Map::len);
                observed.insert(
                    name.to_owned(),
                    ObservedMcpStatus {
                        status,
                        tools_err,
                        tool_count,
                    },
                );
            }
        }
        cursor = json_str_owned(&res, &["nextCursor", "next_cursor"]);
        if cursor.is_none() || caller_names.iter().all(|n| observed.contains_key(*n)) {
            break;
        }
        if page + 1 == MAX_MCP_STATUS_PAGES {
            break;
        }
    }
    let mut attached = Vec::with_capacity(caller_names.len());
    for name in caller_names {
        let Some(obs) = observed.get(name) else {
            return Err(DriverError::Unsupported(format!(
                "caller-declared MCP server '{name}' failed to attach to Codex thread"
            )));
        };
        if let Some(err) = &obs.tools_err {
            return Err(DriverError::Unsupported(format!(
                "caller-declared MCP server '{name}' failed tool discovery: {err}"
            )));
        }
        if let Some(st) = &obs.status
            && st != "connected"
        {
            return Err(DriverError::Unsupported(format!(
                "caller-declared MCP server '{name}' is not connected (status: {st})"
            )));
        }
        let Some(count) = obs.tool_count else {
            return Err(DriverError::Unsupported(format!(
                "caller-declared MCP server '{name}' returned no tool catalog"
            )));
        };
        attached.push(AttachedMcpServer {
            name: name.to_owned(),
            attached: true,
            tool_count: count,
            runs_outside_provider_sandbox: true,
        });
    }
    Ok(EffectiveSetting::provider_reported(attached))
}

fn build_tool_surface(
    spec: &SessionSpec,
    write_scope: &EffectiveSetting<WriteScope>,
    web_search: &EffectiveSetting<bool>,
    remaining_ambient_mcps: &[String],
    mcp_discovery_ok: bool,
) -> EffectiveSetting<ToolSurfaceReport> {
    let Some(req) = spec.constraints.tool_surface.as_ref() else {
        return EffectiveSetting::unverified_null();
    };
    let effective_mcps: Vec<String> = spec
        .mcp_servers
        .iter()
        .filter(|s| s.name != INTERNAL_MAILBOX_MCP_SERVER)
        .map(|s| s.name.clone())
        .chain(remaining_ambient_mcps.iter().cloned())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let restricted = req.value.native_tools != NativeToolGroup::Full;
    let base = if restricted {
        RESTRICTED_TOOLS
    } else {
        FULL_TOOLS
    };
    let mut remaining_native_tools: Vec<String> = base.iter().map(|s| (*s).to_owned()).collect();
    if web_search.value == Some(true) || (!restricted && web_search.value != Some(false)) {
        remaining_native_tools.push("web_search".to_owned());
    }
    let sandbox_ro = write_scope.evidence != SettingEvidence::Unverified
        && write_scope.value == Some(WriteScope::None);
    let apply_patch_conflict = req.value.native_tools == NativeToolGroup::None && !sandbox_ro;
    let report = ToolSurfaceReport {
        native_tools: Some(req.value.native_tools),
        allowed_mcp_servers: effective_mcps,
        form: if restricted {
            ToolSurfaceForm::Contained
        } else {
            ToolSurfaceForm::Unrestricted
        },
        enforcer: ToolSurfaceEnforcer::Provider,
        remaining_native_tools,
    };
    if mcp_discovery_ok && !apply_patch_conflict {
        EffectiveSetting::dolgorae_enforced(report)
    } else {
        EffectiveSetting::unverified(Some(report))
    }
}

fn build_config_isolation(
    res: &Value,
    spec: &SessionSpec,
    mcp_ok: bool,
    disabled_mcps: &[String],
    skills_result: Option<Vec<String>>,
) -> ConfigIsolationReport {
    let inst_sources = json_str_vec(res, &["instructionSources", "instruction_sources"]);
    let g2_observed = inst_sources.is_some() && skills_result.is_some();
    let g1 = ConfigIsolationGroup1 {
        isolated: mcp_ok,
        hooks_removed: true,
        plugins_removed: true,
        user_mcp_servers_removed: mcp_ok,
        disabled_plugin_ids: json_str_vec(res, &["disabledPluginIds", "disabled_plugin_ids"])
            .unwrap_or_default(),
        disabled_user_mcp_servers: disabled_mcps.to_vec(),
    };
    let g2 = ConfigIsolationGroup2 {
        isolated: false,
        instructions_removed: false,
        memory_removed: true,
        skills_removed: false,
        loaded_instruction_sources: inst_sources.unwrap_or_default(),
        remaining_skills: skills_result.unwrap_or_default(),
    };
    ConfigIsolationReport::build(
        spec.constraints.config_isolation,
        g1,
        mcp_ok,
        g2,
        g2_observed,
    )
}

#[allow(clippy::too_many_arguments)]
fn build_effective(
    res: &Value,
    spec: &SessionSpec,
    auth_mode: EffectiveAuthMode,
    bin_id: DriverBinaryIdentity,
    effort: Option<&str>,
    mcp_ok: bool,
    disabled_mcps: &[String],
    remaining_mcps: &[String],
    skills_result: Option<Vec<String>>,
    mcp_servers: EffectiveSetting<Vec<AttachedMcpServer>>,
) -> EffectiveSettings {
    let res_cwd = json_str_owned(res, &["cwd"]);
    let (write_scope, network_access) = parse_sandbox(res.get("sandbox"), res_cwd.as_deref());
    let web_search = parse_web_search(res, spec.constraints.desired_web_search());
    let tool_surface = build_tool_surface(spec, &write_scope, &web_search, remaining_mcps, mcp_ok);
    let config_isolation = build_config_isolation(res, spec, mcp_ok, disabled_mcps, skills_result);
    let eph = res
        .get("thread")
        .and_then(|t| json_opt_bool(t, &["ephemeral"]))
        .or_else(|| json_opt_bool(res, &["ephemeral"]));
    let ap_raw = json_str_owned(res, &["approvalPolicy", "approval_policy"]);
    let model_raw = json_str_owned(res, &["model"]);
    let read_roots = if spec
        .constraints
        .read_roots
        .as_ref()
        .is_none_or(|r| r.value.is_empty())
    {
        EffectiveSetting::dolgorae_enforced(Vec::new())
    } else {
        EffectiveSetting::unverified_null()
    };
    EffectiveSettings {
        working_directory: EffectiveSetting::reported_or_unverified(res_cwd, None),
        write_scope,
        read_scope: EffectiveSetting::unverified_null(),
        read_roots,
        network_access,
        model: EffectiveSetting::reported_or_unverified(model_raw, spec.model.clone()),
        effort: EffectiveSetting::for_effort(spec.effort.as_deref(), effort),
        auth_mode,
        tool_surface,
        web_search,
        config_isolation,
        mcp_servers,
        approval_behavior: EffectiveSetting::for_approval_with_mcp(
            spec.approval_policy,
            ap_raw,
            McpAllowEnforcer::Dolgorae,
        ),
        non_persistent_history: EffectiveSetting::reported_or_unverified(eph, None),
        driver_binary: binary_identity_setting(bin_id),
        output_schema: OutputSchemaReport::effective(spec.output_schema.is_some(), true),
    }
}

fn version_from_user_agent(ua: &str) -> String {
    if let Some((_, ver)) = ua.split_whitespace().next().and_then(|t| t.split_once('/'))
        && ver.as_bytes().first().is_some_and(u8::is_ascii_digit)
        && ver.contains('.')
    {
        return format!("codex-cli {ver}");
    }
    ua.to_owned()
}

pub(crate) async fn launch_session(
    binary: &Path,
    resume_id: Option<String>,
    cached_version: Option<String>,
    spec: SessionSpec,
) -> Result<CodexSession, DriverError> {
    let mut cmd = Command::new(binary);
    cmd.args(["app-server", "--stdio"]);
    codex_env_policy(Some(&spec.env)).apply_to_tokio(&mut cmd);
    let (process, stdio) = spawn_process_group(&mut cmd)?;

    let (event_tx, event_rx) = event_channel(EVENT_CAP);
    let stderr_tail = StderrTail::new();
    let shared = Arc::new(SharedState {
        writer: SharedNdjsonWriter::new(stdio.stdin, "codex stdin closed"),
        rpc: RpcCorrelator::new(),
        state: Mutex::new(SessionState::default()),
        stderr_tail: stderr_tail.clone(),
        event_tx,
        workspace: spec.workspace.clone(),
        access: spec.access,
        policy: spec.approval_policy,
        allowed_mcp_servers: mcp_allow_rule_servers(&spec.mcp_servers),
        expect_schema: AtomicBool::new(spec.output_schema.is_some()),
        submitting: AtomicBool::new(false),
    });

    let mut tasks = Vec::new();
    if let Some(stderr) = stdio.stderr {
        tasks.push(stderr_tail.spawn_drain(stderr, DRIVER_ID));
    }
    tasks.push(tokio::spawn(run_stdout_reader(
        stdio.stdout,
        Arc::clone(&shared),
    )));

    let handshake: Result<(String, Option<String>, EffectiveSettings), DriverError> = async {
        let init = shared
            .send_rpc("initialize", build_initialize_params())
            .await?;
        shared
            .write_frame(&json!({ "method": "initialized" }))
            .await?;
        let (auth, native_code) = match shared.send_rpc("account/read", json!({})).await {
            Ok(acct) => parse_auth(&acct),
            Err(err) if err.native_code() == Some("-32601") => (EffectiveAuthMode::unknown(), None),
            Err(err) => return Err(err),
        };
        enforce_required_auth(&auth, native_code)?;
        let (mcp_ok, disabled_mcps, remaining_mcps) = discover_ambient_mcps(&shared, &spec).await?;
        let method = if resume_id.is_some() {
            "thread/resume"
        } else {
            "thread/start"
        };
        let params = build_thread_params(resume_id.as_deref(), &spec, &disabled_mcps);
        let res = shared.send_rpc(method, params).await?;
        let skills = if spec.constraints.isolates_config() {
            list_skills_best_effort(&shared, &spec.workspace).await?
        } else {
            None
        };
        let effort = json_str_owned(&res, &["reasoningEffort", "reasoning_effort"]);
        let thread_id = res
            .get("thread")
            .and_then(|t| json_str(t, &["id"]))
            .or_else(|| json_str(&res, &["threadId"]))
            .map(str::to_owned)
            .or(resume_id)
            .ok_or_else(|| DriverError::Protocol("thread response missing id".into()))?;
        let attached_mcps = verify_caller_mcps_attached(&shared, &thread_id, &spec).await?;
        let version = cached_version
            .or_else(|| json_str(&init, &["userAgent", "user_agent"]).map(version_from_user_agent));
        let bin_id = binary_identity_for_path(binary, version, MINIMUM_VERSION).await;
        let mut eff = build_effective(
            &res,
            &spec,
            auth,
            bin_id,
            effort.as_deref(),
            mcp_ok,
            &disabled_mcps,
            &remaining_mcps,
            skills,
            attached_mcps,
        );
        validate_constraints(&spec.constraints, &mut eff)?;
        Ok((thread_id, effort, eff))
    }
    .await;

    let (provider_session_id, default_effort, effective_settings) = match handshake {
        Ok(val) => val,
        Err(err) => {
            shared.writer.try_close();
            let _ = process.shutdown(CLOSE_GRACE).await;
            tasks.into_iter().for_each(|task| task.abort());
            return Err(err);
        }
    };
    let resumable = effective_settings.non_persistent_history.value != Some(true);
    let session_caps = SessionCapabilities::per_turn_native(resumable, default_effort);
    Ok(CodexSession {
        provider_session_id,
        session_caps,
        effective_settings,
        session_effort: spec.effort,
        session_schema: spec.output_schema,
        shared,
        event_rx: Some(event_rx),
        process,
        closed: AtomicBool::new(false),
        tasks: Mutex::new(tasks),
    })
}
