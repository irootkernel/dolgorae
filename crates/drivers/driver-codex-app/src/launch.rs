//! Subprocess launch, child environment hygiene, and `codex app-server` handshake.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use dolgorae_driver_runtime::{json_opt_bool as jb, json_str as js, json_str_owned as jso, *};
use dolgorae_spi::*;
use serde_json::{Value, json};
use tokio::process::Command;
use tokio::sync::Mutex;

use crate::protocol::{build_initialize_params, build_thread_params};
use crate::session::{CodexSession, SessionState, SharedState, run_stdout_reader};
use crate::{DRIVER_ID, QUALIFIED_VERSIONS};

const EVENT_CAP: usize = 256;
pub(crate) const CLOSE_GRACE: Duration = Duration::from_millis(500);

fn parse_auth(res: &Value) -> (EffectiveAuthMode, Option<&'static str>) {
    let rep = EffectiveAuthMode::provider_reported;
    match res.get("account").and_then(|a| js(a, &["type"])) {
        Some("chatgpt" | "chatgptAuthTokens") => (rep(AuthMode::Subscription), None),
        Some("apiKey") => (rep(AuthMode::UsageBilled), Some("apiKey")),
        _ if res.get("account").is_none_or(Value::is_null)
            && jb(res, &["requiresOpenaiAuth", "requires_openai_auth"]) == Some(true) =>
        {
            (rep(AuthMode::LoginRequired), None)
        }
        _ => (EffectiveAuthMode::unknown(), None),
    }
}

fn roots_within_cwd(sb: &Value, cwd: Option<&str>) -> bool {
    let roots = sb.get("writableRoots").or_else(|| sb.get("writable_roots"));
    let Some(arr) = roots.and_then(Value::as_array) else {
        return false;
    };
    if arr.is_empty() {
        return true;
    }
    let Some(c) = cwd else { return false };
    let cp = std::fs::canonicalize(c).unwrap_or_else(|_| Path::new(c).to_path_buf());
    arr.iter().all(|v| {
        v.as_str().is_some_and(|r| {
            r == c || std::fs::canonicalize(r).unwrap_or_else(|_| Path::new(r).to_path_buf()) == cp
        })
    })
}

fn parse_sandbox(
    sb: Option<&Value>,
    cwd: Option<&str>,
) -> (EffectiveSetting<WriteScope>, EffectiveSetting<bool>) {
    let Some(sb) = sb else {
        return Default::default();
    };
    let nv = jb(sb, &["networkAccess", "network_access"]);
    let net = EffectiveSetting::reported_or_unverified(nv, None);
    let excl = jb(sb, &["excludeSlashTmp", "exclude_slash_tmp"]) == Some(true)
        && jb(sb, &["excludeTmpdirEnvVar", "exclude_tmpdir_env_var"]) == Some(true)
        && roots_within_cwd(sb, cwd);
    let ws = match js(sb, &["type"]) {
        Some("readOnly") => EffectiveSetting::provider_reported(WriteScope::None),
        Some("workspaceWrite") if excl => {
            EffectiveSetting::provider_reported(WriteScope::WorkspaceOnly)
        }
        _ => EffectiveSetting::unverified_null(),
    };
    (ws, net)
}

fn build_effective(
    res: &Value,
    spec: &SessionSpec,
    auth_mode: EffectiveAuthMode,
    bin_id: DriverBinaryIdentity,
    effort: Option<&str>,
) -> EffectiveSettings {
    let res_cwd = jso(res, &["cwd"]);
    let (write_scope, network_access) = parse_sandbox(res.get("sandbox"), res_cwd.as_deref());
    let ap = spec.approval_policy;
    let approval_behavior = match jso(res, &["approvalPolicy", "approval_policy"]) {
        Some(p) => EffectiveSetting::provider_reported(ApprovalBehaviorValue::new(ap, Some(p))),
        None => EffectiveSetting::unverified(Some(ApprovalBehaviorValue::new(ap, None))),
    };
    let eph = res
        .get("thread")
        .and_then(|t| jb(t, &["ephemeral"]))
        .or_else(|| jb(res, &["ephemeral"]));
    let rep = EffectiveSetting::reported_or_unverified;
    let eff_setting = match spec.effort.as_deref() {
        Some(req) if effort == Some(req) => EffectiveSetting::provider_reported(req.to_owned()),
        Some(req) => EffectiveSetting::unverified(Some(req.to_owned())),
        None => rep(effort.map(str::to_owned), None),
    };
    EffectiveSettings {
        working_directory: rep(res_cwd, None),
        write_scope,
        read_scope: EffectiveSetting::unverified_null(),
        network_access,
        model: rep(jso(res, &["model"]), spec.model.clone()),
        effort: eff_setting,
        auth_mode,
        approval_behavior,
        non_persistent_history: EffectiveSetting::reported_or_unverified(eph, None),
        driver_binary: binary_identity_setting(bin_id),
        output_schema: OutputSchemaReport::effective(spec.output_schema.is_some(), true),
    }
}

pub(crate) async fn launch_session(
    binary: &Path,
    resume_id: Option<String>,
    cached_version: Option<String>,
    spec: SessionSpec,
) -> Result<CodexSession, DriverError> {
    let mut cmd = Command::new(binary);
    cmd.args(["app-server", "--stdio"]);
    ChildEnvPolicy::from_session_env(&spec.env).apply_to_tokio(&mut cmd);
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
        expect_schema: AtomicBool::new(spec.output_schema.is_some()),
        submitting: AtomicBool::new(false),
    });

    let (mut tasks, is_resume) = (Vec::new(), resume_id.is_some());
    if let Some(stderr) = stdio.stderr {
        tasks.push(stderr_tail.spawn_drain(stderr, DRIVER_ID));
    }
    let sh_r = Arc::clone(&shared);
    tasks.push(tokio::spawn(run_stdout_reader(stdio.stdout, sh_r)));

    let hs: Result<(String, Option<String>, EffectiveSettings), DriverError> = async {
        let init = shared
            .send_rpc("initialize", build_initialize_params())
            .await?;
        shared
            .write_frame(&json!({ "method": "initialized" }))
            .await?;
        let (auth, native) = match shared.send_rpc("account/read", json!({})).await {
            Ok(acct) => parse_auth(&acct),
            Err(e) if e.native_code() == Some("-32601") => (EffectiveAuthMode::unknown(), None),
            Err(e) => return Err(e),
        };
        enforce_required_auth(&auth, native)?;
        let m = if is_resume {
            "thread/resume"
        } else {
            "thread/start"
        };
        let tp = build_thread_params(resume_id.as_deref(), &spec);
        let res = shared.send_rpc(m, tp).await?;
        let effort = jso(&res, &["reasoningEffort", "reasoning_effort"]);
        let raw_tid = res
            .get("thread")
            .and_then(|t| js(t, &["id"]))
            .or_else(|| js(&res, &["threadId"]));
        let tid = raw_tid
            .map(str::to_owned)
            .or(resume_id)
            .ok_or_else(|| DriverError::Protocol("thread response missing id".into()))?;
        let ver = cached_version.or_else(|| jso(&init, &["userAgent", "user_agent"]));
        let bin_id = binary_identity_for_path(binary, ver, QUALIFIED_VERSIONS).await;
        let mut eff = build_effective(&res, &spec, auth, bin_id, effort.as_deref());
        validate_constraints(&spec.constraints, &mut eff)?;
        Ok((tid, effort, eff))
    }
    .await;

    let (provider_session_id, default_effort, effective_settings) = match hs {
        Ok(v) => v,
        Err(err) => {
            shared.writer.try_close();
            let _ = process.shutdown(CLOSE_GRACE).await;
            tasks.into_iter().for_each(|t| t.abort());
            return Err(err);
        }
    };
    let session_caps = SessionCapabilities {
        resume: Some(effective_settings.non_persistent_history.value != Some(true)),
        model_scope: SettingScope::PerTurn,
        effort_scope: SettingScope::PerTurn,
        output_schema: OutputSchemaSupport::NativePerTurn,
        default_effort,
        ..SessionCapabilities::default()
    };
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
