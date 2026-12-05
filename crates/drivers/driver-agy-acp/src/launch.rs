//! Subprocess launch, child environment hygiene, and ACP v1 handshake.

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use dolgorae_driver_runtime::{
    ChildEnvPolicy, RpcCorrelator, SharedNdjsonWriter, StderrTail, binary_identity_for_path,
    binary_identity_setting, json_str, spawn_process_group,
};
use dolgorae_spi::{
    AccessMode, DriverError, EffectiveSettings, SessionCapabilities, SessionSpec, SettingScope,
    event_channel,
};
use serde_json::json;
use tokio::process::Command;
use tokio::sync::{Mutex as AsyncMutex, OnceCell};

use crate::protocol::{
    AgentSessionCaps, build_initialize_params, build_session_params, parse_session_capabilities,
    parse_session_caps, select_readonly_mode,
};
use crate::session::{AgySession, EffortState, RPC_TIMEOUT, SessionShared, run_stdout_reader};
use crate::{DRIVER_ID, QUALIFIED_VERSIONS};

const EVENT_CHANNEL_CAPACITY: usize = 256;
pub(crate) const CLOSE_GRACE: Duration = Duration::from_millis(500);

fn normalize_agent_version(ver: &str) -> String {
    let trimmed = ver.trim();
    if trimmed.as_bytes().first().is_some_and(u8::is_ascii_digit) {
        format!("agy {trimmed}")
    } else {
        trimmed.to_owned()
    }
}

pub(crate) async fn launch_session(
    binary: &Path,
    resume_id: Option<String>,
    cached_version: Option<String>,
    spec: SessionSpec,
) -> Result<AgySession, DriverError> {
    let mut cmd = Command::new(binary);
    cmd.args(["acp", "--stdio", "--process-per-session"]);
    ChildEnvPolicy::from_session_env(&spec.env).apply_to_tokio(&mut cmd);
    let (process, stdio) = spawn_process_group(&mut cmd)?;

    let (event_tx, event_rx) = event_channel(EVENT_CHANNEL_CAPACITY);
    let stderr_tail = StderrTail::new();
    let shared = Arc::new(SessionShared {
        writer: SharedNdjsonWriter::new(stdio.stdin, "session stdin is closed"),
        rpc: RpcCorrelator::new(),
        pending: StdMutex::new(HashMap::new()),
        active_turn: StdMutex::new(None),
        effort: StdMutex::new(EffortState::default()),
        emit_mu: AsyncMutex::new(()),
        submitting: AtomicBool::new(false),
        closed: AtomicBool::new(false),
        event_tx,
        workspace: spec.workspace.clone(),
        access: spec.access,
        approval_policy: spec.approval_policy,
        stderr_tail: stderr_tail.clone(),
    });

    // Start stderr drainer and stdout reader BEFORE `initialize` so interleaved
    // `session/update` notifications during `session/new` never deadlock RPC waiters.
    let mut tasks = Vec::new();
    if let Some(stderr) = stdio.stderr {
        tasks.push(stderr_tail.spawn_drain(stderr, DRIVER_ID));
    }
    tasks.push(tokio::spawn(run_stdout_reader(
        stdio.stdout,
        Arc::clone(&shared),
    )));

    let handshake =
        run_handshake(&shared, binary, &spec, resume_id.as_deref(), cached_version).await;
    match handshake {
        Ok((provider_session_id, caps, session_caps, effective_settings)) => Ok(AgySession {
            provider_session_id,
            supports_close: caps.supports_close,
            session_caps,
            effective_settings,
            events: Some(event_rx),
            shared,
            process,
            close_rpc_done: OnceCell::new(),
            tasks: AsyncMutex::new(tasks),
        }),
        Err(err) => {
            shared.writer.try_close();
            let _ = process.shutdown(CLOSE_GRACE).await;
            tasks.into_iter().for_each(|task| task.abort());
            Err(err)
        }
    }
}

async fn run_handshake(
    shared: &SessionShared,
    binary: &Path,
    spec: &SessionSpec,
    resume_id: Option<&str>,
    cached_version: Option<String>,
) -> Result<
    (
        String,
        AgentSessionCaps,
        SessionCapabilities,
        EffectiveSettings,
    ),
    DriverError,
> {
    let init = shared
        .send_rpc("initialize", build_initialize_params(), RPC_TIMEOUT)
        .await?;
    let caps = parse_session_caps(&init);

    let (method, fallback_sid) = match resume_id {
        Some(_) if !caps.supports_resume => {
            return Err(DriverError::Unsupported(
                "ACP agent does not advertise sessionCapabilities.resume".to_owned(),
            ));
        }
        Some(rid) => ("session/resume", Some(rid)),
        None => ("session/new", None),
    };
    let params = build_session_params(spec, resume_id);
    let session_res = shared.send_rpc(method, params, RPC_TIMEOUT).await?;
    let sid = json_str(&session_res, &["sessionId"])
        .filter(|s| !s.is_empty())
        .or(fallback_sid)
        .map(str::to_owned)
        .ok_or_else(|| DriverError::Protocol("session/new missing sessionId".to_owned()))?;

    let session_caps = parse_session_capabilities(caps, &session_res);

    if spec.access == AccessMode::ReadOnly {
        let mode_id = select_readonly_mode(&session_res).ok_or_else(|| {
            DriverError::Unsupported(
                "provider did not advertise a read-only or ask-before-edits mode for AccessMode::ReadOnly"
                    .to_owned(),
            )
        })?;
        shared
            .send_rpc(
                "session/set_mode",
                json!({"sessionId": sid, "modeId": mode_id}),
                RPC_TIMEOUT,
            )
            .await?;
    }
    if let Some(model) = spec.model.as_deref() {
        let p = json!({"sessionId": sid, "modelId": model});
        shared.send_rpc("session/set_model", p, RPC_TIMEOUT).await?;
    }

    let effort_supported = session_caps.effort_scope != SettingScope::Unsupported;
    let baseline_effort = if let Some(effort) = spec.effort.as_deref() {
        let applied = shared
            .set_effort(&sid, effort)
            .await
            .map_err(|e| e.into_driver_error(effort))?;
        Some(applied)
    } else {
        session_caps.default_effort.clone()
    };
    shared.init_effort(effort_supported, baseline_effort);

    let version = cached_version.or_else(|| {
        init.get("agentInfo")
            .and_then(|info| json_str(info, &["version"]))
            .filter(|v| !v.trim().is_empty())
            .map(normalize_agent_version)
    });
    let bin_id = binary_identity_for_path(binary, version, QUALIFIED_VERSIONS).await;
    let effective_settings = EffectiveSettings {
        driver_binary: binary_identity_setting(bin_id),
        ..EffectiveSettings::default()
    };
    Ok((sid, caps, session_caps, effective_settings))
}
