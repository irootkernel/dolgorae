//! Subprocess launch, child environment hygiene, and `codex app-server` handshake.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use dolgorae_driver_runtime::{
    ChildEnvPolicy, RpcCorrelator, SharedNdjsonWriter, StderrTail, json_str, json_str_owned,
    spawn_process_group,
};
use dolgorae_spi::{
    DriverError, OutputSchemaSupport, SessionCapabilities, SessionSpec, SettingScope, event_channel,
};
use serde_json::json;
use tokio::process::Command;
use tokio::sync::Mutex;

use crate::DRIVER_ID;
use crate::protocol::{build_initialize_params, build_thread_params};
use crate::session::{CodexSession, ReaderContext, SessionState, SharedState, run_stdout_reader};

const EVENT_CAP: usize = 256;
pub(crate) const CLOSE_GRACE: Duration = Duration::from_millis(500);

pub(crate) async fn launch_session(
    binary: &Path,
    resume_id: Option<String>,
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
        expect_schema: AtomicBool::new(spec.output_schema.is_some()),
        submitting: AtomicBool::new(false),
    });

    let mut tasks = Vec::new();
    if let Some(stderr) = stdio.stderr {
        tasks.push(stderr_tail.spawn_drain(stderr, DRIVER_ID));
    }
    let ctx = ReaderContext {
        shared: Arc::clone(&shared),
        event_tx: event_tx.clone(),
        workspace: spec.workspace.clone(),
        access: spec.access,
        policy: spec.approval_policy,
    };
    tasks.push(tokio::spawn(run_stdout_reader(stdio.stdout, ctx)));

    let handshake: Result<(String, Option<String>), DriverError> = async {
        shared
            .send_rpc("initialize", build_initialize_params())
            .await?;
        shared
            .write_frame(&json!({ "method": "initialized" }))
            .await?;
        let method = if resume_id.is_some() {
            "thread/resume"
        } else {
            "thread/start"
        };
        let res = shared
            .send_rpc(method, build_thread_params(resume_id.as_deref(), &spec))
            .await?;
        let default_effort = json_str_owned(&res, &["reasoningEffort", "reasoning_effort"]);
        let tid = res
            .get("thread")
            .and_then(|t| json_str(t, &["id"]))
            .or_else(|| json_str(&res, &["threadId"]))
            .map(str::to_owned)
            .or(resume_id)
            .ok_or_else(|| DriverError::Protocol("thread response missing id".into()))?;
        Ok((tid, default_effort))
    }
    .await;

    let (provider_session_id, default_effort) = match handshake {
        Ok(pair) => pair,
        Err(err) => {
            shared.writer.try_close();
            let _ = process.shutdown(CLOSE_GRACE).await;
            for t in tasks {
                t.abort();
            }
            return Err(err);
        }
    };

    let session_caps = SessionCapabilities {
        resume: Some(true),
        model_scope: SettingScope::PerTurn,
        effort_scope: SettingScope::PerTurn,
        output_schema: OutputSchemaSupport::NativePerTurn,
        models: Vec::new(),
        modes: Vec::new(),
        default_effort,
    };

    Ok(CodexSession {
        provider_session_id,
        session_caps,
        session_effort: spec.effort,
        session_schema: spec.output_schema,
        shared,
        event_tx,
        event_rx: Some(event_rx),
        process,
        closed: AtomicBool::new(false),
        tasks_joined: AtomicBool::new(false),
        tasks: Mutex::new(tasks),
    })
}
