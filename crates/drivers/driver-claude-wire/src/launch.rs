//! Subprocess launch, private `--mcp-config` file lifecycle, child environment hygiene,
//! initialize handshake, and binary identity probing for Claude Code `stream-json`.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

use dolgorae_driver_runtime::*;
use dolgorae_spi::*;
use serde_json::{Map, Value, json};
use tokio::process::Command;
use tokio::sync::{Mutex as AsyncMutex, oneshot};
use uuid::Uuid;

use crate::protocol::encode_control_request;
use crate::session::{ClaudeSession, InitHandshake, SharedState, lock_std, run_stdout_reader};
use crate::{DRIVER_ID, PROBE_TIMEOUT, QUALIFIED_VERSIONS};

const EVENT_CAP: usize = 256;
const INIT_TIMEOUT: Duration = Duration::from_secs(10);
const EARLY_SID_WAIT: Duration = Duration::from_millis(25);
const STDERR_FLUSH_WAIT: Duration = Duration::from_millis(100);
pub(crate) const CLOSE_GRACE: Duration = Duration::from_millis(500);

const READ_ONLY_DISALLOWED: [&str; 4] = ["Edit", "Write", "NotebookEdit", "MultiEdit"];

pub(crate) enum SessionMode {
    Start(String),
    Resume(String),
}

impl SessionMode {
    pub(crate) fn session_id(&self) -> &str {
        match self {
            Self::Start(id) | Self::Resume(id) => id,
        }
    }
}

/// Owns a `0700` private temporary directory containing a `0600` `--mcp-config` file.
pub(crate) struct McpConfigGuard {
    dir: StdMutex<PrivateTempDir>,
    file_path: PathBuf,
}

impl McpConfigGuard {
    pub(crate) fn create(servers: &[McpServerInjection]) -> Result<Self, DriverError> {
        let dir_path = create_private_temp_dir("dolgorae-claude-mcp")?;
        let dir_guard = PrivateTempDir(Some(dir_path.clone()));
        #[cfg(unix)]
        fs::set_permissions(&dir_path, fs::Permissions::from_mode(0o700))?;

        let file_path = dir_path.join("mcp-config.json");
        let map: Map<String, Value> = servers
            .iter()
            .map(|s| {
                let env: Map<_, _> = s
                    .env
                    .iter()
                    .map(|(k, v)| (k.clone(), Value::String(v.clone())))
                    .collect();
                let v = json!({"type": "stdio", "command": s.command.to_string_lossy(), "args": s.args, "env": env});
                (s.name.clone(), v)
            })
            .collect();
        let bytes = serde_json::to_vec(&json!({"mcpServers": map}))
            .map_err(|e| DriverError::InvalidConfig(format!("encode mcp config: {e}")))?;

        let mut oo = OpenOptions::new();
        oo.write(true).create_new(true);
        #[cfg(unix)]
        oo.mode(0o600);
        oo.open(&file_path)
            .and_then(|mut f| {
                f.write_all(&bytes)?;
                f.flush()?;
                #[cfg(unix)]
                fs::set_permissions(&file_path, fs::Permissions::from_mode(0o600))?;
                Ok(())
            })
            .map_err(DriverError::Io)?;

        Ok(Self {
            dir: StdMutex::new(dir_guard),
            file_path,
        })
    }

    pub(crate) fn file_path(&self) -> &Path {
        &self.file_path
    }

    pub(crate) fn cleanup(&self) {
        let _ = lock_std(&self.dir).remove_now();
    }
}

pub(crate) fn build_launch_args(
    spec: &SessionSpec,
    session_mode: &SessionMode,
    mcp_config_path: &Path,
) -> Result<Vec<String>, DriverError> {
    let base = [
        "-p",
        "--verbose",
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--include-partial-messages",
        "--replay-user-messages",
        "--permission-prompts",
        "host",
        "--permission-prompt-tool",
        "stdio",
        "--permission-mode",
        "manual",
    ];
    let mut args: Vec<String> = base.into_iter().map(str::to_owned).collect();

    for (flag, val) in [
        ("--model", spec.model.as_deref()),
        ("--effort", spec.effort.as_deref()),
        ("--append-system-prompt", spec.role_instructions.as_deref()),
    ] {
        if let Some(v) = val.filter(|s| !s.is_empty()) {
            args.extend([flag.to_owned(), v.to_owned()]);
        }
    }
    if let Some(schema) = &spec.output_schema {
        let encoded = serde_json::to_string(schema)
            .map_err(|e| DriverError::InvalidConfig(format!("encode output_schema: {e}")))?;
        args.extend(["--json-schema".to_owned(), encoded]);
    }
    match session_mode {
        SessionMode::Start(sid) => {
            args.extend(["--session-id".to_owned(), sid.clone()]);
        }
        SessionMode::Resume(rid) => {
            if rid.is_empty() {
                return Err(DriverError::InvalidConfig(
                    "provider_session_id must not be empty".to_owned(),
                ));
            }
            args.extend(["--resume".to_owned(), rid.clone()]);
        }
    }
    args.extend([
        "--strict-mcp-config".to_owned(),
        "--mcp-config".to_owned(),
        mcp_config_path.to_string_lossy().into_owned(),
    ]);
    if spec.access == AccessMode::ReadOnly {
        args.push("--disallowedTools".to_owned());
        args.extend(READ_ONLY_DISALLOWED.into_iter().map(str::to_owned));
    }
    Ok(args)
}

async fn resolve_version(
    binary: &Path,
    probed_version: &StdMutex<Option<String>>,
) -> Option<String> {
    if let Some(ver) = lock_std(probed_version).clone() {
        return Some(ver);
    }
    let probed = probe_version(binary, PROBE_TIMEOUT).await;
    if let Some(ref ver) = probed.cli_version {
        *lock_std(probed_version) = Some(ver.clone());
    }
    probed.cli_version
}

pub(crate) async fn launch_session(
    binary: &Path,
    session_mode: SessionMode,
    probed_version: &StdMutex<Option<String>>,
    spec: SessionSpec,
) -> Result<ClaudeSession, DriverError> {
    let mcp_config = McpConfigGuard::create(&spec.mcp_servers)?;
    let args = build_launch_args(&spec, &session_mode, mcp_config.file_path())?;

    let mut cmd = Command::new(binary);
    cmd.args(&args).current_dir(&spec.workspace);
    ChildEnvPolicy::from_session_env(&spec.env).apply_to_tokio(&mut cmd);

    let (process, stdio) = spawn_process_group(&mut cmd)?;

    let fallback_sid = session_mode.session_id().to_owned();
    let (event_tx, event_rx) = event_channel(EVENT_CAP);
    let stderr_tail = StderrTail::new();
    let canon_ws = canonicalize_longest_ancestor(&spec.workspace);
    let requested_effort = spec.effort.filter(|s| !s.is_empty());
    let shared = Arc::new(SharedState {
        writer: SharedNdjsonWriter::new(stdio.stdin, "claude stdin closed"),
        event_tx,
        emit_mu: AsyncMutex::new(()),
        workspace: canon_ws,
        access: spec.access,
        approval_policy: spec.approval_policy,
        session_output_schema: spec.output_schema,
        session_id: StdMutex::new(fallback_sid),
        active_turn: StdMutex::new(None),
        pending: StdMutex::new(PendingInteractionTable::default()),
        submitting: AtomicBool::new(false),
        closed: AtomicBool::new(false),
        stderr_tail: stderr_tail.clone(),
    });

    let mut stderr_task = stdio
        .stderr
        .map(|pipe| stderr_tail.spawn_drain(pipe, DRIVER_ID));

    let init_id = Uuid::now_v7().to_string();
    let (init_tx, init_rx) = oneshot::channel();
    let (sid_tx, sid_rx) = oneshot::channel();
    let hs = InitHandshake {
        request_id: init_id.clone(),
        responder: Some(init_tx),
        sid_tx: Some(sid_tx),
    };
    let stdout_task = tokio::spawn(run_stdout_reader(stdio.stdout, Arc::clone(&shared), hs));

    let init_frame = encode_control_request(&init_id, "initialize");
    async fn pre_init_exit(
        stderr_task: &mut Option<tokio::task::JoinHandle<()>>,
        shared: &SharedState,
    ) -> DriverError {
        if let Some(handle) = stderr_task.take() {
            let _ = tokio::time::timeout(STDERR_FLUSH_WAIT, handle).await;
        }
        let msg = match shared.stderr_tail.last_line() {
            Some(tail) => format!("claude exited before initialize: {tail}"),
            None => "claude exited before initialize".to_owned(),
        };
        DriverError::ProcessExited(msg)
    }
    let init_err = match shared.write_frame(&init_frame).await {
        Err(DriverError::Io(_)) | Err(DriverError::ProcessExited(_)) => {
            Some(pre_init_exit(&mut stderr_task, &shared).await)
        }
        Err(e) => Some(e),
        Ok(()) => match tokio::time::timeout(INIT_TIMEOUT, init_rx).await {
            Ok(Ok(Ok(sid))) => {
                if let Some(s) = sid {
                    *lock_std(&shared.session_id) = s;
                } else if let Ok(Ok(early)) = tokio::time::timeout(EARLY_SID_WAIT, sid_rx).await {
                    *lock_std(&shared.session_id) = early;
                }
                None
            }
            Ok(Ok(Err(err))) => Some(err),
            Ok(Err(_)) => Some(pre_init_exit(&mut stderr_task, &shared).await),
            Err(_) => Some(DriverError::Timeout(
                "claude initialize timed out".to_owned(),
            )),
        },
    };
    if let Some(err) = init_err {
        shared.closed.store(true, Ordering::SeqCst);
        shared.writer.try_close();
        let _ = process.shutdown(CLOSE_GRACE).await;
        stdout_task.abort();
        if let Some(handle) = stderr_task {
            handle.abort();
        }
        mcp_config.cleanup();
        return Err(err);
    }

    let mut tasks = vec![stdout_task];
    if let Some(handle) = stderr_task {
        tasks.push(handle);
    }

    let version = resolve_version(binary, probed_version).await;
    let bin_id = binary_identity_for_path(binary, version, QUALIFIED_VERSIONS).await;
    let effective_settings = EffectiveSettings {
        driver_binary: binary_identity_setting(bin_id),
        ..EffectiveSettings::default()
    };
    let session_caps = SessionCapabilities {
        resume: Some(true),
        model_scope: SettingScope::Session,
        effort_scope: SettingScope::Session,
        output_schema: OutputSchemaSupport::NativeSessionOnly,
        models: Vec::new(),
        modes: Vec::new(),
        default_effort: requested_effort,
    };

    let provider_session_id = lock_std(&shared.session_id).clone();
    Ok(ClaudeSession {
        provider_session_id,
        session_caps,
        effective_settings,
        events: Some(event_rx),
        shared,
        process,
        tasks: AsyncMutex::new(tasks),
        mcp_config,
    })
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
