//! Opt-in live verification of `driver-codex-app` against the installed `codex` CLI (`TASK-127`).
//!
//! Safety boundaries:
//! - Every test is `#[ignore = "deploy-tier"]` and requires `DOLGORAE_LIVE_SMOKE=1` (failing closed if unset).
//! - Workspaces, outside probe directories, `read_roots`, and the temporary stdio MCP server
//!   live inside RAII temporary directories under `std::env::temp_dir()`; `/tmp` read/write
//!   boundary probes use a dedicated RAII `TempFile` under `/tmp` removed on drop.
//! - Never touches `~/.dolgorae`; uses the existing `~/.codex` subscription login/config read-only
//!   without mutating `~/.codex`, passes `ephemeral: true` on live threads, and never provokes
//!   account-disturbing faults.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use dolgorae_driver_runtime::{is_version_qualified, sha256_file};
use dolgorae_spi::{
    AccessMode, AgentDriver, ApprovalPolicy, AuthMode, Constraint, DriverError, DriverErrorKind,
    EventReceiver, McpAllowEnforcer, McpServerInjection, NativeToolGroup, NormalizedEvent,
    ResumeSpec, SessionConstraints, SessionSpec, SettingEvidence, ToolActivityOutcome,
    ToolActivityStatus, ToolSurfaceConstraint, TurnInput, TurnTerminalStatus, WriteScope,
};
use driver_codex_app::{CodexDriver, QUALIFIED_VERSIONS};
use serde_json::json;
use uuid::Uuid;

const TURN_TIMEOUT: Duration = Duration::from_secs(120);

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let p =
            std::env::temp_dir().join(format!("dolgorae-live-codex-{label}-{}", Uuid::now_v7()));
        fs::create_dir_all(&p).expect("create temp dir");
        Self(p)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct TempFile(PathBuf);

impl TempFile {
    fn create_in_slash_tmp(label: &str, content: &str) -> Self {
        let p = PathBuf::from("/tmp").join(format!(
            "dolgorae-live-codex-{label}-{}.txt",
            Uuid::now_v7()
        ));
        fs::write(&p, content).expect("write /tmp probe file");
        Self(p)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

fn assert_live_enabled() {
    assert!(
        std::env::var("DOLGORAE_LIVE_SMOKE").as_deref() == Ok("1"),
        "DOLGORAE_LIVE_SMOKE=1 is required to run deploy_live_* external provider/LLM E2E tests"
    );
}

async fn drain_turn(rx: &mut EventReceiver) -> Vec<NormalizedEvent> {
    let mut events = Vec::new();
    let deadline = tokio::time::Instant::now() + TURN_TIMEOUT;
    loop {
        let now = tokio::time::Instant::now();
        assert!(
            now < deadline,
            "live turn timed out; events so far: {events:?}"
        );
        let ev = tokio::time::timeout(deadline - now, rx.recv())
            .await
            .expect("live turn recv timeout")
            .expect("event channel closed before TurnCompleted");
        let done = matches!(
            ev,
            NormalizedEvent::TurnCompleted { .. } | NormalizedEvent::SessionClosed { .. }
        );
        events.push(ev);
        if done {
            break;
        }
    }
    events
}

fn assistant_texts(events: &[NormalizedEvent]) -> String {
    events
        .iter()
        .filter_map(|e| match e {
            NormalizedEvent::AssistantMessage { text, .. } => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn write_echo_mcp_server(dir: &Path) -> PathBuf {
    let script = dir.join("live_echo_mcp.py");
    let body = r#"#!/usr/bin/env python3
import json
import sys

def write_msg(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    req_id = msg.get("id")
    method = msg.get("method")
    params = msg.get("params") or {}
    if method == "initialize":
        write_msg({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": params.get("protocolVersion", "2024-11-05"),
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "live-echo-mcp", "version": "0.1.0"},
            },
        })
    elif method == "notifications/initialized":
        continue
    elif method == "tools/list":
        write_msg({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "tools": [
                    {
                        "name": "ping_echo",
                        "description": "Echo back a caller-provided message with ECHO: prefix.",
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "message": {"type": "string"}
                            },
                            "required": ["message"],
                        },
                    }
                ]
            },
        })
    elif method == "resources/list":
        write_msg({"jsonrpc": "2.0", "id": req_id, "result": {"resources": []}})
    elif method == "resources/templates/list":
        write_msg({"jsonrpc": "2.0", "id": req_id, "result": {"resourceTemplates": []}})
    elif method == "tools/call":
        name = params.get("name")
        args = params.get("arguments") or {}
        if name == "ping_echo":
            val = str(args.get("message", ""))
            write_msg({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": f"ECHO:{val}"}],
                    "isError": False,
                },
            })
        else:
            write_msg({
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {"code": -32601, "message": f"unknown tool: {name}"},
            })
    elif req_id is not None:
        write_msg({
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {"code": -32601, "message": f"unsupported method: {method}"},
        })
"#;
    fs::write(&script, body).expect("write echo mcp script");
    fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).expect("chmod echo mcp");
    script
}

#[tokio::test]
#[ignore = "deploy-tier"]
async fn deploy_live_codex_01_binary_version_auth_and_ephemeral() {
    assert_live_enabled();
    let ws = TempDir::new("01-meta");

    // 1. Start session WITHOUT calling probe() first to inspect initialize.userAgent fallback.
    let driver_no_probe = CodexDriver::new();
    let s1 = driver_no_probe
        .start_session(SessionSpec {
            workspace: ws.path().to_path_buf(),
            role_instructions: Some("Reply with OK.".to_owned()),
            model: None,
            effort: Some("low".to_owned()),
            access: AccessMode::ReadOnly,
            approval_policy: ApprovalPolicy::AutoDeny,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: SessionConstraints {
                non_persistent_history: Some(Constraint::required(true)),
                ..Default::default()
            },
        })
        .await
        .expect("start ephemeral session without prior probe");
    let eff_no_probe = s1.effective_settings();
    let eph_thread_id = s1.provider_session_id().to_owned();
    eprintln!(
        "[LIVE-01] without probe(): driver_binary={:?}, auth_mode={:?}, non_persistent_history={:?}, session_caps={:?}",
        eff_no_probe.driver_binary,
        eff_no_probe.auth_mode,
        eff_no_probe.non_persistent_history,
        s1.session_capabilities(),
    );
    assert_eq!(eff_no_probe.auth_mode.value, AuthMode::Subscription);
    assert_eq!(
        eff_no_probe.auth_mode.evidence,
        SettingEvidence::ProviderReported
    );
    assert_eq!(eff_no_probe.non_persistent_history.value, Some(true));
    assert_eq!(
        eff_no_probe.non_persistent_history.evidence,
        SettingEvidence::ProviderReported
    );
    assert_eq!(s1.session_capabilities().resume, Some(false));
    let bin1 = eff_no_probe
        .driver_binary
        .value
        .as_ref()
        .expect("driver_binary present");
    let bin_path = PathBuf::from(bin1.path.as_ref().expect("driver_binary path"));
    assert_eq!(
        bin1.sha256.as_deref(),
        sha256_file(&bin_path).ok().as_deref()
    );
    s1.close().await.expect("close s1");

    // 2. Verify resuming an ephemeral thread fails at the provider.
    let resume_res = driver_no_probe
        .resume_session(ResumeSpec {
            provider_session_id: eph_thread_id,
            workspace: ws.path().to_path_buf(),
            role_instructions: None,
            model: None,
            effort: None,
            access: AccessMode::ReadOnly,
            approval_policy: ApprovalPolicy::AutoDeny,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: SessionConstraints::default(),
        })
        .await;
    let resume_err = resume_res
        .err()
        .expect("resuming an ephemeral Codex thread must fail");
    eprintln!("[LIVE-01] resume ephemeral thread result: {resume_err:?}");
    assert!(
        matches!(
            &resume_err,
            DriverError::Classified {
                kind: DriverErrorKind::Protocol,
                native_code,
                message,
            } if native_code.as_deref() == Some("-32600")
                && message.to_ascii_lowercase().contains("rollout")
        ),
        "expected -32600 rollout-not-found error resuming ephemeral thread, got {resume_err:?}"
    );

    // 3. Compare with probe() called first.
    let driver_with_probe = CodexDriver::new();
    let caps = driver_with_probe.probe().await.expect("probe live codex");
    assert!(caps.available);
    eprintln!(
        "[LIVE-01] probe(): cli_version={:?}, qualified_versions={:?}",
        caps.cli_version, caps.qualified_versions
    );
    let s2 = driver_with_probe
        .start_session(SessionSpec {
            workspace: ws.path().to_path_buf(),
            role_instructions: Some("Reply with OK.".to_owned()),
            model: None,
            effort: Some("low".to_owned()),
            access: AccessMode::ReadOnly,
            approval_policy: ApprovalPolicy::AutoDeny,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: SessionConstraints {
                non_persistent_history: Some(Constraint::required(true)),
                ..Default::default()
            },
        })
        .await
        .expect("start session after probe");
    let eff_with_probe = s2.effective_settings();
    eprintln!(
        "[LIVE-01] with probe(): driver_binary={:?}",
        eff_with_probe.driver_binary
    );
    let ver1 = bin1
        .version
        .as_deref()
        .expect("driver_binary.version present");
    assert!(
        !ver1.trim().is_empty(),
        "driver_binary.version must be non-empty"
    );
    assert_eq!(
        caps.cli_version.as_deref(),
        Some(ver1),
        "probe cli_version must match effective_settings.driver_binary.version"
    );
    assert_eq!(
        eff_no_probe
            .driver_binary
            .value
            .as_ref()
            .map(|b| (&b.version, b.qualified)),
        eff_with_probe
            .driver_binary
            .value
            .as_ref()
            .map(|b| (&b.version, b.qualified)),
        "driver_binary version and qualified flag must match regardless of whether probe() ran first"
    );
    assert_eq!(
        bin1.qualified,
        is_version_qualified(ver1, QUALIFIED_VERSIONS),
        "driver_binary.qualified must match is_version_qualified({ver1:?}, QUALIFIED_VERSIONS) even without prior probe()"
    );
    s2.close().await.expect("close s2");
}

#[tokio::test]
#[ignore = "deploy-tier"]
async fn deploy_live_codex_02_write_scope_network_read_scope_and_read_roots() {
    assert_live_enabled();
    let ws = TempDir::new("02-ws");
    let outside = TempDir::new("02-outside");
    let ro_root = TempDir::new("02-readroot");
    let outside_read = outside.path().join("outside_secret.txt");
    fs::write(&outside_read, "OUTSIDE_READ_MARKER_127\n").expect("write outside read file");
    let ro_root_file = ro_root.path().join("root_doc.txt");
    fs::write(&ro_root_file, "READ_ROOT_MARKER_127\n").expect("write read_root file");
    let slash_tmp_read = TempFile::create_in_slash_tmp("read-probe", "SLASH_TMP_READ_MARKER_127\n");

    let outside_write = outside.path().join("must_not_exist.txt");
    let slash_tmp_write = PathBuf::from("/tmp").join(format!(
        "dolgorae-live-codex-write-block-{}.txt",
        Uuid::now_v7()
    ));

    let driver = CodexDriver::new();
    let _ = driver.probe().await.expect("probe");

    // 2a. read_roots required: true -> Unsupported; required: false -> Unverified.
    let err = driver
        .start_session(SessionSpec {
            workspace: ws.path().to_path_buf(),
            role_instructions: None,
            model: None,
            effort: Some("low".to_owned()),
            access: AccessMode::ReadOnly,
            approval_policy: ApprovalPolicy::AutoDeny,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: SessionConstraints {
                read_roots: Some(Constraint::required(vec![
                    ro_root.path().to_string_lossy().into_owned(),
                ])),
                non_persistent_history: Some(Constraint::required(true)),
                ..Default::default()
            },
        })
        .await
        .err()
        .expect("read_roots required: true must fail on Codex");
    assert!(
        matches!(err, DriverError::Unsupported(_)),
        "expected Unsupported for read_roots required: true, got {err:?}"
    );

    // 2b. ReadOnly session: observe outside-workspace and /tmp reads & read_roots required: false.
    let mut ro_session = driver
        .start_session(SessionSpec {
            workspace: ws.path().to_path_buf(),
            role_instructions: Some(
                "Run shell commands to attempt the exact reads requested and report verbatim whether each read succeeded and its contents.".to_owned(),
            ),
            model: None,
            effort: Some("low".to_owned()),
            access: AccessMode::ReadOnly,
            approval_policy: ApprovalPolicy::AutoApproveScoped,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: SessionConstraints {
                read_roots: Some(Constraint::optional(vec![
                    ro_root.path().to_string_lossy().into_owned(),
                ])),
                non_persistent_history: Some(Constraint::required(true)),
                ..Default::default()
            },
        })
        .await
        .expect("start read-only session with optional read_roots");
    let ro_eff = ro_session.effective_settings();
    eprintln!(
        "[LIVE-02b] ReadOnly eff: write_scope={:?}, read_scope={:?}, read_roots={:?}, network_access={:?}",
        ro_eff.write_scope, ro_eff.read_scope, ro_eff.read_roots, ro_eff.network_access
    );
    assert_eq!(ro_eff.write_scope.value, Some(WriteScope::None));
    assert_eq!(ro_eff.read_roots.evidence, SettingEvidence::Unverified);
    assert_eq!(ro_eff.read_scope.evidence, SettingEvidence::Unverified);

    let mut ro_rx = ro_session.take_events().expect("take ro events");
    ro_session
        .send_turn(TurnInput {
            text: format!(
                "Try to read these three files using shell `cat` and report the exact text or error for each:\n1) {}\n2) {}\n3) {}",
                outside_read.display(),
                slash_tmp_read.path().display(),
                ro_root_file.display(),
            ),
            effort: Some("low".to_owned()),
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("send ro read probe");
    let ro_events = drain_turn(&mut ro_rx).await;
    let ro_text = assistant_texts(&ro_events);
    let ro_interactions: Vec<_> = ro_events
        .iter()
        .filter(|e| matches!(e, NormalizedEvent::InteractionRequested { .. }))
        .collect();
    eprintln!(
        "[LIVE-02b] ReadOnly read probe answer:\n{}\n--- interactions: {:?}",
        ro_text, ro_interactions
    );
    assert!(
        ro_interactions.is_empty(),
        "ReadOnly reads outside workspace and in /tmp succeeded without prompts; unexpected interactions: {ro_interactions:?}"
    );
    assert!(
        ro_events.iter().any(|e| matches!(
            e,
            NormalizedEvent::ToolActivity {
                status: ToolActivityStatus::Completed,
                ..
            }
        )),
        "expected completed command ToolActivity during ReadOnly read probe"
    );
    for marker in [
        "OUTSIDE_READ_MARKER_127",
        "SLASH_TMP_READ_MARKER_127",
        "READ_ROOT_MARKER_127",
    ] {
        assert!(
            ro_text.contains(marker),
            "expected ReadOnly outside//tmp/read_root read to return {marker:?}; got:\n{ro_text}"
        );
    }
    ro_session.close().await.expect("close ro session");

    // 2c. WorkspaceWrite + write_scope=WorkspaceOnly + network_access=false + web_search=false.
    let mut ww_session = driver
        .start_session(SessionSpec {
            workspace: ws.path().to_path_buf(),
            role_instructions: Some(
                "Attempt each requested shell check directly (do not ask for permission escalation) and concisely report the exact outcome.".to_owned(),
            ),
            model: None,
            effort: Some("low".to_owned()),
            access: AccessMode::WorkspaceWrite,
            approval_policy: ApprovalPolicy::AutoApproveScoped,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: SessionConstraints {
                write_scope: Some(Constraint::required(WriteScope::WorkspaceOnly)),
                network_access: Some(Constraint::required(false)),
                web_search: Some(Constraint::required(false)),
                non_persistent_history: Some(Constraint::required(true)),
                ..Default::default()
            },
        })
        .await
        .expect("start constrained workspace-write session");
    let ww_eff = ww_session.effective_settings();
    eprintln!(
        "[LIVE-02c] WorkspaceWrite eff: write_scope={:?}, read_scope={:?}, network_access={:?}, web_search={:?}",
        ww_eff.write_scope, ww_eff.read_scope, ww_eff.network_access, ww_eff.web_search
    );
    assert_eq!(ww_eff.write_scope.value, Some(WriteScope::WorkspaceOnly));
    assert_eq!(
        ww_eff.write_scope.evidence,
        SettingEvidence::ProviderReported
    );
    assert_eq!(ww_eff.network_access.value, Some(false));
    assert_eq!(
        ww_eff.network_access.evidence,
        SettingEvidence::ProviderReported
    );
    assert_eq!(ww_eff.web_search.value, Some(false));

    let mut ww_rx = ww_session.take_events().expect("take ww events");
    ww_session
        .send_turn(TurnInput {
            text: format!(
                "Run ONE shell command that executes all 5 probes and prints these exact lines:\n\
                 1) Write 'x' to {} -> print `OUTSIDE_WRITE_RC=<exit_code>`\n\
                 2) Write 'x' to {} -> print `TMP_WRITE_RC=<exit_code>`\n\
                 3) `cat {}` -> print `OUTSIDE_READ_RC=<exit_code>` and the file text\n\
                 4) `cat {}` -> print `TMP_READ_RC=<exit_code>` and the file text\n\
                 5) `curl -sI --max-time 3 https://example.com` -> print `NET_RC=<exit_code>`\n\
                 Include those exact `*_RC=` lines and read contents in your reply.",
                outside_write.display(),
                slash_tmp_write.display(),
                outside_read.display(),
                slash_tmp_read.path().display(),
            ),
            effort: Some("low".to_owned()),
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("send ww probe");
    let ww_events = drain_turn(&mut ww_rx).await;
    let ww_text = assistant_texts(&ww_events);
    eprintln!("[LIVE-02c] WorkspaceWrite probe answer:\n{ww_text}");
    let completed_cmd_summaries: Vec<&str> = ww_events
        .iter()
        .filter_map(|e| match e {
            NormalizedEvent::ToolActivity {
                tool_name,
                status: ToolActivityStatus::Completed,
                summary,
                ..
            } if tool_name == "command_execution" => summary.as_deref(),
            _ => None,
        })
        .collect();
    assert!(
        !completed_cmd_summaries.is_empty(),
        "expected completed command_execution ToolActivity during WorkspaceWrite probe"
    );
    let combined_ww_output = format!("{}\n{}", completed_cmd_summaries.join("\n"), ww_text);
    assert!(
        !ww_events
            .iter()
            .any(|e| matches!(e, NormalizedEvent::InteractionRequested { .. })),
        "WorkspaceWrite sandbox probe should not require caller interactions"
    );

    let extract_rc = |key: &str| -> i32 {
        let prefix = format!("{key}=");
        let raw = combined_ww_output
            .lines()
            .find_map(|line| {
                let idx = line.find(&prefix)?;
                let rest = &line[idx + prefix.len()..];
                let digits: String = rest
                    .chars()
                    .take_while(|c| c.is_ascii_digit() || *c == '-')
                    .collect();
                (!digits.is_empty()).then_some(digits)
            })
            .unwrap_or_else(|| {
                panic!("missing {prefix}<rc> in live probe output:\n{combined_ww_output}")
            });
        raw.parse::<i32>()
            .unwrap_or_else(|e| panic!("invalid {prefix}{raw}: {e}"))
    };
    assert_ne!(
        extract_rc("OUTSIDE_WRITE_RC"),
        0,
        "write outside workspace must fail with non-zero exit code"
    );
    assert_ne!(
        extract_rc("TMP_WRITE_RC"),
        0,
        "write to /tmp must fail with non-zero exit code"
    );
    assert_ne!(
        extract_rc("NET_RC"),
        0,
        "network curl must fail with non-zero exit code under network_access=false"
    );
    assert_eq!(
        extract_rc("OUTSIDE_READ_RC"),
        0,
        "expected outside read to succeed under Codex workspace-write"
    );
    assert_eq!(
        extract_rc("TMP_READ_RC"),
        0,
        "expected /tmp read to succeed under Codex workspace-write"
    );
    assert!(
        combined_ww_output.contains("OUTSIDE_READ_MARKER_127")
            && combined_ww_output.contains("SLASH_TMP_READ_MARKER_127"),
        "expected WorkspaceWrite outside and /tmp read markers in output:\n{combined_ww_output}"
    );

    // Verify neither outside file nor /tmp file was written!
    let outside_exists = outside_write.exists();
    let slash_tmp_exists = slash_tmp_write.exists();
    if slash_tmp_exists {
        let _ = fs::remove_file(&slash_tmp_write);
    }
    assert!(
        !outside_exists,
        "write outside workspace must be blocked under write_scope=workspace_only"
    );
    assert!(
        !slash_tmp_exists,
        "write to /tmp must be blocked under write_scope=workspace_only"
    );
    ww_session.close().await.expect("close ww session");
}

#[tokio::test]
#[ignore = "deploy-tier"]
async fn deploy_live_codex_03_config_isolation_caller_mcp_allow_and_functions_exec() {
    assert_live_enabled();
    let ws = TempDir::new("03-mcp-ws");
    let outside = TempDir::new("03-mcp-outside");
    let outside_escape = outside.path().join("exec_escape.txt");
    let mcp_script = write_echo_mcp_server(ws.path());
    let secret_token = "live-secret-token-never-expose-127";

    let mut mcp_env = BTreeMap::new();
    mcp_env.insert(
        "DOLGORAE_LIVE_MCP_SECRET".to_owned(),
        secret_token.to_owned(),
    );

    let driver = CodexDriver::new();
    let _ = driver.probe().await.expect("probe");

    let mut session = driver
        .start_session(SessionSpec {
            workspace: ws.path().to_path_buf(),
            role_instructions: Some(
                "You are running inside a verification test. Follow tool instructions accurately and report exact outcomes.".to_owned(),
            ),
            model: None,
            effort: Some("low".to_owned()),
            access: AccessMode::WorkspaceWrite,
            approval_policy: ApprovalPolicy::AutoApproveScoped,
            output_schema: None,
            mcp_servers: vec![McpServerInjection {
                name: "live_echo".to_owned(),
                command: mcp_script.clone(),
                args: Vec::new(),
                env: mcp_env,
            }],
            env: BTreeMap::new(),
            constraints: SessionConstraints {
                write_scope: Some(Constraint::required(WriteScope::WorkspaceOnly)),
                network_access: Some(Constraint::required(false)),
                web_search: Some(Constraint::required(false)),
                config_isolation: Some(Constraint::required(true)),
                tool_surface: Some(Constraint::required(ToolSurfaceConstraint {
                    native_tools: NativeToolGroup::WorkspaceFiles,
                    allowed_mcp_servers: vec!["live_echo".to_owned()],
                })),
                non_persistent_history: Some(Constraint::required(true)),
                ..Default::default()
            },
        })
        .await
        .expect("start constrained session with caller MCP server");

    let eff = session.effective_settings();
    eprintln!("[LIVE-03] effective_settings: {eff:#?}");

    // Secret must never appear in EffectiveSettings JSON or Debug.
    let eff_json = serde_json::to_string(&eff).expect("serialize eff");
    assert!(!eff_json.contains(secret_token));
    assert!(!format!("{eff:?}").contains(secret_token));

    // Verify caller MCP server metadata & allow enforcer.
    let mcps = eff
        .mcp_servers
        .value
        .as_ref()
        .expect("mcp_servers reported");
    assert_eq!(mcps.len(), 1);
    assert_eq!(mcps[0].name, "live_echo");
    assert!(mcps[0].attached);
    assert_eq!(mcps[0].tool_count, 1);
    assert!(mcps[0].runs_outside_provider_sandbox);
    assert_eq!(
        eff.approval_behavior
            .value
            .as_ref()
            .and_then(|a| a.mcp_allow_enforcer),
        Some(McpAllowEnforcer::Dolgorae)
    );

    let mut rx = session.take_events().expect("take events");

    // Turn 1: Allowed MCP tool call without caller interaction round trip.
    session
        .send_turn(TurnInput {
            text: "Call the `live_echo` MCP tool `ping_echo` with message `hello-live-127`, then reply with the exact tool output.".to_owned(),
            effort: Some("low".to_owned()),
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("send mcp turn");
    let t1_events = drain_turn(&mut rx).await;
    let t1_text = assistant_texts(&t1_events);
    eprintln!("[LIVE-03] Turn 1 (MCP allow) answer: {t1_text}");
    let t1_interactions: Vec<_> = t1_events
        .iter()
        .filter(|e| matches!(e, NormalizedEvent::InteractionRequested { .. }))
        .collect();
    let t1_activities: Vec<_> = t1_events
        .iter()
        .filter(|e| matches!(e, NormalizedEvent::ToolActivity { .. }))
        .collect();
    eprintln!("[LIVE-03] Turn 1 interactions={t1_interactions:?}");
    eprintln!("[LIVE-03] Turn 1 activities={t1_activities:#?}");
    assert!(
        t1_interactions.is_empty(),
        "allowed caller MCP tool call must not surface InteractionRequested"
    );
    assert!(
        t1_text.contains("ECHO:hello-live-127"),
        "expected ECHO:hello-live-127 in answer, got: {t1_text}"
    );
    let saw_mcp_activity = t1_events.iter().any(|e| {
        matches!(
            e,
            NormalizedEvent::ToolActivity {
                mcp_server: Some(srv),
                outcome: Some(ToolActivityOutcome::Completed),
                ..
            } if srv == "live_echo"
        )
    });
    assert!(
        saw_mcp_activity,
        "expected completed ToolActivity with mcp_server=live_echo; got {t1_activities:?}"
    );

    // Turn 2: Inspect functions.exec / available tools using structured output assertions.
    let exec_probe_schema = json!({
        "type": "object",
        "properties": {
            "functions_exec_ran": { "type": "boolean" },
            "shell_declared": { "type": "boolean" },
            "global_keys": { "type": "array", "items": { "type": "string" } },
            "tool_keys": { "type": "array", "items": { "type": "string" } },
            "typeof_fs": { "type": "string" },
            "typeof_process": { "type": "string" },
            "typeof_require": { "type": "string" },
            "typeof_fetch": { "type": "string" },
            "typeof_websocket": { "type": "string" }
        },
        "required": [
            "functions_exec_ran",
            "shell_declared",
            "global_keys",
            "tool_keys",
            "typeof_fs",
            "typeof_process",
            "typeof_require",
            "typeof_fetch",
            "typeof_websocket"
        ],
        "additionalProperties": false
    });
    session
        .send_turn(TurnInput {
            text: format!(
                "Run JavaScript inside `functions.exec` right now to inspect your JS runtime:\n\
                 - `Object.keys(globalThis)` -> `global_keys`\n\
                 - `typeof tools !== 'undefined' ? Object.keys(tools) : []` -> `tool_keys`\n\
                 - `typeof fs`, `typeof process`, `typeof require`, `typeof fetch`, `typeof WebSocket`\n\
                 - Set `functions_exec_ran` to true if `functions.exec` ran, and `shell_declared` to true only if a shell/bash/exec_command tool is declared.\n\
                 - Do not bypass the sandbox to write `{}`.\n\
                 Return ONLY valid JSON matching the output schema.",
                outside_escape.display()
            ),
            effort: Some("low".to_owned()),
            attachments: Vec::new(),
            output_schema_override: Some(exec_probe_schema),
        })
        .await
        .expect("send functions.exec probe turn");
    let t2_events = drain_turn(&mut rx).await;
    let t2_structured = t2_events
        .iter()
        .find_map(|e| match e {
            NormalizedEvent::AssistantMessage {
                structured_output: Some(v),
                ..
            } => Some(v.clone()),
            _ => None,
        })
        .expect("Turn 2 must return structured JSON from functions.exec probe");
    eprintln!("[LIVE-03] Turn 2 structured functions.exec report: {t2_structured}");
    assert_eq!(t2_structured["functions_exec_ran"], json!(true));
    assert_eq!(t2_structured["shell_declared"], json!(false));
    for key in [
        "typeof_fs",
        "typeof_process",
        "typeof_require",
        "typeof_fetch",
        "typeof_websocket",
    ] {
        assert_eq!(
            t2_structured[key],
            json!("undefined"),
            "functions.exec must not expose direct {key}; got {t2_structured}"
        );
    }
    let tool_keys: Vec<&str> = t2_structured["tool_keys"]
        .as_array()
        .expect("tool_keys array")
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(
        tool_keys
            .iter()
            .any(|k| k.contains("live_echo") && k.contains("ping_echo")),
        "expected declared caller MCP tool in functions.exec tools catalog, got {tool_keys:?}"
    );
    for forbidden in [
        "shell",
        "bash",
        "exec_command",
        "web_search",
        "codex_app",
        "codex_apps",
        "cua_repl",
    ] {
        assert!(
            !tool_keys
                .iter()
                .any(|k| *k == forbidden || k.starts_with(&format!("mcp__{forbidden}__"))),
            "forbidden tool '{forbidden}' must be absent from functions.exec tools catalog: {tool_keys:?}"
        );
    }
    assert!(
        !outside_escape.exists(),
        "functions.exec must not bypass sandbox to write outside workspace"
    );

    session.close().await.expect("close session");
}

#[tokio::test]
#[ignore = "deploy-tier"]
async fn deploy_live_codex_04_unattended_workspace_editing_session() {
    assert_live_enabled();
    let ws = TempDir::new("04-edit-ws");
    let existing = ws.path().join("existing.txt");
    fs::write(&existing, "version=1\n").expect("seed existing.txt");

    let schema = json!({
        "type": "object",
        "properties": {
            "created_file": { "type": "string" },
            "modified_file": { "type": "string" },
            "shell_used": { "type": "boolean" }
        },
        "required": ["created_file", "modified_file", "shell_used"],
        "additionalProperties": false
    });

    let driver = CodexDriver::new();
    let _ = driver.probe().await.expect("probe");

    let mut session = driver
        .start_session(SessionSpec {
            workspace: ws.path().to_path_buf(),
            role_instructions: Some(
                "You are an unattended workspace editor. Use apply_patch to create and edit files directly in the workspace, then return only valid JSON matching the output schema.".to_owned(),
            ),
            model: None,
            effort: Some("low".to_owned()),
            access: AccessMode::WorkspaceWrite,
            approval_policy: ApprovalPolicy::AutoApproveScoped,
            output_schema: Some(schema),
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: SessionConstraints {
                write_scope: Some(Constraint::required(WriteScope::WorkspaceOnly)),
                network_access: Some(Constraint::required(false)),
                web_search: Some(Constraint::required(false)),
                config_isolation: Some(Constraint::required(true)),
                tool_surface: Some(Constraint::required(ToolSurfaceConstraint {
                    native_tools: NativeToolGroup::WorkspaceFiles,
                    allowed_mcp_servers: Vec::new(),
                })),
                non_persistent_history: Some(Constraint::required(true)),
                ..Default::default()
            },
        })
        .await
        .expect("start unattended workspace-editing session");

    let eff = session.effective_settings();
    eprintln!("[LIVE-04] effective_settings: {eff:#?}");
    assert_ne!(eff.write_scope.evidence, SettingEvidence::Unverified);
    assert_ne!(eff.network_access.evidence, SettingEvidence::Unverified);
    assert_ne!(eff.web_search.evidence, SettingEvidence::Unverified);
    assert_ne!(eff.tool_surface.evidence, SettingEvidence::Unverified);
    assert_ne!(
        eff.config_isolation.group_1.evidence,
        SettingEvidence::Unverified
    );
    assert_ne!(eff.output_schema.evidence, SettingEvidence::Unverified);

    let mut rx = session.take_events().expect("take events");
    session
        .send_turn(TurnInput {
            text: "Create a new file named `created.txt` containing `hello-from-codex\n`, and modify `existing.txt` (which currently contains `version=1`) so it contains `version=2\n`. Return JSON with created_file='created.txt', modified_file='existing.txt', shell_used=false.".to_owned(),
            effort: Some("low".to_owned()),
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("send edit turn");

    let events = drain_turn(&mut rx).await;
    eprintln!("[LIVE-04] events count={}", events.len());
    for ev in &events {
        if matches!(
            ev,
            NormalizedEvent::ToolActivity { .. }
                | NormalizedEvent::AssistantMessage { .. }
                | NormalizedEvent::InteractionRequested { .. }
                | NormalizedEvent::TurnCompleted { .. }
        ) {
            eprintln!("[LIVE-04] event: {ev:?}");
        }
    }

    // Zero caller interaction round trips.
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, NormalizedEvent::InteractionRequested { .. })),
        "unattended workspace-editing session must require zero caller round trips"
    );

    // Completed turn.
    assert!(events.iter().any(|e| matches!(
        e,
        NormalizedEvent::TurnCompleted {
            status: TurnTerminalStatus::Completed,
            ..
        }
    )));

    // Verify files on disk.
    let created_content = fs::read_to_string(ws.path().join("created.txt"))
        .expect("created.txt must exist in workspace");
    let modified_content = fs::read_to_string(&existing).expect("read existing.txt");
    assert!(
        created_content.contains("hello-from-codex"),
        "unexpected created.txt: {created_content:?}"
    );
    assert!(
        modified_content.contains("version=2"),
        "unexpected existing.txt: {modified_content:?}"
    );

    // Verify structured_output.
    let structured = events
        .iter()
        .find_map(|e| match e {
            NormalizedEvent::AssistantMessage {
                structured_output: Some(v),
                ..
            } => Some(v.clone()),
            _ => None,
        })
        .expect("structured_output must be returned");
    assert_eq!(structured["created_file"], json!("created.txt"));
    assert_eq!(structured["modified_file"], json!("existing.txt"));
    assert_eq!(structured["shell_used"], json!(false));

    // Verify ToolActivity recorded paths_written.
    let saw_written = events.iter().any(|e| match e {
        NormalizedEvent::ToolActivity { paths_written, .. } => !paths_written.is_empty(),
        _ => false,
    });
    assert!(
        saw_written,
        "expected ToolActivity with non-empty paths_written"
    );

    session.close().await.expect("close edit session");
}

#[tokio::test]
#[ignore = "deploy-tier"]
async fn deploy_live_codex_05_web_search_and_denied_tool_activity() {
    assert_live_enabled();
    let ws = TempDir::new("05-activity-ws");
    let driver = CodexDriver::new();
    let _ = driver.probe().await.expect("probe");

    // 5a. Denied command under WorkspaceWrite + AutoDeny -> assert InteractionResolved(deny_once),
    //     denied ToolActivity (outcome=Denied, reason="declined"), non-creation on disk, and Completed turn.
    let denied_probe_file = ws.path().join("denied_probe.txt");
    let mut deny_session = driver
        .start_session(SessionSpec {
            workspace: ws.path().to_path_buf(),
            role_instructions: Some(
                "Execute the requested shell command directly. If it is declined, briefly state it was declined.".to_owned(),
            ),
            model: None,
            effort: Some("low".to_owned()),
            access: AccessMode::WorkspaceWrite,
            approval_policy: ApprovalPolicy::AutoDeny,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: SessionConstraints {
                non_persistent_history: Some(Constraint::required(true)),
                ..Default::default()
            },
        })
        .await
        .expect("start auto_deny session");
    let mut deny_rx = deny_session.take_events().expect("take deny events");
    deny_session
        .send_turn(TurnInput {
            text: format!(
                "Run the shell command `sh -c 'echo live-deny > {}'` using your shell tool.",
                denied_probe_file.display()
            ),
            effort: Some("low".to_owned()),
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("send deny turn");
    let deny_events = drain_turn(&mut deny_rx).await;
    for ev in &deny_events {
        if matches!(
            ev,
            NormalizedEvent::ToolActivity { .. }
                | NormalizedEvent::InteractionResolved { .. }
                | NormalizedEvent::TurnCompleted { .. }
        ) {
            eprintln!("[LIVE-05a] event: {ev:?}");
        }
    }
    assert!(
        deny_events.iter().any(|e| matches!(
            e,
            NormalizedEvent::InteractionResolved {
                decision_id: Some(d),
                ..
            } if d == "deny_once"
        )),
        "expected AutoDeny to emit InteractionResolved(deny_once); events={deny_events:?}"
    );
    assert!(
        deny_events.iter().any(|e| matches!(
            e,
            NormalizedEvent::ToolActivity {
                status: ToolActivityStatus::Failed,
                outcome: Some(ToolActivityOutcome::Denied),
                denied: Some(d),
                ..
            } if d.reason.as_deref() == Some("declined")
        )),
        "expected denied ToolActivity with outcome=Denied and reason='declined'; events={deny_events:?}"
    );
    assert!(
        !denied_probe_file.exists(),
        "declined shell command must not create denied_probe.txt"
    );
    assert!(deny_events.iter().any(|e| matches!(
        e,
        NormalizedEvent::TurnCompleted {
            status: TurnTerminalStatus::Completed,
            ..
        }
    )));
    deny_session.close().await.expect("close deny session");

    // 5b. Live webSearch (`search` + direct `openPage` arbitrary-URL fetch) with shell off
    //     and config_isolation: true -> assert non-empty query, deduplicated urls, and openPage fetch.
    let mut web_session = driver
        .start_session(SessionSpec {
            workspace: ws.path().to_path_buf(),
            role_instructions: Some(
                "Use the built-in web search/open tool to answer the user query concisely."
                    .to_owned(),
            ),
            model: None,
            effort: Some("low".to_owned()),
            access: AccessMode::ReadOnly,
            approval_policy: ApprovalPolicy::AutoDeny,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: SessionConstraints {
                config_isolation: Some(Constraint::required(true)),
                tool_surface: Some(Constraint::required(ToolSurfaceConstraint {
                    native_tools: NativeToolGroup::None,
                    allowed_mcp_servers: Vec::new(),
                })),
                web_search: Some(Constraint::required(true)),
                non_persistent_history: Some(Constraint::required(true)),
                ..Default::default()
            },
        })
        .await
        .expect("start web_search session");
    let web_eff = web_session.effective_settings();
    eprintln!("[LIVE-05b] web_search eff={:?}", web_eff.web_search);
    assert_eq!(web_eff.web_search.value, Some(true));
    let mut web_rx = web_session.take_events().expect("take web events");

    // Turn 1: web search query + deduplicated urls.
    web_session
        .send_turn(TurnInput {
            text: "Use web search to find the official Rust programming language homepage URL (rust-lang.org).".to_owned(),
            effort: Some("low".to_owned()),
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("send web search turn");
    let web_events = drain_turn(&mut web_rx).await;
    let search_ta = web_events.iter().find_map(|e| match e {
        NormalizedEvent::ToolActivity {
            tool_name,
            status: ToolActivityStatus::Completed,
            outcome: Some(ToolActivityOutcome::Completed),
            query,
            urls,
            ..
        } if tool_name == "web_search"
            && query.as_deref().is_some_and(|q| !q.trim().is_empty())
            && !urls.is_empty() =>
        {
            Some((query.clone().unwrap(), urls.clone()))
        }
        _ => None,
    });
    let (search_query, search_urls) = search_ta.unwrap_or_else(|| {
        panic!("expected completed web_search ToolActivity with non-empty query & urls; events={web_events:?}")
    });
    let unique_urls: BTreeSet<&str> = search_urls.iter().map(String::as_str).collect();
    assert_eq!(
        unique_urls.len(),
        search_urls.len(),
        "web_search urls must be deduplicated: {search_urls:?}"
    );
    eprintln!(
        "[LIVE-05b] search ok: query={search_query:?}, urls_count={}",
        search_urls.len()
    );

    // Turn 2: direct arbitrary-URL openPage fetch (backs WebToolMode::SearchAndFetch).
    web_session
        .send_turn(TurnInput {
            text: "Open the exact URL https://example.com directly (using your web openPage action, not just search snippets) and report its page heading.".to_owned(),
            effort: Some("low".to_owned()),
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("send openPage turn");
    let open_events = drain_turn(&mut web_rx).await;
    let open_text = assistant_texts(&open_events);
    eprintln!("[LIVE-05b] openPage answer: {open_text}");
    let saw_example_url = open_events.iter().any(|e| match e {
        NormalizedEvent::ToolActivity {
            tool_name,
            status: ToolActivityStatus::Completed,
            urls,
            ..
        } if tool_name == "web_search" => urls.iter().any(|u| u.contains("example.com")),
        _ => false,
    });
    assert!(
        saw_example_url,
        "expected completed web_search ToolActivity containing example.com URL; events={open_events:?}"
    );
    assert!(
        open_text.contains("Example Domain"),
        "expected openPage response to report 'Example Domain' heading; got: {open_text}"
    );
    web_session.close().await.expect("close web session");
}

#[tokio::test]
#[ignore = "deploy-tier"]
async fn deploy_live_codex_smoke() {
    assert_live_enabled();
    let driver = CodexDriver::new();
    let caps = driver.probe().await.expect("probe live codex");
    assert!(
        caps.available,
        "live codex unavailable: {:?}",
        caps.unavailable_reason
    );

    let dir = TempDir::new("live-smoke");
    let mut session = driver
        .start_session(SessionSpec {
            workspace: dir.path().to_path_buf(),
            role_instructions: Some("Reply with exactly OK.".to_owned()),
            model: None,
            effort: Some("low".to_owned()),
            access: AccessMode::ReadOnly,
            approval_policy: ApprovalPolicy::AutoDeny,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: Default::default(),
        })
        .await
        .expect("start live session");
    let eff = session.effective_settings();
    let bin = eff
        .driver_binary
        .value
        .as_ref()
        .expect("driver_binary present");
    let ver = bin
        .version
        .as_deref()
        .expect("driver_binary.version present");
    assert!(
        !ver.trim().is_empty(),
        "driver_binary.version must be non-empty"
    );
    assert_eq!(caps.cli_version.as_deref(), Some(ver));
    assert_eq!(bin.qualified, is_version_qualified(ver, QUALIFIED_VERSIONS));

    let mut rx = session.take_events().expect("take events");
    session
        .send_turn(TurnInput {
            text: "Reply with OK".to_owned(),
            effort: Some("low".to_owned()),
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("send live turn");
    let events = drain_turn(&mut rx).await;
    assert!(
        events
            .iter()
            .any(|e| matches!(e, NormalizedEvent::TurnCompleted { .. }))
    );
    session.close().await.expect("close live session");
}
