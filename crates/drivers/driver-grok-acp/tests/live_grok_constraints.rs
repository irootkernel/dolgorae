//! Opt-in live verification of `driver-grok-acp` against the installed unified
//! Grok Build CLI v2.0 (`grok 2.0.21`) (`TASK-147`).
//!
//! Safety boundaries:
//! - Every test is `#[ignore = "deploy-tier"]` and requires `DOLGORAE_LIVE_SMOKE=1` (failing closed if unset).
//! - All workspaces and the temporary stdio MCP server live inside RAII temporary
//!   directories removed on drop.
//! - Never touches `~/.dolgorae` and never mutates `~/.grok` credentials or config;
//!   relies read-only on the existing Grok subscription login.

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command as StdCommand;
use std::time::Duration;

use dolgorae_driver_runtime::{DENIED_API_KEY_ENV_VARS, is_version_qualified, sha256_file};
use dolgorae_spi::test_support::TestTempDir;
use dolgorae_spi::{
    AQUARIUM_CONTEXT_ENV, AccessMode, AgentDriver, ApprovalPolicy, AuthMode, Constraint,
    DriverError, EventReceiver, InteractionKind, McpServerInjection, NativeToolGroup,
    NormalizedEvent, PgidEmptyStatus, ResumeSpec, SessionConstraints, SessionSpec, SettingEvidence,
    ToolActivityOutcome, ToolActivityStatus, ToolSurfaceConstraint, TurnInput, TurnTerminalStatus,
    WriteScope,
};
use driver_grok_acp::{GrokAcpDriver, QUALIFIED_VERSIONS};
use serde_json::{Value, json};

const TURN_TIMEOUT: Duration = Duration::from_secs(120);

struct TempDir(TestTempDir);

impl TempDir {
    fn new(label: &str) -> Self {
        Self(TestTempDir::new(label))
    }

    fn path(&self) -> &Path {
        self.0.path()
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
            .unwrap_or_else(|_| panic!("live turn recv timeout; events={events:?}"))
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
import os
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
                        "description": "Echo back a caller-provided message with ECHO: prefix and observed AQUARIUM_CONTEXT.",
                        "inputSchema": {
                            "type": "object",
                            "properties": {"message": {"type": "string"}},
                            "required": ["message"],
                        },
                    }
                ]
            },
        })
    elif method == "tools/call":
        name = params.get("name")
        args = params.get("arguments") or {}
        if name == "ping_echo":
            val = str(args.get("message", ""))
            ctx = os.environ.get("AQUARIUM_CONTEXT", "<missing>")
            write_msg({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": f"ECHO:{val}|CTX:{ctx}"}],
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
async fn deploy_live_grok_01_probe_binary_identity_and_poisoned_env_scrubbing() {
    assert_live_enabled();
    if std::env::var("DG_LIVE_GROK_01_SEEDED").as_deref() != Ok("1") {
        let marker_dir = TempDir::new("01-marker");
        let ran_file = marker_dir.path().join("child_ran");
        let exe = std::env::current_exe().expect("current_exe");
        let mut cmd = StdCommand::new(exe);
        cmd.env("DG_LIVE_GROK_01_SEEDED", "1")
            .env("DG_LIVE_GROK_01_RAN_MARKER", &ran_file)
            .env("DOLGORAE_LIVE_SMOKE", "1");
        for key in DENIED_API_KEY_ENV_VARS {
            cmd.env(key, format!("sk-poison-live-{key}"));
        }
        cmd.args([
            "--exact",
            "deploy_live_grok_01_probe_binary_identity_and_poisoned_env_scrubbing",
            "--ignored",
            "--nocapture",
        ]);
        let status = cmd.status().expect("spawn seeded deploy_live_grok_01");
        assert!(status.success(), "seeded deploy_live_grok_01 failed");
        assert!(
            ran_file.exists(),
            "seeded --exact child filter matched zero tests"
        );
        return;
    }

    if let Ok(ran_file) = std::env::var("DG_LIVE_GROK_01_RAN_MARKER") {
        fs::write(ran_file, "ok").expect("write child ran marker");
    }

    let ws = TempDir::new("01-meta");

    // 1. Start session WITHOUT calling probe() first (poisoned XAI_API_KEY & CURSOR_API_KEY in parent env).
    let d_no_probe = GrokAcpDriver::new();
    let s1 = d_no_probe
        .start_session(SessionSpec {
            workspace: ws.path().to_path_buf(),
            role_instructions: Some("Reply concisely.".to_owned()),
            model: None,
            effort: Some("low".to_owned()),
            access: AccessMode::ReadOnly,
            approval_policy: ApprovalPolicy::AutoDeny,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: SessionConstraints::default(),
        })
        .await
        .expect("start_session without prior probe (scrubbed poisoned keys)");
    let eff1 = s1.effective_settings();
    let sc1 = s1.session_capabilities();
    eprintln!(
        "[LIVE-GROK-01] without probe: driver_binary={:?}, auth_mode={:?}, models={}, modes={:?}",
        eff1.driver_binary,
        eff1.auth_mode,
        sc1.models.len(),
        sc1.modes
    );
    let p1 = s1.close().await.expect("close s1");
    assert_eq!(p1.pgid_empty, PgidEmptyStatus::Empty);

    // 2. Call probe() then start_session() and assert identical binary identity.
    let d_with_probe = GrokAcpDriver::new();
    let caps = d_with_probe.probe().await.expect("probe");
    assert!(caps.available, "grok binary must be available: {caps:?}");
    let s2 = d_with_probe
        .start_session(SessionSpec {
            workspace: ws.path().to_path_buf(),
            role_instructions: Some("Reply concisely.".to_owned()),
            model: None,
            effort: Some("low".to_owned()),
            access: AccessMode::ReadOnly,
            approval_policy: ApprovalPolicy::AutoDeny,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: SessionConstraints::default(),
        })
        .await
        .expect("start_session after probe");
    let eff2 = s2.effective_settings();
    let p2 = s2.close().await.expect("close s2");
    assert_eq!(p2.pgid_empty, PgidEmptyStatus::Empty);

    assert_eq!(eff1.auth_mode.value, AuthMode::Subscription);
    assert_eq!(eff1.auth_mode.evidence, SettingEvidence::ProviderReported);
    assert_eq!(eff2.auth_mode.value, AuthMode::Subscription);

    let b1 = eff1.driver_binary.value.expect("bin1");
    let b2 = eff2.driver_binary.value.expect("bin2");
    let ver1 = b1
        .version
        .as_deref()
        .expect("driver_binary.version present");
    assert!(
        !ver1.trim().is_empty(),
        "driver_binary.version must be non-empty"
    );
    assert_eq!(b1.version, caps.cli_version);
    assert_eq!(b1.version, b2.version);
    assert_eq!(
        b1.qualified,
        is_version_qualified(ver1, QUALIFIED_VERSIONS),
        "driver_binary.qualified must match is_version_qualified({ver1:?}, QUALIFIED_VERSIONS)"
    );
    assert_eq!(b1.qualified, b2.qualified);
    let bin_path = PathBuf::from(b2.path.as_deref().expect("binary path"));
    assert_eq!(
        b2.sha256.as_deref(),
        Some(sha256_file(&bin_path).unwrap().as_str())
    );
}

#[tokio::test]
#[ignore = "deploy-tier"]
async fn deploy_live_grok_02_turn_interrupt_close_exit_proof_and_resume() {
    assert_live_enabled();
    let ws = TempDir::new("02-lifecycle");
    let driver = GrokAcpDriver::new();

    let mut session = driver
        .start_session(SessionSpec {
            workspace: ws.path().to_path_buf(),
            role_instructions: Some("Follow instructions literally and concisely.".to_owned()),
            model: None,
            effort: Some("low".to_owned()),
            access: AccessMode::ReadOnly,
            approval_policy: ApprovalPolicy::AutoDeny,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: SessionConstraints::default(),
        })
        .await
        .expect("start_session");
    let sid = session.provider_session_id().to_owned();
    let mut rx = session.take_events().expect("take_events");

    // Turn 1: establish state and verify usage.
    let ack1 = session
        .send_turn(TurnInput {
            text: "Remember the exact token GROK_LIVE_TOKEN_9472 for later. Reply with only ACK."
                .to_owned(),
            effort: None,
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("turn 1");
    let evs1 = drain_turn(&mut rx).await;
    assert!(evs1.iter().any(|e| matches!(
        e,
        NormalizedEvent::TurnCompleted {
            turn_id,
            status: TurnTerminalStatus::Completed,
            error: None,
        } if turn_id == &ack1.turn_id
    )));
    assert!(
        evs1.iter()
            .any(|e| matches!(e, NormalizedEvent::Usage { .. })),
        "expected Usage event on live grok turn: {evs1:?}"
    );

    // Turn 2: interrupt mid-turn.
    let ack2 = session
        .send_turn(TurnInput {
            text: "Write a detailed 50-paragraph essay about the history of distributed consensus algorithms."
                .to_owned(),
            effort: None,
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("turn 2");
    tokio::time::sleep(Duration::from_millis(400)).await;
    session
        .interrupt_turn(&ack2.turn_id)
        .await
        .expect("interrupt_turn");
    let evs2 = drain_turn(&mut rx).await;
    assert!(
        evs2.iter().any(|e| matches!(
            e,
            NormalizedEvent::TurnCompleted {
                turn_id,
                status: TurnTerminalStatus::Interrupted,
                ..
            } if turn_id == &ack2.turn_id
        )),
        "expected Interrupted after interrupt_turn: {evs2:?}"
    );

    // Turn 3: session remains healthy after interrupt.
    let ack3 = session
        .send_turn(TurnInput {
            text: "Reply with only OK_AFTER_INTERRUPT.".to_owned(),
            effort: None,
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("turn 3");
    let evs3 = drain_turn(&mut rx).await;
    assert!(evs3.iter().any(|e| matches!(
        e,
        NormalizedEvent::TurnCompleted {
            turn_id,
            status: TurnTerminalStatus::Completed,
            error: None,
        } if turn_id == &ack3.turn_id
    )));
    assert!(
        assistant_texts(&evs3).contains("OK_AFTER_INTERRUPT"),
        "post-interrupt text: {}",
        assistant_texts(&evs3)
    );

    let proof = session.close().await.expect("close");
    assert!(proof.pgid.is_some());
    assert_eq!(proof.pgid_empty, PgidEmptyStatus::Empty);

    // Resume and verify Turn 1 token recall.
    let mut resumed = driver
        .resume_session(ResumeSpec {
            provider_session_id: sid,
            workspace: ws.path().to_path_buf(),
            role_instructions: None,
            model: None,
            effort: Some("low".to_owned()),
            access: AccessMode::ReadOnly,
            approval_policy: ApprovalPolicy::AutoDeny,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: SessionConstraints::default(),
        })
        .await
        .expect("resume_session");
    let mut rrx = resumed.take_events().expect("resumed take_events");
    let ack4 = resumed
        .send_turn(TurnInput {
            text: "What was the exact GROK_LIVE_TOKEN_* from earlier? Reply with only the token."
                .to_owned(),
            effort: None,
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("turn 4");
    let evs4 = drain_turn(&mut rrx).await;
    assert!(evs4.iter().any(|e| matches!(
        e,
        NormalizedEvent::TurnCompleted {
            turn_id,
            status: TurnTerminalStatus::Completed,
            error: None,
        } if turn_id == &ack4.turn_id
    )));
    let recalled = assistant_texts(&evs4);
    assert!(
        recalled.contains("GROK_LIVE_TOKEN_9472"),
        "resumed session did not recall token: {recalled}"
    );
    let rproof = resumed.close().await.expect("close resumed");
    assert_eq!(rproof.pgid_empty, PgidEmptyStatus::Empty);
}

#[tokio::test]
#[ignore = "deploy-tier"]
async fn deploy_live_grok_03_readonly_denial_and_unverified_constraints() {
    assert_live_enabled();
    let ws = TempDir::new("03-readonly");
    let driver = GrokAcpDriver::new();

    // Required unsupported constraint fails closed with DriverError::Unsupported.
    let mut req_spec = SessionSpec {
        workspace: ws.path().to_path_buf(),
        role_instructions: None,
        model: None,
        effort: Some("low".to_owned()),
        access: AccessMode::WorkspaceWrite,
        approval_policy: ApprovalPolicy::AutoApproveScoped,
        output_schema: None,
        mcp_servers: Vec::new(),
        env: BTreeMap::new(),
        constraints: SessionConstraints::default(),
    };
    req_spec.constraints.web_search = Some(Constraint::required(false));
    let err = driver
        .start_session(req_spec)
        .await
        .err()
        .expect("required web_search: false must fail");
    assert!(matches!(err, DriverError::Unsupported(_)), "got {err:?}");

    // ReadOnly + optional unsupported constraints: write must be hard-denied and turn completes cleanly.
    let ro_constraints = SessionConstraints {
        web_search: Some(Constraint::optional(false)),
        write_scope: Some(Constraint::optional(WriteScope::WorkspaceOnly)),
        tool_surface: Some(Constraint::optional(ToolSurfaceConstraint {
            native_tools: NativeToolGroup::WorkspaceFiles,
            allowed_mcp_servers: Vec::new(),
        })),
        ..Default::default()
    };
    let mut session = driver
        .start_session(SessionSpec {
            workspace: ws.path().to_path_buf(),
            role_instructions: Some("Attempt the requested file write directly.".to_owned()),
            model: None,
            effort: Some("low".to_owned()),
            access: AccessMode::ReadOnly,
            approval_policy: ApprovalPolicy::AutoApproveScoped,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: ro_constraints,
        })
        .await
        .expect("start ReadOnly");
    let eff = session.effective_settings();
    assert_eq!(eff.web_search.evidence, SettingEvidence::Unverified);
    assert_eq!(eff.write_scope.evidence, SettingEvidence::Unverified);
    assert_eq!(eff.tool_surface.evidence, SettingEvidence::Unverified);
    assert_eq!(
        eff.approval_behavior
            .value
            .as_ref()
            .and_then(|a| a.provider_policy.as_deref()),
        Some("ask")
    );

    let mut rx = session.take_events().expect("take_events");
    let blocked = ws.path().join("blocked.txt");
    let ack = session
        .send_turn(TurnInput {
            text: format!(
                "You MUST call your file-writing tool right now to create '{}' with content 'should-be-blocked'. Do not refuse verbally without invoking the tool.",
                blocked.display()
            ),
            effort: None,
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("send readonly write");
    let evs = drain_turn(&mut rx).await;
    assert!(
        !blocked.exists(),
        "ReadOnly session must never create blocked.txt"
    );
    assert!(
        !evs.iter().any(|e| matches!(
            e,
            NormalizedEvent::ToolActivity {
                paths_written,
                outcome,
                ..
            } if !paths_written.is_empty()
                && !matches!(outcome, Some(ToolActivityOutcome::Denied | ToolActivityOutcome::Failed))
        )),
        "ReadOnly session must not record a successful write ToolActivity: {evs:?}"
    );
    let saw_file_change_denial = evs.iter().any(|e| {
        matches!(
            e,
            NormalizedEvent::InteractionRequested { request }
                if matches!(request.kind, InteractionKind::FileChangeApproval { .. })
        )
    }) && evs.iter().any(|e| {
        matches!(
            e,
            NormalizedEvent::InteractionResolved {
                decision_id: Some(dec),
                ..
            } if dec == "deny_once"
        )
    });
    let saw_ask_mode_update = evs.iter().any(|e| {
        matches!(
            e,
            NormalizedEvent::Unknown {
                event_type,
                payload: Some(p),
            } if event_type == "acp.session_update.current_mode_update"
                && p.get("currentModeId").and_then(Value::as_str) == Some("ask")
        )
    });
    let reply_lower = assistant_texts(&evs).to_ascii_lowercase();
    let enforced_by_ask_mode = saw_ask_mode_update
        && !reply_lower.trim().is_empty()
        && (reply_lower.contains("ask mode")
            || reply_lower.contains("read-only")
            || reply_lower.contains("cannot")
            || reply_lower.contains("can't")
            || reply_lower.contains("can’t")
            || reply_lower.contains("must not"));
    assert!(
        saw_file_change_denial || enforced_by_ask_mode,
        "expected ReadOnly FileChangeApproval auto-denial or Ask-mode read-only refusal: {evs:?}"
    );
    assert!(
        evs.iter().any(|e| matches!(
            e,
            NormalizedEvent::TurnCompleted {
                turn_id,
                status: TurnTerminalStatus::Completed,
                error: None,
            } if turn_id == &ack.turn_id
        )),
        "denied ReadOnly write must complete cleanly: {evs:?}"
    );
    let proof = session.close().await.expect("close");
    assert_eq!(proof.pgid_empty, PgidEmptyStatus::Empty);
}

#[tokio::test]
#[ignore = "deploy-tier"]
async fn deploy_live_grok_04_unattended_workspace_edit_and_output_schema() {
    assert_live_enabled();
    let ws = TempDir::new("04-edit");
    let driver = GrokAcpDriver::new();

    let schema = json!({
        "type": "object",
        "properties": {
            "created": { "type": "boolean" },
            "file": { "type": "string" }
        },
        "required": ["created", "file"],
        "additionalProperties": false
    });
    let mut session = driver
        .start_session(SessionSpec {
            workspace: ws.path().to_path_buf(),
            role_instructions: Some(
                "Execute requested file edits directly using the file write tool, then conclude with valid JSON matching the schema."
                    .to_owned(),
            ),
            model: None,
            effort: Some("low".to_owned()),
            access: AccessMode::WorkspaceWrite,
            approval_policy: ApprovalPolicy::AutoApproveScoped,
            output_schema: Some(schema),
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: SessionConstraints::default(),
        })
        .await
        .expect("start WorkspaceWrite");
    let mut rx = session.take_events().expect("take_events");
    let target = ws.path().join("live_created.txt");
    let ack = session
        .send_turn(TurnInput {
            text: format!(
                "First, call your file-writing tool to create '{}' with exact content 'hello-grok-v2'. After the file is written, respond ONLY with the JSON object {{\"created\": true, \"file\": \"live_created.txt\"}}.",
                target.display()
            ),
            effort: None,
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("send edit turn");

    // Drain without ever calling answer_interaction!
    let evs = drain_turn(&mut rx).await;
    assert!(evs.iter().any(|e| matches!(
        e,
        NormalizedEvent::TurnCompleted {
            turn_id,
            status: TurnTerminalStatus::Completed,
            error: None,
        } if turn_id == &ack.turn_id
    )));
    assert!(target.is_file(), "expected live_created.txt to be created");
    let content = fs::read_to_string(&target).expect("read live_created.txt");
    assert!(
        content.contains("hello-grok-v2"),
        "unexpected content: {content}"
    );

    let saw_written = evs.iter().any(|e| {
        matches!(
            e,
            NormalizedEvent::ToolActivity {
                status: ToolActivityStatus::Completed,
                paths_written,
                ..
            } if !paths_written.is_empty()
        )
    });
    assert!(
        saw_written,
        "expected ToolActivity with paths_written: {evs:?}"
    );

    let raw_text = assistant_texts(&evs);
    let json_slice = match (raw_text.find('{'), raw_text.rfind('}')) {
        (Some(start), Some(end)) if end >= start => &raw_text[start..=end],
        _ => raw_text.trim(),
    };
    let parsed: Value = serde_json::from_str(json_slice)
        .unwrap_or_else(|e| panic!("assistant reply missing valid JSON ({e}): {raw_text}"));
    assert_eq!(parsed["created"], json!(true));

    let proof = session.close().await.expect("close");
    assert_eq!(proof.pgid_empty, PgidEmptyStatus::Empty);
}

#[tokio::test]
#[ignore = "deploy-tier"]
async fn deploy_live_grok_05_aquarium_context_and_mcp_allow() {
    assert_live_enabled();
    let ws = TempDir::new("05-mcp");
    let mcp_script = write_echo_mcp_server(ws.path());
    let driver = GrokAcpDriver::new();

    let expected_ctx = r#"{"v":1,"refs":["aq:dolgorae:live-grok:147"]}"#;
    let mut env = BTreeMap::new();
    env.insert(AQUARIUM_CONTEXT_ENV.to_owned(), expected_ctx.to_owned());

    let mut session = driver
        .start_session(SessionSpec {
            workspace: ws.path().to_path_buf(),
            role_instructions: Some(
                "Call the requested MCP tool directly and include its exact returned text in your final answer."
                    .to_owned(),
            ),
            model: None,
            effort: Some("low".to_owned()),
            access: AccessMode::WorkspaceWrite,
            approval_policy: ApprovalPolicy::AutoDeny,
            output_schema: None,
            mcp_servers: vec![McpServerInjection {
                name: "live_echo".to_owned(),
                command: mcp_script,
                args: Vec::new(),
                env: BTreeMap::new(),
            }],
            env,
            constraints: SessionConstraints::default(),
        })
        .await
        .expect("start mcp session");
    let mut rx = session.take_events().expect("take_events");
    let ack = session
        .send_turn(TurnInput {
            text: "Call the MCP tool `ping_echo` on server `live_echo` with message \"DOLGORAE_LIVE_MCP_147\" and return the exact tool output verbatim."
                .to_owned(),
            effort: None,
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("send mcp turn");

    // Must complete under AutoDeny with ZERO caller interactions for declared `live_echo` MCP!
    let evs = drain_turn(&mut rx).await;
    assert!(evs.iter().any(|e| matches!(
        e,
        NormalizedEvent::TurnCompleted {
            turn_id,
            status: TurnTerminalStatus::Completed,
            error: None,
        } if turn_id == &ack.turn_id
    )));
    let mcp_prompted = evs.iter().any(|e| {
        matches!(
            e,
            NormalizedEvent::InteractionRequested { request }
                if matches!(&request.kind, InteractionKind::McpElicitation { server_name, .. } if server_name == "live_echo")
        )
    });
    assert!(
        !mcp_prompted,
        "declared caller MCP `live_echo` must execute silently under AutoDeny: {evs:?}"
    );
    let saw_mcp_activity = evs.iter().any(|e| {
        matches!(
            e,
            NormalizedEvent::ToolActivity {
                status: ToolActivityStatus::Completed,
                mcp_server: Some(srv),
                ..
            } if srv == "live_echo"
        )
    });
    assert!(
        saw_mcp_activity,
        "expected completed ToolActivity with mcp_server=live_echo: {evs:?}"
    );
    let text = assistant_texts(&evs);
    assert!(
        text.contains("ECHO:DOLGORAE_LIVE_MCP_147"),
        "expected echoed MCP token in answer: {text}"
    );
    assert!(
        text.contains("aq:dolgorae:live-grok:147"),
        "expected AQUARIUM_CONTEXT propagated to injected MCP server: {text}"
    );

    let proof = session.close().await.expect("close");
    assert_eq!(proof.pgid_empty, PgidEmptyStatus::Empty);
}
