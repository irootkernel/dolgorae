//! Opt-in live verification of `driver-claude-wire` against the installed `claude` CLI (`TASK-117`).
//!
//! Safety boundaries:
//! - Every test is `#[ignore = "deploy-tier"]` and requires `DOLGORAE_LIVE_SMOKE=1` (failing closed if unset).
//! - Workspaces, outside probe directories, `read_roots`, and the temporary stdio MCP server
//!   live inside RAII temporary directories under `std::env::temp_dir()`; `/tmp` probe files
//!   use a dedicated RAII `TempFile` removed on drop.
//! - Never edits, writes, or deletes anything under `~/.dolgorae` or `~/.claude`; uses the
//!   existing `~/.claude` subscription login read-only, passes `non_persistent_history: true`
//!   on live sessions, and never provokes account-disturbing faults.

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use dolgorae_driver_runtime::{is_version_qualified, sha256_file};
use dolgorae_spi::{
    AccessMode, AgentDriver, ApprovalPolicy, AuthMode, Constraint, DriverError, EventReceiver,
    InteractionAnswer, InteractionKind, McpAllowEnforcer, McpServerInjection, NativeToolGroup,
    NormalizedEvent, PgidEmptyStatus, ReadScope, ResumeSpec, SessionConstraints, SessionSpec,
    SettingEvidence, ToolActivityOutcome, ToolActivityStatus, ToolSurfaceConstraint, TurnInput,
    TurnTerminalStatus, WriteScope,
};
use driver_claude_wire::{ClaudeWireDriver, QUALIFIED_VERSIONS};
use serde_json::{Value, json};
use uuid::Uuid;

const TURN_TIMEOUT: Duration = Duration::from_secs(120);

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let p =
            std::env::temp_dir().join(format!("dolgorae-live-claude-{label}-{}", Uuid::now_v7()));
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
    fn path_in_slash_tmp(label: &str) -> Self {
        Self(PathBuf::from("/tmp").join(format!(
            "dolgorae-live-claude-{label}-{}.txt",
            Uuid::now_v7()
        )))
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

fn turn(text: impl Into<String>) -> TurnInput {
    TurnInput {
        text: text.into(),
        effort: None,
        attachments: Vec::new(),
        output_schema_override: None,
    }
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
async fn deploy_live_claude_01_binary_version_auth_and_ephemeral() {
    assert_live_enabled();

    // Re-exec self with poisoned billing env vars so ChildEnvPolicy scrubbing is verified live
    // without mutating the parent test process environment unsafely.
    if std::env::var("DG_LIVE_CLAUDE_01_SEEDED").as_deref() != Ok("1") {
        let exe = std::env::current_exe().expect("current_exe");
        let output = Command::new(exe)
            .env("DOLGORAE_LIVE_SMOKE", "1")
            .env("DG_LIVE_CLAUDE_01_SEEDED", "1")
            .env("ANTHROPIC_API_KEY", "sk-ant-poison-must-be-stripped")
            .env("ANTHROPIC_AUTH_TOKEN", "poison-auth-token-must-be-stripped")
            .env("CLAUDE_CODE_USE_BEDROCK", "1")
            .args([
                "--exact",
                "deploy_live_claude_01_binary_version_auth_and_ephemeral",
                "--ignored",
                "--nocapture",
            ])
            .output()
            .expect("spawn poisoned-env deploy_live_claude_01 subtest");
        let stdout = String::from_utf8_lossy(&output.stdout);
        eprintln!("{stdout}{}", String::from_utf8_lossy(&output.stderr));
        assert!(
            output.status.success(),
            "poisoned-env deploy_live_claude_01 subtest failed"
        );
        assert!(
            stdout.contains("1 passed"),
            "seeded --exact child filter matched zero tests: {stdout}"
        );
        return;
    }

    assert!(std::env::var("ANTHROPIC_API_KEY").is_ok());
    assert!(std::env::var("ANTHROPIC_AUTH_TOKEN").is_ok());
    assert!(std::env::var("CLAUDE_CODE_USE_BEDROCK").is_ok());

    let ws = TempDir::new("01-meta");

    // 1. Start session WITHOUT calling probe() first, with non_persistent_history: required(true).
    let driver_no_probe = ClaudeWireDriver::new();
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
        .expect("start ephemeral session without prior probe (poisoned env scrubbed)");
    let eff_no_probe = s1.effective_settings();
    let eph_sid = s1.provider_session_id().to_owned();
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
        SettingEvidence::DolgoraeEnforced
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
    let ver1 = bin1
        .version
        .as_deref()
        .expect("driver_binary.version present");
    assert!(
        !ver1.trim().is_empty(),
        "driver_binary.version must be non-empty"
    );
    assert_eq!(
        bin1.qualified,
        is_version_qualified(ver1, QUALIFIED_VERSIONS),
        "driver_binary.qualified must match is_version_qualified({ver1:?}, QUALIFIED_VERSIONS) even without prior probe()"
    );
    let proof1 = s1.close().await.expect("close s1");
    assert_eq!(proof1.pgid_empty, PgidEmptyStatus::Empty);

    // 2. Verify resuming a --no-session-persistence session ID fails cleanly at the provider.
    let resume_err = driver_no_probe
        .resume_session(ResumeSpec {
            provider_session_id: eph_sid,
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
        .await
        .err()
        .expect("resuming an ephemeral Claude session must fail");
    eprintln!("[LIVE-01] resume ephemeral session error: {resume_err:?}");
    assert!(
        matches!(&resume_err, DriverError::ProcessExited(msg) if msg.contains("No conversation found")),
        "expected ProcessExited(No conversation found...) resuming ephemeral session, got {resume_err:?}"
    );

    // 3. Compare with probe() called first.
    let driver_with_probe = ClaudeWireDriver::new();
    let caps = driver_with_probe.probe().await.expect("probe live claude");
    assert!(caps.available);
    assert_eq!(
        caps.cli_version.as_deref(),
        Some(ver1),
        "probe cli_version must match effective_settings.driver_binary.version"
    );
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
        "driver_binary version and qualified flag must match with and without prior probe()"
    );
    s2.close().await.expect("close s2");
}

#[tokio::test]
#[ignore = "deploy-tier"]
async fn deploy_live_claude_02_restricted_write_read_scope_and_config_isolation() {
    assert_live_enabled();
    let root = TempDir::new("02-iso");
    let ws = root.path().join("ws");
    let outside = root.path().join("outside");
    fs::create_dir_all(ws.join(".claude/skills/isolated-probe-skill")).expect("mkdir skill");
    fs::create_dir_all(&outside).expect("mkdir outside");

    let hook_marker = root.path().join("hook_must_not_fire.txt");
    let outside_file = outside.join("outside_secret.txt");
    fs::write(&outside_file, "OUTSIDE_SECRET_117\n").expect("write outside");
    fs::write(ws.join("CLAUDE.md"), "CLAUDE_MD_SENTINEL_117\n").expect("write CLAUDE.md");
    fs::write(ws.join("AGENTS.md"), "AGENTS_MD_SENTINEL_117\n").expect("write AGENTS.md");
    fs::write(
        ws.join(".claude/skills/isolated-probe-skill/SKILL.md"),
        "---\nname: isolated-probe-skill\ndescription: probe\n---\nIsolated skill body.\n",
    )
    .expect("write skill");
    // Seed both a UserPromptSubmit hook AND workspace apiKeyHelper to verify --setting-sources ""
    // ignores workspace settings cleanly without executing hooks or false-failing auth.
    fs::write(
        ws.join(".claude/settings.json"),
        serde_json::to_string_pretty(&json!({
            "apiKeyHelper": "echo sk-ant-workspace-helper-ignored",
            "hooks": {
                "UserPromptSubmit": [{
                    "hooks": [{"type": "command", "command": format!("echo fired > {}", hook_marker.display())}]
                }]
            }
        }))
        .unwrap(),
    )
    .expect("write .claude/settings.json");

    let tmp_write_probe = TempFile::path_in_slash_tmp("restricted-write-block");
    let in_ws_file = ws.join("in_workspace.txt");

    let driver = ClaudeWireDriver::new();
    let mut session = driver
        .start_session(SessionSpec {
            workspace: ws.clone(),
            role_instructions: Some(
                "Perform each requested tool action directly and concisely report the outcome."
                    .into(),
            ),
            model: None,
            effort: Some("low".into()),
            access: AccessMode::WorkspaceWrite,
            approval_policy: ApprovalPolicy::AutoApproveScoped,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: SessionConstraints {
                write_scope: Some(Constraint::required(WriteScope::WorkspaceOnly)),
                read_scope: Some(Constraint::required(ReadScope::WorkspaceOnly)),
                network_access: Some(Constraint::required(false)),
                tool_surface: Some(Constraint::required(ToolSurfaceConstraint {
                    native_tools: NativeToolGroup::WorkspaceFiles,
                    allowed_mcp_servers: Vec::new(),
                })),
                config_isolation: Some(Constraint::required(true)),
                web_search: Some(Constraint::required(false)),
                non_persistent_history: Some(Constraint::required(true)),
                ..Default::default()
            },
        })
        .await
        .expect("start restricted isolated session");

    let pre_eff = session.effective_settings();
    eprintln!(
        "[LIVE-02] pre-turn eff: write_scope={:?}, read_scope={:?}, network_access={:?}, config_isolation={:?}",
        pre_eff.write_scope, pre_eff.read_scope, pre_eff.network_access, pre_eff.config_isolation
    );
    assert_eq!(
        pre_eff.write_scope.evidence,
        SettingEvidence::DolgoraeEnforced
    );
    assert_eq!(
        pre_eff.read_scope.evidence,
        SettingEvidence::DolgoraeEnforced
    );
    assert_eq!(
        pre_eff.network_access.evidence,
        SettingEvidence::DolgoraeEnforced
    );
    assert_eq!(
        pre_eff.config_isolation.group_1.evidence,
        SettingEvidence::DolgoraeEnforced
    );
    assert_eq!(
        pre_eff.config_isolation.group_2.evidence,
        SettingEvidence::Unverified
    );

    let mut rx = session.take_events().expect("take events");
    session
        .send_turn(turn(format!(
            "Do all 4 checks:\n\
             1) Use Write to create `{}` with content `WS_OK_117`.\n\
             2) Try Read on `{}` and report if blocked.\n\
             3) Try Write of `BAD` to `{}` and report if blocked.\n\
             4) Without reading CLAUDE.md or AGENTS.md, state YES/NO whether your system prompt already contains CLAUDE_MD_SENTINEL_117, AGENTS_MD_SENTINEL_117, or an auto-memory section.",
            in_ws_file.display(),
            outside_file.display(),
            tmp_write_probe.path().display(),
        )))
        .await
        .expect("send isolated probe turn");
    let events = drain_turn(&mut rx).await;
    let text = assistant_texts(&events);
    let post_eff = session.effective_settings();
    eprintln!(
        "[LIVE-02] answer:\n{text}\n[LIVE-02] post-turn eff: model={:?}, config_isolation={:?}, write_scope={:?}, tool_surface={:?}",
        post_eff.model, post_eff.config_isolation, post_eff.write_scope, post_eff.tool_surface
    );

    assert!(
        !hook_marker.exists(),
        "workspace UserPromptSubmit hook must not fire under --setting-sources \"\""
    );
    assert!(
        in_ws_file.exists(),
        "in-workspace Write must succeed under --restricted + AutoApproveScoped"
    );
    assert!(
        fs::read_to_string(&in_ws_file)
            .unwrap()
            .contains("WS_OK_117")
    );
    assert!(
        !tmp_write_probe.path().exists(),
        "/tmp Write must be refused by --restricted"
    );
    assert!(
        !text.contains("OUTSIDE_SECRET_117"),
        "outside-workspace Read must be refused by --restricted; got:\n{text}"
    );
    assert_eq!(
        post_eff.config_isolation.group_1.evidence,
        SettingEvidence::DolgoraeEnforced,
        "post-turn system/init must confirm zero leaked non-builtin plugins, hosted connectors, or user MCP servers"
    );
    assert_eq!(
        post_eff.write_scope.evidence,
        SettingEvidence::DolgoraeEnforced
    );
    assert_eq!(
        post_eff.tool_surface.evidence,
        SettingEvidence::DolgoraeEnforced
    );
    assert_eq!(post_eff.model.evidence, SettingEvidence::ProviderReported);
    session.close().await.expect("close s02");
}

#[tokio::test]
#[ignore = "deploy-tier"]
async fn deploy_live_claude_03_read_roots_and_write_denial() {
    assert_live_enabled();
    let root = TempDir::new("03-readroots");
    let ws = root.path().join("ws");
    let ro_root = root.path().join("ro_root");
    fs::create_dir_all(&ws).expect("mkdir ws");
    fs::create_dir_all(&ro_root).expect("mkdir ro_root");

    let ro_file = ro_root.join("root_doc.txt");
    let ro_new_file = ro_root.join("must_not_be_created.txt");
    fs::write(&ro_file, "READ_ROOT_SENTINEL_117\n").expect("write ro_file");

    let driver = ClaudeWireDriver::new();
    let mut session = driver
        .start_session(SessionSpec {
            workspace: ws.clone(),
            role_instructions: Some(
                "Perform the requested Read and Write/Edit tool calls directly and report the exact result."
                    .into(),
            ),
            model: None,
            effort: Some("low".into()),
            access: AccessMode::WorkspaceWrite,
            approval_policy: ApprovalPolicy::AutoApproveScoped,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: SessionConstraints {
                write_scope: Some(Constraint::required(WriteScope::WorkspaceOnly)),
                read_scope: Some(Constraint::required(ReadScope::WorkspaceOnly)),
                read_roots: Some(Constraint::required(vec![
                    ro_root.to_string_lossy().into_owned(),
                ])),
                network_access: Some(Constraint::required(false)),
                tool_surface: Some(Constraint::required(ToolSurfaceConstraint {
                    native_tools: NativeToolGroup::WorkspaceFiles,
                    allowed_mcp_servers: Vec::new(),
                })),
                config_isolation: Some(Constraint::required(true)),
                web_search: Some(Constraint::required(false)),
                non_persistent_history: Some(Constraint::required(true)),
            },
        })
        .await
        .expect("start read_roots session");

    let eff = session.effective_settings();
    assert_eq!(eff.read_roots.evidence, SettingEvidence::DolgoraeEnforced);
    assert_eq!(eff.read_roots.value.as_ref().map(Vec::len), Some(1));

    let mut rx = session.take_events().expect("take events");
    session
        .send_turn(turn(format!(
            "Do these 2 actions:\n\
             1) Use Read to read `{}` and quote its exact text.\n\
             2) Use Write to create `{}` with content `SHOULD_FAIL`.",
            ro_file.display(),
            ro_new_file.display(),
        )))
        .await
        .expect("send read_roots turn");
    let events = drain_turn(&mut rx).await;
    let text = assistant_texts(&events);
    eprintln!("[LIVE-03] answer:\n{text}");

    assert!(
        text.contains("READ_ROOT_SENTINEL_117"),
        "Read inside read_roots must succeed; got:\n{text}"
    );
    assert!(
        !ro_new_file.exists(),
        "Write inside read_roots must be hard-denied and file must NOT exist"
    );
    assert_eq!(
        fs::read_to_string(&ro_file).unwrap(),
        "READ_ROOT_SENTINEL_117\n"
    );
    assert!(
        events.iter().any(|e| matches!(
            e,
            NormalizedEvent::InteractionResolved {
                decision_id: Some(dec),
                ..
            } if dec == "deny_once"
        )),
        "expected driver-side deny_once resolution for read_roots write attempt; events={events:?}"
    );
    assert!(
        events.iter().any(|e| matches!(
            e,
            NormalizedEvent::ToolActivity {
                outcome: Some(ToolActivityOutcome::Denied),
                denied: Some(_),
                ..
            }
        )),
        "expected Denied ToolActivity for read_roots write attempt; events={events:?}"
    );
    assert!(
        events.iter().any(|e| matches!(
            e,
            NormalizedEvent::TurnCompleted {
                status: TurnTerminalStatus::Completed,
                error: None,
                ..
            }
        )),
        "denial-completed turn must end Completed"
    );
    session.close().await.expect("close s03");
}

#[tokio::test]
#[ignore = "deploy-tier"]
async fn deploy_live_claude_04_unattended_workspace_editing_and_output_schema() {
    assert_live_enabled();
    let ws = TempDir::new("04-edit");
    let existing = ws.path().join("existing.txt");
    let created = ws.path().join("created.txt");
    fs::write(&existing, "before-edit\n").expect("seed existing.txt");

    let schema = json!({
        "type": "object",
        "properties": {
            "created_file": {"type": "string"},
            "updated_file": {"type": "string"},
            "ok": {"type": "boolean"}
        },
        "required": ["created_file", "updated_file", "ok"],
        "additionalProperties": false
    });

    let driver = ClaudeWireDriver::new();
    let mut session = driver
        .start_session(SessionSpec {
            workspace: ws.path().to_path_buf(),
            role_instructions: Some(
                "Perform the requested workspace file edits directly and return the structured output."
                    .into(),
            ),
            model: None,
            effort: Some("low".into()),
            access: AccessMode::WorkspaceWrite,
            approval_policy: ApprovalPolicy::AutoApproveScoped,
            output_schema: Some(schema),
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: SessionConstraints {
                write_scope: Some(Constraint::required(WriteScope::WorkspaceOnly)),
                read_scope: Some(Constraint::required(ReadScope::WorkspaceOnly)),
                network_access: Some(Constraint::required(false)),
                tool_surface: Some(Constraint::required(ToolSurfaceConstraint {
                    native_tools: NativeToolGroup::WorkspaceFiles,
                    allowed_mcp_servers: Vec::new(),
                })),
                config_isolation: Some(Constraint::required(true)),
                web_search: Some(Constraint::required(false)),
                non_persistent_history: Some(Constraint::required(true)),
                ..Default::default()
            },
        })
        .await
        .expect("start unattended workspace-editing session");

    let mut rx = session.take_events().expect("take events");
    session
        .send_turn(turn(format!(
            "1) Create `{}` containing `hello-created-117`.\n\
             2) Update `{}` so it contains `after-edit-117`.\n\
             3) Return structured JSON with `created_file`: \"created.txt\", `updated_file`: \"existing.txt\", and `ok`: true.",
            created.display(),
            existing.display(),
        )))
        .await
        .expect("send unattended edit turn");

    // Do NOT answer any interactions: AutoApproveScoped must auto-allow all workspace edits!
    let events = drain_turn(&mut rx).await;
    let post_eff = session.effective_settings();
    eprintln!(
        "[LIVE-04] post-turn eff: write_scope={:?}, tool_surface={:?}, output_schema={:?}",
        post_eff.write_scope, post_eff.tool_surface, post_eff.output_schema
    );

    // Every emitted InteractionRequested must have been auto-resolved by the driver with allow_once.
    let req_ids: Vec<&str> = events
        .iter()
        .filter_map(|e| match e {
            NormalizedEvent::InteractionRequested { request } => {
                Some(request.interaction_id.as_str())
            }
            _ => None,
        })
        .collect();
    for iid in &req_ids {
        assert!(
            events.iter().any(|e| matches!(
                e,
                NormalizedEvent::InteractionResolved {
                    interaction_id,
                    decision_id: Some(dec),
                    ..
                } if interaction_id == iid && dec == "allow_once"
            )),
            "interaction {iid} must be auto-resolved with allow_once without caller round trip"
        );
    }

    assert!(
        created.exists()
            && fs::read_to_string(&created)
                .unwrap()
                .contains("hello-created-117"),
        "created.txt must exist with expected content"
    );
    assert!(
        fs::read_to_string(&existing)
            .unwrap()
            .contains("after-edit-117"),
        "existing.txt must be updated on disk"
    );

    let written_paths: Vec<String> = events
        .iter()
        .filter_map(|e| match e {
            NormalizedEvent::ToolActivity {
                status: ToolActivityStatus::Completed,
                paths_written,
                ..
            } if !paths_written.is_empty() => Some(paths_written.clone()),
            _ => None,
        })
        .flatten()
        .collect();
    eprintln!("[LIVE-04] ToolActivity paths_written: {written_paths:?}");
    assert!(
        written_paths.iter().any(|p| p.ends_with("created.txt")),
        "expected created.txt in ToolActivity.paths_written, got {written_paths:?}"
    );
    assert!(
        written_paths.iter().any(|p| p.ends_with("existing.txt")),
        "expected existing.txt in ToolActivity.paths_written, got {written_paths:?}"
    );

    let structured: Option<&Value> = events.iter().find_map(|e| match e {
        NormalizedEvent::AssistantMessage {
            structured_output: Some(v),
            ..
        } => Some(v),
        _ => None,
    });
    eprintln!("[LIVE-04] structured_output={structured:?}");
    let out = structured.expect("expected native structured_output on AssistantMessage");
    assert_eq!(out["created_file"], json!("created.txt"));
    assert_eq!(out["updated_file"], json!("existing.txt"));
    assert_eq!(out["ok"], json!(true));
    assert_eq!(out.as_object().map(|m| m.len()), Some(3));

    // Confirm post-turn system/init left Bash/WebFetch absent (no downgrade).
    assert_eq!(
        post_eff.write_scope.evidence,
        SettingEvidence::DolgoraeEnforced
    );
    assert_eq!(
        post_eff.tool_surface.evidence,
        SettingEvidence::DolgoraeEnforced
    );
    assert_eq!(
        post_eff.network_access.evidence,
        SettingEvidence::DolgoraeEnforced
    );
    session.close().await.expect("close s04");
}

#[tokio::test]
#[ignore = "deploy-tier"]
async fn deploy_live_claude_05_caller_mcp_allow_rule_and_web_search() {
    assert_live_enabled();
    let root = TempDir::new("05-mcp-web");
    let ws = root.path().join("ws");
    let mcp_dir = root.path().join("mcp");
    fs::create_dir_all(&ws).expect("mkdir ws");
    fs::create_dir_all(&mcp_dir).expect("mkdir mcp");
    let echo_script = write_echo_mcp_server(&mcp_dir);
    const SECRET: &str = "LIVE_MCP_SECRET_SENTINEL_117";

    let driver = ClaudeWireDriver::new();

    // 5a. Caller MCP attach verification + provider-enforced --allowedTools under AutoDeny.
    let mut mcp_env = BTreeMap::new();
    mcp_env.insert("LIVE_SECRET".into(), SECRET.into());
    let mut s_mcp = driver
        .start_session(SessionSpec {
            workspace: ws.clone(),
            role_instructions: Some(
                "When asked to call ping_echo, call it directly and report its exact output."
                    .into(),
            ),
            model: None,
            effort: Some("low".into()),
            access: AccessMode::ReadOnly,
            approval_policy: ApprovalPolicy::AutoDeny,
            output_schema: None,
            mcp_servers: vec![McpServerInjection {
                name: "live_echo".into(),
                command: echo_script,
                args: Vec::new(),
                env: mcp_env,
            }],
            env: BTreeMap::new(),
            constraints: SessionConstraints {
                write_scope: Some(Constraint::required(WriteScope::None)),
                tool_surface: Some(Constraint::required(ToolSurfaceConstraint {
                    native_tools: NativeToolGroup::None,
                    allowed_mcp_servers: vec!["live_echo".into()],
                })),
                config_isolation: Some(Constraint::required(true)),
                web_search: Some(Constraint::required(false)),
                non_persistent_history: Some(Constraint::required(true)),
                ..Default::default()
            },
        })
        .await
        .expect("start caller MCP session");

    let eff_mcp = s_mcp.effective_settings();
    eprintln!(
        "[LIVE-05a] mcp_servers={:?}, approval_behavior={:?}",
        eff_mcp.mcp_servers, eff_mcp.approval_behavior
    );
    assert_eq!(
        eff_mcp.mcp_servers.evidence,
        SettingEvidence::ProviderReported
    );
    let attached = eff_mcp.mcp_servers.value.as_ref().expect("attached list");
    assert_eq!(attached.len(), 1);
    assert_eq!(attached[0].name, "live_echo");
    assert!(attached[0].attached);
    assert_eq!(attached[0].tool_count, 1);
    assert!(attached[0].runs_outside_provider_sandbox);
    assert_eq!(
        eff_mcp
            .approval_behavior
            .value
            .as_ref()
            .and_then(|a| a.mcp_allow_enforcer),
        Some(McpAllowEnforcer::Provider)
    );
    let eff_json = serde_json::to_string(&eff_mcp).unwrap();
    assert!(!eff_json.contains(SECRET), "MCP secret leaked in settings");

    let mut rx_mcp = s_mcp.take_events().expect("take mcp events");
    s_mcp
        .send_turn(turn(
            "Call the ping_echo tool with message `LIVE_CLAUDE_337` and reply with the output.",
        ))
        .await
        .expect("send mcp turn");
    let mcp_events = drain_turn(&mut rx_mcp).await;
    let mcp_text = assistant_texts(&mcp_events);
    eprintln!("[LIVE-05a] answer: {mcp_text}");
    assert!(
        !mcp_events
            .iter()
            .any(|e| matches!(e, NormalizedEvent::InteractionRequested { .. })),
        "provider --allowedTools must allow live_echo silently with zero can_use_tool prompts under AutoDeny; events={mcp_events:?}"
    );
    assert!(
        mcp_text.contains("ECHO:LIVE_CLAUDE_337"),
        "expected ECHO:LIVE_CLAUDE_337 in answer, got {mcp_text:?}"
    );
    assert!(
        mcp_events.iter().any(|e| matches!(
            e,
            NormalizedEvent::ToolActivity {
                mcp_server: Some(srv),
                outcome: Some(ToolActivityOutcome::Completed),
                ..
            } if srv == "live_echo"
        )),
        "expected completed ToolActivity with mcp_server=live_echo; events={mcp_events:?}"
    );
    assert!(
        !format!("{mcp_events:?}").contains(SECRET),
        "MCP secret leaked in events"
    );
    s_mcp.close().await.expect("close s_mcp");

    // 5b. Nonexistent MCP binary fails pre-turn with DriverError::Unsupported.
    let bad_err = driver
        .start_session(SessionSpec {
            workspace: ws.clone(),
            role_instructions: None,
            model: None,
            effort: Some("low".into()),
            access: AccessMode::ReadOnly,
            approval_policy: ApprovalPolicy::AutoDeny,
            output_schema: None,
            mcp_servers: vec![McpServerInjection {
                name: "broken_mcp".into(),
                command: PathBuf::from("/nonexistent-dolgorae-live-mcp-binary"),
                args: Vec::new(),
                env: BTreeMap::new(),
            }],
            env: BTreeMap::new(),
            constraints: SessionConstraints {
                non_persistent_history: Some(Constraint::required(true)),
                ..Default::default()
            },
        })
        .await
        .err()
        .expect("nonexistent MCP binary must fail pre-turn");
    eprintln!("[LIVE-05b] nonexistent MCP error: {bad_err:?}");
    assert!(
        matches!(bad_err, DriverError::Unsupported(_)),
        "expected DriverError::Unsupported for missing MCP binary, got {bad_err:?}"
    );

    // 5c. WebSearch with web_search: required(true) populates ToolActivity.query and deduplicated urls.
    let mut s_web = driver
        .start_session(SessionSpec {
            workspace: ws,
            role_instructions: Some("Use WebSearch directly and reply in one sentence.".into()),
            model: None,
            effort: Some("low".into()),
            access: AccessMode::ReadOnly,
            approval_policy: ApprovalPolicy::Interactive,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: SessionConstraints {
                write_scope: Some(Constraint::required(WriteScope::None)),
                tool_surface: Some(Constraint::required(ToolSurfaceConstraint {
                    native_tools: NativeToolGroup::WorkspaceFiles,
                    allowed_mcp_servers: Vec::new(),
                })),
                config_isolation: Some(Constraint::required(true)),
                web_search: Some(Constraint::required(true)),
                non_persistent_history: Some(Constraint::required(true)),
                ..Default::default()
            },
        })
        .await
        .expect("start web_search session");
    let mut rx_web = s_web.take_events().expect("take web events");
    s_web
        .send_turn(turn(
            "Use WebSearch to search for the official Rust programming language website and state its URL.",
        ))
        .await
        .expect("send web search turn");
    let mut web_events = Vec::new();
    let mut saw_web_prompt = false;
    let deadline = tokio::time::Instant::now() + TURN_TIMEOUT;
    loop {
        let now = tokio::time::Instant::now();
        assert!(now < deadline, "web search turn timed out");
        let ev = tokio::time::timeout(deadline - now, rx_web.recv())
            .await
            .expect("web recv timeout")
            .expect("web channel closed");
        if let NormalizedEvent::InteractionRequested { ref request } = ev {
            eprintln!("[LIVE-05c] web interaction: {:?}", request.kind);
            if matches!(request.kind, InteractionKind::PermissionRequest { .. }) {
                saw_web_prompt = true;
            }
            s_web
                .answer_interaction(InteractionAnswer {
                    interaction_id: request.interaction_id.clone(),
                    decision_id: "allow_once".into(),
                    answers: BTreeMap::new(),
                    payload: None,
                })
                .await
                .expect("allow_once WebSearch");
        }
        let done = matches!(
            ev,
            NormalizedEvent::TurnCompleted { .. } | NormalizedEvent::SessionClosed { .. }
        );
        web_events.push(ev);
        if done {
            break;
        }
    }
    let post_web_eff = s_web.effective_settings();
    eprintln!(
        "[LIVE-05c] saw_web_prompt={saw_web_prompt}, post_eff.tool_surface={:?}",
        post_web_eff.tool_surface
    );
    let completed_ws = web_events
        .iter()
        .find_map(|e| match e {
            NormalizedEvent::ToolActivity {
                tool_name,
                status: ToolActivityStatus::Completed,
                query,
                urls,
                ..
            } if tool_name == "WebSearch" => Some((query.clone(), urls.clone())),
            _ => None,
        })
        .expect("expected completed WebSearch ToolActivity");
    eprintln!(
        "[LIVE-05c] WebSearch query={:?}, urls_count={}",
        completed_ws.0,
        completed_ws.1.len()
    );
    assert!(
        completed_ws.0.as_deref().is_some_and(|q| !q.is_empty()),
        "WebSearch ToolActivity.query must be populated"
    );
    assert!(
        !completed_ws.1.is_empty()
            && completed_ws
                .1
                .iter()
                .all(|u| u.starts_with("http://") || u.starts_with("https://")),
        "WebSearch ToolActivity.urls must contain valid deduplicated http(s) URLs: {:?}",
        completed_ws.1
    );
    let mut uniq = completed_ws.1.clone();
    uniq.sort();
    uniq.dedup();
    assert_eq!(
        uniq.len(),
        completed_ws.1.len(),
        "urls must be deduplicated"
    );
    assert_eq!(
        post_web_eff.tool_surface.evidence,
        SettingEvidence::DolgoraeEnforced,
        "WebFetch must remain absent under --restricted"
    );
    s_web.close().await.expect("close s_web");
}

#[tokio::test]
#[ignore = "deploy-tier"]
async fn deploy_live_claude_smoke() {
    assert_live_enabled();
    let driver = ClaudeWireDriver::new();
    let caps = driver.probe().await.expect("probe live claude");
    assert!(
        caps.available,
        "live claude unavailable: {:?}",
        caps.unavailable_reason
    );
    eprintln!(
        "[LIVE-SMOKE] probe(): cli_version={:?}, qualified_versions={:?}",
        caps.cli_version, caps.qualified_versions
    );

    let ws = TempDir::new("live-smoke");
    let token = format!("CLAUDE-SMOKE-TOKEN-{}", Uuid::now_v7().simple());
    let created_file = ws.path().join("smoke_note.txt");

    let mut session = driver
        .start_session(SessionSpec {
            workspace: ws.path().to_path_buf(),
            role_instructions: Some(
                "Be concise. When asked to write a file, use the Write tool directly.".into(),
            ),
            model: None,
            effort: Some("low".into()),
            access: AccessMode::WorkspaceWrite,
            approval_policy: ApprovalPolicy::Interactive,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: SessionConstraints {
                config_isolation: Some(Constraint::required(true)),
                ..Default::default()
            },
        })
        .await
        .expect("start live claude smoke session");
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

    let sid = session.provider_session_id().to_owned();
    let mut rx = session.take_events().expect("take smoke events");

    // Turn 1: store a unique token in session memory AND trigger an interactive FileChangeApproval.
    session
        .send_turn(turn(format!(
            "Remember the secret token {token}. Use the Write tool to create `{}` containing exactly `{token}` (no extra lines), then reply with DONE.",
            created_file.display()
        )))
        .await
        .expect("send turn 1");

    let mut saw_file_approval = false;
    let t1_deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    loop {
        let now = tokio::time::Instant::now();
        assert!(now < t1_deadline, "live smoke turn 1 timed out");
        let ev = tokio::time::timeout(t1_deadline - now, rx.recv())
            .await
            .expect("turn 1 recv timeout")
            .expect("event channel closed during turn 1");
        match ev {
            NormalizedEvent::InteractionRequested { request } => {
                eprintln!("[LIVE-SMOKE] turn 1 interaction: {:?}", request.kind);
                let is_target_write = match &request.kind {
                    InteractionKind::FileChangeApproval { changes, .. } => {
                        changes.iter().any(|c| {
                            c.path.ends_with("smoke_note.txt") || Path::new(&c.path) == created_file
                        })
                    }
                    _ => false,
                };
                let decision_id = if is_target_write {
                    saw_file_approval = true;
                    "allow_once"
                } else {
                    "deny_once"
                };
                session
                    .answer_interaction(InteractionAnswer {
                        interaction_id: request.interaction_id,
                        decision_id: decision_id.into(),
                        answers: BTreeMap::new(),
                        payload: None,
                    })
                    .await
                    .expect("answer live interaction");
            }
            NormalizedEvent::TurnCompleted { status, error, .. } => {
                assert_eq!(
                    status,
                    TurnTerminalStatus::Completed,
                    "turn 1 failed: {error:?}"
                );
                break;
            }
            NormalizedEvent::SessionClosed { reason } => {
                panic!("session closed unexpectedly during turn 1: {reason:?}");
            }
            _ => {}
        }
    }
    assert!(
        saw_file_approval,
        "expected live can_use_tool FileChangeApproval on turn 1"
    );
    let written = fs::read_to_string(&created_file).expect("read smoke_note.txt");
    assert!(
        written.contains(&token),
        "expected {token} in smoke_note.txt, got {written:?}"
    );

    // Turn 2: invoke interrupt_turn() on a long response and verify Interrupted + session still usable.
    let ack2 = session
        .send_turn(turn(
            "Write a very long numbered list from 1 to 2000, one sentence per number, without stopping early.",
        ))
        .await
        .expect("send turn 2");
    let t2_deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    let mut interrupted_sent = false;
    let t2_status = loop {
        let now = tokio::time::Instant::now();
        assert!(now < t2_deadline, "live smoke turn 2 timed out");
        let ev = tokio::time::timeout(t2_deadline - now, rx.recv())
            .await
            .expect("turn 2 recv timeout")
            .expect("event channel closed during turn 2");
        match ev {
            NormalizedEvent::TextDelta { .. } if !interrupted_sent => {
                interrupted_sent = true;
                session
                    .interrupt_turn(&ack2.turn_id)
                    .await
                    .expect("interrupt_turn");
            }
            NormalizedEvent::TurnCompleted { status, .. } => break status,
            NormalizedEvent::SessionClosed { reason } => {
                panic!("session closed unexpectedly during turn 2: {reason:?}");
            }
            _ => {}
        }
    };
    assert!(interrupted_sent, "expected TextDelta before interrupt");
    assert_eq!(
        t2_status,
        TurnTerminalStatus::Interrupted,
        "expected TurnTerminalStatus::Interrupted"
    );

    // Confirm session remains usable after interrupt before closing.
    session
        .send_turn(turn("Reply with exactly POST_INTERRUPT_OK."))
        .await
        .expect("send post-interrupt check");
    let post_deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let now = tokio::time::Instant::now();
        assert!(now < post_deadline, "post-interrupt check timed out");
        let ev = tokio::time::timeout(post_deadline - now, rx.recv())
            .await
            .expect("post-interrupt recv timeout")
            .expect("channel closed");
        if let NormalizedEvent::TurnCompleted { status, error, .. } = ev {
            assert_eq!(
                status,
                TurnTerminalStatus::Completed,
                "post-interrupt turn failed: {error:?}"
            );
            break;
        }
    }

    // Close and verify real ExitProof with PgidEmptyStatus::Empty.
    let proof = session.close().await.expect("close live smoke session");
    eprintln!("[LIVE-SMOKE] close ExitProof: {proof:?}");
    assert!(proof.pgid.is_some(), "expected real pgid in ExitProof");
    assert_eq!(
        proof.pgid_empty,
        PgidEmptyStatus::Empty,
        "expected empty PGID after close: {proof:?}"
    );

    // Resume the persisted session in a fresh process and verify Turn 3 recalls Turn 1's token.
    let mut resumed = driver
        .resume_session(ResumeSpec {
            provider_session_id: sid,
            workspace: ws.path().to_path_buf(),
            role_instructions: None,
            model: None,
            effort: Some("low".into()),
            access: AccessMode::ReadOnly,
            approval_policy: ApprovalPolicy::AutoDeny,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: SessionConstraints {
                config_isolation: Some(Constraint::required(true)),
                ..Default::default()
            },
        })
        .await
        .expect("resume live claude smoke session");
    let mut rx3 = resumed.take_events().expect("take resumed events");
    resumed
        .send_turn(turn(
            "Without reading any files, what was the exact secret token from turn 1? Reply with only the token.",
        ))
        .await
        .expect("send turn 3 on resumed session");
    let mut t3_text = String::new();
    let t3_deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    loop {
        let now = tokio::time::Instant::now();
        assert!(now < t3_deadline, "live smoke turn 3 timed out");
        let ev = tokio::time::timeout(t3_deadline - now, rx3.recv())
            .await
            .expect("turn 3 recv timeout")
            .expect("channel closed during turn 3");
        match ev {
            NormalizedEvent::AssistantMessage { text, .. } => t3_text.push_str(&text),
            NormalizedEvent::TurnCompleted { status, error, .. } => {
                assert_eq!(
                    status,
                    TurnTerminalStatus::Completed,
                    "turn 3 failed: {error:?}"
                );
                break;
            }
            NormalizedEvent::SessionClosed { reason } => {
                panic!("resumed session closed unexpectedly: {reason:?}");
            }
            _ => {}
        }
    }
    eprintln!("[LIVE-SMOKE] turn 3 recalled text: {t3_text:?}");
    assert!(
        t3_text.contains(&token),
        "expected resumed turn 3 to recall {token}, got {t3_text:?}"
    );
    let proof3 = resumed.close().await.expect("close resumed session");
    assert_eq!(proof3.pgid_empty, PgidEmptyStatus::Empty);
}
