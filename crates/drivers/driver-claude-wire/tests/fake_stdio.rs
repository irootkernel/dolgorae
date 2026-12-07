//! Offline fake-stdio integration tests for `driver-claude-wire`.

#![allow(deprecated)]

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use dolgorae_spi::{
    AccessMode, AgentDriver, ApprovalPolicy, AttachmentRef, DriverError, EventReceiver,
    InteractionAnswer, InteractionKind, McpServerInjection, NormalizedEvent, ResumeSpec,
    SessionSpec, ToolActivityStatus, TurnInput, TurnTerminalStatus,
};
use driver_claude_wire::ClaudeWireDriver;
use serde_json::{Value, json};
use uuid::Uuid;

struct TempWorkspace {
    path: PathBuf,
}

impl TempWorkspace {
    fn new(label: &str) -> Self {
        let path =
            std::env::temp_dir().join(format!("dolgorae-claude-test-{label}-{}", Uuid::now_v7()));
        fs::create_dir_all(&path).expect("create temp workspace");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn write_mode(&self, mode: &Value) {
        fs::write(
            self.path.join(".fake_claude_mode.json"),
            serde_json::to_vec(mode).expect("encode mode"),
        )
        .expect("write mode");
    }

    fn read_startup(&self) -> Value {
        let raw = fs::read_to_string(self.path.join(".fake_claude_startup.json"))
            .expect("read startup report");
        serde_json::from_str(&raw).expect("parse startup report")
    }

    fn read_stdin_lines(&self) -> Vec<Value> {
        let path = self.path.join(".fake_claude_stdin.jsonl");
        let Ok(raw) = fs::read_to_string(path) else {
            return Vec::new();
        };
        raw.lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).expect("parse stdin jsonl"))
            .collect()
    }
}

impl Drop for TempWorkspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn fake_claude_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fake_claude.py")
}

fn base_spec(ws: &Path, access: AccessMode, approval_policy: ApprovalPolicy) -> SessionSpec {
    SessionSpec {
        workspace: ws.to_path_buf(),
        role_instructions: Some("Follow repository rules.".to_owned()),
        model: Some("sonnet".to_owned()),
        effort: Some("high".to_owned()),
        access,
        approval_policy,
        output_schema: Some(json!({
            "type": "object",
            "properties": {"ok": {"type": "boolean"}},
            "required": ["ok"]
        })),
        mcp_servers: Vec::new(),
        env: BTreeMap::new(),
        constraints: Default::default(),
    }
}

fn simple_turn(text: &str) -> TurnInput {
    TurnInput {
        text: text.to_owned(),
        effort: None,
        attachments: Vec::new(),
        output_schema_override: None,
    }
}

async fn next_event(rx: &mut EventReceiver) -> NormalizedEvent {
    tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("timed out waiting for NormalizedEvent")
        .expect("event channel closed unexpectedly")
}

async fn collect_until_turn_completed(rx: &mut EventReceiver) -> Vec<NormalizedEvent> {
    let mut events = Vec::new();
    loop {
        let ev = next_event(rx).await;
        let done = matches!(ev, NormalizedEvent::TurnCompleted { .. });
        events.push(ev);
        if done {
            return events;
        }
    }
}

fn process_alive(pid: u32) -> bool {
    Command::new("/bin/kill")
        .args(["-0", &pid.to_string()])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

#[tokio::test]
async fn probe_succeeds_and_reports_claude_capabilities() {
    let driver = ClaudeWireDriver::with_binary(fake_claude_bin());
    assert_eq!(driver.driver_id(), "claude-wire");
    let caps = driver.probe().await.expect("probe fake binary");
    assert!(caps.available);
    assert_eq!(caps.driver_id, "claude-wire");
    assert_eq!(
        caps.cli_version.as_deref(),
        Some("2.1.339-fake (Fake Claude Code)")
    );
    assert!(caps.unavailable_reason.is_none());
    assert!(caps.native_output_schema);
    assert!(caps.supports_effort);
    assert!(caps.supports_interactive_approval);
    assert!(caps.supports_mcp_injection);
    assert!(caps.supports_resume);
}

#[tokio::test]
async fn launch_flags_zero_secrets_in_argv_and_cleanup_on_close_and_drop() {
    let secret_token = "tok-super-secret-actor-987654321";
    let mut env = BTreeMap::new();
    env.insert("DOLGORAE_ACTOR_TOKEN".to_owned(), secret_token.to_owned());

    // Part 1: Verify flags, 0600/0700 perms, secret absent from argv, and cleanup on close().
    let ws1 = TempWorkspace::new("secret-close");
    let mut spec1 = base_spec(
        ws1.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::Interactive,
    );
    spec1.mcp_servers.push(McpServerInjection {
        name: "dolgorae".to_owned(),
        command: PathBuf::from("/usr/local/bin/dolgorae"),
        args: vec!["mcp".to_owned(), "--scoped".to_owned()],
        env: env.clone(),
    });

    let driver = ClaudeWireDriver::with_binary(fake_claude_bin());
    let session = driver.start_session(spec1).await.expect("start session");
    let startup = ws1.read_startup();
    let argv: Vec<String> = startup["argv"]
        .as_array()
        .expect("argv array")
        .iter()
        .map(|v| v.as_str().unwrap().to_owned())
        .collect();

    assert!(argv.iter().any(|a| a == "--verbose"));
    assert!(argv.iter().any(|a| a == "--strict-mcp-config"));
    assert!(
        argv.windows(2)
            .any(|w| w == ["--permission-prompts", "host"])
    );
    assert!(
        argv.windows(2)
            .any(|w| w == ["--permission-mode", "manual"])
    );
    assert!(
        argv.windows(2)
            .any(|w| w == ["--session-id", session.provider_session_id()]),
        "start_session must pass --session-id matching provider_session_id(): {argv:?}"
    );
    assert!(
        !argv.iter().any(|a| a == "--resume"),
        "start_session must not pass --resume"
    );
    assert!(
        !argv.iter().any(|a| a == "--bare"),
        "--bare must never be passed"
    );
    assert!(
        !argv
            .iter()
            .any(|a| a.contains(secret_token) || a.contains("DOLGORAE_ACTOR_TOKEN")),
        "secret token leaked into argv: {argv:?}"
    );

    assert_eq!(startup["mcp_file_mode"].as_u64(), Some(0o600));
    assert_eq!(startup["mcp_dir_mode"].as_u64(), Some(0o700));
    assert_eq!(
        startup["mcp_config_json"]["mcpServers"]["dolgorae"]["env"]["DOLGORAE_ACTOR_TOKEN"]
            .as_str(),
        Some(secret_token)
    );

    let mcp_file = PathBuf::from(startup["mcp_config_path"].as_str().unwrap());
    let mcp_dir = PathBuf::from(startup["mcp_dir_path"].as_str().unwrap());
    assert!(
        mcp_file.exists(),
        "mcp config file should exist while running"
    );
    assert!(
        mcp_dir.exists(),
        "mcp config dir should exist while running"
    );

    session.close().await.expect("close session");
    assert!(
        !mcp_file.exists(),
        "mcp config file must be deleted on close()"
    );
    assert!(
        !mcp_dir.exists(),
        "mcp config dir must be deleted on close()"
    );

    // Part 2: Verify cleanup on Drop (without calling close()) and non-blocking Drop.
    let ws2 = TempWorkspace::new("secret-drop");
    let mut spec2 = base_spec(
        ws2.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::Interactive,
    );
    spec2.mcp_servers.push(McpServerInjection {
        name: "dolgorae".to_owned(),
        command: PathBuf::from("/usr/local/bin/dolgorae"),
        args: vec!["mcp".to_owned(), "--scoped".to_owned()],
        env,
    });

    let session2 = driver.start_session(spec2).await.expect("start session2");
    let startup2 = ws2.read_startup();
    assert_eq!(startup2["mcp_file_mode"].as_u64(), Some(0o600));
    assert_eq!(startup2["mcp_dir_mode"].as_u64(), Some(0o700));
    let mcp_file2 = PathBuf::from(startup2["mcp_config_path"].as_str().unwrap());
    let mcp_dir2 = PathBuf::from(startup2["mcp_dir_path"].as_str().unwrap());
    assert!(mcp_file2.exists());

    let drop_start = Instant::now();
    drop(session2);
    assert!(
        drop_start.elapsed() < Duration::from_millis(200),
        "Drop must not block or sleep"
    );
    assert!(
        !mcp_file2.exists(),
        "mcp config file must be deleted on Drop"
    );
    assert!(!mcp_dir2.exists(), "mcp config dir must be deleted on Drop");
}

#[tokio::test]
async fn streaming_deltas_tool_activity_structured_output_usage_unknown_and_init_on_first_turn() {
    let ws = TempWorkspace::new("stream-full");
    ws.write_mode(&json!({
        "init_mode": "on_first_turn",
        "session_id": "sess-late-init-77"
    }));

    let driver = ClaudeWireDriver::with_binary(fake_claude_bin());
    let mut session = driver
        .start_session(base_spec(
            ws.path(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::Interactive,
        ))
        .await
        .expect("start session");
    let mut rx = session.take_events().expect("take events");

    let mut turn_input = simple_turn("SCENARIO:stream_full");
    turn_input.attachments.push(AttachmentRef {
        path: ws.path().join("diff.patch"),
        media_type: Some("text/x-diff".to_owned()),
    });
    let ack = session.send_turn(turn_input).await.expect("send turn");
    assert!(!ack.turn_id.is_empty());

    let events = collect_until_turn_completed(&mut rx).await;

    assert!(matches!(
        events.first(),
        Some(NormalizedEvent::TurnStarted { turn_id }) if turn_id == &ack.turn_id
    ));

    let deltas: String = events
        .iter()
        .filter_map(|e| match e {
            NormalizedEvent::TextDelta { turn_id, delta, .. } => {
                assert_eq!(turn_id, &ack.turn_id);
                Some(delta.as_str())
            }
            _ => None,
        })
        .collect();
    assert_eq!(deltas, "Hello, world!");

    assert!(events.iter().any(|e| matches!(
        e,
        NormalizedEvent::ToolActivity {
            turn_id,
            item_id,
            tool_name,
            status: ToolActivityStatus::Started,
            command: Some(cmd),
            ..
        } if turn_id == &ack.turn_id && item_id == "toolu_bash_1" && tool_name == "Bash" && cmd == "cargo test"
    )));
    assert!(events.iter().any(|e| matches!(
        e,
        NormalizedEvent::ToolActivity {
            turn_id,
            item_id,
            tool_name,
            status: ToolActivityStatus::Completed,
            ..
        } if turn_id == &ack.turn_id && item_id == "toolu_bash_1" && tool_name == "Bash"
    )));
    assert!(events.iter().any(|e| matches!(
        e,
        NormalizedEvent::ToolActivity {
            turn_id,
            item_id,
            tool_name,
            status: ToolActivityStatus::Failed,
            ..
        } if turn_id == &ack.turn_id && item_id == "toolu_edit_1" && tool_name == "Edit"
    )));

    assert!(events.iter().any(|e| matches!(
        e,
        NormalizedEvent::Unknown { event_type, .. } if event_type == "vendor_future_event"
    )));

    assert!(events.iter().any(|e| matches!(
        e,
        NormalizedEvent::AssistantMessage {
            turn_id,
            text,
            structured_output: Some(so),
            ..
        } if turn_id == &ack.turn_id && text == "Hello, world!" && so == &json!({"ok": true, "score": 99})
    )));

    assert!(events.iter().any(|e| matches!(
        e,
        NormalizedEvent::Usage {
            turn_id: Some(tid),
            metrics,
        } if tid == &ack.turn_id
            && metrics.input_tokens == Some(120)
            && metrics.output_tokens == Some(45)
            && metrics.cached_input_tokens == Some(15)
            && metrics.total_cost_usd == Some(0.0042)
    )));

    assert!(matches!(
        events.last(),
        Some(NormalizedEvent::TurnCompleted {
            turn_id,
            status: TurnTerminalStatus::Completed,
            error: None,
        }) if turn_id == &ack.turn_id
    ));

    // Verify second turn uses updated session_id from first turn's system/init.
    let _ack2 = session
        .send_turn(simple_turn("second turn"))
        .await
        .expect("send turn 2");
    let _ = collect_until_turn_completed(&mut rx).await;
    let stdin_lines = ws.read_stdin_lines();
    let user_turns: Vec<&Value> = stdin_lines
        .iter()
        .filter(|v| v.get("type").and_then(Value::as_str) == Some("user"))
        .collect();
    assert_eq!(user_turns.len(), 2);
    assert_eq!(
        user_turns[1]["session_id"].as_str(),
        Some("sess-late-init-77")
    );

    session.close().await.expect("close");
}

#[tokio::test]
async fn interactive_allow_echoes_updated_input_and_deny_sends_deny() {
    let ws = TempWorkspace::new("interactive");
    let driver = ClaudeWireDriver::with_binary(fake_claude_bin());
    let mut session = driver
        .start_session(base_spec(
            ws.path(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::Interactive,
        ))
        .await
        .expect("start");
    let mut rx = session.take_events().expect("events");

    // 1. Interactive Allow -> must echo updatedInput verbatim.
    let orig_input = json!({"command": "echo safe", "cwd": ws.path().to_string_lossy()});
    let ack = session
        .send_turn(simple_turn(&format!(
            "SCENARIO:can_use_tool:Bash:{orig_input}"
        )))
        .await
        .expect("send allow turn");

    let req = loop {
        if let NormalizedEvent::InteractionRequested { request } = next_event(&mut rx).await {
            break request;
        }
    };
    assert_eq!(req.turn_id, ack.turn_id);
    assert!(matches!(req.kind, InteractionKind::CommandApproval { .. }));
    let dec_ids: Vec<&str> = req
        .decisions
        .iter()
        .map(|d| d.decision_id.as_str())
        .collect();
    assert_eq!(
        dec_ids,
        vec!["allow_once", "deny_once"],
        "decisions must expose honest allow_once + deny_once only"
    );

    session
        .answer_interaction(InteractionAnswer {
            interaction_id: req.interaction_id.clone(),
            decision_id: "allow_once".to_owned(),
            answers: BTreeMap::new(),
            payload: None,
        })
        .await
        .expect("allow interaction");

    let events = collect_until_turn_completed(&mut rx).await;
    assert!(events.iter().any(|e| matches!(
        e,
        NormalizedEvent::InteractionResolved {
            interaction_id,
            decision_id: Some(dec),
            ..
        } if interaction_id == &req.interaction_id && dec == "allow_once"
    )));

    let perm_resp: Value = serde_json::from_str(
        &fs::read_to_string(ws.path().join(".fake_claude_last_perm_response.json"))
            .expect("read perm resp"),
    )
    .expect("parse perm resp");
    assert_eq!(
        perm_resp["response"]["response"]["behavior"].as_str(),
        Some("allow")
    );
    assert_eq!(
        perm_resp["response"]["response"]["updatedInput"], orig_input,
        "allow control_response MUST echo updatedInput verbatim"
    );

    // 2. Interactive Deny -> sends deny with interrupt: false.
    let edit_input = json!({"file_path": "src/main.rs", "old_string": "a", "new_string": "b"});
    let _ack2 = session
        .send_turn(simple_turn(&format!(
            "SCENARIO:can_use_tool:Edit:{edit_input}"
        )))
        .await
        .expect("send deny turn");
    let req2 = loop {
        if let NormalizedEvent::InteractionRequested { request } = next_event(&mut rx).await {
            break request;
        }
    };
    assert!(matches!(
        req2.kind,
        InteractionKind::FileChangeApproval { .. }
    ));

    session
        .answer_interaction(InteractionAnswer {
            interaction_id: req2.interaction_id.clone(),
            decision_id: "deny_once".to_owned(),
            answers: BTreeMap::new(),
            payload: None,
        })
        .await
        .expect("deny interaction");

    let events2 = collect_until_turn_completed(&mut rx).await;
    assert!(events2.iter().any(|e| matches!(
        e,
        NormalizedEvent::InteractionResolved {
            interaction_id,
            decision_id: Some(dec),
            ..
        } if interaction_id == &req2.interaction_id && dec == "deny_once"
    )));
    let perm_resp2: Value = serde_json::from_str(
        &fs::read_to_string(ws.path().join(".fake_claude_last_perm_response.json"))
            .expect("read perm resp 2"),
    )
    .expect("parse perm resp 2");
    assert_eq!(
        perm_resp2["response"]["response"]["behavior"].as_str(),
        Some("deny")
    );
    assert_eq!(
        perm_resp2["response"]["response"]["interrupt"].as_bool(),
        Some(false)
    );

    session.close().await.expect("close");
}

#[tokio::test]
async fn auto_deny_policy_automatically_denies_with_audit_events() {
    let ws = TempWorkspace::new("auto-deny");
    let driver = ClaudeWireDriver::with_binary(fake_claude_bin());
    let mut session = driver
        .start_session(base_spec(
            ws.path(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .expect("start");
    let mut rx = session.take_events().expect("events");

    let input = json!({"file_path": "src/lib.rs"});
    let _ack = session
        .send_turn(simple_turn(&format!("SCENARIO:can_use_tool:Edit:{input}")))
        .await
        .expect("send");
    let events = collect_until_turn_completed(&mut rx).await;

    assert!(
        events
            .iter()
            .any(|e| matches!(e, NormalizedEvent::InteractionRequested { .. }))
    );
    assert!(events.iter().any(|e| matches!(
        e,
        NormalizedEvent::InteractionResolved {
            decision_id: Some(dec),
            ..
        } if dec == "deny_once"
    )));

    let perm_resp: Value = serde_json::from_str(
        &fs::read_to_string(ws.path().join(".fake_claude_last_perm_response.json"))
            .expect("read perm resp"),
    )
    .expect("parse");
    assert_eq!(
        perm_resp["response"]["response"]["behavior"].as_str(),
        Some("deny")
    );

    session.close().await.expect("close");
}

#[tokio::test]
async fn auto_approve_scoped_allows_inside_edit_denies_outside_edit_and_denies_unsandboxed_bash() {
    let ws = TempWorkspace::new("scoped");
    let driver = ClaudeWireDriver::with_binary(fake_claude_bin());
    let mut session = driver
        .start_session(base_spec(
            ws.path(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::AutoApproveScoped,
        ))
        .await
        .expect("start");
    let mut rx = session.take_events().expect("events");

    // 1. Inside-workspace Edit -> ALLOWED (with updatedInput echoed).
    let inside = json!({"file_path": ws.path().join("src/app.rs").to_string_lossy()});
    session
        .send_turn(simple_turn(&format!("SCENARIO:can_use_tool:Edit:{inside}")))
        .await
        .expect("send inside edit");
    let ev1 = collect_until_turn_completed(&mut rx).await;
    assert!(ev1.iter().any(|e| matches!(
        e,
        NormalizedEvent::InteractionResolved { decision_id: Some(d), .. } if d == "allow_once"
    )));
    let resp1: Value = serde_json::from_str(
        &fs::read_to_string(ws.path().join(".fake_claude_last_perm_response.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        resp1["response"]["response"]["behavior"].as_str(),
        Some("allow")
    );
    assert_eq!(resp1["response"]["response"]["updatedInput"], inside);

    // 2. Outside-workspace Edit -> DENIED.
    let outside = json!({"file_path": "/etc/passwd"});
    session
        .send_turn(simple_turn(&format!(
            "SCENARIO:can_use_tool:Edit:{outside}"
        )))
        .await
        .expect("send outside edit");
    let ev2 = collect_until_turn_completed(&mut rx).await;
    assert!(ev2.iter().any(|e| matches!(
        e,
        NormalizedEvent::InteractionResolved { decision_id: Some(d), .. } if d == "deny_once"
    )));
    let resp2: Value = serde_json::from_str(
        &fs::read_to_string(ws.path().join(".fake_claude_last_perm_response.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        resp2["response"]["response"]["behavior"].as_str(),
        Some("deny")
    );

    // 3. Bash under WorkspaceWrite + AutoApproveScoped -> DENIED because os_sandboxed = false!
    let bash = json!({"command": "rm -rf /", "cwd": ws.path().to_string_lossy()});
    session
        .send_turn(simple_turn(&format!("SCENARIO:can_use_tool:Bash:{bash}")))
        .await
        .expect("send bash");
    let ev3 = collect_until_turn_completed(&mut rx).await;
    assert!(ev3.iter().any(|e| matches!(
        e,
        NormalizedEvent::InteractionResolved { decision_id: Some(d), .. } if d == "deny_once"
    )));
    let resp3: Value = serde_json::from_str(
        &fs::read_to_string(ws.path().join(".fake_claude_last_perm_response.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        resp3["response"]["response"]["behavior"].as_str(),
        Some("deny")
    );

    session.close().await.expect("close");
}

#[tokio::test]
async fn readonly_safety_floor_disallows_write_tools_hard_denies_and_completes_assistant_message() {
    let driver = ClaudeWireDriver::with_binary(fake_claude_bin());

    for policy in [
        ApprovalPolicy::Interactive,
        ApprovalPolicy::AutoApproveScoped,
    ] {
        let ws = TempWorkspace::new("readonly");
        let mut session = driver
            .start_session(base_spec(ws.path(), AccessMode::ReadOnly, policy))
            .await
            .expect("start readonly");
        let mut rx = session.take_events().expect("events");

        // Verify --disallowedTools and --permission-mode manual (NOT plan).
        let startup = ws.read_startup();
        let argv: Vec<String> = startup["argv"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_owned())
            .collect();
        assert!(
            argv.windows(2)
                .any(|w| w == ["--permission-mode", "manual"])
        );
        assert!(!argv.windows(2).any(|w| w == ["--permission-mode", "plan"]));
        assert!(argv.iter().any(|a| a == "--disallowedTools"));
        for tool in ["Edit", "Write", "NotebookEdit", "MultiEdit"] {
            assert!(
                argv.iter().any(|a| a == tool),
                "missing disallowed tool {tool}"
            );
        }

        // Even if Edit/Write can_use_tool arrives, ReadOnly hard-denies it without asking!
        let write_input = json!({"file_path": ws.path().join("README.md").to_string_lossy()});
        session
            .send_turn(simple_turn(&format!(
                "SCENARIO:can_use_tool:Write:{write_input}"
            )))
            .await
            .expect("send write");
        let ev_deny = collect_until_turn_completed(&mut rx).await;
        assert!(ev_deny.iter().any(|e| matches!(
            e,
            NormalizedEvent::InteractionResolved { decision_id: Some(d), .. } if d == "deny_once"
        )));
        let resp: Value = serde_json::from_str(
            &fs::read_to_string(ws.path().join(".fake_claude_last_perm_response.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(
            resp["response"]["response"]["behavior"].as_str(),
            Some("deny")
        );

        // ReadOnly review turn still completes cleanly with AssistantMessage.
        let ack = session
            .send_turn(simple_turn("SCENARIO:readonly_review"))
            .await
            .expect("send review turn");
        let ev_review = collect_until_turn_completed(&mut rx).await;
        assert!(ev_review.iter().any(|e| matches!(
            e,
            NormalizedEvent::AssistantMessage { turn_id, text, .. }
            if turn_id == &ack.turn_id && text == "Review complete: LGTM"
        )));

        session.close().await.expect("close");
    }
}

#[tokio::test]
async fn control_cancel_request_resolves_none_and_late_answer_errors_without_writing_stdin() {
    let ws = TempWorkspace::new("cancel-req");
    let driver = ClaudeWireDriver::with_binary(fake_claude_bin());
    let mut session = driver
        .start_session(base_spec(
            ws.path(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::Interactive,
        ))
        .await
        .expect("start");
    let mut rx = session.take_events().expect("events");

    session
        .send_turn(simple_turn("SCENARIO:cancel_request"))
        .await
        .expect("send");
    let events = collect_until_turn_completed(&mut rx).await;

    let interaction_id = events
        .iter()
        .find_map(|e| match e {
            NormalizedEvent::InteractionRequested { request } => {
                Some(request.interaction_id.clone())
            }
            _ => None,
        })
        .expect("expected InteractionRequested");

    assert!(events.iter().any(|e| matches!(
        e,
        NormalizedEvent::InteractionResolved {
            interaction_id: id,
            decision_id: None,
            ..
        } if id == &interaction_id
    )));

    let before_count = ws.read_stdin_lines().len();
    let err = session
        .answer_interaction(InteractionAnswer {
            interaction_id,
            decision_id: "allow_once".to_owned(),
            answers: BTreeMap::new(),
            payload: None,
        })
        .await
        .expect_err("late answer must fail");
    assert!(
        matches!(err, DriverError::InvalidConfig(_)),
        "expected DriverError::InvalidConfig, got {err:?}"
    );

    tokio::time::sleep(Duration::from_millis(50)).await;
    let after_lines = ws.read_stdin_lines();
    assert_eq!(
        after_lines.len(),
        before_count,
        "late answer must NOT write anything to provider stdin"
    );

    session.close().await.expect("close");
}

#[tokio::test]
async fn interrupt_turn_resume_session_and_unexpected_crash_emit_expected_events() {
    // 1. Start fresh session, capture its --session-id UUID, then resume with that exact UUID.
    let ws_start = TempWorkspace::new("start-then-resume");
    let driver = ClaudeWireDriver::with_binary(fake_claude_bin());
    let first = driver
        .start_session(base_spec(
            ws_start.path(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::Interactive,
        ))
        .await
        .expect("start first session");
    let minted_sid = first.provider_session_id().to_owned();
    assert!(!minted_sid.is_empty());
    let start_argv: Vec<String> = ws_start.read_startup()["argv"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_owned())
        .collect();
    assert!(
        start_argv
            .windows(2)
            .any(|w| w == ["--session-id", minted_sid.as_str()]),
        "start_session must pass --session-id {minted_sid}: {start_argv:?}"
    );
    first.close().await.expect("close first session");

    let ws = TempWorkspace::new("interrupt-resume");
    let mut session = driver
        .resume_session(ResumeSpec {
            provider_session_id: minted_sid.clone(),
            workspace: ws.path().to_path_buf(),
            role_instructions: None,
            model: None,
            effort: None,
            access: AccessMode::WorkspaceWrite,
            approval_policy: ApprovalPolicy::Interactive,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: Default::default(),
        })
        .await
        .expect("resume session");
    assert_eq!(session.provider_session_id(), minted_sid);

    let startup = ws.read_startup();
    let argv: Vec<String> = startup["argv"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_owned())
        .collect();
    assert!(
        argv.windows(2)
            .any(|w| w == ["--resume", minted_sid.as_str()]),
        "missing --resume {minted_sid} flag in {argv:?}"
    );
    assert!(
        !argv.iter().any(|a| a == "--session-id"),
        "resume_session must not pass --session-id"
    );

    let mut rx = session.take_events().expect("events");
    let ack = session
        .send_turn(simple_turn("SCENARIO:interrupt_wait"))
        .await
        .expect("send interrupt turn");

    // Wait for first delta before interrupting.
    loop {
        if matches!(next_event(&mut rx).await, NormalizedEvent::TextDelta { .. }) {
            break;
        }
    }
    session
        .interrupt_turn(&ack.turn_id)
        .await
        .expect("interrupt_turn");

    let events = collect_until_turn_completed(&mut rx).await;
    assert!(matches!(
        events.last(),
        Some(NormalizedEvent::TurnCompleted {
            turn_id,
            status: TurnTerminalStatus::Interrupted,
            ..
        }) if turn_id == &ack.turn_id
    ));
    session.close().await.expect("close");

    // 2. Unexpected crash -> emits SessionClosed.
    let ws_crash = TempWorkspace::new("crash");
    let mut crash_session = driver
        .start_session(base_spec(
            ws_crash.path(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::Interactive,
        ))
        .await
        .expect("start crash session");
    let mut rx_crash = crash_session.take_events().expect("events");
    crash_session
        .send_turn(simple_turn("SCENARIO:crash_mid_turn"))
        .await
        .expect("send crash turn");

    let closed_reason = loop {
        if let NormalizedEvent::SessionClosed { reason } = next_event(&mut rx_crash).await {
            break reason;
        }
    };
    assert!(closed_reason.is_some(), "expected non-empty crash reason");
}

#[tokio::test]
async fn pgid_teardown_reaps_grandchild_sleeper_process() {
    let ws = TempWorkspace::new("pgid-reap");
    let driver = ClaudeWireDriver::with_binary(fake_claude_bin());
    let mut session = driver
        .start_session(base_spec(
            ws.path(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::Interactive,
        ))
        .await
        .expect("start");
    let mut rx = session.take_events().expect("events");

    session
        .send_turn(simple_turn("SCENARIO:spawn_grandchild"))
        .await
        .expect("spawn grandchild");
    let _ = collect_until_turn_completed(&mut rx).await;

    let gc_pid: u32 = fs::read_to_string(ws.path().join(".fake_claude_grandchild.pid"))
        .expect("read grandchild pid")
        .trim()
        .parse()
        .expect("parse pid");

    assert!(
        process_alive(gc_pid),
        "grandchild sleeper should be alive before close()"
    );

    session.close().await.expect("close session");

    // Give the OS a brief moment to finalize process-group signal delivery.
    let mut reaped = false;
    for _ in 0..20 {
        if !process_alive(gc_pid) {
            reaped = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        reaped,
        "grandchild sleeper PID {gc_pid} survived PGID teardown"
    );
}

#[tokio::test]
async fn unknown_control_request_replies_with_error_response_and_emits_unknown() {
    let ws = TempWorkspace::new("unknown-ctrl");
    let driver = ClaudeWireDriver::with_binary(fake_claude_bin());
    let mut session = driver
        .start_session(base_spec(
            ws.path(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::Interactive,
        ))
        .await
        .expect("start");
    let mut rx = session.take_events().expect("events");

    session
        .send_turn(simple_turn("SCENARIO:unknown_control_request"))
        .await
        .expect("send");
    let events = collect_until_turn_completed(&mut rx).await;

    assert!(events.iter().any(|e| matches!(
        e,
        NormalizedEvent::Unknown { event_type, .. } if event_type == "control_request"
    )));

    let resp: Value = serde_json::from_str(
        &fs::read_to_string(ws.path().join(".fake_claude_last_perm_response.json"))
            .expect("read control_response"),
    )
    .expect("parse control_response");
    assert_eq!(resp["type"].as_str(), Some("control_response"));
    assert_eq!(resp["response"]["subtype"].as_str(), Some("error"));
    assert_eq!(
        resp["response"]["request_id"].as_str(),
        Some("native-unk-1")
    );
    assert_eq!(
        resp["response"]["error"].as_str(),
        Some("unsupported control_request subtype: future_hook_probe")
    );

    session.close().await.expect("close");
}

#[tokio::test]
async fn provider_env_hygiene_probe_start_and_resume() {
    if std::env::var("DG_CLAUDE_SEEDED_ENV").as_deref() != Ok("1") {
        let ws = TempWorkspace::new("claude-env-dump");
        let dump_file = ws.path().join("env_dump.jsonl");
        let exe = std::env::current_exe().expect("current_exe");
        let status = Command::new(exe)
            .env("DG_CLAUDE_SEEDED_ENV", "1")
            .env("FAKE_CLAUDE_ENV_DUMP", &dump_file)
            .env(
                "AQUARIUM_CONTEXT",
                r#"{"v":1,"refs":["aq:daemon:poison:should-not-leak"]}"#,
            )
            .env("DOLGORAE_ACTOR_TOKEN", "poisoned-actor-token")
            .args([
                "--exact",
                "provider_env_hygiene_probe_start_and_resume",
                "--nocapture",
            ])
            .status()
            .expect("spawn seeded child test");
        assert!(status.success(), "seeded child test failed");
        return;
    }

    assert!(std::env::var("AQUARIUM_CONTEXT").is_ok());
    assert!(std::env::var("DOLGORAE_ACTOR_TOKEN").is_ok());
    let dump_file = PathBuf::from(std::env::var("FAKE_CLAUDE_ENV_DUMP").unwrap());
    let ws = TempWorkspace::new("claude-env-ws");
    let driver = ClaudeWireDriver::with_binary(fake_claude_bin());

    // 1. probe() removes inherited AQUARIUM_CONTEXT and DOLGORAE_ACTOR_TOKEN (R3-19).
    let caps = driver.probe().await.expect("probe");
    assert!(caps.available);

    // 2. start_session() replaces AQUARIUM_CONTEXT and drops DOLGORAE_*.
    let expected_start = r#"{"v":1,"refs":["aq:dolgorae:session:sess-1","aq:dolgorae:root-session:sess-1","aq:podway:task:t-139"]}"#;
    let mut start_spec = base_spec(ws.path(), AccessMode::ReadOnly, ApprovalPolicy::AutoDeny);
    start_spec
        .env
        .insert("AQUARIUM_CONTEXT".to_owned(), expected_start.to_owned());
    start_spec
        .env
        .insert("DOLGORAE_ACTOR_TOKEN".to_owned(), "forged".to_owned());
    start_spec
        .env
        .insert("DOLGORAE_LEAK".to_owned(), "nope".to_owned());
    let s1 = driver.start_session(start_spec).await.expect("start s1");
    let sid = s1.provider_session_id().to_owned();
    s1.close().await.expect("close s1");

    // 3. start_session() with empty env removes inherited AQUARIUM_CONTEXT.
    let empty_spec = base_spec(ws.path(), AccessMode::ReadOnly, ApprovalPolicy::AutoDeny);
    let s2 = driver.start_session(empty_spec).await.expect("start s2");
    s2.close().await.expect("close s2");

    // 4. resume_session() replaces AQUARIUM_CONTEXT and drops DOLGORAE_*.
    let expected_resume = r#"{"v":1,"refs":["aq:dolgorae:session:sess-1","aq:dolgorae:root-session:sess-1","aq:gul:tab:r-2"]}"#;
    let mut resume_env = BTreeMap::new();
    resume_env.insert("AQUARIUM_CONTEXT".to_owned(), expected_resume.to_owned());
    resume_env.insert("DOLGORAE_LEAK".to_owned(), "nope".to_owned());
    let s3 = driver
        .resume_session(ResumeSpec {
            provider_session_id: sid,
            workspace: ws.path().to_path_buf(),
            role_instructions: None,
            model: None,
            effort: None,
            access: AccessMode::ReadOnly,
            approval_policy: ApprovalPolicy::AutoDeny,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: resume_env,
            constraints: Default::default(),
        })
        .await
        .expect("resume s3");
    s3.close().await.expect("close s3");

    let lines: Vec<serde_json::Value> = fs::read_to_string(&dump_file)
        .expect("read dump")
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(
        lines.len(),
        7,
        "expected probe + 3 auth-status + start + empty-start + resume: {lines:?}"
    );
    for (idx, rec) in lines.iter().enumerate() {
        assert!(rec["DOLGORAE_ACTOR_TOKEN"].is_null(), "spawn #{idx}");
        assert!(rec["DOLGORAE_LEAK"].is_null(), "spawn #{idx}");
    }
    for idx in [0, 1, 3, 4, 5] {
        assert!(lines[idx]["AQUARIUM_CONTEXT"].is_null(), "spawn #{idx}");
    }
    assert_eq!(lines[2]["AQUARIUM_CONTEXT"], expected_start);
    assert_eq!(lines[6]["AQUARIUM_CONTEXT"], expected_resume);
}

#[tokio::test]
#[ignore = "opt-in live Claude Code smoke test; set DOLGORAE_LIVE_SMOKE=1 to run"]
async fn live_claude_smoke_opt_in() {
    if std::env::var("DOLGORAE_LIVE_SMOKE").as_deref() != Ok("1") {
        return;
    }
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
    assert!(
        caps.cli_version
            .as_deref()
            .is_some_and(|v| v.contains("2.1.339")),
        "expected live claude 2.1.339, got {:?}",
        caps.cli_version
    );
    assert!(
        caps.qualified_versions.iter().any(|v| v == "2.1.339"),
        "expected qualified_versions to contain 2.1.339, got {:?}",
        caps.qualified_versions
    );

    let ws = TempWorkspace::new("live-smoke");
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
            constraints: dolgorae_spi::SessionConstraints {
                config_isolation: Some(dolgorae_spi::Constraint::required(true)),
                ..Default::default()
            },
        })
        .await
        .expect("start live claude smoke session");
    let sid = session.provider_session_id().to_owned();
    let mut rx = session.take_events().expect("take smoke events");

    // Turn 1: store a unique token in session memory AND trigger an interactive FileChangeApproval.
    session
        .send_turn(simple_turn(&format!(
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
                            c.path.ends_with("smoke_note.txt")
                                || std::path::Path::new(&c.path) == created_file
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
        .send_turn(simple_turn(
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
        .send_turn(simple_turn("Reply with exactly POST_INTERRUPT_OK."))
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
        dolgorae_spi::PgidEmptyStatus::Empty,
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
            constraints: dolgorae_spi::SessionConstraints {
                config_isolation: Some(dolgorae_spi::Constraint::required(true)),
                ..Default::default()
            },
        })
        .await
        .expect("resume live claude smoke session");
    let mut rx3 = resumed.take_events().expect("take resumed events");
    resumed
        .send_turn(simple_turn(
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
    assert_eq!(proof3.pgid_empty, dolgorae_spi::PgidEmptyStatus::Empty);
}
