//! Dedicated `TASK-134` constraint, auth kill-switch, `read_roots`, MCP cleanup,
//! and extended `ToolActivity` integration tests for `driver-claude-wire`.

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::time::Duration;

use dolgorae_spi::test_support::TestTempDir;
use dolgorae_spi::{
    AccessMode, AgentDriver, ApprovalPolicy, AuthMode, Constraint, DriverError, DriverErrorKind,
    EventReceiver, InteractionAnswer, InteractionKind, McpAllowEnforcer, McpServerInjection,
    NativeToolGroup, NormalizedEvent, ResumeSpec, SessionConstraints, SessionSpec, SettingEvidence,
    ToolActivityOutcome, ToolActivityStatus, ToolSurfaceConstraint, ToolSurfaceForm, TurnInput,
    TurnTerminalStatus, WriteScope,
};
use driver_claude_wire::{CLAUDE_ENV_DENYLIST, ClaudeWireDriver};
use serde_json::{Value, json};

struct TempDir(TestTempDir);

impl TempDir {
    fn new(label: &str) -> Self {
        Self(TestTempDir::new(label))
    }
    fn path(&self) -> &Path {
        self.0.path()
    }
    fn read_startup(&self) -> Value {
        let raw =
            fs::read_to_string(self.0.join(".fake_claude_startup.json")).expect("read startup");
        serde_json::from_str(&raw).expect("parse startup")
    }
    fn read_stdin_lines(&self) -> Vec<Value> {
        let path = self.0.join(".fake_claude_stdin.jsonl");
        let Ok(raw) = fs::read_to_string(path) else {
            return Vec::new();
        };
        raw.lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).expect("parse stdin jsonl"))
            .collect()
    }
    fn make_wrapper(&self, name: &str, envs: &[(&str, &str)]) -> PathBuf {
        let script = self.0.join(name);
        let mut lines = vec!["#!/bin/sh".to_owned()];
        for (k, v) in envs {
            lines.push(format!("export {k}='{v}'"));
        }
        lines.push(format!("exec '{}' \"$@\"", fake_claude_bin().display()));
        fs::write(&script, lines.join("\n") + "\n").expect("write wrapper");
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).expect("chmod wrapper");
        script
    }
}

fn fake_claude_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fake_claude.py")
}

fn base_spec(ws: &Path, access: AccessMode, policy: ApprovalPolicy) -> SessionSpec {
    SessionSpec {
        workspace: ws.to_path_buf(),
        role_instructions: Some("Follow rules.".into()),
        model: Some("sonnet".into()),
        effort: Some("high".into()),
        access,
        approval_policy: policy,
        output_schema: None,
        mcp_servers: Vec::new(),
        env: BTreeMap::new(),
        constraints: SessionConstraints::default(),
    }
}

fn turn(text: &str) -> TurnInput {
    TurnInput {
        text: text.into(),
        effort: None,
        attachments: Vec::new(),
        output_schema_override: None,
    }
}

async fn drain_until_closed_or_completed(
    rx: &mut EventReceiver,
    wait_closed: bool,
) -> Vec<NormalizedEvent> {
    let mut events = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let now = tokio::time::Instant::now();
        assert!(now < deadline, "timed out draining events: {events:?}");
        let ev = tokio::time::timeout(deadline - now, rx.recv())
            .await
            .expect("recv timeout")
            .expect("channel closed");
        let done = if wait_closed {
            matches!(ev, NormalizedEvent::SessionClosed { .. })
        } else {
            matches!(
                ev,
                NormalizedEvent::TurnCompleted { .. } | NormalizedEvent::SessionClosed { .. }
            )
        };
        events.push(ev);
        if done {
            return events;
        }
    }
}

#[tokio::test]
async fn unconstrained_launch_argv_preserves_exact_stage1_parity() {
    let ws = TempDir::new("unconstrained-parity");
    let driver = ClaudeWireDriver::with_binary(fake_claude_bin());

    // WorkspaceWrite unconstrained: exact legacy argv without any constraint flags.
    let s1 = driver
        .start_session(base_spec(
            ws.path(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::Interactive,
        ))
        .await
        .expect("start unconstrained rw");
    let startup1 = ws.read_startup();
    let argv1: Vec<String> = startup1["argv"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_owned())
        .collect();
    let sid1 = s1.provider_session_id().to_owned();
    let mcp1 = startup1["mcp_config_path"].as_str().unwrap().to_owned();
    assert_eq!(
        argv1,
        vec![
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
            "--model",
            "sonnet",
            "--effort",
            "high",
            "--append-system-prompt",
            "Follow rules.",
            "--session-id",
            &sid1,
            "--strict-mcp-config",
            "--mcp-config",
            &mcp1,
        ]
    );
    s1.close().await.expect("close s1");

    // ReadOnly unconstrained: adds only legacy --disallowedTools Edit Write NotebookEdit MultiEdit.
    let s2 = driver
        .start_session(base_spec(
            ws.path(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .expect("start unconstrained ro");
    let startup2 = ws.read_startup();
    let argv2: Vec<String> = startup2["argv"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_owned())
        .collect();
    let sid2 = s2.provider_session_id().to_owned();
    let mcp2 = startup2["mcp_config_path"].as_str().unwrap().to_owned();
    assert_eq!(
        argv2,
        vec![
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
            "--model",
            "sonnet",
            "--effort",
            "high",
            "--append-system-prompt",
            "Follow rules.",
            "--session-id",
            &sid2,
            "--strict-mcp-config",
            "--mcp-config",
            &mcp2,
            "--disallowedTools",
            "Edit",
            "Write",
            "NotebookEdit",
            "MultiEdit",
        ]
    );
    s2.close().await.expect("close s2");
}

#[tokio::test]
async fn claude_billing_and_cloud_env_vars_are_stripped_across_all_four_spawn_paths() {
    if std::env::var("DG_CLAUDE_CLOUD_ENV_SEEDED").as_deref() != Ok("1") {
        let dir = TempDir::new("cloud-env-seed");
        let dump = dir.path().join("env.jsonl");
        let ran = dir.path().join("child_ran");
        let exe = std::env::current_exe().expect("current_exe");
        let mut cmd = std::process::Command::new(exe);
        cmd.env("DG_CLAUDE_CLOUD_ENV_SEEDED", "1")
            .env("DG_CLAUDE_CLOUD_ENV_DUMP", &dump)
            .env("DG_CLAUDE_CLOUD_RAN_MARKER", &ran);
        for k in CLAUDE_ENV_DENYLIST {
            cmd.env(k, format!("poison-inherited-{k}"));
        }
        cmd.args([
            "--exact",
            "claude_billing_and_cloud_env_vars_are_stripped_across_all_four_spawn_paths",
            "--nocapture",
        ]);
        let status = cmd.status().expect("spawn seeded child test");
        assert!(status.success(), "seeded child test failed");
        assert!(
            ran.exists(),
            "seeded --exact child filter matched zero tests"
        );
        assert_eq!(
            fs::read_to_string(&dump)
                .expect("read dump")
                .lines()
                .count(),
            5,
            "expected 5 spawn dump lines"
        );
        return;
    }

    for k in CLAUDE_ENV_DENYLIST {
        assert!(std::env::var(k).is_ok(), "parent must carry inherited {k}");
    }
    let dump = PathBuf::from(std::env::var("DG_CLAUDE_CLOUD_ENV_DUMP").unwrap());
    let ran = PathBuf::from(std::env::var("DG_CLAUDE_CLOUD_RAN_MARKER").unwrap());
    fs::write(&ran, "ok").expect("write child ran marker");

    let dir = TempDir::new("cloud-env-strip");
    let wrapper = dir.make_wrapper(
        "wrap.sh",
        &[("FAKE_CLAUDE_ENV_DUMP", &dump.to_string_lossy())],
    );
    let driver = ClaudeWireDriver::with_binary(wrapper);

    // Inject all 6 Claude-specific billing/cloud vars into spec.env as well.
    assert_eq!(
        CLAUDE_ENV_DENYLIST,
        [
            "ANTHROPIC_API_KEY",
            "CLAUDE_API_KEY",
            "ANTHROPIC_AUTH_TOKEN",
            "CLAUDE_CODE_USE_BEDROCK",
            "CLAUDE_CODE_USE_VERTEX",
            "CLAUDE_CODE_USE_FOUNDRY",
        ]
    );
    let mut poisoned_env = BTreeMap::new();
    for k in CLAUDE_ENV_DENYLIST {
        poisoned_env.insert(k.to_owned(), format!("poison-spec-{k}"));
    }

    let caps = driver.probe().await.expect("probe");
    assert!(caps.available);

    let mut s_spec = base_spec(dir.path(), AccessMode::ReadOnly, ApprovalPolicy::AutoDeny);
    s_spec.env = poisoned_env.clone();
    let s1 = driver.start_session(s_spec).await.expect("start");
    let sid = s1.provider_session_id().to_owned();
    s1.close().await.expect("close s1");

    let s2 = driver
        .resume_session(ResumeSpec {
            provider_session_id: sid,
            workspace: dir.path().to_path_buf(),
            role_instructions: None,
            model: None,
            effort: None,
            access: AccessMode::ReadOnly,
            approval_policy: ApprovalPolicy::AutoDeny,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: poisoned_env,
            constraints: SessionConstraints::default(),
        })
        .await
        .expect("resume");
    s2.close().await.expect("close s2");

    let records: Vec<Value> = fs::read_to_string(&dump)
        .expect("read dump")
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    // 1 probe + 1 auth status (start) + 1 start + 1 auth status (resume) + 1 resume = 5 spawns.
    assert_eq!(records.len(), 5, "expected 5 spawns: {records:?}");
    for (idx, rec) in records.iter().enumerate() {
        for key in CLAUDE_ENV_DENYLIST {
            assert!(
                rec[key].is_null(),
                "spawn #{idx} leaked {key}: {}",
                rec[key]
            );
        }
    }
}

#[tokio::test]
async fn pre_creation_auth_modes_and_post_creation_system_init_usage_billed_kill_switch() {
    let dir = TempDir::new("auth-modes");

    // 1. Pre-creation api_key fails closed immediately with DriverErrorKind::Auth.
    let bin_api = dir.make_wrapper("api-key.sh", &[("FAKE_CLAUDE_AUTH_MODE", "api_key")]);
    let err = ClaudeWireDriver::with_binary(bin_api)
        .start_session(base_spec(
            dir.path(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .err()
        .expect("api_key must fail closed");
    assert_eq!(err.kind(), DriverErrorKind::Auth);
    assert_eq!(err.native_code(), Some("ANTHROPIC_API_KEY"));

    // 2. login_required reports provider_reported(LoginRequired).
    let bin_login = dir.make_wrapper(
        "login-req.sh",
        &[("FAKE_CLAUDE_AUTH_MODE", "login_required")],
    );
    let s_login = ClaudeWireDriver::with_binary(bin_login)
        .start_session(base_spec(
            dir.path(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .expect("login_required starts");
    assert_eq!(
        s_login.effective_settings().auth_mode.value,
        AuthMode::LoginRequired
    );
    assert_eq!(
        s_login.effective_settings().auth_mode.evidence,
        SettingEvidence::ProviderReported
    );
    s_login.close().await.expect("close login");

    // 3. unknown / subcommand failure reports unknown/unverified (never fabricates subscription).
    for (name, mode) in [("unk.sh", "unknown"), ("fail.sh", "fail")] {
        let bin = dir.make_wrapper(name, &[("FAKE_CLAUDE_AUTH_MODE", mode)]);
        let s = ClaudeWireDriver::with_binary(bin)
            .start_session(base_spec(
                dir.path(),
                AccessMode::ReadOnly,
                ApprovalPolicy::AutoDeny,
            ))
            .await
            .expect("unknown auth starts");
        assert_eq!(s.effective_settings().auth_mode.value, AuthMode::Unknown);
        assert_eq!(
            s.effective_settings().auth_mode.evidence,
            SettingEvidence::Unverified
        );
        s.close().await.expect("close unknown");
    }

    // 4. Post-creation system/init apiKeySource="ANTHROPIC_API_KEY" kill-switch:
    //    emits Error(Auth) -> TurnCompleted(Failed) -> SessionClosed, updates live
    //    effective_settings.auth_mode = UsageBilled (ProviderReported), refuses further send_turn!
    let bin_post = dir.make_wrapper(
        "post-billed.sh",
        &[("FAKE_CLAUDE_INIT_API_KEY_SOURCE", "ANTHROPIC_API_KEY")],
    );
    let mut s_post = ClaudeWireDriver::with_binary(bin_post)
        .start_session(base_spec(
            dir.path(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .expect("start post-billed");
    assert_eq!(
        s_post.effective_settings().auth_mode.value,
        AuthMode::Subscription
    );
    let mut rx = s_post.take_events().expect("take events");
    let ack = s_post
        .send_turn(turn("trigger turn 1 init"))
        .await
        .expect("turn 1 accepted");
    let events = drain_until_closed_or_completed(&mut rx, true).await;

    let err_idx = events
        .iter()
        .position(|e| {
            matches!(
                e,
                NormalizedEvent::Error {
                    turn_id: Some(tid),
                    error_kind: DriverErrorKind::Auth,
                    native_code: Some(code),
                    will_retry: false,
                    ..
                } if tid == &ack.turn_id && code == "ANTHROPIC_API_KEY"
            )
        })
        .unwrap_or_else(|| panic!("missing Auth error event: {events:?}"));
    let tc_idx = events
        .iter()
        .position(|e| {
            matches!(
                e,
                NormalizedEvent::TurnCompleted {
                    turn_id,
                    status: TurnTerminalStatus::Failed,
                    ..
                } if turn_id == &ack.turn_id
            )
        })
        .unwrap_or_else(|| panic!("missing TurnCompleted(Failed): {events:?}"));
    let closed_idx = events
        .iter()
        .position(|e| {
            matches!(
                e,
                NormalizedEvent::SessionClosed {
                    reason: Some(r)
                } if r.contains("usage_billed")
            )
        })
        .unwrap_or_else(|| panic!("missing SessionClosed(usage_billed): {events:?}"));
    assert!(err_idx < tc_idx && tc_idx < closed_idx);

    let live_eff = s_post.effective_settings();
    assert_eq!(live_eff.auth_mode.value, AuthMode::UsageBilled);
    assert_eq!(
        live_eff.auth_mode.evidence,
        SettingEvidence::ProviderReported
    );

    // Post-creation usage_billed kill-switch must already have cleaned up the 0700/0600 MCP dir before SessionClosed.
    let post_startup = dir.read_startup();
    let post_mcp_dir = PathBuf::from(post_startup["mcp_dir_path"].as_str().unwrap());
    assert!(
        !post_mcp_dir.exists(),
        "post-creation usage_billed must remove MCP temp dir before SessionClosed"
    );

    let second_err = s_post
        .send_turn(turn("must fail"))
        .await
        .expect_err("further send_turn must be refused");
    assert!(matches!(second_err, DriverError::ProcessExited(_)));
    let _ = s_post.close().await;
}

#[tokio::test]
async fn read_roots_denies_direct_dotdot_symlink_and_dangling_symlink_writes_under_all_policies() {
    let base = TempDir::new("read-roots-deny");
    let ws = base.path().join("ws");
    let ro = base.path().join("ro");
    let ro_in_ws = ws.join("ro_in_ws");
    fs::create_dir_all(&ws).unwrap();
    fs::create_dir_all(&ro).unwrap();
    fs::create_dir_all(&ro_in_ws).unwrap();
    fs::write(ro.join("existing.txt"), "immutable").unwrap();
    fs::write(ro_in_ws.join("nested.txt"), "immutable-in-ws").unwrap();
    symlink(ro.join("existing.txt"), ws.join("link_existing.txt")).unwrap();
    symlink(ro.join("dangling_new.txt"), ws.join("link_dangling.txt")).unwrap();
    symlink(ro.join("existing.txt"), ws.join("link_trailing ")).unwrap();

    let driver = ClaudeWireDriver::with_binary(fake_claude_bin());
    let ro_str = ro.to_string_lossy().into_owned();
    let ro_in_ws_str = ro_in_ws.to_string_lossy().into_owned();
    let targets = [
        ro.join("existing.txt").to_string_lossy().into_owned(),
        "../ro/existing.txt".to_owned(),
        "link_existing.txt".to_owned(),
        "link_dangling.txt".to_owned(),
        "link_trailing ".to_owned(),
        "ro_in_ws/nested.txt".to_owned(),
    ];

    for policy in [
        ApprovalPolicy::Interactive,
        ApprovalPolicy::AutoDeny,
        ApprovalPolicy::AutoApproveScoped,
    ] {
        let mut spec = base_spec(&ws, AccessMode::WorkspaceWrite, policy);
        spec.constraints.read_roots = Some(Constraint::required(vec![
            ro_str.clone(),
            ro_in_ws_str.clone(),
        ]));
        let mut s = driver
            .start_session(spec)
            .await
            .expect("start read_roots session");
        let eff = s.effective_settings();
        assert_eq!(eff.read_roots.evidence, SettingEvidence::DolgoraeEnforced);
        assert_eq!(
            eff.read_roots.value,
            Some(vec![ro_str.clone(), ro_in_ws_str.clone()])
        );

        let startup: Value = serde_json::from_str(
            &fs::read_to_string(ws.join(".fake_claude_startup.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(startup["restricted"], json!(true));
        let add_dirs = startup["add_dirs"].as_array().unwrap();
        assert_eq!(add_dirs.len(), 2);

        let mut rx = s.take_events().unwrap();
        for target in &targets {
            s.send_turn(turn(&format!("write_path:{target}")))
                .await
                .expect("send write_path turn");
            let events = drain_until_closed_or_completed(&mut rx, false).await;
            let auto_denied = events.iter().any(|e| {
                matches!(
                    e,
                    NormalizedEvent::InteractionResolved {
                        decision_id: Some(d),
                        ..
                    } if d == "deny_once"
                )
            });
            assert!(
                auto_denied,
                "policy {policy:?} must hard-deny write to '{target}' without asking caller: {events:?}"
            );
            let saw_result_deny = events.iter().any(|e| {
                matches!(
                    e,
                    NormalizedEvent::AssistantMessage { text, .. } if text.contains("Write:deny")
                )
            });
            assert!(
                saw_result_deny,
                "fake claude must receive deny for '{target}' under {policy:?}: {events:?}"
            );
        }
        s.close().await.expect("close read_roots session");
    }
}

#[tokio::test]
async fn pre_turn_mcp_status_failure_cleans_up_temp_dir_and_tears_down_child() {
    let dir = TempDir::new("mcp-attach-cleanup");
    let bin = dir.make_wrapper(
        "mcp-fail.sh",
        &[("FAKE_CLAUDE_ATTACH_FAILED", "caller_mcp")],
    );
    let driver = ClaudeWireDriver::with_binary(bin);
    let secret = "sk-mcp-secret-must-never-leak-134";
    let mut env = BTreeMap::new();
    env.insert("CALLER_SECRET".into(), secret.into());

    let mut spec = base_spec(dir.path(), AccessMode::ReadOnly, ApprovalPolicy::AutoDeny);
    spec.mcp_servers.push(McpServerInjection {
        name: "caller_mcp".into(),
        command: fake_claude_bin(),
        args: vec!["--mcp-stub".into()],
        env,
    });

    let err = driver
        .start_session(spec)
        .await
        .err()
        .expect("failed mcp_status must fail closed");
    assert!(
        matches!(err, DriverError::Unsupported(_)),
        "expected Unsupported, got {err:?}"
    );
    assert!(
        !err.to_string().contains(secret),
        "secret leaked into error: {err}"
    );

    let startup = dir.read_startup();
    let mcp_file = PathBuf::from(startup["mcp_config_path"].as_str().unwrap());
    let mcp_dir = PathBuf::from(startup["mcp_dir_path"].as_str().unwrap());
    assert!(
        !mcp_file.exists(),
        "0600 mcp config file must be removed on mcp_status failure"
    );
    assert!(
        !mcp_dir.exists(),
        "0700 mcp config dir must be removed on mcp_status failure"
    );
    let pid = startup["pid"].as_u64().expect("child pid").to_string();
    let alive = std::process::Command::new("kill")
        .args(["-0", &pid])
        .stderr(std::process::Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false);
    assert!(
        !alive,
        "child pid {pid} must be terminated on mcp_status failure"
    );
}

#[tokio::test]
async fn constrained_surface_config_isolation_and_extended_tool_activity_details() {
    let ws = TempDir::new("surface-and-tools");
    let driver = ClaudeWireDriver::with_binary(fake_claude_bin());

    // Verify tool_surface: none + optional config_isolation + web_search: true launch flags.
    let mut spec = base_spec(
        ws.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoApproveScoped,
    );
    spec.constraints.write_scope = Some(Constraint::required(WriteScope::WorkspaceOnly));
    spec.constraints.tool_surface = Some(Constraint::required(ToolSurfaceConstraint {
        native_tools: NativeToolGroup::None,
        allowed_mcp_servers: Vec::new(),
    }));
    spec.constraints.web_search = Some(Constraint::required(true));
    spec.constraints.config_isolation = Some(Constraint::optional(true));
    spec.constraints.non_persistent_history = Some(Constraint::required(true));

    let mut s = driver.start_session(spec).await.expect("start constrained");
    let eff = s.effective_settings();
    assert_eq!(eff.tool_surface.evidence, SettingEvidence::DolgoraeEnforced);
    let ts = eff.tool_surface.value.as_ref().unwrap();
    assert_eq!(ts.form, ToolSurfaceForm::Removed);
    assert_eq!(ts.remaining_native_tools, vec!["WebSearch"]);
    assert_eq!(
        eff.approval_behavior
            .value
            .as_ref()
            .and_then(|a| a.mcp_allow_enforcer),
        Some(McpAllowEnforcer::Provider)
    );
    assert_eq!(
        eff.config_isolation.group_1.evidence,
        SettingEvidence::DolgoraeEnforced
    );
    let g1 = eff.config_isolation.group_1.value.as_ref().unwrap();
    assert!(g1.isolated && g1.hooks_removed && g1.plugins_removed && g1.user_mcp_servers_removed);
    assert_eq!(
        eff.config_isolation.group_2.evidence,
        SettingEvidence::Unverified
    );
    let g2 = eff.config_isolation.group_2.value.as_ref().unwrap();
    assert!(g2.isolated && g2.instructions_removed && g2.memory_removed && g2.skills_removed);
    assert_eq!(s.session_capabilities().resume, Some(false));

    let startup = ws.read_startup();
    assert_eq!(startup["restricted"], json!(true));
    assert_eq!(startup["no_session_persistence"], json!(true));
    assert_eq!(startup["setting_sources"], json!(""));
    assert_eq!(startup["disable_auto_memory"], json!("1"));
    assert_eq!(startup["tools"], json!(["WebSearch"]));

    // Run extended tool activity and verify every field precisely.
    let mut rx = s.take_events().unwrap();
    s.send_turn(turn("tool_activity_extended"))
        .await
        .expect("send extended");
    let events = drain_until_closed_or_completed(&mut rx, false).await;

    let find_completed = |id: &str| {
        events
            .iter()
            .rev()
            .find(|e| matches!(e, NormalizedEvent::ToolActivity { item_id, .. } if item_id == id))
            .unwrap_or_else(|| panic!("missing ToolActivity '{id}': {events:?}"))
    };
    assert!(matches!(
        find_completed("toolu_ext_read"),
        NormalizedEvent::ToolActivity {
            status: ToolActivityStatus::Completed,
            paths_read,
            outcome: Some(ToolActivityOutcome::Completed),
            ..
        } if paths_read == &vec!["README.md".to_owned()]
    ));
    assert!(matches!(
        find_completed("toolu_ext_edit"),
        NormalizedEvent::ToolActivity {
            status: ToolActivityStatus::Completed,
            paths_written,
            outcome: Some(ToolActivityOutcome::Completed),
            ..
        } if paths_written == &vec!["src/lib.rs".to_owned()]
    ));
    assert!(matches!(
        find_completed("toolu_ext_mcp"),
        NormalizedEvent::ToolActivity {
            mcp_server: Some(srv),
            outcome: Some(ToolActivityOutcome::Completed),
            ..
        } if srv == "caller_mcp"
    ));
    assert!(matches!(
        find_completed("toolu_ext_web"),
        NormalizedEvent::ToolActivity {
            query: Some(q),
            urls,
            outcome: Some(ToolActivityOutcome::Completed),
            ..
        } if q == "rust async traits"
            && urls == &vec![
                "https://docs.rs/async-trait".to_owned(),
                "https://rust-lang.org".to_owned()
            ]
    ));
    assert!(matches!(
        find_completed("toolu_ext_denied"),
        NormalizedEvent::ToolActivity {
            status: ToolActivityStatus::Failed,
            outcome: Some(ToolActivityOutcome::Denied),
            denied: Some(_),
            ..
        }
    ));
    assert!(matches!(
        find_completed("toolu_ext_failed"),
        NormalizedEvent::ToolActivity {
            status: ToolActivityStatus::Failed,
            outcome: Some(ToolActivityOutcome::Failed),
            denied: None,
            ..
        }
    ));
    s.close().await.expect("close constrained");

    // Verify read_scope: Unrestricted (required: true) succeeds without --restricted,
    // and undecoupled network_access: required(false) fails closed when WebSearch is forced.
    let ws_unres = TempDir::new("read-scope-unres");
    let mut unres_spec = base_spec(
        ws_unres.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    unres_spec.constraints.read_scope =
        Some(Constraint::required(dolgorae_spi::ReadScope::Unrestricted));
    let s_unres = driver
        .start_session(unres_spec)
        .await
        .expect("read_scope: Unrestricted (required) must succeed");
    assert_eq!(
        s_unres.effective_settings().read_scope,
        dolgorae_spi::EffectiveSetting::dolgorae_enforced(dolgorae_spi::ReadScope::Unrestricted)
    );
    assert_eq!(ws_unres.read_startup()["restricted"], json!(false));
    s_unres.close().await.expect("close unrestricted");

    let ws_net = TempDir::new("net-undecoupled-ws");
    let bin_ws = ws_net.make_wrapper(
        "forced-ws.sh",
        &[("FAKE_CLAUDE_UNREMOVABLE_WEB_SEARCH", "1")],
    );
    let drv_ws = ClaudeWireDriver::with_binary(bin_ws);
    let mut net_spec = base_spec(
        ws_net.path(),
        AccessMode::ReadOnly,
        ApprovalPolicy::AutoDeny,
    );
    net_spec.constraints.network_access = Some(Constraint::required(false));
    let net_err =
        drv_ws.start_session(net_spec).await.err().expect(
            "undecoupled network_access: required(false) must fail when WebSearch is forced",
        );
    assert!(matches!(net_err, DriverError::Unsupported(_)));
}

#[tokio::test]
async fn launch_cancellation_invalid_mcp_name_bedrock_auth_and_init_bash_downgrade() {
    // 1. Pre-spawn MCP server name validation rejects delimiter/flag injection names (F2).
    let ws_bad = TempDir::new("bad-mcp-name");
    let drv = ClaudeWireDriver::with_binary(fake_claude_bin());
    for bad_name in ["x,Write,y", "a__b", "_lead", "trail_", "bad space"] {
        let mut spec = base_spec(
            ws_bad.path(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        );
        spec.mcp_servers.push(McpServerInjection {
            name: bad_name.into(),
            command: fake_claude_bin(),
            args: Vec::new(),
            env: BTreeMap::new(),
        });
        let err = drv
            .start_session(spec)
            .await
            .err()
            .expect("invalid MCP server name must fail");
        assert!(
            matches!(err, DriverError::InvalidConfig(_)),
            "expected InvalidConfig for '{bad_name}', got {err:?}"
        );
    }
    assert!(
        !ws_bad.path().join(".fake_claude_startup.json").exists(),
        "invalid MCP server names must reject before spawning child"
    );

    // 2. Cloud-provider third-party / Bedrock auth mode rejected pre-creation (F7).
    let ws_bed = TempDir::new("bedrock-auth");
    let bin_bed = ws_bed.make_wrapper("bedrock.sh", &[("FAKE_CLAUDE_AUTH_MODE", "bedrock")]);
    let drv_bed = ClaudeWireDriver::with_binary(bin_bed);
    let bed_err = drv_bed
        .start_session(base_spec(
            ws_bed.path(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .err()
        .expect("bedrock auth must fail pre-creation");
    assert_eq!(bed_err.kind(), DriverErrorKind::Auth);
    assert!(
        !ws_bed.path().join(".fake_claude_startup.json").exists(),
        "bedrock auth rejection must happen before spawning session child"
    );

    // 3. Dropping start_session future mid-initialize tears down child and cleans up MCP dir (F1).
    let ws_hang = TempDir::new("hang-init-cancel");
    let bin_hang = ws_hang.make_wrapper("hang.sh", &[("FAKE_CLAUDE_HANG_INIT", "1")]);
    let drv_hang = ClaudeWireDriver::with_binary(bin_hang);
    let mut hang_spec = base_spec(
        ws_hang.path(),
        AccessMode::ReadOnly,
        ApprovalPolicy::AutoDeny,
    );
    hang_spec.mcp_servers.push(McpServerInjection {
        name: "cancel_mcp".into(),
        command: fake_claude_bin(),
        args: Vec::new(),
        env: BTreeMap::new(),
    });
    let mut fut = Box::pin(drv_hang.start_session(hang_spec));
    let startup_path = ws_hang.path().join(".fake_claude_startup.json");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    tokio::select! {
        _ = &mut fut => panic!("hung initialize should not complete"),
        _ = async {
            while !startup_path.exists() {
                assert!(tokio::time::Instant::now() < deadline, "child never wrote startup");
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        } => {}
    }
    drop(fut);
    let startup = ws_hang.read_startup();
    let mcp_dir = PathBuf::from(startup["mcp_dir_path"].as_str().unwrap());
    let pid = startup["pid"].as_u64().expect("pid").to_string();
    assert!(
        !mcp_dir.exists(),
        "0700 mcp temp dir must be cleaned up immediately on start_session drop"
    );
    let kill_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let alive = std::process::Command::new("kill")
            .args(["-0", &pid])
            .stderr(std::process::Stdio::null())
            .status()
            .map(|s| s.success())
            .unwrap_or(false);
        if !alive {
            break;
        }
        assert!(
            tokio::time::Instant::now() < kill_deadline,
            "hung child pid {pid} leaked after start_session cancellation"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // 4. system/init exposing Bash under --restricted downgrades all 5 dependent settings (F5).
    let base_bash = TempDir::new("init-bash-downgrade");
    let ws_bash = base_bash.path().join("ws");
    let ro_bash = base_bash.path().join("ro");
    fs::create_dir_all(&ws_bash).unwrap();
    fs::create_dir_all(&ro_bash).unwrap();
    let bin_bash = base_bash.make_wrapper("force-bash.sh", &[("FAKE_CLAUDE_FORCE_INIT_BASH", "1")]);
    let drv_bash = ClaudeWireDriver::with_binary(bin_bash);
    let mut bspec = base_spec(
        &ws_bash,
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    bspec.constraints.write_scope = Some(Constraint::optional(WriteScope::WorkspaceOnly));
    bspec.constraints.read_scope =
        Some(Constraint::optional(dolgorae_spi::ReadScope::WorkspaceOnly));
    bspec.constraints.network_access = Some(Constraint::optional(false));
    bspec.constraints.read_roots = Some(Constraint::optional(vec![
        ro_bash.to_string_lossy().into_owned(),
    ]));
    bspec.constraints.tool_surface = Some(Constraint::optional(ToolSurfaceConstraint {
        native_tools: NativeToolGroup::WorkspaceFiles,
        allowed_mcp_servers: Vec::new(),
    }));
    let mut s = drv_bash
        .start_session(bspec)
        .await
        .expect("start restricted session");
    let mut rx = s.take_events().unwrap();
    s.send_turn(turn("simple_ok")).await.expect("send turn");
    let _ = drain_until_closed_or_completed(&mut rx, false).await;
    let eff = s.effective_settings();
    assert_eq!(eff.tool_surface.evidence, SettingEvidence::Unverified);
    assert_eq!(eff.write_scope.evidence, SettingEvidence::Unverified);
    assert_eq!(eff.read_scope.evidence, SettingEvidence::Unverified);
    assert_eq!(eff.network_access.evidence, SettingEvidence::Unverified);
    assert_eq!(eff.read_roots.evidence, SettingEvidence::Unverified);
    s.close().await.expect("close bash downgrade session");

    // 5. mcp_status transient "pending" polls transition cleanly to "connected" (TASK-117 live delta).
    let base_pend = TempDir::new("mcp-pending-poll");
    let ws_pend = base_pend.path().join("ws");
    fs::create_dir_all(&ws_pend).unwrap();
    let bin_pend = base_pend.make_wrapper("mcp-pend.sh", &[("FAKE_CLAUDE_MCP_PENDING_POLLS", "2")]);
    let drv_pend = ClaudeWireDriver::with_binary(bin_pend);
    let mut pspec = base_spec(
        &ws_pend,
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    pspec.mcp_servers.push(McpServerInjection {
        name: "slow_srv".into(),
        command: PathBuf::from("/bin/echo"),
        args: Vec::new(),
        env: BTreeMap::new(),
    });
    let s_pend = drv_pend
        .start_session(pspec)
        .await
        .expect("transient pending mcp_status must succeed after bounded re-poll");
    let eff_pend = s_pend.effective_settings();
    assert_eq!(
        eff_pend.mcp_servers.evidence,
        SettingEvidence::ProviderReported
    );
    let attached = eff_pend.mcp_servers.value.as_ref().unwrap();
    assert_eq!(attached.len(), 1);
    assert_eq!(attached[0].name, "slow_srv");
    assert!(attached[0].attached);
    assert_eq!(attached[0].tool_count, 2);
    s_pend.close().await.expect("close pending mcp session");

    // 6. system/init leaking non-builtin plugin downgrades config_isolation.group_1 to Unverified.
    let base_leak = TempDir::new("init-plugin-leak");
    let ws_leak = base_leak.path().join("ws");
    fs::create_dir_all(&ws_leak).unwrap();
    let bin_leak = base_leak.make_wrapper("leak-plug.sh", &[("FAKE_CLAUDE_LEAK_PLUGIN", "1")]);
    let drv_leak = ClaudeWireDriver::with_binary(bin_leak);
    let mut lspec = base_spec(
        &ws_leak,
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    lspec.constraints.config_isolation = Some(Constraint::required(true));
    let mut s_leak = drv_leak
        .start_session(lspec)
        .await
        .expect("start isolated session before plugin leak");
    assert_eq!(
        s_leak
            .effective_settings()
            .config_isolation
            .group_1
            .evidence,
        SettingEvidence::DolgoraeEnforced
    );
    let mut rx_leak = s_leak.take_events().unwrap();
    s_leak
        .send_turn(turn("simple_ok"))
        .await
        .expect("send turn");
    let _ = drain_until_closed_or_completed(&mut rx_leak, false).await;
    let eff_leak = s_leak.effective_settings();
    assert_eq!(
        eff_leak.config_isolation.group_1.evidence,
        SettingEvidence::Unverified
    );
    let g1_leak = eff_leak.config_isolation.group_1.value.as_ref().unwrap();
    assert!(!g1_leak.isolated);
    assert!(!g1_leak.plugins_removed);
    s_leak.close().await.expect("close plugin leak session");

    // 7. Post-turn system/init WebSearch exposure (FAKE_CLAUDE_FORCE_INIT_WEB_SEARCH=1):
    //    (a) decoupled (web_search: optional(false)) downgrades ONLY web_search while keeping
    //        network_access, tool_surface, and config_isolation.group_1 (with internal mailbox
    //        "dolgorae") DolgoraeEnforced;
    //    (b) undecoupled (web_search: None) downgrades web_search, network_access, AND tool_surface (M1/L1).
    let base_dec = TempDir::new("init-ws-decoupled");
    let ws_dec = base_dec.path().join("ws");
    fs::create_dir_all(&ws_dec).unwrap();
    let bin_dec =
        base_dec.make_wrapper("init-ws.sh", &[("FAKE_CLAUDE_FORCE_INIT_WEB_SEARCH", "1")]);
    let drv_dec = ClaudeWireDriver::with_binary(bin_dec);
    let mut dspec = base_spec(
        &ws_dec,
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    dspec.mcp_servers.push(McpServerInjection {
        name: dolgorae_spi::INTERNAL_MAILBOX_MCP_SERVER.into(),
        command: PathBuf::from("/bin/echo"),
        args: Vec::new(),
        env: BTreeMap::new(),
    });
    dspec.constraints.config_isolation = Some(Constraint::required(true));
    dspec.constraints.network_access = Some(Constraint::required(false));
    dspec.constraints.web_search = Some(Constraint::optional(false));
    dspec.constraints.tool_surface = Some(Constraint::required(ToolSurfaceConstraint {
        native_tools: NativeToolGroup::WorkspaceFiles,
        allowed_mcp_servers: Vec::new(),
    }));
    let mut s_dec = drv_dec
        .start_session(dspec)
        .await
        .expect("decoupled web_search + internal mailbox session must start");
    assert_eq!(s_dec.effective_settings().web_search.value, Some(false));
    let mut rx_dec = s_dec.take_events().unwrap();
    s_dec.send_turn(turn("simple_ok")).await.expect("send turn");
    let _ = drain_until_closed_or_completed(&mut rx_dec, false).await;
    let eff_dec = s_dec.effective_settings();
    assert_eq!(eff_dec.web_search.evidence, SettingEvidence::Unverified);
    assert_eq!(eff_dec.web_search.value, Some(true));
    assert_eq!(
        eff_dec.network_access.evidence,
        SettingEvidence::DolgoraeEnforced
    );
    assert_eq!(
        eff_dec.tool_surface.evidence,
        SettingEvidence::DolgoraeEnforced
    );
    assert_eq!(
        eff_dec.config_isolation.group_1.evidence,
        SettingEvidence::DolgoraeEnforced
    );
    s_dec.close().await.expect("close decoupled session");

    let mut uspec = base_spec(
        &ws_dec,
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    uspec.constraints.network_access = Some(Constraint::optional(false));
    uspec.constraints.tool_surface = Some(Constraint::optional(ToolSurfaceConstraint {
        native_tools: NativeToolGroup::WorkspaceFiles,
        allowed_mcp_servers: Vec::new(),
    }));
    let mut s_undec = drv_dec
        .start_session(uspec)
        .await
        .expect("undecoupled session must start before post-turn WebSearch leak");
    assert_eq!(s_undec.effective_settings().web_search.value, Some(false));
    let mut rx_undec = s_undec.take_events().unwrap();
    s_undec
        .send_turn(turn("simple_ok"))
        .await
        .expect("send turn");
    let _ = drain_until_closed_or_completed(&mut rx_undec, false).await;
    let eff_undec = s_undec.effective_settings();
    assert_eq!(eff_undec.web_search.evidence, SettingEvidence::Unverified);
    assert_eq!(
        eff_undec.network_access.evidence,
        SettingEvidence::Unverified
    );
    assert_eq!(eff_undec.tool_surface.evidence, SettingEvidence::Unverified);
    s_undec.close().await.expect("close undecoupled session");

    // 8. config_isolation: required(false) stays DolgoraeEnforced (isolated=false) even when plugins
    //    are present in system/init (M2), while hosted connector & undeclared MCP leaks downgrade
    //    isolated sessions cleanly (L6), and auth status cwd scoping isolates vs unconstrained (L6).
    let mut no_iso = base_spec(
        &ws_leak,
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    no_iso.constraints.config_isolation = Some(Constraint::required(false));
    let mut s_no_iso = drv_leak
        .start_session(no_iso)
        .await
        .expect("start config_isolation: required(false) session");
    let mut rx_no_iso = s_no_iso.take_events().unwrap();
    s_no_iso
        .send_turn(turn("simple_ok"))
        .await
        .expect("send turn");
    let _ = drain_until_closed_or_completed(&mut rx_no_iso, false).await;
    let g1_no_iso = &s_no_iso.effective_settings().config_isolation.group_1;
    assert_eq!(g1_no_iso.evidence, SettingEvidence::DolgoraeEnforced);
    assert!(!g1_no_iso.value.as_ref().unwrap().isolated);
    s_no_iso.close().await.expect("close no_iso session");

    for (env_k, expect_plug_removed, expect_mcp_removed) in [
        ("FAKE_CLAUDE_LEAK_CONNECTOR", false, true),
        ("FAKE_CLAUDE_LEAK_MCP", true, false),
    ] {
        let bin_l = base_leak.make_wrapper(&format!("{env_k}.sh"), &[(env_k, "1")]);
        let drv_l = ClaudeWireDriver::with_binary(bin_l);
        let mut spec_l = base_spec(
            &ws_leak,
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::AutoDeny,
        );
        spec_l.constraints.config_isolation = Some(Constraint::required(true));
        let mut s_l = drv_l.start_session(spec_l).await.expect("start leak test");
        let mut rx_l = s_l.take_events().unwrap();
        s_l.send_turn(turn("simple_ok")).await.expect("send turn");
        let _ = drain_until_closed_or_completed(&mut rx_l, false).await;
        let g1_l = &s_l.effective_settings().config_isolation.group_1;
        assert_eq!(g1_l.evidence, SettingEvidence::Unverified, "{env_k}");
        let v = g1_l.value.as_ref().unwrap();
        assert!(!v.isolated, "{env_k}");
        assert_eq!(v.plugins_removed, expect_plug_removed, "{env_k}");
        assert_eq!(v.user_mcp_servers_removed, expect_mcp_removed, "{env_k}");
        s_l.close().await.expect("close leak test");
    }

    let cwd_log = base_leak.path().join("auth_cwd.log");
    let bin_cwd = base_leak.make_wrapper(
        "auth-cwd.sh",
        &[("FAKE_CLAUDE_AUTH_CWD_LOG", cwd_log.to_str().unwrap())],
    );
    let drv_cwd = ClaudeWireDriver::with_binary(bin_cwd);
    let ws_canon = fs::canonicalize(&ws_leak).unwrap();
    // (a) unconstrained -> spec.workspace; (b) isolated -> temp dir; (c) restricted-only -> temp dir.
    let s_u = drv_cwd
        .start_session(base_spec(
            &ws_leak,
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .expect("unconstrained auth cwd");
    s_u.close().await.unwrap();
    let mut iso_c = base_spec(&ws_leak, AccessMode::ReadOnly, ApprovalPolicy::AutoDeny);
    iso_c.constraints.config_isolation = Some(Constraint::required(true));
    let s_i = drv_cwd
        .start_session(iso_c)
        .await
        .expect("isolated auth cwd");
    s_i.close().await.unwrap();
    let mut res_c = base_spec(
        &ws_leak,
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    res_c.constraints.write_scope = Some(Constraint::required(WriteScope::WorkspaceOnly));
    let s_r = drv_cwd
        .start_session(res_c)
        .await
        .expect("restricted auth cwd");
    s_r.close().await.unwrap();
    let logged: Vec<String> = fs::read_to_string(&cwd_log)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(logged.len(), 3);
    assert_eq!(PathBuf::from(&logged[0]), ws_canon);
    assert_ne!(PathBuf::from(&logged[1]), ws_canon);
    assert_ne!(PathBuf::from(&logged[2]), ws_canon);
}

#[tokio::test]
async fn launch_flags_zero_secrets_in_argv_and_cleanup_on_close_and_drop() {
    let secret_token = "tok-super-secret-actor-987654321";
    let mut env = BTreeMap::new();
    env.insert("DOLGORAE_ACTOR_TOKEN".to_owned(), secret_token.to_owned());

    let ws1 = TempDir::new("secret-close");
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
    assert!(!argv.iter().any(|a| a == "--resume"));
    assert!(!argv.iter().any(|a| a == "--bare"));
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
    assert!(mcp_file.exists());
    assert!(mcp_dir.exists());

    session.close().await.expect("close session");
    assert!(
        !mcp_file.exists(),
        "mcp config file must be deleted on close()"
    );
    assert!(
        !mcp_dir.exists(),
        "mcp config dir must be deleted on close()"
    );

    let ws2 = TempDir::new("secret-drop");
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

    drop(session2);
    assert!(
        !mcp_file2.exists(),
        "mcp config file must be deleted on Drop"
    );
    assert!(!mcp_dir2.exists(), "mcp config dir must be deleted on Drop");
}

#[tokio::test]
async fn interactive_allow_echoes_updated_input_and_deny_sends_deny() {
    let ws = TempDir::new("interactive");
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

    let orig_input = json!({"command": "echo safe", "cwd": ws.path().to_string_lossy()});
    let ack = session
        .send_turn(turn(&format!("SCENARIO:can_use_tool:Bash:{orig_input}")))
        .await
        .expect("send allow turn");

    let req = loop {
        let ev = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("timeout")
            .expect("open");
        if let NormalizedEvent::InteractionRequested { request } = ev {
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
    assert_eq!(dec_ids, vec!["allow_once", "deny_once"]);

    session
        .answer_interaction(InteractionAnswer {
            interaction_id: req.interaction_id.clone(),
            decision_id: "allow_once".to_owned(),
            answers: BTreeMap::new(),
            payload: None,
        })
        .await
        .expect("allow interaction");

    let events = drain_until_closed_or_completed(&mut rx, false).await;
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

    let edit_input = json!({"file_path": "src/main.rs", "old_string": "a", "new_string": "b"});
    let _ack2 = session
        .send_turn(turn(&format!("SCENARIO:can_use_tool:Edit:{edit_input}")))
        .await
        .expect("send deny turn");
    let req2 = loop {
        let ev = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("timeout")
            .expect("open");
        if let NormalizedEvent::InteractionRequested { request } = ev {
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

    let events2 = drain_until_closed_or_completed(&mut rx, false).await;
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
async fn control_cancel_request_resolves_none_and_late_answer_errors_without_writing_stdin() {
    let ws = TempDir::new("cancel-req");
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
        .send_turn(turn("SCENARIO:cancel_request"))
        .await
        .expect("send");
    let events = drain_until_closed_or_completed(&mut rx, false).await;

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
    assert!(matches!(err, DriverError::InvalidConfig(_)));

    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        ws.read_stdin_lines().len(),
        before_count,
        "late answer must NOT write anything to provider stdin"
    );

    session.close().await.expect("close");
}

#[tokio::test]
async fn unknown_control_request_and_unknown_wire_event_emit_unknown() {
    let ws = TempDir::new("unknown-ctrl");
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
        .send_turn(turn("SCENARIO:unknown_control_request"))
        .await
        .expect("send");
    let events = drain_until_closed_or_completed(&mut rx, false).await;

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

    session
        .send_turn(turn("SCENARIO:stream_full"))
        .await
        .expect("send stream_full");
    let stream_events = drain_until_closed_or_completed(&mut rx, false).await;
    assert!(stream_events.iter().any(|e| matches!(
        e,
        NormalizedEvent::Unknown { event_type, .. } if event_type == "vendor_future_event"
    )));

    session.close().await.expect("close");
}

#[tokio::test]
async fn late_session_id_from_first_turn_init_is_sent_on_second_turn() {
    let ws = TempDir::new("late-init");
    fs::write(
        ws.path().join(".fake_claude_mode.json"),
        serde_json::to_vec(&json!({
            "init_mode": "on_first_turn",
            "session_id": "sess-late-init-77"
        }))
        .expect("encode mode"),
    )
    .expect("write mode");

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

    session
        .send_turn(turn("SCENARIO:stream_full"))
        .await
        .expect("send turn 1");
    let _ = drain_until_closed_or_completed(&mut rx, false).await;

    session
        .send_turn(turn("second turn"))
        .await
        .expect("send turn 2");
    let _ = drain_until_closed_or_completed(&mut rx, false).await;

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
