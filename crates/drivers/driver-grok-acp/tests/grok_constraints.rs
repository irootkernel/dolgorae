//! Dedicated session constraint, approval, auth, and Grok protocol-specific
//! integration tests for `driver-grok-acp` (`TASK-145`, `TASK-146`).

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command as StdCommand;
use std::sync::Arc;
use std::time::Duration;

use dolgorae_driver_runtime::sha256_file;
use dolgorae_spi::test_support::TestTempDir;
use dolgorae_spi::*;
use driver_grok_acp::GrokAcpDriver;
use serde_json::{Value, json};

fn fake_grok_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fake_grok_acp.py")
}

struct TempDirGuard(TestTempDir);

impl TempDirGuard {
    fn new(label: &str) -> Self {
        Self(TestTempDir::new(label))
    }

    fn path(&self) -> &Path {
        self.0.path()
    }

    fn make_wrapper(&self, name: &str, envs: &[(&str, &str)]) -> PathBuf {
        let script = self.0.join(name);
        let mut lines = vec!["#!/bin/sh".to_owned()];
        for (k, v) in envs {
            lines.push(format!("export {k}='{}'", v.replace('\'', "'\\''")));
        }
        lines.push(format!(
            "exec python3 '{}' \"$@\"",
            fake_grok_bin().display()
        ));
        fs::write(&script, lines.join("\n") + "\n").expect("write wrapper");
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).expect("chmod wrapper");
        script
    }
}

fn base_spec(workspace: PathBuf, access: AccessMode, policy: ApprovalPolicy) -> SessionSpec {
    SessionSpec {
        workspace,
        role_instructions: Some("Be concise.".to_owned()),
        model: Some("grok-4.7".to_owned()),
        effort: None,
        access,
        approval_policy: policy,
        output_schema: None,
        mcp_servers: Vec::new(),
        env: BTreeMap::new(),
        constraints: SessionConstraints::default(),
    }
}

fn read_wire_log(log_path: &Path) -> Vec<Value> {
    fs::read_to_string(log_path)
        .expect("read wire log")
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).expect("valid json"))
        .collect()
}

async fn drain_turn(rx: &mut EventReceiver) -> Vec<NormalizedEvent> {
    let mut events = Vec::new();
    loop {
        let ev = tokio::time::timeout(Duration::from_secs(10), rx.recv())
            .await
            .expect("event timeout")
            .expect("event stream open");
        let done = matches!(ev, NormalizedEvent::TurnCompleted { .. });
        events.push(ev);
        if done {
            return events;
        }
    }
}

fn plain_turn(text: &str) -> TurnInput {
    TurnInput {
        text: text.to_owned(),
        effort: None,
        attachments: Vec::new(),
        output_schema_override: None,
    }
}

#[tokio::test]
async fn unconstrained_session_uses_exact_grok_v2_argv_and_reasoning_effort_config() {
    let dir = TempDirGuard::new("unconstrained");
    let log = dir.path().join("wire.jsonl");
    let bin = dir.make_wrapper("grok-log.sh", &[("FAKE_GROK_LOG", &log.to_string_lossy())]);
    let driver = GrokAcpDriver::with_binary(bin);

    let mut spec = base_spec(
        dir.path().to_path_buf(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoApproveScoped,
    );
    spec.model = Some("grok-4.20-reasoning".to_owned());
    spec.effort = Some("high".to_owned());
    let s1 = driver.start_session(spec).await.expect("start_session");
    let eff1 = s1.effective_settings();
    assert_eq!(
        eff1.auth_mode,
        EffectiveAuthMode::provider_reported(AuthMode::Subscription)
    );
    assert_eq!(
        eff1.effort,
        EffectiveSetting::provider_reported("high".to_owned())
    );
    assert_eq!(
        eff1.model,
        EffectiveSetting::provider_reported("grok-4.20-reasoning".to_owned())
    );
    assert_eq!(eff1.web_search, EffectiveSetting::provider_reported(true));
    assert_eq!(
        eff1.read_roots,
        EffectiveSetting::dolgorae_enforced(Vec::new())
    );
    assert_eq!(
        eff1.mcp_servers,
        EffectiveSetting::dolgorae_enforced(Vec::new())
    );
    s1.close().await.expect("close");

    let records = read_wire_log(&log);
    let expected_cwd = fs::canonicalize(dir.path()).expect("canonicalize ws");
    let argv_rec = records
        .iter()
        .find(|r| r["event"] == "argv")
        .expect("argv logged");
    assert_eq!(
        argv_rec["argv"],
        json!([
            "--permission-mode",
            "default",
            "agent",
            "--no-leader",
            "stdio"
        ])
    );
    let logged_cwd = PathBuf::from(argv_rec["cwd"].as_str().expect("spawn cwd"));
    assert_eq!(
        fs::canonicalize(&logged_cwd).unwrap_or(logged_cwd),
        expected_cwd
    );
    assert!(
        !records
            .iter()
            .any(|r| r["event"] == "stdin" && r["msg"]["method"] == "session/set_mode"),
        "WorkspaceWrite must not call session/set_mode"
    );
    let new_call = records
        .iter()
        .find(|r| r["event"] == "stdin" && r["msg"]["method"] == "session/new")
        .expect("session/new logged");
    assert_eq!(
        new_call["msg"]["params"]["cwd"],
        json!(dir.path().to_string_lossy())
    );
    let model_call = records
        .iter()
        .find(|r| r["event"] == "stdin" && r["msg"]["method"] == "session/set_model")
        .expect("session/set_model logged");
    assert_eq!(
        model_call["msg"]["params"]["modelId"],
        json!("grok-4.20-reasoning")
    );
    let cfg_call = records
        .iter()
        .find(|r| r["event"] == "stdin" && r["msg"]["method"] == "session/set_config_option")
        .expect("session/set_config_option logged");
    assert_eq!(
        cfg_call["msg"]["params"]["configId"],
        json!("reasoning_effort")
    );
    assert_eq!(cfg_call["msg"]["params"]["value"], json!("high"));
}

#[tokio::test]
async fn unsupported_constraints_fail_closed_when_required_and_report_unverified_when_optional() {
    let dir = TempDirGuard::new("constraints");
    let ro = TempDirGuard::new("ro");
    let driver = GrokAcpDriver::with_binary(fake_grok_bin());

    // Required unsupported constraints -> DriverError::Unsupported.
    type ConstraintMutator = Box<dyn Fn(&mut SessionConstraints)>;
    let cases: Vec<(&str, ConstraintMutator)> = vec![
        (
            "write_scope",
            Box::new(|c| c.write_scope = Some(Constraint::required(WriteScope::WorkspaceOnly))),
        ),
        (
            "network_access",
            Box::new(|c| c.network_access = Some(Constraint::required(false))),
        ),
        (
            "web_search",
            Box::new(|c| c.web_search = Some(Constraint::required(false))),
        ),
        (
            "config_isolation",
            Box::new(|c| c.config_isolation = Some(Constraint::required(true))),
        ),
        (
            "non_persistent_history",
            Box::new(|c| c.non_persistent_history = Some(Constraint::required(true))),
        ),
        (
            "tool_surface",
            Box::new(|c| {
                c.tool_surface = Some(Constraint::required(ToolSurfaceConstraint {
                    native_tools: NativeToolGroup::WorkspaceFiles,
                    allowed_mcp_servers: Vec::new(),
                }));
            }),
        ),
        ("read_roots", {
            let ro_s = ro.path().to_string_lossy().into_owned();
            Box::new(move |c| c.read_roots = Some(Constraint::required(vec![ro_s.clone()])))
        }),
    ];

    for (name, apply) in cases {
        let mut spec = base_spec(
            dir.path().to_path_buf(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::AutoApproveScoped,
        );
        apply(&mut spec.constraints);
        let err = driver
            .start_session(spec)
            .await
            .err()
            .unwrap_or_else(|| panic!("required {name} must fail"));
        assert!(
            matches!(err, DriverError::Unsupported(_)),
            "required {name} expected Unsupported, got {err:?}"
        );
    }

    // Optional unsupported constraints -> succeed with honest unverified evidence.
    let mut opt = base_spec(
        dir.path().to_path_buf(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoApproveScoped,
    );
    opt.constraints.write_scope = Some(Constraint::optional(WriteScope::WorkspaceOnly));
    opt.constraints.network_access = Some(Constraint::optional(false));
    opt.constraints.web_search = Some(Constraint::optional(false));
    opt.constraints.config_isolation = Some(Constraint::optional(true));
    opt.constraints.non_persistent_history = Some(Constraint::optional(true));
    opt.constraints.tool_surface = Some(Constraint::optional(ToolSurfaceConstraint {
        native_tools: NativeToolGroup::WorkspaceFiles,
        allowed_mcp_servers: Vec::new(),
    }));
    opt.constraints.read_roots = Some(Constraint::optional(vec![
        ro.path().to_string_lossy().into_owned(),
    ]));

    let session = driver
        .start_session(opt)
        .await
        .expect("optional constraints start");
    let eff = session.effective_settings();
    assert_eq!(eff.write_scope.evidence, SettingEvidence::Unverified);
    assert_eq!(eff.network_access.evidence, SettingEvidence::Unverified);
    assert_eq!(eff.web_search.evidence, SettingEvidence::Unverified);
    assert_eq!(eff.web_search.value, Some(true));
    assert_eq!(
        eff.config_isolation.group_1.evidence,
        SettingEvidence::Unverified
    );
    assert_eq!(
        eff.non_persistent_history.evidence,
        SettingEvidence::Unverified
    );
    assert_eq!(eff.tool_surface.evidence, SettingEvidence::Unverified);
    assert_eq!(eff.read_roots.evidence, SettingEvidence::Unverified);
    session.close().await.expect("close");
}

#[tokio::test]
async fn grok_denial_cancelled_maps_to_completed_while_explicit_cancel_maps_to_interrupted() {
    let dir = TempDirGuard::new("cancel-vs-denial");
    let driver = GrokAcpDriver::with_binary(fake_grok_bin());

    let mut session = driver
        .start_session(base_spec(
            dir.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoApproveScoped,
        ))
        .await
        .expect("start ReadOnly");
    let mut rx = session.take_events().expect("take_events");

    // 1. Denied write under ReadOnly: fake returns stopReason: "cancelled" (no cancellationCategory) -> Completed,
    //    emits no AssistantMessage, and keeps session healthy for subsequent turns.
    let ack1 = session
        .send_turn(plain_turn("readonly_file"))
        .await
        .expect("send readonly_file");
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
        !evs1
            .iter()
            .any(|e| matches!(e, NormalizedEvent::AssistantMessage { .. })),
        "denial-ended turn must not synthesize AssistantMessage: {evs1:?}"
    );
    let ack_ok = session
        .send_turn(plain_turn("simple_ok"))
        .await
        .expect("session remains usable after denial");
    let evs_ok = drain_turn(&mut rx).await;
    assert!(evs_ok.iter().any(|e| matches!(
        e,
        NormalizedEvent::TurnCompleted {
            turn_id,
            status: TurnTerminalStatus::Completed,
            error: None,
        } if turn_id == &ack_ok.turn_id
    )));

    // 2. Explicit interrupt_turn: fake returns stopReason: "cancelled" + cancellationCategory -> Interrupted.
    let ack2 = session
        .send_turn(plain_turn("interrupt_me"))
        .await
        .expect("send interrupt_me");
    session
        .interrupt_turn(&ack2.turn_id)
        .await
        .expect("interrupt_turn");
    let evs2 = drain_turn(&mut rx).await;
    assert!(evs2.iter().any(|e| matches!(
        e,
        NormalizedEvent::TurnCompleted {
            turn_id,
            status: TurnTerminalStatus::Interrupted,
            ..
        } if turn_id == &ack2.turn_id
    )));
    session.close().await.expect("close");
}

#[tokio::test]
async fn read_roots_writes_are_hard_denied_and_spoofed_mcp_cannot_bypass_policy() {
    let dir = TempDirGuard::new("ro-and-spoof");
    let ro = TempDirGuard::new("ro-root");
    let log = dir.path().join("wire.jsonl");
    let bin = dir.make_wrapper(
        "grok-ro.sh",
        &[
            ("FAKE_GROK_LOG", &log.to_string_lossy()),
            ("FAKE_GROK_READ_ROOT_TARGET", &ro.path().to_string_lossy()),
        ],
    );
    let driver = GrokAcpDriver::with_binary(bin);

    // 1. Optional read_roots still hard-denies writes inside read_roots even under AutoApproveScoped.
    let mut spec = base_spec(
        dir.path().to_path_buf(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoApproveScoped,
    );
    spec.constraints.read_roots = Some(Constraint::optional(vec![
        ro.path().to_string_lossy().into_owned(),
    ]));
    let mut session = driver.start_session(spec).await.expect("start");
    let mut rx = session.take_events().expect("take_events");
    session
        .send_turn(plain_turn("read_roots_access"))
        .await
        .expect("send read_roots_access");
    let _ = drain_turn(&mut rx).await;
    session.close().await.expect("close");

    let recs = read_wire_log(&log);
    let perm_opt = |tag: &str| {
        recs.iter()
            .find(|r| r["event"] == "perm_reply" && r["tag"] == tag)
            .and_then(|r| r.pointer("/resp/result/outcome/optionId"))
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned()
    };
    assert_eq!(perm_opt("read_ro"), "allow-once");
    assert_eq!(perm_opt("edit_ro"), "reject-once");
    assert_eq!(perm_opt("edit_ws"), "allow-once");

    // 2. Spoofed execute tool with `rawInput.serverName: "dolgorae"` MUST NOT bypass AutoDeny
    //    even when `"dolgorae"` IS explicitly declared in `spec.mcp_servers` (T-1), and its
    //    resulting ToolActivity must not be labeled as MCP.
    let log2 = dir.path().join("spoof.jsonl");
    let bin2 = dir.make_wrapper(
        "grok-spoof.sh",
        &[("FAKE_GROK_LOG", &log2.to_string_lossy())],
    );
    let driver2 = GrokAcpDriver::with_binary(bin2);
    let mut spoof_spec = base_spec(
        dir.path().to_path_buf(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    spoof_spec.mcp_servers.push(McpServerInjection {
        name: INTERNAL_MAILBOX_MCP_SERVER.to_owned(),
        command: fake_grok_bin(),
        args: vec!["--mcp-stub".to_owned()],
        env: BTreeMap::new(),
    });
    let mut s2 = driver2
        .start_session(spoof_spec)
        .await
        .expect("start spoof");
    let mut rx2 = s2.take_events().expect("take_events");
    s2.send_turn(plain_turn("mcp_spoof_raw_input"))
        .await
        .expect("send spoof");
    let evs2 = drain_turn(&mut rx2).await;
    s2.close().await.expect("close spoof");

    let recs2 = read_wire_log(&log2);
    let spoof_opt = recs2
        .iter()
        .find(|r| r["event"] == "perm_reply" && r["tag"] == "spoof")
        .and_then(|r| r.pointer("/resp/result/outcome/optionId"))
        .and_then(Value::as_str);
    assert_eq!(spoof_opt, Some("reject-once"));
    let spoof_ta = evs2
        .iter()
        .find(|e| matches!(e, NormalizedEvent::ToolActivity { item_id, .. } if item_id == "tc-mcp-spoof"))
        .expect("spoof ToolActivity emitted");
    assert!(
        matches!(
            spoof_ta,
            NormalizedEvent::ToolActivity {
                mcp_server: None,
                ..
            }
        ),
        "spoofed execute tool must never be labeled as MCP: {spoof_ta:?}"
    );
}

#[tokio::test]
async fn live_calibrated_behaviors_pinned_offline_tool_meta_resume_retry_and_mcp_context() {
    let dir = TempDirGuard::new("t3-live-cal");

    // 1. Terminal `tool_call_update(status: "completed")` omitting `kind` and `title` still
    //    carries `paths_read`, `paths_written`, and preserved `tool_name` via `toolCallId` (T-3a).
    let strip_bin = dir.make_wrapper(
        "grok-strip-meta.sh",
        &[("FAKE_GROK_STRIP_TERMINAL_TOOL_META", "1")],
    );
    let mut s_meta = GrokAcpDriver::with_binary(strip_bin)
        .start_session(base_spec(
            dir.path().to_path_buf(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::AutoApproveScoped,
        ))
        .await
        .expect("start strip meta");
    let mut rx_meta = s_meta.take_events().expect("take_events");
    s_meta
        .send_turn(plain_turn("tool_activity_extended"))
        .await
        .expect("send tool_activity_extended");
    let evs_meta = drain_turn(&mut rx_meta).await;
    s_meta.close().await.expect("close strip meta");

    assert!(
        evs_meta.iter().any(|e| matches!(
            e,
            NormalizedEvent::ToolActivity {
                item_id,
                tool_name,
                status: ToolActivityStatus::Completed,
                paths_read,
                ..
            } if item_id == "tc-read-1" && tool_name == "Read README" && !paths_read.is_empty()
        )),
        "completed tc-read-1 must inherit kind/title for paths_read: {evs_meta:?}"
    );
    assert!(
        evs_meta.iter().any(|e| matches!(
            e,
            NormalizedEvent::ToolActivity {
                item_id,
                tool_name,
                status: ToolActivityStatus::Completed,
                paths_written,
                ..
            } if item_id == "tc-edit-1" && tool_name == "Write src/out.rs" && !paths_written.is_empty()
        )),
        "completed tc-edit-1 must inherit kind/title for paths_written: {evs_meta:?}"
    );

    // 2. `session/resume` retries `held_by_other_process` (T-3b): succeeds within 60 retries,
    //    and fails with preserved `native_code = Some("held_by_other_process")` after exhaustion.
    let retry_ok_log = dir.path().join("resume-retry-ok.jsonl");
    let retry_ok_bin = dir.make_wrapper(
        "grok-resume-ok.sh",
        &[
            ("FAKE_GROK_LOG", &retry_ok_log.to_string_lossy()),
            ("FAKE_GROK_RESUME_HELD_COUNT", "2"),
        ],
    );
    let resumed_ok = GrokAcpDriver::with_binary(retry_ok_bin)
        .with_resume_retry_backoff(Duration::from_millis(5))
        .resume_session(ResumeSpec {
            provider_session_id: "grok-sess-retry".to_owned(),
            workspace: dir.path().to_path_buf(),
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
        .expect("resume_session should succeed after 2 held_by_other_process replies");
    assert_eq!(resumed_ok.provider_session_id(), "grok-sess-retry");
    resumed_ok.close().await.expect("close resumed_ok");
    let resume_attempts = read_wire_log(&retry_ok_log)
        .into_iter()
        .filter(|r| r["event"] == "stdin" && r["msg"]["method"] == "session/resume")
        .count();
    assert_eq!(resume_attempts, 3, "expected 2 held retries + 1 success");

    let retry_fail_log = dir.path().join("resume-retry-fail.jsonl");
    let retry_fail_bin = dir.make_wrapper(
        "grok-resume-fail.sh",
        &[
            ("FAKE_GROK_LOG", &retry_fail_log.to_string_lossy()),
            ("FAKE_GROK_RESUME_HELD_COUNT", "61"),
        ],
    );
    let held_err = GrokAcpDriver::with_binary(retry_fail_bin)
        .with_resume_retry_backoff(Duration::from_millis(5))
        .resume_session(ResumeSpec {
            provider_session_id: "grok-sess-exhaust".to_owned(),
            workspace: dir.path().to_path_buf(),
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
        .expect("exhausted held_by_other_process must fail");
    assert_eq!(held_err.native_code(), Some("held_by_other_process"));
    let exhaust_attempts = read_wire_log(&retry_fail_log)
        .into_iter()
        .filter(|r| r["event"] == "stdin" && r["msg"]["method"] == "session/resume")
        .count();
    assert_eq!(
        exhaust_attempts, 61,
        "expected 1 initial attempt + 60 held_by_other_process retries"
    );

    // 3. `AQUARIUM_CONTEXT` propagates into `mcpServers[].env` on `session/new` and `session/resume`,
    //    while preserving an explicit per-server `AQUARIUM_CONTEXT` override (T-3c).
    let mcp_log = dir.path().join("mcp-ctx.jsonl");
    let mcp_bin = dir.make_wrapper(
        "grok-mcp-ctx.sh",
        &[("FAKE_GROK_LOG", &mcp_log.to_string_lossy())],
    );
    let drv_mcp = GrokAcpDriver::with_binary(mcp_bin);
    let session_ctx = r#"{"v":1,"refs":["aq:dolgorae:session:sess-t3"]}"#;
    let override_ctx = r#"{"v":1,"refs":["aq:dolgorae:session:explicit-override"]}"#;
    let mut custom_env = BTreeMap::new();
    custom_env.insert(AQUARIUM_CONTEXT_ENV.to_owned(), override_ctx.to_owned());
    let mcps = vec![
        McpServerInjection {
            name: "inherit_mcp".to_owned(),
            command: fake_grok_bin(),
            args: vec!["--mcp-stub".to_owned()],
            env: BTreeMap::new(),
        },
        McpServerInjection {
            name: "override_mcp".to_owned(),
            command: fake_grok_bin(),
            args: vec!["--mcp-stub".to_owned()],
            env: custom_env,
        },
    ];
    let mut new_spec = base_spec(
        dir.path().to_path_buf(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    new_spec
        .env
        .insert(AQUARIUM_CONTEXT_ENV.to_owned(), session_ctx.to_owned());
    new_spec.mcp_servers = mcps.clone();
    let s_new = drv_mcp
        .start_session(new_spec)
        .await
        .expect("start mcp ctx");
    let sid = s_new.provider_session_id().to_owned();
    s_new.close().await.expect("close s_new");

    let mut res_env = BTreeMap::new();
    res_env.insert(AQUARIUM_CONTEXT_ENV.to_owned(), session_ctx.to_owned());
    let s_res = drv_mcp
        .resume_session(ResumeSpec {
            provider_session_id: sid.clone(),
            workspace: dir.path().to_path_buf(),
            role_instructions: None,
            model: None,
            effort: None,
            access: AccessMode::WorkspaceWrite,
            approval_policy: ApprovalPolicy::AutoDeny,
            output_schema: None,
            mcp_servers: mcps,
            env: res_env,
            constraints: SessionConstraints::default(),
        })
        .await
        .expect("resume mcp ctx");
    s_res.close().await.expect("close s_res");

    let mcp_recs = read_wire_log(&mcp_log);
    for method in ["session/new", "session/resume"] {
        let call = mcp_recs
            .iter()
            .find(|r| r["event"] == "stdin" && r["msg"]["method"] == method)
            .unwrap_or_else(|| panic!("missing {method} wire record"));
        if method == "session/resume" {
            assert_eq!(call["msg"]["params"]["sessionId"], json!(sid));
        }
        let servers = call["msg"]["params"]["mcpServers"]
            .as_array()
            .expect("mcpServers array");
        let env_val = |srv: &str| {
            servers
                .iter()
                .find(|s| s["name"] == srv)
                .and_then(|s| s["env"].as_array())
                .and_then(|arr| arr.iter().find(|e| e["name"] == AQUARIUM_CONTEXT_ENV))
                .and_then(|e| e["value"].as_str())
                .map(str::to_owned)
        };
        assert_eq!(env_val("inherit_mcp").as_deref(), Some(session_ctx));
        assert_eq!(env_val("override_mcp").as_deref(), Some(override_ctx));
    }
}

#[tokio::test]
async fn enforcement_paths_readonly_mode_tool_surface_switch_mode_pending_interrupt_and_read_roots_symlinks()
 {
    let dir = TempDirGuard::new("t2-enforce");
    let ro = TempDirGuard::new("t2-ro");

    // 1. ReadOnly calls `session/set_mode` ("ask") and denies `switch_mode` permission requests.
    let ro_log = dir.path().join("ro-mode.jsonl");
    let ro_bin = dir.make_wrapper(
        "grok-ro-mode.sh",
        &[("FAKE_GROK_LOG", &ro_log.to_string_lossy())],
    );
    let mut s_ro = GrokAcpDriver::with_binary(ro_bin)
        .start_session(base_spec(
            dir.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoApproveScoped,
        ))
        .await
        .expect("start ReadOnly");
    let mut rx_ro = s_ro.take_events().expect("take_events");
    s_ro.send_turn(plain_turn("switch_mode_probe"))
        .await
        .expect("send switch_mode_probe");
    let _ = drain_turn(&mut rx_ro).await;
    s_ro.close().await.expect("close ReadOnly");
    let ro_recs = read_wire_log(&ro_log);
    let set_mode = ro_recs
        .iter()
        .find(|r| r["event"] == "stdin" && r["msg"]["method"] == "session/set_mode")
        .expect("ReadOnly must call session/set_mode");
    assert_eq!(set_mode["msg"]["params"]["modeId"], json!("ask"));
    let sw_opt = ro_recs
        .iter()
        .find(|r| r["event"] == "perm_reply" && r["tag"] == "switch_mode")
        .and_then(|r| r.pointer("/resp/result/outcome/optionId"))
        .and_then(Value::as_str);
    assert_eq!(sw_opt, Some("reject-once"));

    // 2. ReadOnly fails closed (`Unsupported`) when agent omits advertised modes.
    let no_modes_bin = dir.make_wrapper("grok-no-modes.sh", &[("FAKE_GROK_OMIT_MODES", "1")]);
    let err_nm = GrokAcpDriver::with_binary(no_modes_bin)
        .start_session(base_spec(
            dir.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .err()
        .expect("ReadOnly without modes must fail");
    assert!(
        matches!(err_nm, DriverError::Unsupported(_)),
        "got {err_nm:?}"
    );

    // 3. Optional `tool_surface` still denies disallowed tools at prompt time:
    //    `None` denies exec/edit/read; `WorkspaceFiles` denies exec while allowing workspace edit.
    for (group, exp_exec, exp_edit) in [
        (NativeToolGroup::None, "reject-once", "reject-once"),
        (NativeToolGroup::WorkspaceFiles, "reject-once", "allow-once"),
    ] {
        let ts_log = dir.path().join(format!("ts-{group:?}.jsonl"));
        let ts_bin = dir.make_wrapper(
            &format!("grok-ts-{group:?}.sh"),
            &[("FAKE_GROK_LOG", &ts_log.to_string_lossy())],
        );
        let mut ts_spec = base_spec(
            dir.path().to_path_buf(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::AutoApproveScoped,
        );
        ts_spec.constraints.tool_surface = Some(Constraint::optional(ToolSurfaceConstraint {
            native_tools: group,
            allowed_mcp_servers: Vec::new(),
        }));
        let mut s_ts = GrokAcpDriver::with_binary(ts_bin)
            .start_session(ts_spec)
            .await
            .expect("start optional tool_surface");
        let mut rx_ts = s_ts.take_events().expect("take_events");
        s_ts.send_turn(plain_turn("tool_surface_probe"))
            .await
            .expect("send tool_surface_probe");
        let _ = drain_turn(&mut rx_ts).await;
        s_ts.close().await.expect("close ts");
        let recs = read_wire_log(&ts_log);
        let opt_for = |tag: &str| {
            recs.iter()
                .find(|r| r["event"] == "perm_reply" && r["tag"] == tag)
                .and_then(|r| r.pointer("/resp/result/outcome/optionId"))
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned()
        };
        assert_eq!(opt_for("exec"), exp_exec, "group={group:?} exec");
        assert_eq!(opt_for("edit"), exp_edit, "group={group:?} edit");
    }

    // 4. `interrupt_turn` while a permission request is pending cancels the interaction
    //    and rejects late `answer_interaction`.
    let mut s_int = GrokAcpDriver::with_binary(fake_grok_bin())
        .start_session(base_spec(
            dir.path().to_path_buf(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::Interactive,
        ))
        .await
        .expect("start interactive");
    let mut rx_int = s_int.take_events().expect("take_events");
    let ack_int = s_int
        .send_turn(plain_turn("approval_all"))
        .await
        .expect("send approval_all");
    let pending_iid = loop {
        let ev = tokio::time::timeout(Duration::from_secs(5), rx_int.recv())
            .await
            .expect("wait interaction")
            .expect("stream open");
        if let NormalizedEvent::InteractionRequested { request } = ev {
            break request.interaction_id;
        }
    };
    // Stale/mismatched turn id while a turn is active fails with `InvalidConfig`
    // without cancelling the active turn.
    let stale_int = s_int
        .interrupt_turn("stale-turn-id")
        .await
        .expect_err("stale turn id interrupt must fail while turn is active");
    assert!(matches!(stale_int, DriverError::InvalidConfig(_)));
    s_int
        .interrupt_turn(&ack_int.turn_id)
        .await
        .expect("interrupt pending permission");
    let rest_evs = drain_turn(&mut rx_int).await;
    assert!(rest_evs.iter().any(|e| matches!(
        e,
        NormalizedEvent::InteractionResolved {
            interaction_id,
            decision_id: None,
            ..
        } if interaction_id == &pending_iid
    )));
    assert!(rest_evs.iter().any(|e| matches!(
        e,
        NormalizedEvent::TurnCompleted {
            turn_id,
            status: TurnTerminalStatus::Interrupted,
            ..
        } if turn_id == &ack_int.turn_id
    )));
    let late_err = s_int
        .answer_interaction(InteractionAnswer {
            interaction_id: pending_iid,
            decision_id: "allow_once".to_owned(),
            answers: BTreeMap::new(),
            payload: None,
        })
        .await
        .expect_err("late answer_interaction must fail");
    assert_eq!(late_err.kind(), DriverErrorKind::InvalidConfig);
    s_int.close().await.expect("close s_int");

    // 5. Invalid relative `read_roots` fails with `InvalidConfig` pre-spawn; symlink & `..`
    //    writes targeting `read_roots` are hard-denied even under `Interactive`.
    let bad_rr_log = dir.path().join("bad-rr.jsonl");
    let bad_rr_bin = dir.make_wrapper(
        "grok-bad-rr.sh",
        &[("FAKE_GROK_LOG", &bad_rr_log.to_string_lossy())],
    );
    let mut bad_rr = base_spec(
        dir.path().to_path_buf(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::Interactive,
    );
    bad_rr.constraints.read_roots = Some(Constraint::optional(vec!["relative/root".to_owned()]));
    let bad_rr_err = GrokAcpDriver::with_binary(bad_rr_bin)
        .start_session(bad_rr)
        .await
        .err()
        .expect("relative read_roots must fail pre-spawn");
    assert!(matches!(bad_rr_err, DriverError::InvalidConfig(_)));
    assert!(
        !bad_rr_log.exists(),
        "invalid read_roots must fail before spawning grok agent stdio"
    );

    let sym_link = dir.path().join("ro_symlink");
    std::os::unix::fs::symlink(ro.path(), &sym_link).expect("create symlink to read_root");
    let dotdot_target = ro.path().join("sub").join("..").join("escape_write.txt");
    let extra_paths = format!(
        "{},{}",
        sym_link.join("via_symlink.txt").display(),
        dotdot_target.display()
    );
    let rr_log = dir.path().join("rr-sym.jsonl");
    let rr_bin = dir.make_wrapper(
        "grok-rr-sym.sh",
        &[
            ("FAKE_GROK_LOG", &rr_log.to_string_lossy()),
            ("FAKE_GROK_READ_ROOT_TARGET", &ro.path().to_string_lossy()),
            ("FAKE_GROK_EXTRA_EDIT_PATHS", &extra_paths),
        ],
    );
    let mut rr_spec = base_spec(
        dir.path().to_path_buf(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::Interactive,
    );
    rr_spec.constraints.read_roots = Some(Constraint::optional(vec![
        ro.path().to_string_lossy().into_owned(),
    ]));
    let mut s_rr = GrokAcpDriver::with_binary(rr_bin)
        .start_session(rr_spec)
        .await
        .expect("start Interactive read_roots");
    let mut rx_rr = s_rr.take_events().expect("take_events");
    s_rr.send_turn(plain_turn("read_roots_access"))
        .await
        .expect("send read_roots_access");
    // Answer interactive prompts for non-hard-denied items (`read_ro`, `edit_ws`).
    loop {
        let ev = tokio::time::timeout(Duration::from_secs(5), rx_rr.recv())
            .await
            .expect("rr event timeout")
            .expect("stream open");
        match ev {
            NormalizedEvent::InteractionRequested { request } => {
                // Only non-hard-denied requests reach Interactive caller (`read_ro`, `edit_ws`).
                if !matches!(
                    &request.kind,
                    InteractionKind::FileChangeApproval { changes, .. }
                        if changes.iter().any(|c| c.path.contains("ro-root") || c.path.contains("ro_symlink"))
                ) {
                    let _ = s_rr
                        .answer_interaction(InteractionAnswer {
                            interaction_id: request.interaction_id,
                            decision_id: "allow_once".to_owned(),
                            answers: BTreeMap::new(),
                            payload: None,
                        })
                        .await;
                }
            }
            NormalizedEvent::TurnCompleted { .. } => break,
            _ => {}
        }
    }
    s_rr.close().await.expect("close s_rr");
    let rr_recs = read_wire_log(&rr_log);
    for tag in ["edit_ro", "edit_extra_0", "edit_extra_1"] {
        let opt = rr_recs
            .iter()
            .find(|r| r["event"] == "perm_reply" && r["tag"] == tag)
            .and_then(|r| r.pointer("/resp/result/outcome/optionId"))
            .and_then(Value::as_str);
        assert_eq!(opt, Some("reject-once"), "tag={tag} must be hard-denied");
    }
}

#[tokio::test]
async fn effort_lifecycle_unadvertised_resume_post_start_error_and_auth_states() {
    let dir = TempDirGuard::new("t5-lifecycle");

    // 1. Baseline effort restored on subsequent turn omitting `effort`, invalid per-turn effort
    //    degrades to `effort_applied == Some(false)` while succeeding, and `post_start_error`
    //    emits `Error(RateLimit)` + `TurnCompleted(Failed)`.
    let mut spec = base_spec(
        dir.path().to_path_buf(),
        AccessMode::ReadOnly,
        ApprovalPolicy::AutoDeny,
    );
    spec.effort = Some("low".to_owned());
    let mut s = GrokAcpDriver::with_binary(fake_grok_bin())
        .start_session(spec)
        .await
        .expect("start effort session");
    let mut rx = s.take_events().expect("take_events");

    let ack_hi = s
        .send_turn(TurnInput {
            text: "report_effort".to_owned(),
            effort: Some("high".to_owned()),
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("turn high");
    assert_eq!(ack_hi.effort_applied, Some(true));
    let evs_hi = drain_turn(&mut rx).await;
    assert!(evs_hi.iter().any(|e| matches!(
        e,
        NormalizedEvent::AssistantMessage { text, .. } if text == "EFFORT=high"
    )));

    // Omitting effort restores session baseline ("low") on the wire!
    let ack_rest = s
        .send_turn(plain_turn("report_effort"))
        .await
        .expect("turn restore baseline");
    assert_eq!(ack_rest.effort_applied, None);
    let evs_rest = drain_turn(&mut rx).await;
    assert!(evs_rest.iter().any(|e| matches!(
        e,
        NormalizedEvent::AssistantMessage { text, .. } if text == "EFFORT=low"
    )));

    // Invalid per-turn effort degrades cleanly to `effort_applied == Some(false)`.
    let ack_bad = s
        .send_turn(TurnInput {
            text: "simple_ok".to_owned(),
            effort: Some("bogus_effort".to_owned()),
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("invalid per-turn effort degrades");
    assert_eq!(ack_bad.effort_applied, Some(false));
    let evs_bad = drain_turn(&mut rx).await;
    assert!(evs_bad.iter().any(|e| matches!(
        e,
        NormalizedEvent::TurnCompleted {
            status: TurnTerminalStatus::Completed,
            ..
        }
    )));

    // Post-start prompt RPC error emits classified `Error(RateLimit)` + `TurnCompleted(Failed)`.
    let ack_err = s
        .send_turn(plain_turn("post_start_error"))
        .await
        .expect("post_start_error accepted after thought chunk");
    let evs_err = drain_turn(&mut rx).await;
    assert!(evs_err.iter().any(|e| matches!(
        e,
        NormalizedEvent::Error {
            error_kind: DriverErrorKind::RateLimit,
            native_code: Some(c),
            ..
        } if c == "rate_limit_exceeded"
    )));
    assert!(evs_err.iter().any(|e| matches!(
        e,
        NormalizedEvent::TurnCompleted {
            turn_id,
            status: TurnTerminalStatus::Failed,
            ..
        } if turn_id == &ack_err.turn_id
    )));
    s.close().await.expect("close s");

    // 2. Invalid session-level `spec.effort` fails closed (`InvalidConfig`).
    let mut bad_sess_eff = base_spec(
        dir.path().to_path_buf(),
        AccessMode::ReadOnly,
        ApprovalPolicy::AutoDeny,
    );
    bad_sess_eff.effort = Some("bogus_session_effort".to_owned());
    let err_eff = GrokAcpDriver::with_binary(fake_grok_bin())
        .start_session(bad_sess_eff)
        .await
        .err()
        .expect("invalid session effort must fail closed");
    assert!(matches!(err_eff, DriverError::InvalidConfig(_)));

    // 3. Agent omitting `reasoning_effort` reports `effort_scope == Unsupported` & `default_effort == None`.
    let no_eff_bin = dir.make_wrapper("grok-no-eff.sh", &[("FAKE_GROK_OMIT_EFFORT", "1")]);
    let s_ne = GrokAcpDriver::with_binary(no_eff_bin)
        .start_session(base_spec(
            dir.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .expect("start no-effort");
    let sc = s_ne.session_capabilities();
    assert_eq!(sc.effort_scope, SettingScope::Unsupported);
    assert_eq!(sc.default_effort, None);
    s_ne.close().await.expect("close s_ne");

    // 4. Unadvertised `resume` reports `session_capabilities().resume == Some(false)` on start
    //    and refuses `resume_session` with `DriverError::Unsupported`.
    let no_res_bin = dir.make_wrapper("grok-no-res.sh", &[("FAKE_GROK_RESUME", "0")]);
    let s_no_res = GrokAcpDriver::with_binary(no_res_bin.clone())
        .start_session(base_spec(
            dir.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .expect("start with unadvertised resume");
    assert_eq!(s_no_res.session_capabilities().resume, Some(false));
    s_no_res.close().await.expect("close s_no_res");

    let res_err = GrokAcpDriver::with_binary(no_res_bin)
        .resume_session(ResumeSpec {
            provider_session_id: "grok-sess-1".to_owned(),
            workspace: dir.path().to_path_buf(),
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
        .expect("unadvertised resume must fail");
    assert!(matches!(res_err, DriverError::Unsupported(_)));

    // 4b. `-32601` unimplemented `session/set_config_option` degrades per-turn effort cleanly.
    let unimpl_eff_bin = dir.make_wrapper(
        "grok-unimpl-eff.sh",
        &[("FAKE_GROK_EFFORT_UNIMPLEMENTED", "1")],
    );
    let mut s_ue = GrokAcpDriver::with_binary(unimpl_eff_bin)
        .start_session(base_spec(
            dir.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .expect("start unimpl effort");
    let mut rx_ue = s_ue.take_events().expect("take_events");
    let ack_ue = s_ue
        .send_turn(TurnInput {
            text: "plain hello".to_owned(),
            effort: Some("high".to_owned()),
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("per-turn -32601 effort must degrade, not fail");
    assert_eq!(ack_ue.effort_applied, Some(false));
    let evs_ue = drain_turn(&mut rx_ue).await;
    assert!(evs_ue.iter().any(|e| matches!(
        e,
        NormalizedEvent::TurnCompleted {
            status: TurnTerminalStatus::Completed,
            ..
        }
    )));
    s_ue.close().await.expect("close s_ue");

    // 5. `login_required` reports `LoginRequired`; `unknown` still starts cleanly with `Unknown`.
    let lr_bin = dir.make_wrapper("grok-lr.sh", &[("FAKE_GROK_AUTH_MODE", "login_required")]);
    let s_lr = GrokAcpDriver::with_binary(lr_bin)
        .start_session(base_spec(
            dir.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .expect("login_required reports mode");
    assert_eq!(
        s_lr.effective_settings().auth_mode,
        EffectiveAuthMode::provider_reported(AuthMode::LoginRequired)
    );
    s_lr.close().await.expect("close s_lr");

    let unk_bin = dir.make_wrapper("grok-unk.sh", &[("FAKE_GROK_AUTH_MODE", "unknown")]);
    let s_unk = GrokAcpDriver::with_binary(unk_bin)
        .start_session(base_spec(
            dir.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .expect("unknown auth still starts session");
    assert_eq!(
        s_unk.effective_settings().auth_mode.value,
        AuthMode::Unknown
    );
    s_unk.close().await.expect("close s_unk");
}

#[tokio::test]
async fn auth_failure_modes_and_strict_fake_argv_validation() {
    let dir = TempDirGuard::new("auth-argv");

    // 1. `FAKE_GROK_AUTH_MODE=usage_billed` -> classified Auth error pre-spawn (zero ACP argv records).
    let ub_log = dir.path().join("ub-auth.jsonl");
    let ub_bin = dir.make_wrapper(
        "grok-ub.sh",
        &[
            ("FAKE_GROK_AUTH_MODE", "usage_billed"),
            ("FAKE_GROK_LOG", &ub_log.to_string_lossy()),
        ],
    );
    let err = GrokAcpDriver::with_binary(ub_bin)
        .start_session(base_spec(
            dir.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .err()
        .expect("usage_billed must fail");
    assert_eq!(err.kind(), DriverErrorKind::Auth);
    assert!(
        !ub_log.exists(),
        "usage_billed auth check must reject before spawning grok agent stdio"
    );

    // 2. Unauthenticated `session/new` (-32000: Authentication required) -> DriverErrorKind::Auth.
    let unauth_bin = dir.make_wrapper(
        "grok-unauth.sh",
        &[
            ("FAKE_GROK_AUTH_MODE", "unknown"),
            ("FAKE_GROK_AUTH_FAIL_SESSION", "1"),
        ],
    );
    let err2 = GrokAcpDriver::with_binary(unauth_bin)
        .start_session(base_spec(
            dir.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .err()
        .expect("unauthenticated session/new must fail");
    assert_eq!(err2.kind(), DriverErrorKind::Auth);

    // 3. Strict fake argv rejects unexpected flags like `--tools` or `--sandbox`.
    let out = StdCommand::new("python3")
        .arg(fake_grok_bin())
        .args(["--tools", "read", "agent", "--no-leader", "stdio"])
        .output()
        .expect("run fake_grok_acp.py with bad argv");
    assert_eq!(out.status.code(), Some(2));
}

#[tokio::test]
async fn first_turn_preamble_sends_role_and_schema_once_on_wire() {
    let dir = TempDirGuard::new("preamble-wire");
    let log = dir.path().join("preamble.jsonl");
    let bin = dir.make_wrapper("grok-pre.sh", &[("FAKE_GROK_LOG", &log.to_string_lossy())]);

    let mut spec = base_spec(
        dir.path().to_path_buf(),
        AccessMode::ReadOnly,
        ApprovalPolicy::AutoDeny,
    );
    spec.role_instructions = Some("Act as strict JSON reviewer.".to_owned());
    spec.output_schema = Some(json!({
        "type": "object",
        "properties": { "ok": { "type": "boolean" } },
        "required": ["ok"]
    }));

    let mut s = GrokAcpDriver::with_binary(bin)
        .start_session(spec)
        .await
        .expect("start_session");
    let mut rx = s.take_events().expect("take_events");

    s.send_turn(plain_turn("first prompt body"))
        .await
        .expect("send turn 1");
    let _ = drain_turn(&mut rx).await;

    s.send_turn(plain_turn("second prompt body"))
        .await
        .expect("send turn 2");
    let _ = drain_turn(&mut rx).await;

    s.close().await.expect("close");

    let wire = read_wire_log(&log);
    let prompts: Vec<&str> = wire
        .iter()
        .filter(|rec| {
            rec["event"] == "stdin" && rec["msg"]["method"].as_str() == Some("session/prompt")
        })
        .filter_map(|rec| rec["msg"]["params"]["prompt"][0]["text"].as_str())
        .collect();
    assert_eq!(prompts.len(), 2, "expected 2 session/prompt frames");
    assert!(
        prompts[0].starts_with("Act as strict JSON reviewer."),
        "turn 1 must start with role_instructions; got: {}",
        prompts[0]
    );
    assert!(
        prompts[0].contains("\"required\"") && prompts[0].contains("\"ok\""),
        "turn 1 must include serialized output_schema guidance; got: {}",
        prompts[0]
    );
    assert!(
        prompts[0].ends_with("first prompt body"),
        "turn 1 must end with user turn input; got: {}",
        prompts[0]
    );
    assert_eq!(
        prompts[1], "second prompt body",
        "turn 2 must not repeat the first-turn preamble"
    );
}

fn make_env_dump_wrapper(dir: &Path, name: &str, dump_path: &Path) -> PathBuf {
    let wrapper = dir.join(name);
    let script = format!(
        r#"#!/usr/bin/env python3
import json, os, sys

dump_path = {path:?}
keys = [
    "ANTHROPIC_API_KEY",
    "CLAUDE_API_KEY",
    "OPENAI_API_KEY",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "XAI_API_KEY",
    "CURSOR_API_KEY",
    "NODE_OPTIONS",
    "VERCEL_OIDC_TOKEN",
    "AI_GATEWAY_API_KEY",
    "AQUARIUM_CONTEXT",
    "DOLGORAE_ACTOR_TOKEN",
    "DOLGORAE_LEAK",
    "DG_PRESERVED_SENTINEL",
]
record = {{"args": sys.argv[1:]}}
for k in keys:
    record[k] = os.environ.get(k)
record["has_path"] = bool(os.environ.get("PATH"))
with open(dump_path, "a", encoding="utf-8") as fh:
    fh.write(json.dumps(record) + "\n")

os.environ["FAKE_GROK_RESUME"] = "1"
os.environ["FAKE_GROK_CLOSE"] = "1"
os.execvp("python3", ["python3", {fake_bin:?}, *sys.argv[1:]])
"#,
        path = dump_path.to_string_lossy(),
        fake_bin = fake_grok_bin().to_string_lossy(),
    );
    fs::write(&wrapper, script).expect("write wrapper");
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o755)).expect("chmod wrapper");
    wrapper
}

const GROK_DENIED_ENV_VARS: [&str; 2] = ["XAI_API_KEY", "CURSOR_API_KEY"];
const GROK_PRESERVED_FOREIGN_ENV_VARS: [&str; 8] = [
    "OPENAI_API_KEY",
    "ANTHROPIC_API_KEY",
    "CLAUDE_API_KEY",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "NODE_OPTIONS",
    "VERCEL_OIDC_TOKEN",
    "AI_GATEWAY_API_KEY",
];

#[tokio::test]
async fn strips_grok_keys_preserves_foreign_vars_and_enforces_aquarium_context_across_probe_auth_start_and_resume()
 {
    if std::env::var("DG_GROK_CONSTRAINTS_ENV_SEEDED").as_deref() != Ok("1") {
        let dir = TempDirGuard::new("api-key-strip");
        let dump_file = dir.path().join("env_records.jsonl");
        let ran_file = dir.path().join("child_ran");
        let exe = std::env::current_exe().expect("current_exe");
        let mut cmd = StdCommand::new(exe);
        cmd.env("DG_GROK_CONSTRAINTS_ENV_SEEDED", "1")
            .env("DG_GROK_CONSTRAINTS_ENV_DUMP", &dump_file)
            .env("DG_GROK_CONSTRAINTS_RAN_MARKER", &ran_file)
            .env("DG_PRESERVED_SENTINEL", "keep-oauth-env")
            .env(
                "AQUARIUM_CONTEXT",
                r#"{"v":1,"refs":["aq:daemon:poison:inherited"]}"#,
            )
            .env("DOLGORAE_ACTOR_TOKEN", "poison-actor-token");
        for key in GROK_DENIED_ENV_VARS {
            cmd.env(key, format!("sk-poison-{key}"));
        }
        for key in GROK_PRESERVED_FOREIGN_ENV_VARS {
            cmd.env(key, format!("keep-{key}"));
        }
        cmd.args([
            "--exact",
            "strips_grok_keys_preserves_foreign_vars_and_enforces_aquarium_context_across_probe_auth_start_and_resume",
            "--nocapture",
        ]);
        let status = cmd.status().expect("spawn seeded child test");
        assert!(status.success(), "seeded child test failed");
        assert!(
            ran_file.exists(),
            "seeded --exact child filter matched zero tests"
        );
        let dumped = fs::read_to_string(&dump_file).expect("read child dump_file");
        assert_eq!(dumped.lines().count(), 13, "expected 13 spawn dump lines");
        return;
    }

    for key in GROK_DENIED_ENV_VARS {
        assert!(std::env::var(key).is_ok(), "parent must have {key}");
    }
    for key in GROK_PRESERVED_FOREIGN_ENV_VARS {
        assert!(std::env::var(key).is_ok(), "parent must have {key}");
    }
    assert!(std::env::var("AQUARIUM_CONTEXT").is_ok());
    assert!(std::env::var("DOLGORAE_ACTOR_TOKEN").is_ok());

    let dump_file = PathBuf::from(std::env::var("DG_GROK_CONSTRAINTS_ENV_DUMP").unwrap());
    let ran_file = PathBuf::from(std::env::var("DG_GROK_CONSTRAINTS_RAN_MARKER").unwrap());
    fs::write(&ran_file, "ok").expect("write child ran marker");
    let dir = TempDirGuard::new("ws");
    let wrapper = make_env_dump_wrapper(dir.path(), "inspect-grok-env.py", &dump_file);
    let driver = GrokAcpDriver::with_binary(wrapper);

    // 1. probe() -> 1 spawn (`--version`)
    let caps = driver.probe().await.expect("probe");
    assert!(caps.available);

    // 2. start_session() with explicit AQUARIUM_CONTEXT + attempted Grok-key & DOLGORAE_* injection
    let start_ctx =
        r#"{"v":1,"refs":["aq:dolgorae:session:sess-145","aq:dolgorae:root-session:sess-145"]}"#;
    let mut start_spec = base_spec(
        dir.path().to_path_buf(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::Interactive,
    );
    start_spec
        .env
        .insert("AQUARIUM_CONTEXT".to_owned(), start_ctx.to_owned());
    start_spec
        .env
        .insert("DOLGORAE_LEAK".to_owned(), "blocked".to_owned());
    for key in GROK_DENIED_ENV_VARS {
        start_spec
            .env
            .insert(key.to_owned(), format!("sk-spec-{key}"));
    }
    let s1 = driver.start_session(start_spec).await.expect("start s1");
    let sid = s1.provider_session_id().to_owned();
    s1.close().await.expect("close s1");

    // 3. start_session() with empty env
    let s2 = driver
        .start_session(base_spec(
            dir.path().to_path_buf(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::Interactive,
        ))
        .await
        .expect("start s2");
    s2.close().await.expect("close s2");

    // 4. resume_session() with explicit AQUARIUM_CONTEXT
    let resume_ctx = r#"{"v":1,"refs":["aq:dolgorae:session:sess-145","aq:podway:task:t-145"]}"#;
    let mut resume_env = BTreeMap::new();
    resume_env.insert("AQUARIUM_CONTEXT".to_owned(), resume_ctx.to_owned());
    resume_env.insert("DOLGORAE_LEAK".to_owned(), "blocked".to_owned());
    for key in GROK_DENIED_ENV_VARS {
        resume_env.insert(key.to_owned(), format!("sk-resume-{key}"));
    }
    let s3 = driver
        .resume_session(ResumeSpec {
            provider_session_id: sid.clone(),
            workspace: dir.path().to_path_buf(),
            role_instructions: None,
            model: None,
            effort: None,
            access: AccessMode::WorkspaceWrite,
            approval_policy: ApprovalPolicy::Interactive,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: resume_env,
            constraints: Default::default(),
        })
        .await
        .expect("resume s3");
    s3.close().await.expect("close s3");

    // 5. resume_session() with empty env
    let s4 = driver
        .resume_session(ResumeSpec {
            provider_session_id: sid,
            workspace: dir.path().to_path_buf(),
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
        .expect("resume s4");
    s4.close().await.expect("close s4");

    let records: Vec<Value> = fs::read_to_string(&dump_file)
        .expect("read env records")
        .lines()
        .map(|l| serde_json::from_str(l).expect("valid json"))
        .collect();
    assert_eq!(records.len(), 13, "expected 13 spawns: {records:?}");

    for (idx, rec) in records.iter().enumerate() {
        for key in GROK_DENIED_ENV_VARS {
            assert!(
                rec[key].is_null(),
                "spawn #{idx} leaked {key}: {}",
                rec[key]
            );
        }
        for key in GROK_PRESERVED_FOREIGN_ENV_VARS {
            assert_eq!(
                rec[key],
                format!("keep-{key}"),
                "spawn #{idx} must preserve {key}"
            );
        }
        assert!(
            rec["DOLGORAE_ACTOR_TOKEN"].is_null(),
            "spawn #{idx} leaked DOLGORAE_ACTOR_TOKEN"
        );
        assert!(
            rec["DOLGORAE_LEAK"].is_null(),
            "spawn #{idx} leaked DOLGORAE_LEAK"
        );
        assert_eq!(
            rec["DG_PRESERVED_SENTINEL"], "keep-oauth-env",
            "spawn #{idx} must preserve base OS env"
        );
        assert_eq!(rec["has_path"], true, "spawn #{idx} must preserve PATH");
    }

    assert_eq!(records[0]["args"], json!(["--version"]));
    assert!(records[0]["AQUARIUM_CONTEXT"].is_null());

    let acp_args = json!([
        "--permission-mode",
        "default",
        "agent",
        "--no-leader",
        "stdio"
    ]);
    let acp_spawns: Vec<&Value> = records.iter().filter(|r| r["args"] == acp_args).collect();
    assert_eq!(acp_spawns.len(), 4);
    assert_eq!(acp_spawns[0]["AQUARIUM_CONTEXT"], start_ctx);
    assert!(acp_spawns[1]["AQUARIUM_CONTEXT"].is_null());
    assert_eq!(acp_spawns[2]["AQUARIUM_CONTEXT"], resume_ctx);
    assert!(acp_spawns[3]["AQUARIUM_CONTEXT"].is_null());

    // Pre-flight `whoami` / `about` spawns must always strip AQUARIUM_CONTEXT.
    for rec in records.iter().filter(|r| r["args"] != acp_args) {
        assert!(
            rec["AQUARIUM_CONTEXT"].is_null(),
            "auxiliary probe spawn leaked AQUARIUM_CONTEXT: {rec:?}"
        );
    }
}

fn make_grok_wrapper(
    dir: &Path,
    name: &str,
    extra_env: &[(&str, &str)],
    version_override: Option<&str>,
) -> PathBuf {
    let wrapper = dir.join(name);
    let mut env_block = String::new();
    for (k, v) in extra_env {
        env_block.push_str(&format!("os.environ[{k:?}] = {v:?}\n"));
    }
    let version_block = match version_override {
        Some(ver) => format!(
            r#"if len(sys.argv) > 1 and sys.argv[1] == "--version":
    print({ver:?})
    sys.exit(0)
"#
        ),
        None => String::new(),
    };
    let script = format!(
        r#"#!/usr/bin/env python3
import os, sys

{env_block}{version_block}os.execvp("python3", ["python3", {fake_bin:?}, *sys.argv[1:]])
"#,
        fake_bin = fake_grok_bin().to_string_lossy(),
    );
    fs::write(&wrapper, script).expect("write wrapper");
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o755)).expect("chmod wrapper");
    wrapper
}

#[tokio::test]
async fn concurrent_close_sends_session_close_once_and_skips_when_unadvertised() {
    // 1. Advertised: concurrent close() sends session/close exactly once.
    {
        let dir = TempDirGuard::new("close-once");
        let log_file = dir.path().join("concurrent-close.jsonl");
        let wrapper = make_grok_wrapper(
            dir.path(),
            "fake-grok-close-rpc.py",
            &[
                ("FAKE_GROK_SCENARIO", "basic"),
                ("FAKE_GROK_CLOSE", "1"),
                ("FAKE_GROK_LOG", &log_file.to_string_lossy()),
            ],
            None,
        );
        let session = Arc::new(
            GrokAcpDriver::with_binary(wrapper)
                .start_session(base_spec(
                    dir.path().to_path_buf(),
                    AccessMode::WorkspaceWrite,
                    ApprovalPolicy::Interactive,
                ))
                .await
                .expect("start close-rpc"),
        );
        let (p1, p2) = tokio::join!(session.close(), session.close());
        assert_eq!(p1.expect("close 1"), p2.expect("close 2"));
        let close_rpcs = read_wire_log(&log_file)
            .into_iter()
            .filter(|r| r["event"] == "stdin" && r["msg"]["method"] == "session/close")
            .count();
        assert_eq!(
            close_rpcs, 1,
            "concurrent close() must send session/close exactly once"
        );
    }

    // 2. Unadvertised: session/close RPC is sent 0 times.
    {
        let dir = TempDirGuard::new("close-none");
        let log_file = dir.path().join("no-close.jsonl");
        let wrapper = make_grok_wrapper(
            dir.path(),
            "fake-grok-no-close.py",
            &[
                ("FAKE_GROK_SCENARIO", "basic"),
                ("FAKE_GROK_CLOSE", "0"),
                ("FAKE_GROK_LOG", &log_file.to_string_lossy()),
            ],
            None,
        );
        let session = GrokAcpDriver::with_binary(wrapper)
            .start_session(base_spec(
                dir.path().to_path_buf(),
                AccessMode::WorkspaceWrite,
                ApprovalPolicy::Interactive,
            ))
            .await
            .expect("start no-close");
        session.close().await.expect("close");
        let close_rpcs = read_wire_log(&log_file)
            .into_iter()
            .filter(|r| r["event"] == "stdin" && r["msg"]["method"] == "session/close")
            .count();
        assert_eq!(
            close_rpcs, 0,
            "session/close must be skipped when unadvertised"
        );
    }
}

#[tokio::test]
async fn live_handshake_version_wins_over_probe_cache_and_qualified_is_true() {
    let dir = TempDirGuard::new("bin-ver-win");
    let wrapper = make_grok_wrapper(
        dir.path(),
        "fake-grok-id.py",
        &[("FAKE_GROK_SCENARIO", "basic"), ("FAKE_GROK_RESUME", "1")],
        Some("grok 2.0.21-probed (deadbeef) [unified]"),
    );
    let expected_path = fs::canonicalize(&wrapper)
        .expect("canonicalize wrapper")
        .to_string_lossy()
        .into_owned();
    let expected_sha = sha256_file(&wrapper).expect("sha256");

    let driver = GrokAcpDriver::with_binary(wrapper);
    let caps = driver.probe().await.expect("probe");
    assert_eq!(caps.cli_version.as_deref(), Some("2.0.21-probed"));

    let s = driver
        .start_session(base_spec(
            dir.path().to_path_buf(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::Interactive,
        ))
        .await
        .expect("start after probe");
    let val = s
        .effective_settings()
        .driver_binary
        .value
        .expect("driver_binary value");
    assert_eq!(val.path.as_deref(), Some(expected_path.as_str()));
    assert_eq!(val.sha256.as_deref(), Some(expected_sha.as_str()));
    assert_eq!(val.version.as_deref(), Some("2.0.21-fake"));
    assert!(!val.qualified);
    s.close().await.expect("close s");

    let qual_wrapper = make_grok_wrapper(
        dir.path(),
        "fake-grok-qualified.py",
        &[
            ("FAKE_GROK_SCENARIO", "basic"),
            ("FAKE_GROK_VERSION", "2.0.21"),
        ],
        None,
    );
    let qual_driver = GrokAcpDriver::with_binary(qual_wrapper);
    let qcaps = qual_driver.probe().await.expect("probe qualified");
    assert_eq!(qcaps.cli_version.as_deref(), Some("2.0.21"));
    assert_eq!(qcaps.minimum_version.as_deref(), Some("2.0.21"));
    let sq = qual_driver
        .start_session(base_spec(
            dir.path().to_path_buf(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::Interactive,
        ))
        .await
        .expect("start qualified");
    let qval = sq
        .effective_settings()
        .driver_binary
        .value
        .expect("qualified value");
    assert_eq!(qval.version.as_deref(), Some("2.0.21"));
    assert!(qval.qualified);
    sq.close().await.expect("close sq");
}
