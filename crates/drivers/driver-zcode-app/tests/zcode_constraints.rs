//! Session constraints that the shared scenarios do not cover: the private `HOME`, tool lists and
//! directories on every start, refused writes, and the tool count. `src/constraints.rs` checks
//! which constraints hold as a table.

mod support;

use std::fs;
use std::os::unix::fs::symlink;
use std::path::PathBuf;

use dolgorae_spi::{
    AccessMode, AgentDriver, ApprovalPolicy, Constraint, DriverError, DriverErrorKind,
    INTERNAL_MAILBOX_MCP_SERVER, McpServerInjection, NativeToolGroup, NormalizedEvent, SessionSpec,
    SettingEvidence, ToolSurfaceConstraint, TurnTerminalStatus, WriteScope,
};
use serde_json::{Value, json};
use support::{CANARY, FakeInstall, Live, answer_text, resume_spec, session_spec};

fn mailbox() -> Vec<McpServerInjection> {
    vec![McpServerInjection {
        name: INTERNAL_MAILBOX_MCP_SERVER.into(),
        command: "/bin/dolgorae".into(),
        args: vec!["mcp".into()],
        env: Default::default(),
    }]
}

fn end_status(events: &[NormalizedEvent]) -> TurnTerminalStatus {
    match events.last() {
        Some(NormalizedEvent::TurnCompleted { status, .. }) => *status,
        other => panic!("no turn end: {other:?}"),
    }
}

#[tokio::test]
async fn isolated_session_has_a_private_home_and_cannot_be_resumed() {
    let fake = FakeInstall::new();
    fake.store_key("enc:v2:os:stored");
    fake.configure(json!({
        "helper": {"key": CANARY}, "expected_key": CANARY, "record_env": ["HOME"],
    }));
    let driver = fake.driver();
    let mut spec = session_spec(fake.workspace());
    spec.constraints.config_isolation = Some(Constraint::required(true));
    spec.env.insert("HOME".into(), "/nonexistent".into());
    let mut live = Live::start(&driver, spec).await;
    assert_eq!(answer_text(&live.run("simple_ok").await), "ok");

    let home_of = |record: &Value| PathBuf::from(record["env"]["HOME"].as_str().unwrap());
    let starts = fake.records_of("start");
    assert_eq!(starts.len(), 2, "version probe and app-server");
    assert_eq!(home_of(&starts[0]), fake.home());
    assert_eq!(home_of(&fake.records_of("helper")[0]), fake.home());
    let private = home_of(&starts[1]);
    let files = &fake.records_of("provider_files")[0]["directory"];
    assert_eq!(private.parent().unwrap().to_str(), files.as_str());
    let config = fs::read_to_string(private.join(".zcode/cli/config.json")).expect("config");
    assert_eq!(config, r#"{"plugins":{"enabled":false}}"#);
    assert!(!private.join(".zcode/v2").exists(), "the login stays out");

    let isolation = live.session.effective_settings().config_isolation;
    assert_eq!(
        isolation.group_1.evidence,
        SettingEvidence::DolgoraeEnforced
    );
    assert_eq!(isolation.group_2.evidence, SettingEvidence::Unverified);
    assert_eq!(live.session.session_capabilities().resume, Some(false));
    live.close().await;
    assert!(!private.exists(), "kept after close");

    let before = fake.records().len();
    for isolation in [Constraint::required(true), Constraint::optional(true)] {
        let mut spec = resume_spec("session-fake-1", fake.workspace());
        spec.constraints.config_isolation = Some(isolation);
        let err = driver.resume_session(spec).await.err().expect("no resume");
        assert!(matches!(err, DriverError::Unsupported(_)), "{err:?}");
    }
    assert_eq!(fake.records().len(), before, "nothing may start");
}

#[tokio::test]
async fn tool_lists_and_directories_are_sent_on_start_and_resume() {
    let fake = FakeInstall::new();
    let driver = fake.driver();
    let root = fake.home().to_str().unwrap().to_owned();
    for (mcp_servers, evidence) in [
        (Vec::new(), SettingEvidence::DolgoraeEnforced),
        (mailbox(), SettingEvidence::Unverified),
    ] {
        let mut start = session_spec(fake.workspace());
        start.mcp_servers = mcp_servers;
        // Only prompt-free tools remain, so the session without the mailbox gets an allowlist.
        start.constraints.write_scope = Some(Constraint::optional(WriteScope::None));
        start.constraints.tool_surface = Some(Constraint::optional(ToolSurfaceConstraint {
            native_tools: NativeToolGroup::WorkspaceFiles,
            allowed_mcp_servers: Vec::new(),
        }));
        start.constraints.read_roots = Some(Constraint::optional(vec![root.clone()]));
        let mut resume = resume_spec("session-1", fake.workspace());
        resume.mcp_servers = start.mcp_servers.clone();
        resume.constraints = start.constraints.clone();
        for live in [
            Live::start(&driver, start).await,
            Live::resume(&driver, resume).await,
        ] {
            let settings = live.session.effective_settings();
            assert_eq!(settings.tool_surface.evidence, evidence);
            assert_eq!(settings.read_roots.evidence, SettingEvidence::Unverified);
            live.close().await;
        }
    }
    for method in ["session/create", "session/resume"] {
        let [alone, with_mailbox] = &fake.requests(method)[..] else {
            panic!("two sessions");
        };
        assert_eq!(alone["toolAllowlist"], json!(["Glob", "Grep", "Read"]));
        assert!(alone["toolDenylist"].is_null());
        let denied = with_mailbox["toolDenylist"].as_array().expect("denylist");
        assert_eq!(denied.len(), 19);
        assert!(denied.contains(&json!("Write")) && !denied.contains(&json!("Read")));
        assert!(with_mailbox["toolAllowlist"].is_null());
        for params in [alone, with_mailbox] {
            assert_eq!(params["additionalDirectories"], json!([root]));
        }
    }
}

#[tokio::test]
async fn denylist_is_trusted_only_on_the_characterized_version() {
    for (version, is_enforced) in [("0.18.4", true), ("0.18.5", false)] {
        let fake = FakeInstall::new();
        fake.configure(json!({"version": version}));
        let mut spec = session_spec(fake.workspace());
        spec.mcp_servers = mailbox();
        spec.constraints.config_isolation = Some(Constraint::required(true));
        spec.constraints.network_access = Some(Constraint::required(false));
        spec.constraints.write_scope = Some(Constraint::required(WriteScope::WorkspaceOnly));
        match fake.driver().start_session(spec).await {
            Ok(session) => {
                session.close().await.expect("close");
                assert!(is_enforced, "{version}");
            }
            Err(DriverError::Unsupported(_)) => assert!(!is_enforced, "{version}"),
            Err(other) => panic!("{version}: {other:?}"),
        }
    }
}

#[tokio::test]
async fn writes_outside_the_allowed_directories_are_refused_under_every_policy() {
    let fake = FakeInstall::new();
    let workspace = fake.workspace();
    let root = workspace.join("docs");
    fs::create_dir(&root).expect("read root");
    symlink(&root, workspace.join("link")).expect("link to the read root");
    let refused = json!([
        root.join("a.txt"),
        root.join("new/directory/a.txt"),
        workspace.join("link/a.txt"),
        workspace.join("../outside.txt"),
        "relative.txt",
        null,
    ]);
    for policy in [
        ApprovalPolicy::Interactive,
        ApprovalPolicy::AutoApproveScoped,
    ] {
        let mut spec = session_spec(workspace.clone());
        spec.approval_policy = policy;
        spec.constraints.write_scope = Some(Constraint::optional(WriteScope::WorkspaceOnly));
        spec.constraints.read_roots =
            Some(Constraint::optional(vec![root.to_str().unwrap().into()]));
        // With a tool list, ZCode must still ask before it writes.
        spec.constraints.tool_surface = Some(Constraint::optional(ToolSurfaceConstraint {
            native_tools: NativeToolGroup::WorkspaceFiles,
            allowed_mcp_servers: Vec::new(),
        }));
        let mut live = Live::start(&fake.driver(), spec).await;
        let events = live.run(&format!("write_paths {refused}")).await;
        let answers: Value = serde_json::from_str(&answer_text(&events)).expect("answers");
        assert_eq!(answers, json!(vec![false; 6]));

        let inside = format!("write_paths {}", json!([workspace.join("new/a.txt")]));
        let events = if policy == ApprovalPolicy::Interactive {
            let request = live.run_to_request(&inside).await;
            live.decide(&request, "allow_once").await;
            live.until_turn_end().await
        } else {
            live.run(&inside).await
        };
        assert_eq!(answer_text(&events), "[true]");
        live.close().await;
    }
}

#[tokio::test]
async fn turn_with_more_tools_than_the_allowlist_fails() {
    let spec = |fake: &FakeInstall, mcp_servers| {
        let mut spec: SessionSpec = session_spec(fake.workspace());
        spec.access = AccessMode::ReadOnly;
        spec.mcp_servers = mcp_servers;
        spec.constraints.tool_surface = Some(Constraint::optional(ToolSurfaceConstraint {
            native_tools: NativeToolGroup::WorkspaceFiles,
            allowed_mcp_servers: Vec::new(),
        }));
        spec
    };
    let fake = FakeInstall::new();
    let mut live = Live::start(&fake.driver(), spec(&fake, Vec::new())).await;
    let events = live.run("count_tools 0").await;
    assert_eq!(end_status(&events), TurnTerminalStatus::Completed);
    assert!(fake.requests("session/stop").is_empty());
    let events = live.run("count_tools 1").await;
    assert_eq!(end_status(&events), TurnTerminalStatus::Failed);
    assert!(events.iter().any(|event| matches!(
        event,
        NormalizedEvent::Error { error_kind: DriverErrorKind::Protocol, message, .. }
            if message.contains("more tools")
    )));
    assert_eq!(fake.requests("session/stop").len(), 1);
    live.close().await;

    // A denylist gives no number to compare with.
    let fake = FakeInstall::new();
    let mut live = Live::start(&fake.driver(), spec(&fake, mailbox())).await;
    let events = live.run("count_tools 1").await;
    assert_eq!(end_status(&events), TurnTerminalStatus::Completed);
    live.close().await;
}
