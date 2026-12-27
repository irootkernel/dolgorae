//! Session constraints that the shared scenarios do not cover: the private `HOME`, tool lists and
//! directories on every start, refused writes, and the tool count. `src/constraints.rs` checks
//! which constraints hold as a table.

mod support;

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::Command;

use dolgorae_driver_runtime::sha256_file;
use dolgorae_spi::{
    AccessMode, AgentDriver, ApprovalPolicy, Constraint, DriverBinaryIdentity, DriverError,
    DriverErrorKind, INTERNAL_MAILBOX_MCP_SERVER, McpServerInjection, NativeToolGroup,
    NormalizedEvent, SessionSpec, SettingEvidence, ToolSurfaceConstraint, TurnTerminalStatus,
    WriteScope,
};
use driver_zcode_app::{ZcodeAppDriver, ZcodeInstall};
use serde_json::{Value, json};
use support::{CANARY, FakeInstall, Live, answer_text, resume_spec, session_spec, test_file};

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
async fn denylist_is_trusted_on_strict_0_18_patches_from_0_18_4() {
    for (version, is_enforced) in [
        ("0.18.3", false),
        ("0.18.4", true),
        ("0.18.5", true),
        ("0.19.0", false),
        ("0.18.4-fake", false),
        ("0.18.5-beta.1", false),
        ("0.18.5+build.1", false),
    ] {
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

    // A denylist with injected MCP servers gives no exact count to compare with.
    let fake = FakeInstall::new();
    let mut live = Live::start(&fake.driver(), spec(&fake, mailbox())).await;
    let events = live.run("count_tools 1").await;
    assert_eq!(end_status(&events), TurnTerminalStatus::Completed);
    live.close().await;

    // An enforced isolated denylist with no MCP servers applies the secondary toolCount check.
    let fake = FakeInstall::new();
    fake.configure(json!({"version": "0.18.5"}));
    let mut isolated = spec(&fake, Vec::new());
    isolated.access = AccessMode::WorkspaceWrite;
    isolated.constraints.config_isolation = Some(Constraint::required(true));
    let mut live = Live::start(&fake.driver(), isolated).await;
    assert_eq!(
        live.session.effective_settings().tool_surface.evidence,
        SettingEvidence::DolgoraeEnforced
    );
    assert_eq!(
        end_status(&live.run("count_tools 0").await),
        TurnTerminalStatus::Completed
    );
    let excess = live.run("count_tools 1").await;
    assert_eq!(end_status(&excess), TurnTerminalStatus::Failed);
    assert!(excess.iter().any(|event| matches!(
        event,
        NormalizedEvent::Error { error_kind: DriverErrorKind::Protocol, message, .. }
            if message.contains("more tools")
    )));
    assert_eq!(fake.requests("session/stop").len(), 1);
    live.close().await;

    // Non-isolated optional denylist with plugin tool (`mcp__node_repl__js`) stays "unverified"
    // without false turn failure.
    let fake = FakeInstall::new();
    fake.configure(json!({"version": "0.18.5"}));
    let mut optional = spec(&fake, Vec::new());
    optional.access = AccessMode::WorkspaceWrite;
    optional.constraints.tool_surface = Some(Constraint::optional(ToolSurfaceConstraint {
        native_tools: NativeToolGroup::WorkspaceFiles,
        allowed_mcp_servers: Vec::new(),
    }));
    let mut live = Live::start(&fake.driver(), optional).await;
    assert_eq!(
        live.session.effective_settings().tool_surface.evidence,
        SettingEvidence::Unverified
    );
    assert_eq!(
        end_status(&live.run("count_tools 0").await),
        TurnTerminalStatus::Completed
    );
    live.close().await;
}

const SEEDED: &str = "DG_ZCODE_CONSTRAINTS_ENV_SEEDED";
const INHERITED_CONTEXT: &str = r#"{"v":1,"refs":["aq:daemon:poison:inherited"]}"#;

/// Variables that no ZCode process may receive (`ADR-006` Decision 1).
const ZCODE_DENIED: [&str; 9] = [
    "ZCODE_RUNTIME_ENV",
    "ZCODE_BASE_URL",
    "ZAI_OAUTH_ORIGIN",
    "ZAI_PRODUCTION_OAUTH_CLIENT_ID",
    "ZAI_BUSINESS_BASE_URL",
    "ZAI_TEST_BASE_URL",
    "BIGMODEL_API_BASE_URL",
    "BIGMODEL_PRODUCTION_API_BASE_URL",
    "BIGMODEL_TEST_API_BASE_URL",
];
/// Variables that the driver sets itself or must keep away from ZCode, whoever else sets them.
const SEEDED_FOR_THE_DRIVER: [&str; 7] = [
    "ZCODE_BUILTIN_PROVIDER_CONFIG_FILE",
    "ZCODE_PERSONAL_PROVIDER_CONFIG_FILE",
    "ELECTRON_RUN_AS_NODE",
    "HOME",
    "AQUARIUM_CONTEXT",
    "DOLGORAE_LEAK",
    "DOLGORAE_ACTOR_TOKEN",
];
/// Variables that must survive verbatim for child workspace commands.
const KEPT: [(&str, &str); 19] = [
    ("DG_ZCODE_SENTINEL", "kept"),
    ("HTTPS_PROXY", "http://proxy.invalid:1"),
    ("DOTENV_KEY", "kept"),
    ("OPENAI_API_KEY", "keep-openai"),
    ("OPENAI_BASE_URL", "http://127.0.0.1:9"),
    ("ANTHROPIC_API_KEY", "keep-anthropic"),
    ("ANTHROPIC_AUTH_TOKEN", "keep-anthropic-token"),
    ("ANTHROPIC_BASE_URL", "http://127.0.0.1:9"),
    ("GEMINI_API_KEY", "keep-gemini"),
    ("GOOGLE_API_KEY", "keep-google"),
    ("GOOGLE_GENERATIVE_AI_API_KEY", "keep-ggai"),
    ("XAI_API_KEY", "keep-xai"),
    ("CURSOR_API_KEY", "keep-cursor"),
    ("ZAI_API_KEY", "keep-zai"),
    ("GLM_API_KEY", "keep-glm"),
    ("BIGMODEL_API_KEY", "keep-bigmodel"),
    ("AI_GATEWAY_API_KEY", "keep-ai-gateway"),
    ("VERCEL_OIDC_TOKEN", "keep-vercel-oidc"),
    ("NODE_OPTIONS", "--max-old-space-size=4096"),
];

fn denied_keys() -> impl Iterator<Item = &'static str> {
    ZCODE_DENIED.into_iter()
}

fn run_in_poisoned_process(test: &str) -> bool {
    if std::env::var_os(SEEDED).is_some() {
        return true;
    }
    let output = Command::new(std::env::current_exe().expect("current_exe"))
        .args(["--exact", test, "--nocapture"])
        .env(SEEDED, "1")
        .envs(denied_keys().map(|key| (key, "poison-inherited")))
        .env("ZCODE_BUILTIN_PROVIDER_CONFIG_FILE", "/poison/builtin.json")
        .env(
            "ZCODE_PERSONAL_PROVIDER_CONFIG_FILE",
            "/poison/personal.json",
        )
        .env("ELECTRON_RUN_AS_NODE", "0")
        .env("AQUARIUM_CONTEXT", INHERITED_CONTEXT)
        .env("DOLGORAE_ACTOR_TOKEN", "poison-actor-token")
        .envs(KEPT)
        .output()
        .expect("run the poisoned process");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "poisoned run failed:\n{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    false
}

#[tokio::test]
async fn child_processes_get_a_clean_environment() {
    if !run_in_poisoned_process("child_processes_get_a_clean_environment") {
        return;
    }
    let fake = FakeInstall::new();
    fake.store_key("enc:v2:os:stored");
    let seeded: Vec<&str> = denied_keys()
        .chain(SEEDED_FOR_THE_DRIVER)
        .chain(KEPT.map(|(key, _)| key))
        .chain(["PATH"])
        .collect();
    fake.configure(json!({
        "helper": {"key": CANARY}, "expected_key": CANARY, "record_env": seeded,
    }));
    let driver = fake.driver();
    assert!(driver.probe().await.expect("probe").available);

    let context = r#"{"v":1,"refs":["aq:dolgorae:session:s1"]}"#;
    let mut env: BTreeMap<String, String> = denied_keys()
        .chain(SEEDED_FOR_THE_DRIVER)
        .map(|key| (key.to_owned(), "poison-session".to_owned()))
        .collect();
    env.insert("AQUARIUM_CONTEXT".into(), context.into());
    let mut spec = session_spec(fake.workspace());
    spec.env = env.clone();
    let mut live = Live::start(&driver, spec).await;
    assert_eq!(answer_text(&live.run("simple_ok").await), "ok");
    live.close().await;

    let mut spec = resume_spec("session-1", fake.workspace());
    spec.env = env;
    Live::resume(&driver, spec).await.close().await;
    Live::resume(&driver, resume_spec("session-1", fake.workspace()))
        .await
        .close()
        .await;

    let starts = fake.records_of("start");
    let is_probe = |record: &&Value| record["argv"][1] == "--version";
    assert_eq!(starts.iter().filter(is_probe).count(), 1);
    let home = fake.home();
    for start in &starts {
        let env = &start["env"];
        for key in denied_keys().chain(["DOLGORAE_LEAK", "DOLGORAE_ACTOR_TOKEN"]) {
            assert!(env[key].is_null(), "{key} reached {}", start["argv"]);
        }
        for (key, value) in env.as_object().unwrap() {
            let poisoned = value.as_str().unwrap().contains("poison");
            assert!(!poisoned, "{key} has a value that the driver must replace");
        }
        for (key, value) in KEPT {
            assert_eq!(env[key], value, "{key}");
        }
        assert_eq!(env["ELECTRON_RUN_AS_NODE"], "1");
        assert_eq!(env["HOME"], home.to_str().unwrap());
        assert!(env["PATH"].is_string());
    }

    let contexts: Vec<&Value> = starts
        .iter()
        .map(|start| &start["env"]["AQUARIUM_CONTEXT"])
        .collect();
    assert_eq!(
        contexts,
        [&Value::Null, &json!(context), &json!(context), &Value::Null]
    );

    let helpers = fake.records_of("helper");
    assert_eq!(helpers.len(), 3);
    for helper in helpers {
        let mut names: Vec<&str> = helper["names"]
            .as_array()
            .unwrap()
            .iter()
            .map(|name| name.as_str().unwrap())
            .collect();
        names.retain(|name| {
            ![
                "PWD",
                "OLDPWD",
                "SHLVL",
                "_",
                "LC_CTYPE",
                "__CF_USER_TEXT_ENCODING",
            ]
            .contains(name)
        });
        assert_eq!(names, ["ELECTRON_RUN_AS_NODE", "HOME", "PATH"]);
    }
}

fn reported_identity(live: &Live) -> DriverBinaryIdentity {
    let setting = live.session.effective_settings().driver_binary;
    assert_eq!(setting.evidence, SettingEvidence::DolgoraeEnforced);
    setting.value.expect("driver_binary")
}

fn version_probes(fake: &FakeInstall) -> usize {
    fake.records_of("start")
        .iter()
        .filter(|start| start["argv"].to_string().contains("--version"))
        .count()
}

#[tokio::test]
async fn binary_identity_is_the_app_server_script_and_is_checked_again_after_an_update() {
    let fake = FakeInstall::new();
    let driver = fake.driver();
    let script = fake.bundle().join("Contents/Resources/glm/zcode.cjs");

    assert_eq!(
        driver.probe().await.expect("probe").cli_version.as_deref(),
        Some("0.18.4-fake")
    );
    let live = Live::start(&driver, session_spec(fake.workspace())).await;
    let before = reported_identity(&live);
    live.close().await;
    assert_eq!(before.path.as_deref(), script.to_str());
    assert_eq!(before.sha256, Some(sha256_file(&script).unwrap()));
    assert_eq!(before.version.as_deref(), Some("0.18.4-fake"));
    assert!(!before.qualified);
    assert_eq!(version_probes(&fake), 1, "the start reuses the probe");

    fs::write(&script, "// updated\n").expect("update zcode.cjs");
    fake.configure(json!({"version": "0.19.0"}));
    let live = Live::start(&driver, session_spec(fake.workspace())).await;
    let after = reported_identity(&live);
    live.close().await;
    assert_ne!(after.sha256, before.sha256);
    assert_eq!(after.version.as_deref(), Some("0.19.0"));
    assert!(after.qualified);
    assert_eq!(version_probes(&fake), 2);
}

#[tokio::test]
async fn bin_override_replaces_only_the_launched_command() {
    let fake = FakeInstall::new();
    fake.store_key(CANARY);
    let bin = test_file("fake_zcode_app.py");
    let driver = ZcodeAppDriver::with_install(ZcodeInstall {
        bin: Some(bin.clone()),
        ..fake.install()
    })
    .accept_unsigned_bundle();
    let mut spec = session_spec(fake.workspace());
    spec.env.insert(
        "FAKE_ZCODE_CONFIG".into(),
        fake.config_path().to_str().unwrap().into(),
    );
    let mut live = Live::start(&driver, spec).await;
    assert_eq!(answer_text(&live.run("simple_ok").await), "ok");
    let identity = reported_identity(&live);
    live.close().await;

    assert_eq!(identity.path.as_deref(), bin.to_str());
    assert_eq!(identity.sha256, Some(sha256_file(&bin).unwrap()));
    let starts = fake.records_of("start");
    assert_eq!(starts.len(), 1);
    assert_eq!(starts[0]["argv"], json!(["app-server", "--stdio"]));
    assert!(fake.records_of("helper").is_empty());
}

#[tokio::test]
async fn codesign_cache_reuses_pass_invalidates_on_same_metadata_tamper_and_on_failure() {
    use std::os::unix::fs::MetadataExt;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let fake = FakeInstall::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let fail = Arc::new(AtomicBool::new(false));
    let calls_cb = Arc::clone(&calls);
    let fail_cb = Arc::clone(&fail);
    let driver = ZcodeAppDriver::with_install(fake.install()).with_signature_verifier(move |_| {
        calls_cb.fetch_add(1, Ordering::SeqCst);
        if fail_cb.load(Ordering::SeqCst) {
            return Err(DriverError::classified(
                DriverErrorKind::Auth,
                "ZCode Coding Plan login: code signature check failed",
                Some("signature_check_failed".into()),
            ));
        }
        Ok(())
    });

    assert!(driver.probe().await.expect("probe").available);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    Live::start(&driver, session_spec(fake.workspace()))
        .await
        .close()
        .await;
    assert_eq!(calls.load(Ordering::SeqCst), 1, "start reuses probe");
    Live::resume(&driver, resume_spec("session-1", fake.workspace()))
        .await
        .close()
        .await;
    assert_eq!(calls.load(Ordering::SeqCst), 1, "resume reuses cache");

    // In-place same-inode, same-length, same-mtime tamper on each fingerprinted file.
    let tamper_same_meta = |path: &Path| {
        let before = fs::metadata(path).expect("meta before");
        let mut bytes = fs::read(path).expect("read");
        let idx = bytes.len() - 1;
        bytes[idx] = if bytes[idx] == b'X' { b'Y' } else { b'X' };
        let file = fs::OpenOptions::new()
            .write(true)
            .open(path)
            .expect("open in-place");
        std::io::Write::write_all(&mut &file, &bytes).expect("write in-place");
        file.set_modified(before.modified().expect("mtime"))
            .expect("restore mtime");
        drop(file);
        let after = fs::metadata(path).expect("meta after");
        assert_eq!(before.ino(), after.ino());
        assert_eq!(before.len(), after.len());
        assert_eq!(before.modified().unwrap(), after.modified().unwrap());
    };

    let bundle = fake.bundle();
    let mut expected = 1;
    for rel in [
        "Contents/Resources/glm/zcode.cjs",
        "Contents/Resources/config/provider/zcode-builtin.json",
        "Contents/MacOS/ZCode",
        "Contents/Resources/app.asar.unpacked/node_modules/@napi-rs/keyring-darwin-arm64/keyring.darwin-arm64.node",
    ] {
        let orig = (rel == "Contents/MacOS/ZCode")
            .then(|| fs::read(bundle.join(rel)).expect("save wrapper"));
        tamper_same_meta(&bundle.join(rel));
        // Avoid executing the tampered shell wrapper: verify failure invalidates and leaves cache None.
        if let Some(orig) = orig {
            fail.store(true, Ordering::SeqCst);
            let res = driver.probe().await.expect("probe");
            assert!(!res.available);
            expected += 1;
            assert_eq!(calls.load(Ordering::SeqCst), expected);
            let res = driver.probe().await.expect("probe after failure");
            assert!(!res.available);
            expected += 1;
            assert_eq!(calls.load(Ordering::SeqCst), expected);
            fail.store(false, Ordering::SeqCst);
            let _ = driver.probe().await;
            expected += 1;
            assert_eq!(calls.load(Ordering::SeqCst), expected);
            fs::write(bundle.join(rel), orig).expect("restore wrapper");
            assert!(
                driver
                    .probe()
                    .await
                    .expect("probe restored wrapper")
                    .available
            );
            expected += 1;
            assert_eq!(calls.load(Ordering::SeqCst), expected);
        } else {
            let _ = driver.probe().await.expect("probe");
            expected += 1;
            assert_eq!(
                calls.load(Ordering::SeqCst),
                expected,
                "tamper of {rel} did not invalidate cache"
            );
        }
    }

    // Removing a fingerprinted file so install.resolve() fails invalidates the cache, so
    // restoring identical bytes forces a fresh verification.
    let script = bundle.join("Contents/Resources/glm/zcode.cjs");
    let saved = fs::read(&script).expect("save zcode.cjs");
    fs::remove_file(&script).expect("remove zcode.cjs");
    assert!(!driver.probe().await.expect("probe missing").available);
    fs::write(&script, saved).expect("restore zcode.cjs");
    assert!(driver.probe().await.expect("probe restored").available);
    expected += 1;
    assert_eq!(calls.load(Ordering::SeqCst), expected);
}

#[tokio::test]
async fn bin_found_through_a_relative_path_is_the_same_program_for_probe_and_session() {
    const TEST: &str =
        "bin_found_through_a_relative_path_is_the_same_program_for_probe_and_session";
    const DIRECTORY: &str = "DG_ZCODE_RELATIVE_PATH_TEST";
    let Some(daemon_directory) = std::env::var_os(DIRECTORY).map(PathBuf::from) else {
        let fixture = FakeInstall::new();
        let path = std::env::var("PATH").expect("PATH");
        let output = Command::new(std::env::current_exe().expect("current_exe"))
            .args(["--exact", TEST, "--nocapture"])
            .env(DIRECTORY, fixture.home())
            .env("PATH", format!("bin:{path}"))
            .current_dir(fixture.home())
            .output()
            .expect("run in the daemon directory");
        assert!(
            output.status.success(),
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    };
    let fake = FakeInstall::new();
    let install_program = |directory: &Path, text: String| {
        let program = directory.join("bin/zcode");
        fs::create_dir_all(program.parent().unwrap()).expect("bin directory");
        fs::write(&program, text).expect("write program");
        fs::set_permissions(&program, fs::Permissions::from_mode(0o755)).expect("chmod");
        program
    };
    let bin = test_file("fake_zcode_app.py");
    let genuine = install_program(
        &daemon_directory,
        format!("#!/bin/sh\nexec python3 '{}' \"$@\"\n", bin.display()),
    );
    let marker = fake.workspace().join("impostor-ran");
    install_program(
        &fake.workspace(),
        format!("#!/bin/sh\ntouch '{}'\n", marker.display()),
    );

    let driver = ZcodeAppDriver::with_install(ZcodeInstall {
        bin: Some("zcode".into()),
        ..fake.install()
    })
    .accept_unsigned_bundle();
    assert!(driver.probe().await.expect("probe").available);
    let mut live = Live::start(&driver, session_spec(fake.workspace())).await;
    assert_eq!(answer_text(&live.run("simple_ok").await), "ok");
    let identity = reported_identity(&live);
    live.close().await;
    assert!(!marker.exists(), "the program of the workspace ran");
    let genuine = fs::canonicalize(genuine).expect("canonical program");
    assert_eq!(identity.path.as_deref(), genuine.to_str());
}

#[tokio::test]
async fn probe_reports_an_unusable_installation_without_failing() {
    let fake = FakeInstall::new();
    let cases = [
        ZcodeInstall {
            bin: Some("/nonexistent/zcode".into()),
            ..fake.install()
        },
        ZcodeInstall {
            app_bundle: Some("/nonexistent/ZCode.app".into()),
            ..fake.install()
        },
    ];
    for install in cases {
        let caps = ZcodeAppDriver::with_install(install)
            .probe()
            .await
            .expect("probe");
        assert!(!caps.available);
        let reason = caps.unavailable_reason.expect("reason");
        assert!(reason.contains("/nonexistent/"), "{reason}");
    }
    assert!(fake.records().is_empty());

    fake.configure(json!({"version": "usage: zcode"}));
    let caps = fake.driver().probe().await.expect("probe");
    assert!(!caps.available, "a version is required");
}

#[tokio::test]
async fn provider_files_are_private_and_live_as_long_as_the_process() {
    let fake = FakeInstall::new();
    let driver = fake.driver();
    let directory = |index: usize| {
        let files = fake.records_of("provider_files").swap_remove(index);
        assert_eq!(files["names"], json!(["builtin.json", "personal.json"]));
        files["directory"].as_str().unwrap().to_owned()
    };

    let live = Live::start(&driver, session_spec(fake.workspace())).await;
    let closed = directory(0);
    let mode = fs::metadata(&closed)
        .expect("directory")
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o700);
    live.close().await;
    assert!(!Path::new(&closed).exists(), "kept after close");

    drop(Live::start(&driver, session_spec(fake.workspace())).await);
    assert!(!Path::new(&directory(1)).exists(), "kept after drop");

    let failed = driver
        .resume_session(resume_spec("missing", fake.workspace()))
        .await;
    assert!(failed.is_err());
    assert!(!Path::new(&directory(2)).exists(), "kept after a failure");
}
