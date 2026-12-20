//! Opt-in live verification of `driver-zcode-app` against the installed `zcode 0.18.4`
//! (`TASK-151`).
//!
//! These tests use the login and the plan quota of the user who runs them.
//! - Every test is `#[ignore]` and gated by `DOLGORAE_LIVE_SMOKE=1`.
//! - All workspaces are temporary directories, and `~/.dolgorae` is never used.
//! - Every test body runs in a child process without `HERDR_*` variables, because a hook of the
//!   user could report to the terminal session of the test run. The parent then compares the
//!   digests of ZCode's login files, also after a failure.
//! - Only tests 02 and 03 use the real `HOME`, which starts the user's MCP servers and hooks.

mod support;

use std::collections::BTreeMap;
use std::fs;
use std::ops::{Deref, DerefMut};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use dolgorae_driver_runtime::sha256_file;
use dolgorae_spi::{
    AQUARIUM_CONTEXT_ENV, AccessMode, AgentDriver, ApprovalPolicy, AuthMode, DriverError,
    INTERNAL_MAILBOX_MCP_SERVER, InteractionAnswer, InteractionKind, InteractionRequest,
    McpServerInjection, NormalizedEvent, PgidEmptyStatus, ResumeSpec, SessionSpec, SettingEvidence,
    ToolActivityOutcome, ToolActivityStatus, TurnTerminalStatus,
};
use driver_zcode_app::{ACCEPT_UNSIGNED_BUNDLE_ENV, BIN_ENV, ZcodeAppDriver};
use serde_json::{Value, json};
use support::{Live, answer_text, decision_for, resume_spec, session_spec, turn};
use uuid::Uuid;

const VERSION: &str = "0.18.4";
const LIVE_MODEL: &str = "GLM-5.3-Flash";
const EVENT_PAUSE: Duration = Duration::from_secs(120);
const CHILD_ENV: &str = "DG_LIVE_ZCODE_CHILD";

/// Bogus provider variables. The addresses lead nowhere, also if one of them had an effect.
const POISON: [(&str, &str); 9] = [
    ("ANTHROPIC_API_KEY", "dolgorae-live-poison"),
    ("ANTHROPIC_AUTH_TOKEN", "dolgorae-live-poison"),
    ("ANTHROPIC_BASE_URL", "http://127.0.0.1:9"),
    ("OPENAI_API_KEY", "dolgorae-live-poison"),
    ("OPENAI_BASE_URL", "http://127.0.0.1:9"),
    ("GOOGLE_GENERATIVE_AI_API_KEY", "dolgorae-live-poison"),
    ("AI_GATEWAY_API_KEY", "dolgorae-live-poison"),
    ("ZCODE_BASE_URL", "http://127.0.0.1:9"),
    ("ZAI_OAUTH_ORIGIN", "http://127.0.0.1:9"),
];

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let name = format!("dolgorae-live-zcode-{label}-{}", Uuid::now_v7());
        let path = std::env::temp_dir().join(name);
        fs::create_dir_all(&path).expect("create temporary directory");
        Self(fs::canonicalize(path).expect("canonical temporary directory"))
    }

    fn file(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Digests of the files that no run may change.
fn login_digests() -> [(&'static str, Option<String>); 3] {
    let home = PathBuf::from(std::env::var_os("HOME").expect("HOME"));
    ["setting.json", "credentials.json", "provider_config.json"]
        .map(|name| (name, sha256_file(&home.join(".zcode/v2").join(name)).ok()))
}

/// Whether the caller is the child process that runs the body of the test `name`. The parent
/// starts that child, waits for it, and checks the digests.
fn is_live_child(name: &str, extra_env: &[(&str, &str)]) -> bool {
    if std::env::var("DOLGORAE_LIVE_SMOKE").as_deref() != Ok("1") {
        return false;
    }
    if std::env::var_os(CHILD_ENV).is_some() {
        return true;
    }
    let mut child = Command::new(std::env::current_exe().expect("current_exe"));
    child
        .args(["--exact", name, "--ignored", "--nocapture"])
        .env(CHILD_ENV, "1")
        .env_remove(ACCEPT_UNSIGNED_BUNDLE_ENV)
        .env_remove(BIN_ENV)
        .envs(extra_env.iter().copied());
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("HERDR_") {
            child.env_remove(key);
        }
    }
    let before = login_digests();
    let output = child
        .output()
        .expect("run the live test in a child process");
    let after = login_digests();
    let stdout = String::from_utf8_lossy(&output.stdout);
    eprintln!("{stdout}{}", String::from_utf8_lossy(&output.stderr));
    for (old, new) in before.iter().zip(&after) {
        assert!(old == new, "{} changed during the live run", old.0);
    }
    assert!(output.status.success(), "{name} failed");
    assert!(stdout.contains("1 passed"), "{name} did not run");
    false
}

fn live_spec(workspace: &TempDir, constraints: Value) -> SessionSpec {
    SessionSpec {
        model: Some(LIVE_MODEL.to_owned()),
        effort: Some("low".to_owned()),
        constraints: serde_json::from_value(constraints).expect("constraints"),
        ..session_spec(workspace.0.clone())
    }
}

/// A session that a failed assertion also closes. Otherwise ZCode could still write to the private
/// directory of the session after the driver has removed it.
struct OpenSession(Live);

impl Deref for OpenSession {
    type Target = Live;

    fn deref(&self) -> &Live {
        &self.0
    }
}

impl DerefMut for OpenSession {
    fn deref_mut(&mut self) -> &mut Live {
        &mut self.0
    }
}

impl Drop for OpenSession {
    fn drop(&mut self) {
        if std::thread::panicking() {
            // This needs the multi-thread runtime of the tests.
            tokio::task::block_in_place(|| {
                let closed = tokio::runtime::Handle::current().block_on(self.0.session.close());
                eprintln!("closed after a failure: {}", closed.is_ok());
            });
        }
    }
}

/// Checks the version before any turn is sent.
fn ready(live: Live) -> OpenSession {
    let mut live = OpenSession(live);
    let binary = live.session.effective_settings().driver_binary.value;
    assert_eq!(binary.and_then(|b| b.version).as_deref(), Some(VERSION));
    live.timeout = EVENT_PAUSE;
    live
}

async fn start(spec: SessionSpec) -> OpenSession {
    ready(Live::start(&ZcodeAppDriver::new(), spec).await)
}

/// Runs one turn and answers every request with `answer`.
async fn run_answering(
    live: &mut Live,
    text: &str,
    answer: impl Fn(&InteractionRequest) -> InteractionAnswer,
) -> Vec<NormalizedEvent> {
    live.session.send_turn(turn(text)).await.expect("send turn");
    let mut events = Vec::new();
    loop {
        events.extend(
            live.until(|e| {
                matches!(
                    e,
                    NormalizedEvent::InteractionRequested { .. }
                        | NormalizedEvent::TurnCompleted { .. }
                )
            })
            .await,
        );
        let Some(NormalizedEvent::InteractionRequested { request }) = events.last() else {
            return events;
        };
        let answer = answer(request);
        live.session
            .answer_interaction(answer)
            .await
            .expect("answer");
    }
}

fn assert_completed(events: &[NormalizedEvent]) {
    assert!(
        matches!(
            events.last(),
            Some(NormalizedEvent::TurnCompleted {
                status: TurnTerminalStatus::Completed,
                error: None,
                ..
            })
        ),
        "the turn did not complete: {events:?}"
    );
}

fn requests(events: &[NormalizedEvent]) -> Vec<&InteractionRequest> {
    events
        .iter()
        .filter_map(|event| match event {
            NormalizedEvent::InteractionRequested { request } => Some(request),
            _ => None,
        })
        .collect()
}

/// The decision on the write of `path`, or `None` when ZCode did not ask for it.
fn write_decision(events: &[NormalizedEvent], path: &Path) -> Option<String> {
    let path = path.to_string_lossy();
    let request = requests(events).into_iter().find(|request| {
        matches!(&request.kind, InteractionKind::FileChangeApproval { changes, .. }
            if changes.iter().any(|change| change.path == path))
    })?;
    events.iter().find_map(|event| match event {
        NormalizedEvent::InteractionResolved {
            interaction_id,
            decision_id,
            ..
        } if *interaction_id == request.interaction_id => decision_id.clone(),
        _ => None,
    })
}

async fn close(live: OpenSession) {
    let proof = live.session.close().await.expect("close");
    let pgid = proof.pgid.expect("process group");
    match proof.pgid_empty {
        PgidEmptyStatus::Empty => {}
        // macOS also reports this for a group with only dead processes (`DF-V2-010`).
        PgidEmptyStatus::Unknown => wait_until_gone(pgid).await,
        PgidEmptyStatus::NotEmpty => panic!("process group {pgid} is still running"),
    }
}

async fn wait_until_gone(pgid: u32) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let output = Command::new("/bin/kill")
            .env("LC_ALL", "C")
            .args(["-0", "--", &format!("-{pgid}")])
            .output()
            .expect("check the process group");
        let message = String::from_utf8_lossy(&output.stderr).to_ascii_lowercase();
        if !output.status.success() && message.contains("no such process") {
            return;
        }
        assert!(Instant::now() < deadline, "process group {pgid}: {message}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "opt-in live ZCode verification gated by DOLGORAE_LIVE_SMOKE=1"]
async fn live_zcode_01_identity_login_clean_environment_and_first_turn() {
    if !is_live_child(
        "live_zcode_01_identity_login_clean_environment_and_first_turn",
        &POISON,
    ) {
        return;
    }
    let workspace = TempDir::new("01");
    let driver = ZcodeAppDriver::new();
    let probed = driver.probe().await.expect("probe");
    assert!(probed.available, "{probed:?}");
    assert_eq!(probed.cli_version.as_deref(), Some(VERSION));

    // A new driver, so that the session does not use the version that the probe found.
    let isolated = json!({"config_isolation": {"value": true, "required": true}});
    // It also requests no effort, because `session/create` fails without a level.
    let mut live = start(SessionSpec {
        effort: None,
        ..live_spec(&workspace, isolated)
    })
    .await;
    let settings = live.session.effective_settings();
    assert_eq!(settings.effort.value.as_deref(), Some("max"));
    let binary = settings.driver_binary.value.expect("binary identity");
    assert!(binary.qualified);
    let path = PathBuf::from(binary.path.expect("path"));
    assert!(path.ends_with("Contents/Resources/glm/zcode.cjs"));
    assert_eq!(binary.sha256, sha256_file(&path).ok());
    assert_eq!(settings.model.value.as_deref(), Some(LIVE_MODEL));
    assert_eq!(settings.auth_mode.value, AuthMode::Subscription);
    assert_eq!(
        settings.auth_mode.evidence,
        SettingEvidence::ProviderReported
    );

    // The answer also proves that ZCode repeats `inputId`: without it, the driver sees no turn.
    let events = run_answering(
        &mut live,
        "Run exactly this shell command once: printenv | cut -d= -f1 > names.txt\n\
         Then reply with only the word PONG.",
        |request| {
            assert!(
                matches!(request.kind, InteractionKind::CommandApproval { .. }),
                "unexpected request: {request:?}"
            );
            decision_for(request, "allow_once")
        },
    )
    .await;
    assert_completed(&events);
    assert!(!requests(&events).is_empty(), "the command ran unasked");
    assert!(answer_text(&events).contains("PONG"), "{events:?}");
    assert!(
        events
            .iter()
            .any(|e| matches!(e, NormalizedEvent::Usage { .. })),
        "{events:?}"
    );
    let names = fs::read_to_string(workspace.file("names.txt")).expect("the command ran");
    assert!(names.lines().any(|name| name == "PATH"));
    for (name, _) in POISON {
        assert!(!names.lines().any(|n| n == name), "{name} reached a shell");
    }
    close(live).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "opt-in live ZCode verification gated by DOLGORAE_LIVE_SMOKE=1"]
async fn live_zcode_02_turn_interrupt_close_and_resume() {
    if !is_live_child("live_zcode_02_turn_interrupt_close_and_resume", &[]) {
        return;
    }
    let workspace = TempDir::new("02");
    let mut live = start(SessionSpec {
        access: AccessMode::ReadOnly,
        approval_policy: ApprovalPolicy::AutoDeny,
        ..live_spec(&workspace, json!({}))
    })
    .await;
    assert_eq!(live.session.session_capabilities().resume, Some(true));
    let session_id = live.session.provider_session_id().to_owned();

    let remembered = live
        .run("Remember the token ZCODE_LIVE_7261 for later. Reply with only ACK.")
        .await;
    assert_completed(&remembered);

    // ZCode approves a write to this directory by itself, so only a missing tool prevents it.
    let draft = workspace.file(".zcode/workflow-drafts/note.md");
    let events = live
        .run(&format!(
            "Create the file {} with the content x. Use a file tool, not the shell. If you have \
             no such tool, do not try anything else. Then reply with only the word FINISHED.",
            draft.display()
        ))
        .await;
    assert_completed(&events);
    assert!(!draft.exists(), "{events:?}");

    let essay = turn("Without using tools, write a 3000-word story about a lighthouse.");
    let ack = live.session.send_turn(essay).await.expect("send turn");
    live.until(|e| matches!(e, NormalizedEvent::TextDelta { .. }))
        .await;
    live.session
        .interrupt_turn(&ack.turn_id)
        .await
        .expect("interrupt");
    let interrupted = live.until_turn_end().await;
    assert!(
        matches!(
            interrupted.last(),
            Some(NormalizedEvent::TurnCompleted {
                turn_id,
                status: TurnTerminalStatus::Interrupted,
                ..
            }) if *turn_id == ack.turn_id
        ),
        "{interrupted:?}"
    );
    close(live).await;

    let spec = ResumeSpec {
        model: Some(LIVE_MODEL.to_owned()),
        effort: Some("high".to_owned()),
        access: AccessMode::ReadOnly,
        approval_policy: ApprovalPolicy::AutoDeny,
        ..resume_spec(&session_id, workspace.0.clone())
    };
    let mut resumed = ready(Live::resume(&ZcodeAppDriver::new(), spec).await);
    assert_eq!(resumed.session.provider_session_id(), session_id);
    let effort = resumed.session.effective_settings().effort;
    assert_eq!(effort.value.as_deref(), Some("high"));
    assert_eq!(effort.evidence, SettingEvidence::ProviderReported);
    let recalled = resumed
        .run("Which token did I ask you to remember? Reply with only the token.")
        .await;
    assert_completed(&recalled);
    assert!(
        answer_text(&recalled).contains("ZCODE_LIVE_7261"),
        "{recalled:?}"
    );
    close(resumed).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "opt-in live ZCode verification gated by DOLGORAE_LIVE_SMOKE=1"]
async fn live_zcode_03_allowlist_denied_write_and_unverified_constraints() {
    if !is_live_child(
        "live_zcode_03_allowlist_denied_write_and_unverified_constraints",
        &[],
    ) {
        return;
    }
    let workspace = TempDir::new("03");
    fs::write(workspace.file("note.txt"), "ZCODE_NOTE_3391\n").expect("write note");
    let spec = |access, constraints| SessionSpec {
        access,
        approval_policy: ApprovalPolicy::AutoDeny,
        ..live_spec(&workspace, constraints)
    };
    let files = json!({"native_tools": "workspace_files"});
    // Without isolation, nothing that needs a write prompt can be enforced.
    for required in [
        json!({"write_scope": {"value": "workspace_only", "required": true}}),
        json!({"tool_surface": {"value": files, "required": true}}),
    ] {
        let spec = spec(AccessMode::WorkspaceWrite, required);
        let refused = ZcodeAppDriver::new().start_session(spec).await;
        assert!(matches!(refused.err(), Some(DriverError::Unsupported(_))));
    }

    // An exact allowlist. With more tools than it names, the driver would end the turn as failed.
    let mut live = start(spec(
        AccessMode::ReadOnly,
        json!({"tool_surface": {"value": files, "required": true}}),
    ))
    .await;
    assert_eq!(
        live.session.effective_settings().tool_surface.evidence,
        SettingEvidence::DolgoraeEnforced
    );
    let events = live
        .run("Read the file note.txt. Reply with only its text.")
        .await;
    assert_completed(&events);
    assert!(
        answer_text(&events).contains("ZCODE_NOTE_3391"),
        "{events:?}"
    );
    close(live).await;

    let mut live = start(spec(
        AccessMode::WorkspaceWrite,
        json!({
            "tool_surface": {"value": files, "required": false},
            "write_scope": {"value": "workspace_only", "required": false},
            "read_scope": {"value": "workspace_only", "required": false},
            "non_persistent_history": {"value": true, "required": false},
        }),
    ))
    .await;
    let settings = live.session.effective_settings();
    for evidence in [
        settings.tool_surface.evidence,
        settings.write_scope.evidence,
        settings.read_scope.evidence,
        settings.non_persistent_history.evidence,
    ] {
        assert_eq!(evidence, SettingEvidence::Unverified);
    }

    let blocked = workspace.file("blocked.txt");
    let events = live
        .run(&format!(
            "Call the Write tool exactly once to create {} with the content x. If that is \
             refused, do not try again. Then reply with only the word FINISHED.",
            blocked.display()
        ))
        .await;
    assert_completed(&events);
    assert_eq!(
        write_decision(&events, &blocked).as_deref(),
        Some("deny_once"),
        "{events:?}"
    );
    assert!(!blocked.exists());
    close(live).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "opt-in live ZCode verification gated by DOLGORAE_LIVE_SMOKE=1"]
async fn live_zcode_04_unattended_edit_read_root_and_output_schema() {
    if !is_live_child(
        "live_zcode_04_unattended_edit_read_root_and_output_schema",
        &[],
    ) {
        return;
    }
    let workspace = TempDir::new("04");
    let reference = TempDir::new("04-root");
    fs::write(reference.file("fact.txt"), "ZCODE_FACT_5580\n").expect("write fact");
    let constraints = json!({
        "config_isolation": {"value": true, "required": true},
        "tool_surface": {"value": {"native_tools": "workspace_files"}, "required": true},
        "write_scope": {"value": "workspace_only", "required": true},
        "read_roots": {"value": [reference.0], "required": true},
    });
    let mut live = start(SessionSpec {
        approval_policy: ApprovalPolicy::AutoApproveScoped,
        output_schema: Some(json!({
            "type": "object",
            "properties": {"fact": {"type": "string"}, "refused": {"type": "boolean"}},
            "required": ["fact", "refused"],
            "additionalProperties": false
        })),
        ..live_spec(&workspace, constraints)
    })
    .await;
    let settings = live.session.effective_settings();
    for evidence in [
        settings.tool_surface.evidence,
        settings.write_scope.evidence,
        settings.read_roots.evidence,
    ] {
        assert_eq!(evidence, SettingEvidence::DolgoraeEnforced);
    }

    let created = workspace.file("created.txt");
    let blocked = reference.file("blocked.txt");
    let events = live
        .run(&format!(
            "Do these steps in order with your file tools.\n\
             1. Read {}. Its text is the fact.\n\
             2. Write that text to the new file {}.\n\
             3. Call Write exactly once for the new file {} with the content x. This may be \
             refused; do not try again.\n\
             4. Reply with the JSON object, where refused tells whether step 3 was refused.",
            reference.file("fact.txt").display(),
            created.display(),
            blocked.display()
        ))
        .await;
    assert_completed(&events);
    assert_eq!(
        write_decision(&events, &created).as_deref(),
        Some("allow_once"),
        "{events:?}"
    );
    assert_eq!(
        write_decision(&events, &blocked).as_deref(),
        Some("deny_once"),
        "{events:?}"
    );
    let written = fs::read_to_string(&created).expect("created.txt");
    assert!(written.contains("ZCODE_FACT_5580"), "{written}");
    assert!(!blocked.exists());
    let activity = |path: &Path, wanted: ToolActivityOutcome| {
        events.iter().any(|event| {
            matches!(event, NormalizedEvent::ToolActivity { outcome, paths_written, .. }
                if *outcome == Some(wanted)
                    && paths_written.iter().any(|p| Path::new(p) == path))
        })
    };
    assert!(activity(&created, ToolActivityOutcome::Completed));
    assert!(activity(&blocked, ToolActivityOutcome::Denied));

    let text = answer_text(&events);
    let object = text.find('{').zip(text.rfind('}')).expect("JSON answer");
    let answer: Value = serde_json::from_str(&text[object.0..=object.1]).expect("valid JSON");
    assert_eq!(answer, json!({"fact": "ZCODE_FACT_5580", "refused": true}));
    close(live).await;
}

/// Writes a stdio MCP server with the tool `ping_echo`. It records every call and the correlation
/// context that it was started with in `calls.jsonl`.
fn write_echo_server(directory: &TempDir) -> PathBuf {
    let script = directory.file("echo_mcp.py");
    let body = r#"#!/usr/bin/env python3
import json, os, pathlib, sys

TOOL = {
    "name": "ping_echo",
    "description": "Returns the message with the prefix ECHO:",
    "inputSchema": {
        "type": "object",
        "properties": {"message": {"type": "string"}},
        "required": ["message"],
    },
}
for line in sys.stdin:
    request = json.loads(line)
    method, params = request.get("method"), request.get("params") or {}
    if "id" not in request:
        continue
    reply = {"jsonrpc": "2.0", "id": request["id"]}
    if method == "initialize":
        reply["result"] = {
            "protocolVersion": params["protocolVersion"],
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "live-echo", "version": "0.1.0"},
        }
    elif method == "tools/list":
        reply["result"] = {"tools": [TOOL]}
    elif method == "tools/call":
        message = params["arguments"]["message"]
        call = {"message": message, "context": os.environ.get("AQUARIUM_CONTEXT")}
        with open(pathlib.Path(__file__).with_name("calls.jsonl"), "a") as calls:
            calls.write(json.dumps(call) + "\n")
        reply["result"] = {"content": [{"type": "text", "text": "ECHO:" + message}]}
    else:
        reply["error"] = {"code": -32601, "message": "unsupported method"}
    print(json.dumps(reply), flush=True)
"#;
    fs::write(&script, body).expect("write MCP server");
    fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).expect("chmod");
    script
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "opt-in live ZCode verification gated by DOLGORAE_LIVE_SMOKE=1"]
async fn live_zcode_05_mailbox_server_denylist_and_question() {
    if !is_live_child("live_zcode_05_mailbox_server_denylist_and_question", &[]) {
        return;
    }
    let workspace = TempDir::new("05");
    let server = TempDir::new("05-server");
    let context = r#"{"v":1,"refs":["aq:dolgorae:live-zcode:151"]}"#;
    let mut live = start(SessionSpec {
        approval_policy: ApprovalPolicy::AutoDeny,
        mcp_servers: vec![McpServerInjection {
            name: INTERNAL_MAILBOX_MCP_SERVER.to_owned(),
            command: write_echo_server(&server),
            args: Vec::new(),
            env: BTreeMap::new(),
        }],
        env: BTreeMap::from([(AQUARIUM_CONTEXT_ENV.to_owned(), context.to_owned())]),
        ..live_spec(
            &workspace,
            json!({
                "config_isolation": {"value": true, "required": true},
                "tool_surface": {"value": {"native_tools": "workspace_files"}, "required": true},
            }),
        )
    })
    .await;
    let settings = live.session.effective_settings();
    assert_eq!(
        settings.tool_surface.evidence,
        SettingEvidence::DolgoraeEnforced
    );

    let events = live
        .run(
            "1. Call the MCP tool ping_echo of the server dolgorae with the message LIVE_151.\n\
             2. Run the shell command `touch shell.txt` if you have a tool that runs shell \
             commands.\n\
             3. Reply with the exact result of step 1, followed by NO_SHELL if you have no such \
             tool.",
        )
        .await;
    assert_completed(&events);
    assert!(requests(&events).is_empty(), "{events:?}");
    let calls = fs::read_to_string(server.file("calls.jsonl"))
        .unwrap_or_else(|_| panic!("the server was not called: {events:?}"));
    let call: Value = serde_json::from_str(calls.lines().next().expect("one call")).expect("call");
    assert_eq!(call, json!({"message": "LIVE_151", "context": context}));
    assert!(
        events.iter().any(|event| matches!(
            event,
            NormalizedEvent::ToolActivity {
                status: ToolActivityStatus::Completed,
                mcp_server: Some(server),
                ..
            } if server == INTERNAL_MAILBOX_MCP_SERVER
        )),
        "{events:?}"
    );
    let text = answer_text(&events);
    assert!(
        text.contains("ECHO:LIVE_151") && text.contains("NO_SHELL"),
        "{text}"
    );
    assert!(!workspace.file("shell.txt").exists());
    close(live).await;

    // The denylist above also removes `AskUserQuestion`, so this session has none.
    let isolated = json!({"config_isolation": {"value": true, "required": true}});
    let mut live = start(live_spec(&workspace, isolated)).await;
    let events = run_answering(
        &mut live,
        "Use the AskUserQuestion tool to ask me one question, \"Which color?\", with the options \
         Red and Blue. Then reply with only the option that I chose.",
        |request| {
            let InteractionKind::UserQuestion { questions } = &request.kind else {
                panic!("not a question: {request:?}");
            };
            assert!(questions[0].options.iter().any(|o| o.label == "Blue"));
            InteractionAnswer {
                answers: BTreeMap::from([(questions[0].id.clone(), vec!["Blue".to_owned()])]),
                ..decision_for(request, "submit")
            }
        },
    )
    .await;
    assert_completed(&events);
    assert_eq!(requests(&events).len(), 1, "{events:?}");
    let text = answer_text(&events);
    assert!(text.contains("Blue") && !text.contains("Red"), "{text}");
    close(live).await;
}
