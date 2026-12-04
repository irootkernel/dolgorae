use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command as StdCommand;
use std::time::Duration;

use dolgorae_spi::{
    AccessMode, AgentDriver, ApprovalPolicy, DriverError, DriverErrorKind, LeaderExitStatus,
    NormalizedEvent, OutputSchemaSupport, PgidEmptyStatus, ResumeSpec, SessionSpec, SettingScope,
    TurnInput, TurnTerminalStatus, WebToolMode,
};
use driver_codex_app::CodexDriver;
use serde_json::Value;
use uuid::Uuid;

const API_KEY_VARS: [&str; 5] = [
    "ANTHROPIC_API_KEY",
    "CLAUDE_API_KEY",
    "OPENAI_API_KEY",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
];

fn fake_codex_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fake_codex.py")
}

fn temp_dir(label: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("dolgorae-codex-runtime-{label}-{}", Uuid::now_v7()));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

fn base_spec(workspace: PathBuf) -> SessionSpec {
    SessionSpec {
        workspace,
        role_instructions: Some("Be concise.".to_owned()),
        model: Some("gpt-5".to_owned()),
        effort: None,
        access: AccessMode::ReadOnly,
        approval_policy: ApprovalPolicy::AutoDeny,
        output_schema: None,
        mcp_servers: Vec::new(),
        env: BTreeMap::new(),
        constraints: Default::default(),
    }
}

/// Wrapper executable that dumps provider API keys, AQUARIUM_CONTEXT, DOLGORAE_*,
/// and a preserved sentinel var to JSONL before exec'ing `fake_codex.py`.
fn make_env_inspector_wrapper(dir: &Path, dump_path: &Path) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let wrapper = dir.join("inspect-codex-env.py");
    let script = format!(
        r#"#!/usr/bin/env python3
import json, os, sys

dump_path = {dump_path:?}
keys = [
    "ANTHROPIC_API_KEY",
    "CLAUDE_API_KEY",
    "OPENAI_API_KEY",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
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

os.execvp("python3", ["python3", {fake_bin:?}, *sys.argv[1:]])
"#,
        dump_path = dump_path.to_string_lossy(),
        fake_bin = fake_codex_bin().to_string_lossy(),
    );
    std::fs::write(&wrapper, script).expect("write inspector wrapper");
    let mut perms = std::fs::metadata(&wrapper).expect("stat").permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&wrapper, perms).expect("chmod");
    wrapper
}

#[tokio::test]
async fn strips_all_five_api_keys_and_enforces_aquarium_context_across_probe_start_and_resume() {
    if std::env::var("DG_CODEX_RUNTIME_ENV_SEEDED").as_deref() != Ok("1") {
        let dir = temp_dir("api-key-strip");
        let dump_file = dir.join("env_records.jsonl");
        let exe = std::env::current_exe().expect("current_exe");
        let mut cmd = StdCommand::new(exe);
        cmd.env("DG_CODEX_RUNTIME_ENV_SEEDED", "1")
            .env("DG_RUNTIME_ENV_DUMP", &dump_file)
            .env("DG_PRESERVED_SENTINEL", "keep-oauth-env")
            .env(
                "AQUARIUM_CONTEXT",
                r#"{"v":1,"refs":["aq:daemon:poison:inherited"]}"#,
            )
            .env("DOLGORAE_ACTOR_TOKEN", "poison-actor-token");
        for key in API_KEY_VARS {
            cmd.env(key, format!("sk-poison-{key}"));
        }
        cmd.args([
            "--exact",
            "strips_all_five_api_keys_and_enforces_aquarium_context_across_probe_start_and_resume",
            "--nocapture",
        ]);
        let status = cmd.status().expect("spawn seeded child test");
        assert!(status.success(), "seeded child test failed");
        let _ = std::fs::remove_dir_all(&dir);
        return;
    }

    // Confirm parent process genuinely holds all seeded variables before driver calls.
    for key in API_KEY_VARS {
        assert!(std::env::var(key).is_ok(), "parent must have {key}");
    }
    assert!(std::env::var("AQUARIUM_CONTEXT").is_ok());
    assert!(std::env::var("DOLGORAE_ACTOR_TOKEN").is_ok());

    let dump_file = PathBuf::from(std::env::var("DG_RUNTIME_ENV_DUMP").unwrap());
    let dir = temp_dir("ws");
    let wrapper = make_env_inspector_wrapper(&dir, &dump_file);
    let driver = CodexDriver::with_binary(wrapper);

    // 1. probe(): strips all 5 API keys, AQUARIUM_CONTEXT, and DOLGORAE_ACTOR_TOKEN.
    let caps = driver.probe().await.expect("probe");
    assert!(caps.available);

    // 2. start_session() with explicit AQUARIUM_CONTEXT + attempted API-key & DOLGORAE_* injection.
    let start_ctx =
        r#"{"v":1,"refs":["aq:dolgorae:session:sess-109","aq:dolgorae:root-session:sess-109"]}"#;
    let mut start_spec = base_spec(dir.clone());
    start_spec
        .env
        .insert("AQUARIUM_CONTEXT".to_owned(), start_ctx.to_owned());
    start_spec
        .env
        .insert("DOLGORAE_LEAK".to_owned(), "blocked".to_owned());
    for key in API_KEY_VARS {
        start_spec
            .env
            .insert(key.to_owned(), format!("sk-spec-{key}"));
    }
    let s1 = driver.start_session(start_spec).await.expect("start s1");
    s1.close().await.expect("close s1");

    // 3. start_session() with empty env removes inherited AQUARIUM_CONTEXT and all 5 API keys.
    let s2 = driver
        .start_session(base_spec(dir.clone()))
        .await
        .expect("start s2");
    s2.close().await.expect("close s2");

    // 4. resume_session() with explicit AQUARIUM_CONTEXT replaces inherited context & strips API keys.
    let resume_ctx = r#"{"v":1,"refs":["aq:dolgorae:session:sess-109","aq:dolgorae:root-session:sess-109","aq:podway:task:t-109"]}"#;
    let mut resume_env = BTreeMap::new();
    resume_env.insert("AQUARIUM_CONTEXT".to_owned(), resume_ctx.to_owned());
    for key in API_KEY_VARS {
        resume_env.insert(key.to_owned(), format!("sk-resume-{key}"));
    }
    let s3 = driver
        .resume_session(ResumeSpec {
            provider_session_id: "thr-resumed-109".to_owned(),
            workspace: dir.clone(),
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

    // 5. resume_session() with empty env removes inherited AQUARIUM_CONTEXT and all 5 API keys.
    let s4 = driver
        .resume_session(ResumeSpec {
            provider_session_id: "thr-resumed-empty-109".to_owned(),
            workspace: dir.clone(),
            role_instructions: None,
            model: None,
            effort: None,
            access: AccessMode::ReadOnly,
            approval_policy: ApprovalPolicy::AutoDeny,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: Default::default(),
        })
        .await
        .expect("resume s4");
    s4.close().await.expect("close s4");

    let records: Vec<Value> = std::fs::read_to_string(&dump_file)
        .expect("read env records")
        .lines()
        .map(|l| serde_json::from_str(l).expect("valid json"))
        .collect();
    assert_eq!(records.len(), 5, "expected 5 spawns: {records:?}");

    for (idx, rec) in records.iter().enumerate() {
        for key in API_KEY_VARS {
            assert!(
                rec[key].is_null(),
                "spawn #{idx} leaked {key}: {}",
                rec[key]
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

    assert!(
        records[0]["AQUARIUM_CONTEXT"].is_null(),
        "probe strips context"
    );
    assert_eq!(records[1]["AQUARIUM_CONTEXT"], start_ctx);
    assert!(
        records[2]["AQUARIUM_CONTEXT"].is_null(),
        "empty start strips context"
    );
    assert_eq!(records[3]["AQUARIUM_CONTEXT"], resume_ctx);
    assert!(
        records[4]["AQUARIUM_CONTEXT"].is_null(),
        "empty resume strips context"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn close_records_leader_exit_and_empty_pgid_proof() {
    let dir = temp_dir("exit-proof");
    let driver = CodexDriver::with_binary(fake_codex_bin());
    let mut session = driver
        .start_session(base_spec(dir.clone()))
        .await
        .expect("start codex session");

    let mut rx = session.take_events().expect("take events");
    session
        .send_turn(TurnInput {
            text: "spawn_grandchild".to_owned(),
            effort: None,
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("send_turn");

    let mut gc_pid: Option<u32> = None;
    loop {
        let ev = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("event timeout")
            .expect("event stream open");
        if let NormalizedEvent::AssistantMessage { text, .. } = &ev
            && let Some(pid) = text
                .strip_prefix("GRANDCHILD_PID=")
                .and_then(|s| s.parse::<u32>().ok())
        {
            gc_pid = Some(pid);
        }
        if matches!(ev, NormalizedEvent::TurnCompleted { .. }) {
            break;
        }
    }

    let gc_pid = gc_pid.expect("grandchild pid must be reported");
    let is_alive = |pid: u32| {
        StdCommand::new("/bin/kill")
            .args(["-0", &pid.to_string()])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .expect("kill -0")
            .success()
    };
    assert!(
        is_alive(gc_pid),
        "grandchild pid {gc_pid} must remain alive after turn completion before close()"
    );

    let proof = session.close().await.expect("close");
    assert!(proof.pgid.is_some());
    assert_ne!(proof.leader_exit, LeaderExitStatus::Unknown);
    assert_eq!(proof.pgid_empty, PgidEmptyStatus::Empty);
    assert_eq!(
        session
            .close()
            .await
            .expect("second close returns same proof"),
        proof
    );
    assert!(
        !is_alive(gc_pid),
        "grandchild pid {gc_pid} must be terminated after close()"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn codex_conformance_features_eof_open_turn_errors_single_turn_and_failed_submission() {
    let dir = temp_dir("conformance");
    let driver = CodexDriver::with_binary(fake_codex_bin());

    // 1. Structured DriverFeatures.
    let caps = driver.probe().await.expect("probe");
    assert!(caps.available);
    assert_eq!(
        caps.features.output_schema,
        OutputSchemaSupport::NativePerTurn
    );
    assert_eq!(caps.features.model_scope, SettingScope::PerTurn);
    assert_eq!(caps.features.effort_scope, SettingScope::PerTurn);
    assert_eq!(caps.features.interactive_approval, Some(true));
    assert_eq!(caps.features.mcp_injection, Some(true));
    assert_eq!(caps.features.resume, Some(true));
    assert_eq!(caps.features.non_persistent_history, Some(true));
    assert_eq!(caps.features.read_roots, Some(false));
    assert_eq!(caps.features.web_tool_mode, WebToolMode::SearchAndFetch);
    assert_eq!(caps.features.workspace_file_deletion, Some(true));

    // 2. SessionCapabilities + failed submission invariant + classified errors + single active turn.
    let mut session = driver
        .start_session(base_spec(dir.clone()))
        .await
        .expect("start session");
    let sess_caps = session.session_capabilities();
    assert_eq!(sess_caps.resume, Some(true));
    assert_eq!(sess_caps.effort_scope, SettingScope::PerTurn);
    assert_eq!(sess_caps.default_effort.as_deref(), Some("medium"));

    let mut rx = session.take_events().expect("take events");

    // Failed submission: synchronous JSON-RPC rejection preserves native_code, emits no TurnStarted,
    // and releases the active-turn reservation.
    let err = session
        .send_turn(TurnInput {
            text: "reject_turn_quota".to_owned(),
            effort: Some("high".to_owned()),
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect_err("quota rejection must fail send_turn");
    assert_eq!(err.kind(), DriverErrorKind::Quota);
    assert_eq!(err.native_code(), Some("usageLimitExceeded"));
    assert!(
        matches!(
            err,
            DriverError::Classified {
                kind: DriverErrorKind::Quota,
                ..
            }
        ),
        "expected DriverError::Classified(Quota), got {err:?}"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(80), rx.recv())
            .await
            .is_err(),
        "failed submission must emit no TurnStarted or TurnCompleted event"
    );

    // Reservation was released: subsequent turn succeeds and reports effort_applied = Some(true).
    let ack = session
        .send_turn(TurnInput {
            text: "classified_errors".to_owned(),
            effort: Some("high".to_owned()),
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("subsequent turn after failed submission");
    assert_eq!(ack.effort_applied, Some(true));

    let mut classified = Vec::new();
    loop {
        let ev = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("event timeout")
            .expect("event stream");
        match ev {
            NormalizedEvent::Error {
                error_kind,
                native_code,
                will_retry,
                ..
            } => classified.push((error_kind, native_code, will_retry)),
            NormalizedEvent::TurnCompleted {
                status: TurnTerminalStatus::Completed,
                ..
            } => break,
            _ => {}
        }
    }
    assert_eq!(
        classified,
        vec![
            (
                DriverErrorKind::Auth,
                Some("unauthorized".to_owned()),
                false
            ),
            (
                DriverErrorKind::RateLimit,
                Some("rateLimitExceeded".to_owned()),
                true
            ),
            (
                DriverErrorKind::ProviderErrorUnknown,
                Some("vendorFutureFault".to_owned()),
                false
            ),
        ]
    );

    // Single active turn invariant: second turn while active fails cleanly without overwriting turn 1.
    let active_ack = session
        .send_turn(TurnInput {
            text: "interrupt_me".to_owned(),
            effort: None,
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("start active turn");
    assert_eq!(active_ack.effort_applied, None);

    let dup_err = session
        .send_turn(TurnInput {
            text: "second_turn".to_owned(),
            effort: None,
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect_err("second concurrent turn must be rejected");
    assert!(matches!(dup_err, DriverError::Cancelled));

    session
        .interrupt_turn(&active_ack.turn_id)
        .await
        .expect("interrupt first turn");
    loop {
        let ev = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("interrupt timeout")
            .expect("stream");
        if matches!(
            ev,
            NormalizedEvent::TurnCompleted {
                turn_id,
                status: TurnTerminalStatus::Interrupted,
                ..
            } if turn_id == active_ack.turn_id
        ) {
            break;
        }
    }

    // Concurrent close() awaits shared shutdown and returns identical ExitProof.
    let session = std::sync::Arc::new(session);
    let (p1, p2) = tokio::join!(session.close(), session.close());
    let p1 = p1.expect("close 1");
    let p2 = p2.expect("close 2");
    assert_eq!(p1, p2);
    assert_eq!(p1.pgid_empty, PgidEmptyStatus::Empty);

    // 3. Unexpected process exit / EOF closes open turn with TurnCompleted(Failed) BEFORE SessionClosed.
    let mut crash_sess = driver
        .start_session(base_spec(dir.clone()))
        .await
        .expect("start crash session");
    let mut crash_rx = crash_sess.take_events().expect("take events");
    let crash_ack = crash_sess
        .send_turn(TurnInput {
            text: "crash_now".to_owned(),
            effort: None,
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("send crash_now");

    let mut ordered = Vec::new();
    while let Ok(Some(ev)) = tokio::time::timeout(Duration::from_secs(5), crash_rx.recv()).await {
        let done = matches!(ev, NormalizedEvent::SessionClosed { .. });
        ordered.push(ev);
        if done {
            break;
        }
    }
    let tc_idx = ordered
        .iter()
        .position(|e| {
            matches!(
                e,
                NormalizedEvent::TurnCompleted {
                    turn_id,
                    status: TurnTerminalStatus::Failed,
                    ..
                } if turn_id == &crash_ack.turn_id
            )
        })
        .expect("open turn must emit TurnCompleted(Failed) on EOF/crash");
    let sc_idx = ordered
        .iter()
        .position(|e| matches!(e, NormalizedEvent::SessionClosed { .. }))
        .expect("EOF/crash must emit SessionClosed");
    assert!(
        tc_idx < sc_idx,
        "TurnCompleted(Failed) at {tc_idx} must precede SessionClosed at {sc_idx}: {ordered:?}"
    );
    // close() after unexpected process crash still records ExitProof cleanly (L10).
    let crash_proof = crash_sess.close().await.expect("close after crash");
    assert_eq!(crash_proof.leader_exit, LeaderExitStatus::Code { code: 42 });
    assert_eq!(crash_proof.pgid_empty, PgidEmptyStatus::Empty);

    // 4. F1: ack_then_exit (stdout EOF immediately after turn/start response, before turn/started).
    let mut race_sess = driver
        .start_session(base_spec(dir.clone()))
        .await
        .expect("start ack_then_exit session");
    let mut race_rx = race_sess.take_events().expect("take events");
    let race_ack = race_sess
        .send_turn(TurnInput {
            text: "ack_then_exit".to_owned(),
            effort: None,
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("ack_then_exit must return Ok(TurnAck) once response arrives");
    assert_eq!(race_ack.turn_id, "turn-1");
    let mut race_events = Vec::new();
    while let Ok(Some(ev)) = tokio::time::timeout(Duration::from_secs(5), race_rx.recv()).await {
        let done = matches!(ev, NormalizedEvent::SessionClosed { .. });
        race_events.push(ev);
        if done {
            break;
        }
    }
    let race_tc = race_events
        .iter()
        .position(|e| {
            matches!(
                e,
                NormalizedEvent::TurnCompleted {
                    turn_id,
                    status: TurnTerminalStatus::Failed,
                    ..
                } if turn_id == "turn-1"
            )
        })
        .expect("ack_then_exit must emit TurnCompleted(Failed) before SessionClosed");
    let race_sc = race_events
        .iter()
        .position(|e| matches!(e, NormalizedEvent::SessionClosed { .. }))
        .expect("ack_then_exit must emit SessionClosed");
    assert!(
        race_tc < race_sc,
        "TurnCompleted(Failed) at {race_tc} must precede SessionClosed at {race_sc}: {race_events:?}"
    );
    // L10: Calling send_turn after EOF/SessionClosed fails fast with ProcessExited.
    let post_eof_err = race_sess
        .send_turn(TurnInput {
            text: "after_eof".to_owned(),
            effort: None,
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect_err("send_turn after EOF must fail with ProcessExited");
    assert!(matches!(post_eof_err, DriverError::ProcessExited(_)));
    let race_proof = race_sess.close().await.expect("close after ack_then_exit");
    assert_eq!(race_proof.leader_exit, LeaderExitStatus::Code { code: 42 });
    assert_eq!(race_proof.pgid_empty, PgidEmptyStatus::Empty);

    // 5. L10: Overlapping send_turn calls hit submitting guard and reject with Cancelled (409).
    let mut overlap_sess = driver
        .start_session(base_spec(dir.clone()))
        .await
        .expect("start overlap session");
    let mut overlap_rx = overlap_sess.take_events().expect("take events");
    let overlap_sess = std::sync::Arc::new(overlap_sess);
    let s1 = std::sync::Arc::clone(&overlap_sess);
    let first = tokio::spawn(async move {
        s1.send_turn(TurnInput {
            text: "slow_turn_ack".to_owned(),
            effort: None,
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    let second_err = overlap_sess
        .send_turn(TurnInput {
            text: "overlapping".to_owned(),
            effort: None,
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect_err("overlapping send_turn must be rejected");
    assert!(matches!(second_err, DriverError::Cancelled));
    let first_ack = first.await.unwrap().expect("first slow_turn_ack succeeds");
    loop {
        let ev = tokio::time::timeout(Duration::from_secs(5), overlap_rx.recv())
            .await
            .expect("overlap timeout")
            .expect("stream");
        if matches!(
            ev,
            NormalizedEvent::TurnCompleted {
                turn_id,
                status: TurnTerminalStatus::Completed,
                ..
            } if turn_id == first_ack.turn_id
        ) {
            break;
        }
    }
    overlap_sess.close().await.expect("close overlap");

    let _ = std::fs::remove_dir_all(&dir);
}
