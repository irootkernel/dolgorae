use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command as StdCommand;
use std::time::Duration;

use dolgorae_driver_runtime::{LeaderExitStatus, PgidEmptyStatus};
use dolgorae_spi::{
    AccessMode, AgentDriver, ApprovalPolicy, DriverSession, NormalizedEvent, ResumeSpec,
    SessionSpec, TurnInput,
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
        .launch_codex_session(None, base_spec(dir.clone()))
        .await
        .expect("launch concrete codex session");
    assert!(session.last_exit_proof().is_none());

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

    session.close().await.expect("close");
    let proof = session
        .last_exit_proof()
        .expect("exit proof recorded after close");
    assert!(proof.pgid.is_some());
    assert_ne!(proof.leader_exit, LeaderExitStatus::Unknown);
    assert_eq!(proof.pgid_empty, PgidEmptyStatus::Empty);
    assert!(
        !is_alive(gc_pid),
        "grandchild pid {gc_pid} must be terminated after close()"
    );

    let _ = std::fs::remove_dir_all(&dir);
}
