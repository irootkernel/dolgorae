//! Shared-runtime integration tests for `driver-agy-acp`:
//! - Child environment hygiene (5 API keys, `DOLGORAE_*`, `AQUARIUM_CONTEXT`) across
//!   `probe`, `start_session`, and `resume_session`.
//! - Real `ExitProof` (`pgid`, `leader_exit`, `pgid_empty`), concurrent & idempotent
//!   `close()`, crash exit-code capture, and grandchild reaping.
//! - Binary identity reporting in `effective_settings().driver_binary`.

use std::collections::BTreeMap;
use std::fs;
use std::ops::Deref;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command as StdCommand;
use std::sync::Arc;
use std::time::Duration;

use dolgorae_driver_runtime::sha256_file;
use dolgorae_spi::{
    AccessMode, AgentDriver, ApprovalPolicy, LeaderExitStatus, NormalizedEvent, PgidEmptyStatus,
    ResumeSpec, SessionSpec, SettingEvidence, TurnInput,
};
use driver_agy_acp::AgyDriver;
use serde_json::{Value, json};
use uuid::Uuid;

const API_KEY_VARS: [&str; 5] = [
    "ANTHROPIC_API_KEY",
    "CLAUDE_API_KEY",
    "OPENAI_API_KEY",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
];

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn new(label: &str) -> Self {
        let dir =
            std::env::temp_dir().join(format!("dolgorae-agy-runtime-{label}-{}", Uuid::now_v7()));
        fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
    }
}

impl Deref for TempDirGuard {
    type Target = Path;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn fake_agy_script() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fake_agy_acp.py")
}

fn base_spec(workspace: PathBuf) -> SessionSpec {
    SessionSpec {
        workspace,
        role_instructions: None,
        model: None,
        effort: None,
        access: AccessMode::WorkspaceWrite,
        approval_policy: ApprovalPolicy::Interactive,
        output_schema: None,
        mcp_servers: Vec::new(),
        env: BTreeMap::new(),
        constraints: Default::default(),
    }
}

fn make_wrapper(
    dir: &Path,
    name: &str,
    extra_env: &[(&str, &str)],
    dump_path: Option<&Path>,
    version_override: Option<&str>,
) -> PathBuf {
    let wrapper = dir.join(name);
    let dump_block = match dump_path {
        Some(path) => format!(
            r#"dump_path = {path:?}
keys = [
    "ANTHROPIC_API_KEY",
    "CLAUDE_API_KEY",
    "OPENAI_API_KEY",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "GOOGLE_GENAI_USE_VERTEXAI",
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
"#,
            path = path.to_string_lossy()
        ),
        None => String::new(),
    };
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
import json, os, sys

{dump_block}{env_block}{version_block}os.execvp("python3", ["python3", {fake_bin:?}, *sys.argv[1:]])
"#,
        fake_bin = fake_agy_script().to_string_lossy(),
    );
    fs::write(&wrapper, script).expect("write wrapper");
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o755)).expect("chmod wrapper");
    wrapper
}

fn pid_is_alive(pid: u32) -> bool {
    StdCommand::new("/bin/kill")
        .args(["-0", &pid.to_string()])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

#[tokio::test]
async fn strips_all_five_api_keys_and_enforces_aquarium_context_across_probe_start_and_resume() {
    if std::env::var("DG_AGY_RUNTIME_ENV_SEEDED").as_deref() != Ok("1") {
        let dir = TempDirGuard::new("api-key-strip");
        let dump_file = dir.join("env_records.jsonl");
        let ran_file = dir.join("child_ran");
        let exe = std::env::current_exe().expect("current_exe");
        let mut cmd = StdCommand::new(exe);
        cmd.env("DG_AGY_RUNTIME_ENV_SEEDED", "1")
            .env("GOOGLE_GENAI_USE_VERTEXAI", "1")
            .env("DG_AGY_RUNTIME_ENV_DUMP", &dump_file)
            .env("DG_AGY_RUNTIME_RAN_MARKER", &ran_file)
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
        assert!(
            ran_file.exists(),
            "seeded --exact child filter matched zero tests"
        );
        let dumped = fs::read_to_string(&dump_file).expect("read child dump_file");
        assert_eq!(dumped.lines().count(), 5, "expected 5 spawn dump lines");
        return;
    }

    for key in API_KEY_VARS {
        assert!(std::env::var(key).is_ok(), "parent must have {key}");
    }
    assert!(std::env::var("AQUARIUM_CONTEXT").is_ok());
    assert!(std::env::var("DOLGORAE_ACTOR_TOKEN").is_ok());
    assert!(std::env::var("GOOGLE_GENAI_USE_VERTEXAI").is_ok());

    let dump_file = PathBuf::from(std::env::var("DG_AGY_RUNTIME_ENV_DUMP").unwrap());
    let ran_file = PathBuf::from(std::env::var("DG_AGY_RUNTIME_RAN_MARKER").unwrap());
    fs::write(&ran_file, "ok").expect("write child ran marker");
    let dir = TempDirGuard::new("ws");
    let wrapper = make_wrapper(
        &dir,
        "inspect-agy-env.py",
        &[("FAKE_AGY_RESUME", "1"), ("FAKE_AGY_CLOSE", "1")],
        Some(&dump_file),
        None,
    );
    let driver = AgyDriver::with_binary(wrapper);

    // 1. probe(): strips all 5 API keys, AQUARIUM_CONTEXT, and DOLGORAE_ACTOR_TOKEN.
    let caps = driver.probe().await.expect("probe");
    assert!(caps.available);

    // 2. start_session() with explicit AQUARIUM_CONTEXT + attempted API-key & DOLGORAE_* injection.
    let start_ctx =
        r#"{"v":1,"refs":["aq:dolgorae:session:sess-112","aq:dolgorae:root-session:sess-112"]}"#;
    let mut start_spec = base_spec(dir.to_path_buf());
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
    let sid = s1.provider_session_id().to_owned();
    s1.close().await.expect("close s1");

    // 3. start_session() with empty env removes inherited AQUARIUM_CONTEXT and all 5 API keys.
    let s2 = driver
        .start_session(base_spec(dir.to_path_buf()))
        .await
        .expect("start s2");
    s2.close().await.expect("close s2");

    // 4. resume_session() with explicit AQUARIUM_CONTEXT replaces inherited context & strips API keys.
    let resume_ctx = r#"{"v":1,"refs":["aq:dolgorae:session:sess-112","aq:dolgorae:root-session:sess-112","aq:podway:task:t-112"]}"#;
    let mut resume_env = BTreeMap::new();
    resume_env.insert("AQUARIUM_CONTEXT".to_owned(), resume_ctx.to_owned());
    resume_env.insert("DOLGORAE_LEAK".to_owned(), "blocked".to_owned());
    for key in API_KEY_VARS {
        resume_env.insert(key.to_owned(), format!("sk-resume-{key}"));
    }
    let s3 = driver
        .resume_session(ResumeSpec {
            provider_session_id: sid.clone(),
            workspace: dir.to_path_buf(),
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

    // 5. resume_session() with empty env removes inherited AQUARIUM_CONTEXT and all 5 API keys.
    let s4 = driver
        .resume_session(ResumeSpec {
            provider_session_id: sid,
            workspace: dir.to_path_buf(),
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
        assert!(
            rec["GOOGLE_GENAI_USE_VERTEXAI"].is_null(),
            "spawn #{idx} leaked GOOGLE_GENAI_USE_VERTEXAI"
        );
        assert_eq!(
            rec["DG_PRESERVED_SENTINEL"], "keep-oauth-env",
            "spawn #{idx} must preserve base OS env"
        );
        assert_eq!(rec["has_path"], true, "spawn #{idx} must preserve PATH");
    }

    assert_eq!(records[0]["args"], json!(["--version"]));
    for (idx, rec) in records.iter().enumerate().skip(1) {
        assert_eq!(
            rec["args"],
            json!(["acp", "--stdio", "--process-per-session"]),
            "spawn #{idx} unexpected args"
        );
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
}

#[tokio::test]
async fn close_records_exit_proof_reaps_grandchild_and_is_concurrent_and_idempotent() {
    let dir = TempDirGuard::new("exit-proof");

    // 1. SIGTERM-ignoring process with grandchild: concurrent close() shares identical
    //    SIGKILL ExitProof, reaps grandchild, and sequential close() is idempotent.
    {
        let pid_file = dir.join("gc-ignore-term.pid");
        let wrapper = make_wrapper(
            &dir,
            "fake-agy-ignore-term.py",
            &[
                ("FAKE_AGY_SCENARIO", "ignore_term"),
                ("FAKE_AGY_CLOSE", "0"),
                ("FAKE_AGY_GRANDCHILD_PID_FILE", &pid_file.to_string_lossy()),
            ],
            None,
            None,
        );
        let driver = AgyDriver::with_binary(wrapper);
        let session = Arc::new(
            driver
                .start_session(base_spec(dir.to_path_buf()))
                .await
                .expect("start ignore_term"),
        );
        // Enter the `ignore_term` sleep loop so stdin EOF does not exit early and SIGKILL escalation is exercised.
        session
            .send_turn(TurnInput {
                text: "block".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            })
            .await
            .expect("send_turn ignore_term");
        tokio::time::sleep(Duration::from_millis(50)).await;

        let gc_pid: u32 = fs::read_to_string(&pid_file)
            .expect("read grandchild pid")
            .trim()
            .parse()
            .expect("parse grandchild pid");
        assert!(pid_is_alive(gc_pid), "grandchild {gc_pid} should be alive");

        let (p1, p2) = tokio::join!(session.close(), session.close());
        let p1 = p1.expect("close 1");
        let p2 = p2.expect("close 2");
        assert_eq!(p1, p2);
        assert!(p1.pgid.is_some());
        assert_eq!(p1.leader_exit, LeaderExitStatus::Signal { signal: 9 });
        assert_eq!(p1.pgid_empty, PgidEmptyStatus::Empty);

        let p3 = session.close().await.expect("idempotent close 3");
        assert_eq!(p3, p1);
        assert!(
            !pid_is_alive(gc_pid),
            "grandchild {gc_pid} must be reaped after close()"
        );
    }

    // 2. Concurrent close() with advertised session/close sends session/close cleanly once
    //    before SIGTERM and returns identical ExitProof to all callers.
    {
        let log_file = dir.join("concurrent-close.jsonl");
        let wrapper = make_wrapper(
            &dir,
            "fake-agy-close-rpc.py",
            &[
                ("FAKE_AGY_SCENARIO", "basic"),
                ("FAKE_AGY_CLOSE", "1"),
                ("FAKE_AGY_LOG", &log_file.to_string_lossy()),
            ],
            None,
            None,
        );
        let driver = AgyDriver::with_binary(wrapper);
        let session = Arc::new(
            driver
                .start_session(base_spec(dir.to_path_buf()))
                .await
                .expect("start close-rpc"),
        );
        let (p1, p2) = tokio::join!(session.close(), session.close());
        let p1 = p1.expect("close 1");
        let p2 = p2.expect("close 2");
        assert_eq!(p1, p2);
        assert!(p1.pgid.is_some());
        assert_ne!(p1.leader_exit, LeaderExitStatus::Unknown);
        assert_eq!(p1.pgid_empty, PgidEmptyStatus::Empty);

        let close_rpcs = fs::read_to_string(&log_file)
            .expect("read log")
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str::<Value>(l).expect("valid json"))
            .filter(|r| r["event"] == "stdin" && r["msg"]["method"] == "session/close")
            .count();
        assert_eq!(
            close_rpcs, 1,
            "concurrent close() must issue session/close once"
        );
    }

    // 3. close() after unexpected process crash records the exact exit code (42).
    {
        let wrapper = make_wrapper(
            &dir,
            "fake-agy-crash.py",
            &[("FAKE_AGY_SCENARIO", "unknown_and_crash")],
            None,
            None,
        );
        let driver = AgyDriver::with_binary(wrapper);
        let mut session = driver
            .start_session(base_spec(dir.to_path_buf()))
            .await
            .expect("start crash");
        let mut rx = session.take_events().expect("take events");
        session
            .send_turn(TurnInput {
                text: "crash".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            })
            .await
            .expect("send_turn");
        loop {
            let ev = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .expect("event timeout")
                .expect("event stream");
            if matches!(ev, NormalizedEvent::SessionClosed { .. }) {
                break;
            }
        }
        let proof = session.close().await.expect("close after crash");
        assert!(proof.pgid.is_some());
        assert_eq!(proof.leader_exit, LeaderExitStatus::Code { code: 42 });
        assert_eq!(proof.pgid_empty, PgidEmptyStatus::Empty);
    }
}

#[tokio::test]
async fn effective_settings_reports_driver_binary_identity_with_and_without_probe() {
    let dir = TempDirGuard::new("bin-id");
    let wrapper = make_wrapper(
        &dir,
        "fake-agy-id.py",
        &[("FAKE_AGY_SCENARIO", "basic"), ("FAKE_AGY_RESUME", "1")],
        None,
        Some("1.5.25-probed"),
    );
    let expected_path = fs::canonicalize(&wrapper)
        .expect("canonicalize wrapper")
        .to_string_lossy()
        .into_owned();
    let expected_sha = sha256_file(&wrapper).expect("sha256");

    let driver = AgyDriver::with_binary(wrapper);

    // Without prior probe(): version falls back to trimmed initialize.agentInfo.version.
    let s1 = driver
        .start_session(base_spec(dir.to_path_buf()))
        .await
        .expect("start without probe");
    let sid = s1.provider_session_id().to_owned();
    let id1 = s1.effective_settings().driver_binary;
    assert_eq!(id1.evidence, SettingEvidence::DolgoraeEnforced);
    let val1 = id1.value.expect("driver_binary value");
    assert_eq!(val1.path.as_deref(), Some(expected_path.as_str()));
    assert_eq!(val1.sha256.as_deref(), Some(expected_sha.as_str()));
    assert_eq!(val1.version.as_deref(), Some("1.5.25-fake"));
    assert!(!val1.qualified);
    s1.close().await.expect("close s1");

    // After probe(): running child's initialize.agentInfo.version takes precedence over cached
    // `--version` so a binary upgrade between probe() and start_session() never masks the live
    // child's version, and resume_session reports the same identity and ExitProof.
    let caps = driver.probe().await.expect("probe");
    assert_eq!(caps.cli_version.as_deref(), Some("1.5.25-probed"));
    assert_eq!(caps.qualified_versions, vec!["1.5.25".to_owned()]);
    let s2 = driver
        .start_session(base_spec(dir.to_path_buf()))
        .await
        .expect("start after probe");
    let id2 = s2.effective_settings().driver_binary;
    assert_eq!(id2.evidence, SettingEvidence::DolgoraeEnforced);
    let val2 = id2.value.expect("probed driver_binary value");
    assert_eq!(val2.path.as_deref(), Some(expected_path.as_str()));
    assert_eq!(val2.sha256.as_deref(), Some(expected_sha.as_str()));
    assert_eq!(val2.version.as_deref(), Some("1.5.25-fake"));
    assert!(!val2.qualified);
    s2.close().await.expect("close s2");

    let s3 = driver
        .resume_session(ResumeSpec {
            provider_session_id: sid,
            workspace: dir.to_path_buf(),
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
        .expect("resume after probe");
    let id3 = s3.effective_settings().driver_binary;
    assert_eq!(id3.evidence, SettingEvidence::DolgoraeEnforced);
    assert_eq!(id3.value, Some(val2));
    let proof3 = s3.close().await.expect("close resumed s3");
    assert!(proof3.pgid.is_some());
    assert_eq!(proof3.pgid_empty, PgidEmptyStatus::Empty);

    // Qualified live version ("1.5.25") matches identically with and without prior probe().
    let qual_wrapper = make_wrapper(
        &dir,
        "fake-agy-qualified.py",
        &[
            ("FAKE_AGY_SCENARIO", "basic"),
            ("FAKE_AGY_VERSION", "1.5.25"),
        ],
        None,
        None,
    );
    let qual_driver = AgyDriver::with_binary(qual_wrapper);
    let sq1 = qual_driver
        .start_session(base_spec(dir.to_path_buf()))
        .await
        .expect("start qualified without probe");
    let qval1 = sq1
        .effective_settings()
        .driver_binary
        .value
        .expect("qualified value without probe");
    assert_eq!(qval1.version.as_deref(), Some("1.5.25"));
    assert!(qval1.qualified);
    sq1.close().await.expect("close sq1");

    let qcaps = qual_driver.probe().await.expect("probe qualified");
    assert_eq!(qcaps.cli_version.as_deref(), Some("1.5.25"));
    assert_eq!(qcaps.qualified_versions, vec!["1.5.25".to_owned()]);
    let sq2 = qual_driver
        .start_session(base_spec(dir.to_path_buf()))
        .await
        .expect("start qualified after probe");
    let qval2 = sq2
        .effective_settings()
        .driver_binary
        .value
        .expect("qualified value after probe");
    assert_eq!(qval2.version.as_deref(), Some("1.5.25"));
    assert!(qval2.qualified);
    assert_eq!(qval1, qval2);
    sq2.close().await.expect("close sq2");
}
