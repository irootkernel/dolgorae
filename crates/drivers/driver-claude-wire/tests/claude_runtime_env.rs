//! Shared-runtime integration tests for `driver-claude-wire`:
//! - Child environment hygiene (5 API keys, `DOLGORAE_*`, `AQUARIUM_CONTEXT`) across
//!   `probe`, `start_session`, and `resume_session`.
//! - Binary identity reporting in `effective_settings().driver_binary` with and without
//!   prior `probe()`.
//! - Real `ExitProof` (`pgid`, `leader_exit`, `pgid_empty`), concurrent & idempotent
//!   `close()`, crash exit-code capture, and non-blocking `Drop` grandchild reaping.

use std::collections::BTreeMap;
use std::fs;
use std::ops::Deref;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command as StdCommand;
use std::sync::Arc;
use std::time::{Duration, Instant};

use dolgorae_driver_runtime::sha256_file;
use dolgorae_spi::{
    AccessMode, AgentDriver, ApprovalPolicy, LeaderExitStatus, NormalizedEvent, PgidEmptyStatus,
    ResumeSpec, SessionSpec, SettingEvidence, TurnInput,
};
use driver_claude_wire::ClaudeDriver;
use serde_json::Value;
use uuid::Uuid;

const API_KEY_VARS: [&str; 5] = [
    "OPENAI_API_KEY",
    "ANTHROPIC_API_KEY",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "CLAUDE_API_KEY",
];

const CLAUDE_EXTRA_DENY_VARS: [&str; 4] = [
    "ANTHROPIC_AUTH_TOKEN",
    "CLAUDE_CODE_USE_BEDROCK",
    "CLAUDE_CODE_USE_VERTEX",
    "CLAUDE_CODE_USE_FOUNDRY",
];

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "dolgorae-claude-runtime-{label}-{}",
            Uuid::now_v7()
        ));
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

fn fake_claude_script() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fake_claude.py")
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
    dump_path: Option<&Path>,
    version_override: Option<&str>,
) -> PathBuf {
    let wrapper = dir.join(name);
    let dump_block = match dump_path {
        Some(path) => format!(
            r#"dump_path = {path:?}
keys = [
    "OPENAI_API_KEY",
    "ANTHROPIC_API_KEY",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "CLAUDE_API_KEY",
    "ANTHROPIC_AUTH_TOKEN",
    "CLAUDE_CODE_USE_BEDROCK",
    "CLAUDE_CODE_USE_VERTEX",
    "CLAUDE_CODE_USE_FOUNDRY",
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
    let version_block = match version_override {
        Some(ver) => format!(
            r#"if "--version" in sys.argv[1:]:
    print({ver:?})
    sys.exit(0)
"#
        ),
        None => String::new(),
    };
    let script = format!(
        r#"#!/usr/bin/env python3
import json, os, sys

{dump_block}{version_block}os.execvp("python3", ["python3", {fake_bin:?}, *sys.argv[1:]])
"#,
        fake_bin = fake_claude_script().to_string_lossy(),
    );
    fs::write(&wrapper, script).expect("write wrapper");
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o755)).expect("chmod wrapper");
    wrapper
}

fn make_ignore_term_script(dir: &Path, name: &str, pid_file: &Path) -> PathBuf {
    let script_path = dir.join(name);
    let script = format!(
        r#"#!/usr/bin/env python3
import json, signal, subprocess, sys, time

if "--version" in sys.argv[1:]:
    print("2.1.332 (Fake Ignore-Term)")
    sys.exit(0)
if len(sys.argv) >= 3 and sys.argv[1] == "auth" and sys.argv[2] == "status":
    print(json.dumps({{"loggedIn": True, "authMethod": "claude.ai", "apiKeySource": "none"}}))
    sys.exit(0)

signal.signal(signal.SIGTERM, signal.SIG_IGN)
gc = subprocess.Popen(
    [sys.executable, "-c", "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(60)"],
    stdin=subprocess.DEVNULL,
    stdout=subprocess.DEVNULL,
    stderr=subprocess.DEVNULL,
)
with open({pid_file:?}, "w", encoding="utf-8") as fh:
    fh.write(str(gc.pid))

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    msg = json.loads(line)
    if msg.get("type") == "control_request" and msg.get("request", {{}}).get("subtype") == "initialize":
        resp = {{
            "type": "control_response",
            "response": {{
                "subtype": "success",
                "request_id": msg.get("request_id", ""),
                "response": {{"session_id": "sess-ignore-term"}},
            }},
        }}
        sys.stdout.write(json.dumps(resp) + "\n")
        sys.stdout.flush()
        break

time.sleep(60)
"#,
        pid_file = pid_file.to_string_lossy()
    );
    fs::write(&script_path, script).expect("write ignore_term script");
    fs::set_permissions(&script_path, fs::Permissions::from_mode(0o755)).expect("chmod script");
    script_path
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
    if std::env::var("DG_CLAUDE_RUNTIME_ENV_SEEDED").as_deref() != Ok("1") {
        let dir = TempDirGuard::new("api-key-strip");
        let dump_file = dir.join("env_records.jsonl");
        let ran_file = dir.join("child_ran");
        let exe = std::env::current_exe().expect("current_exe");
        let mut cmd = StdCommand::new(exe);
        cmd.env("DG_CLAUDE_RUNTIME_ENV_SEEDED", "1")
            .env("DG_CLAUDE_RUNTIME_ENV_DUMP", &dump_file)
            .env("DG_CLAUDE_RUNTIME_RAN_MARKER", &ran_file)
            .env("DG_PRESERVED_SENTINEL", "keep-oauth-env")
            .env(
                "AQUARIUM_CONTEXT",
                r#"{"v":1,"refs":["aq:daemon:poison:inherited"]}"#,
            )
            .env("DOLGORAE_ACTOR_TOKEN", "poison-actor-token");
        for key in API_KEY_VARS {
            cmd.env(key, format!("sk-poison-{key}"));
        }
        for key in CLAUDE_EXTRA_DENY_VARS {
            cmd.env(key, format!("poison-{key}"));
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
        assert_eq!(dumped.lines().count(), 12, "expected 12 spawn dump lines");
        return;
    }

    for key in API_KEY_VARS {
        assert!(std::env::var(key).is_ok(), "parent must have {key}");
    }
    assert!(std::env::var("AQUARIUM_CONTEXT").is_ok());
    assert!(std::env::var("DOLGORAE_ACTOR_TOKEN").is_ok());

    let dump_file = PathBuf::from(std::env::var("DG_CLAUDE_RUNTIME_ENV_DUMP").unwrap());
    let ran_file = PathBuf::from(std::env::var("DG_CLAUDE_RUNTIME_RAN_MARKER").unwrap());
    fs::write(&ran_file, "ok").expect("write child ran marker");
    let dir = TempDirGuard::new("ws");
    let wrapper = make_wrapper(&dir, "inspect-claude-env.py", Some(&dump_file), None);
    let driver = ClaudeDriver::with_binary(wrapper);

    // 1. probe(): strips all 5 API keys, AQUARIUM_CONTEXT, and DOLGORAE_ACTOR_TOKEN.
    let caps = driver.probe().await.expect("probe");
    assert!(caps.available);

    // 2. start_session() with explicit AQUARIUM_CONTEXT + attempted API-key & DOLGORAE_* injection.
    let start_ctx =
        r#"{"v":1,"refs":["aq:dolgorae:session:sess-115","aq:dolgorae:root-session:sess-115"]}"#;
    let mut start_spec = base_spec(dir.to_path_buf());
    start_spec
        .env
        .insert("AQUARIUM_CONTEXT".to_owned(), start_ctx.to_owned());
    start_spec
        .env
        .insert("DOLGORAE_LEAK".to_owned(), "blocked".to_owned());
    for key in API_KEY_VARS.into_iter().chain(CLAUDE_EXTRA_DENY_VARS) {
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
    let resume_ctx = r#"{"v":1,"refs":["aq:dolgorae:session:sess-115","aq:dolgorae:root-session:sess-115","aq:podway:task:t-115"]}"#;
    let mut resume_env = BTreeMap::new();
    resume_env.insert("AQUARIUM_CONTEXT".to_owned(), resume_ctx.to_owned());
    resume_env.insert("DOLGORAE_LEAK".to_owned(), "blocked".to_owned());
    for key in API_KEY_VARS.into_iter().chain(CLAUDE_EXTRA_DENY_VARS) {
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

    // 6-7. start_session() on a fresh unprobed driver exercises fallback `--version`
    //      probing and must also strip all 5 API keys, DOLGORAE_ACTOR_TOKEN, and AQUARIUM_CONTEXT.
    let unprobed_driver = ClaudeDriver::with_binary(make_wrapper(
        &dir,
        "inspect-claude-env-unprobed.py",
        Some(&dump_file),
        None,
    ));
    let s5 = unprobed_driver
        .start_session(base_spec(dir.to_path_buf()))
        .await
        .expect("start unprobed s5");
    s5.close().await.expect("close s5");

    let records: Vec<Value> = fs::read_to_string(&dump_file)
        .expect("read env records")
        .lines()
        .map(|l| serde_json::from_str(l).expect("valid json"))
        .collect();
    assert_eq!(records.len(), 12, "expected 12 spawns: {records:?}");

    for (idx, rec) in records.iter().enumerate() {
        for key in API_KEY_VARS.into_iter().chain(CLAUDE_EXTRA_DENY_VARS) {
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

    // Spawn order:
    // 0: probe --version
    // 1: s1 auth status --json, 2: s1 session (start_ctx)
    // 3: s2 auth status --json, 4: s2 session (empty env)
    // 5: s3 auth status --json, 6: s3 resume (resume_ctx)
    // 7: s4 auth status --json, 8: s4 resume (empty env)
    // 9: s5 auth status --json, 10: s5 session, 11: fallback --version
    for idx in [0, 1, 3, 4, 5, 7, 8, 9, 10, 11] {
        assert!(
            records[idx]["AQUARIUM_CONTEXT"].is_null(),
            "spawn #{idx} must strip inherited AQUARIUM_CONTEXT: {}",
            records[idx]
        );
    }
    assert_eq!(records[2]["AQUARIUM_CONTEXT"], start_ctx);
    assert_eq!(records[6]["AQUARIUM_CONTEXT"], resume_ctx);
    assert_eq!(records[11]["args"], serde_json::json!(["--version"]));
}

#[tokio::test]
async fn effective_settings_reports_driver_binary_identity_with_and_without_probe() {
    let dir = TempDirGuard::new("bin-id");
    let dump_file = dir.join("spawns.jsonl");
    let wrapper = make_wrapper(
        &dir,
        "fake-claude-id.py",
        Some(&dump_file),
        Some("2.1.332 (Claude Test)"),
    );
    let expected_path = fs::canonicalize(&wrapper)
        .expect("canonicalize wrapper")
        .to_string_lossy()
        .into_owned();
    let expected_sha = sha256_file(&wrapper).expect("sha256");

    // 1. start_session() without prior probe(): falls back to probe_version and populates driver_binary.
    let driver_no_probe = ClaudeDriver::with_binary(wrapper.clone());
    let s1 = driver_no_probe
        .start_session(base_spec(dir.to_path_buf()))
        .await
        .expect("start without probe");
    let sid = s1.provider_session_id().to_owned();
    let id1 = s1.effective_settings().driver_binary;
    assert_eq!(id1.evidence, SettingEvidence::DolgoraeEnforced);
    let val1 = id1.value.expect("driver_binary value without probe");
    assert_eq!(val1.path.as_deref(), Some(expected_path.as_str()));
    assert_eq!(val1.sha256.as_deref(), Some(expected_sha.as_str()));
    assert_eq!(val1.version.as_deref(), Some("2.1.332 (Claude Test)"));
    assert!(!val1.qualified);
    let p1 = s1.close().await.expect("close s1");
    assert!(p1.pgid.is_some());
    assert_ne!(p1.leader_exit, LeaderExitStatus::Unknown);
    assert_eq!(p1.pgid_empty, PgidEmptyStatus::Empty);

    // 2. resume_session() on a fresh driver without prior probe() also populates driver_binary.
    let driver_resume_no_probe = ClaudeDriver::with_binary(wrapper.clone());
    let s2 = driver_resume_no_probe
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
            env: BTreeMap::new(),
            constraints: Default::default(),
        })
        .await
        .expect("resume without probe");
    let id2 = s2.effective_settings().driver_binary;
    assert_eq!(id2.evidence, SettingEvidence::DolgoraeEnforced);
    assert_eq!(id2.value, Some(val1.clone()));
    s2.close().await.expect("close s2");

    // 3. After probe(): start_session() and resume_session() reuse cached version with no extra --version spawn.
    let _ = fs::remove_file(&dump_file);
    let driver_probed = ClaudeDriver::with_binary(wrapper);
    let caps = driver_probed.probe().await.expect("probe");
    assert!(caps.available);
    assert_eq!(caps.cli_version.as_deref(), Some("2.1.332 (Claude Test)"));
    assert_eq!(caps.qualified_versions, vec!["2.1.339"]);

    let s3 = driver_probed
        .start_session(base_spec(dir.to_path_buf()))
        .await
        .expect("start after probe");
    let id3 = s3.effective_settings().driver_binary;
    assert_eq!(id3.evidence, SettingEvidence::DolgoraeEnforced);
    assert_eq!(id3.value, Some(val1.clone()));
    s3.close().await.expect("close s3");

    let s4 = driver_probed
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
    let id4 = s4.effective_settings().driver_binary;
    assert_eq!(id4.evidence, SettingEvidence::DolgoraeEnforced);
    assert_eq!(id4.value, Some(val1));
    s4.close().await.expect("close s4");

    let probed_records: Vec<Value> = fs::read_to_string(&dump_file)
        .expect("read spawns")
        .lines()
        .map(|l| serde_json::from_str(l).expect("valid json"))
        .collect();
    let version_spawns = probed_records
        .iter()
        .filter(|r| r["args"] == serde_json::json!(["--version"]))
        .count();
    assert_eq!(
        version_spawns, 1,
        "expected exactly 1 --version spawn after probe() (cached version reused): {probed_records:?}"
    );
    assert_eq!(
        probed_records.len(),
        5,
        "expected 1 --version + 2 auth status + 2 session spawns: {probed_records:?}"
    );
}

#[tokio::test]
async fn close_records_exit_proof_is_concurrent_and_idempotent_and_drop_reaps_grandchild() {
    let dir = TempDirGuard::new("exit-proof");

    // 1. SIGTERM-ignoring process with grandchild: concurrent close() shares identical
    //    SIGKILL ExitProof, reaps grandchild, and sequential close() is idempotent.
    {
        let pid_file = dir.join("gc-ignore-term.pid");
        let bin = make_ignore_term_script(&dir, "fake-claude-ignore-term.py", &pid_file);
        let driver = ClaudeDriver::with_binary(bin);
        let session = Arc::new(
            driver
                .start_session(base_spec(dir.to_path_buf()))
                .await
                .expect("start ignore_term"),
        );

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

    // 2. close() after unexpected process crash records the exact exit code (42).
    {
        let driver = ClaudeDriver::with_binary(fake_claude_script());
        let mut session = driver
            .start_session(base_spec(dir.to_path_buf()))
            .await
            .expect("start crash");
        let mut rx = session.take_events().expect("take events");
        session
            .send_turn(TurnInput {
                text: "SCENARIO:crash_mid_turn".to_owned(),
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

    // 3. Drop without close() is non-blocking and delegates grandchild reaping to the
    //    shared background reaper thread.
    {
        let drop_dir = TempDirGuard::new("drop-reap");
        let driver = ClaudeDriver::with_binary(fake_claude_script());
        let mut session = driver
            .start_session(base_spec(drop_dir.to_path_buf()))
            .await
            .expect("start drop_reap");
        let mut rx = session.take_events().expect("take events");
        session
            .send_turn(TurnInput {
                text: "SCENARIO:spawn_grandchild".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            })
            .await
            .expect("spawn grandchild");
        loop {
            let ev = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .expect("event timeout")
                .expect("event stream");
            if matches!(ev, NormalizedEvent::TurnCompleted { .. }) {
                break;
            }
        }
        let gc_pid: u32 = fs::read_to_string(drop_dir.join(".fake_claude_grandchild.pid"))
            .expect("read grandchild pid")
            .trim()
            .parse()
            .expect("parse pid");
        assert!(
            pid_is_alive(gc_pid),
            "grandchild {gc_pid} should be alive before Drop"
        );

        let drop_start = Instant::now();
        drop(session);
        assert!(
            drop_start.elapsed() < Duration::from_millis(200),
            "Drop must not block"
        );

        let mut reaped = false;
        for _ in 0..80 {
            if !pid_is_alive(gc_pid) {
                reaped = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            reaped,
            "grandchild {gc_pid} must be reaped by shared reaper thread after Drop"
        );
    }
}
