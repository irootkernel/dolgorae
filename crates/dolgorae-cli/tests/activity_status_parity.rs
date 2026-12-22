//! Cross-driver `activity_status` parity verification (`EPIC-031 / TASK-121`).
//!
//! Runs one identical black-box scenario set through real `dolgorae serve`
//! (HTTP JSON + SSE + CLI) against all five Tier-1 drivers (`codex-app`,
//! `claude-wire`, `agy-acp`, `grok-acp`, `zcode-app`) and asserts identical
//! `activity_status` sequences.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use dolgorae_api::UdsClient;
use serde_json::{Value, json};

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        // Keep socket path well under macOS 104-byte SUN_LEN limit.
        let dir = PathBuf::from("/tmp").join(format!("dgp-{label}-{}-{seq}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("create temp dir");
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).expect("chmod 0700");
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct ChildGuard(Option<Child>);

impl ChildGuard {
    fn new(child: Child) -> Self {
        Self(Some(child))
    }

    fn stop_sigterm(mut self) {
        if let Some(mut child) = self.0.take() {
            let pid = child.id().to_string();
            let _ = Command::new("kill").args(["-TERM", &pid]).status();
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                if let Ok(Some(_)) = child.try_wait() {
                    return;
                }
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return;
                }
                std::thread::sleep(Duration::from_millis(25));
            }
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn dolgorae_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_dolgorae"))
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

fn make_python_wrapper(dir: &Path, name: &str, script_rel: &str) -> PathBuf {
    let wrapper = dir.join(name);
    let script = workspace_root().join(script_rel);
    let body = format!("#!/bin/sh\nexec python3 '{}' \"$@\"\n", script.display());
    fs::write(&wrapper, body).expect("write wrapper");
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o755)).expect("chmod");
    wrapper
}

/// Creates a fake `ZCode.app` in `dir`, puts its fake Coding Plan login into `home`, and returns
/// the path of the bundle.
fn make_fake_zcode(dir: &Path, home: &Path) -> PathBuf {
    let script = "crates/drivers/driver-zcode-app/tests/make_fake_install.py";
    let made = Command::new("python3")
        .arg(workspace_root().join(script))
        .arg(dir)
        .arg("fake-zcode-plan-key")
        .status()
        .expect("run make_fake_install.py");
    assert!(made.success(), "make_fake_install.py failed");
    fs::rename(dir.join("home/.zcode"), home.join(".zcode")).expect("install the fake login");
    dir.join("ZCode.app")
}

/// `envs` can replace `HOME`, which is the daemon's `home` otherwise.
fn spawn_daemon(home: &Path, sock: &Path, envs: &[(&str, &Path)]) -> ChildGuard {
    let mut cmd = Command::new(dolgorae_bin());
    // A hook of the user must not report a test turn to the terminal session of the test run.
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("HERDR_") {
            cmd.env_remove(key);
        }
    }
    cmd.env("HOME", home)
        .env("DOLGORAE_HOME", home)
        .env("DOLGORAE_SOCKET", sock)
        // An inherited value would replace the fake, or the signed app, with another program.
        .env_remove(driver_zcode_app::BIN_ENV)
        .arg("--home")
        .arg(home)
        .arg("--socket")
        .arg(sock)
        .arg("serve")
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    for (k, v) in envs {
        cmd.env(k, v);
    }
    let guard = ChildGuard::new(cmd.spawn().expect("spawn dolgorae serve"));
    let start = Instant::now();
    while !sock.exists() {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "daemon socket did not appear at {}",
            sock.display()
        );
        std::thread::sleep(Duration::from_millis(25));
    }
    guard
}

fn run_cli_json(home: &Path, sock: &Path, args: &[&str]) -> Value {
    let out = Command::new(dolgorae_bin())
        .env("HOME", home)
        .env("DOLGORAE_HOME", home)
        .env("DOLGORAE_SOCKET", sock)
        .arg("--home")
        .arg(home)
        .arg("--socket")
        .arg(sock)
        .arg("--json")
        .args(args)
        .output()
        .expect("run cli");
    assert!(
        out.status.success(),
        "cli {:?} failed: stdout={} stderr={}",
        args,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).expect("parse cli json")
}

/// Compact canonical representation of `activity_status` for parity comparison.
fn fmt_activity(val: &Value) -> String {
    let state = val["state"].as_str().unwrap_or("missing");
    match val.get("blocked_kind").and_then(Value::as_str) {
        Some(kind) => format!("{state}/{kind}"),
        None => state.to_owned(),
    }
}

/// Extracts the ordered `activity_status` sequence from the observed initial
/// session creation snapshot plus every durable `activity_status_changed` item
/// in the session's timeline.
async fn collect_activity_sequence(client: &UdsClient, sid: &str, initial: String) -> Vec<String> {
    let tl: Value = client
        .get_json(&format!("/v2/sessions/{sid}/timeline?limit=200"))
        .await
        .expect("timeline");
    let mut seq = vec![initial];
    for item in tl["items"].as_array().expect("timeline items") {
        if item["kind"] == "activity_status_changed" {
            seq.push(fmt_activity(&item["payload"]["current"]));
        }
    }
    seq
}

/// Verifies SSE `Last-Event-ID: 0` replay emits the exact same `activity_status_changed`
/// transition sequence as the durable timeline.
async fn collect_sse_activity_transitions(
    client: &UdsClient,
    sid: &str,
    expected_count: usize,
) -> Vec<String> {
    let mut sse = client
        .open_sse(&format!("/v2/sessions/{sid}/events"), Some("0"))
        .await
        .expect("open parity sse");
    let mut transitions = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while transitions.len() < expected_count {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(
            !remaining.is_zero(),
            "timed out reading {expected_count} SSE activity transitions on {sid}, got {transitions:?}"
        );
        let frame = tokio::time::timeout(remaining, sse.next_frame())
            .await
            .expect("sse frame timeout")
            .expect("sse frame io")
            .expect("sse eof");
        if frame.event.as_deref() == Some("activity_status_changed") {
            assert!(
                frame.id.is_some(),
                "durable SSE event must carry id:<cursor>"
            );
            let ev: Value = serde_json::from_str(&frame.data).expect("parse sse json");
            transitions.push(fmt_activity(&ev["payload"]["current"]));
        }
    }
    transitions
}

async fn wait_activity_equals(client: &UdsClient, sid: &str, label: &str, expected: &str) {
    // Only a failure waits this long, but a live turn can need more than a few seconds.
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let snap: Value = client
            .get_json(&format!("/v2/sessions/{sid}"))
            .await
            .expect("get session");
        if fmt_activity(&snap["activity_status"]) == expected {
            return;
        }
        if Instant::now() >= deadline {
            let tl: Value = client
                .get_json(&format!("/v2/sessions/{sid}/timeline?limit=50"))
                .await
                .unwrap_or(Value::Null);
            panic!(
                "[{label}] session {sid} timed out waiting for activity={expected}, last={}, snap={snap}, timeline={tl}",
                fmt_activity(&snap["activity_status"])
            );
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn run_driver_parity_suite(
    home: &Path,
    ws: &Path,
    sock: &Path,
    envs: &[(&str, &Path)],
    driver: &str,
) -> Vec<(&'static str, Vec<String>)> {
    let client = UdsClient::new(sock.to_path_buf());
    let mut results: Vec<(&'static str, Vec<String>)> = Vec::new();

    // Scenario 1: Basic lifecycle, `done` persistence across reads, Turn 2, clean close retaining `done`.
    {
        let s = run_cli_json(
            home,
            sock,
            &[
                "session",
                "start",
                "--workspace",
                ws.to_str().unwrap(),
                "--driver",
                driver,
            ],
        );
        let sid = s["session_id"].as_str().unwrap().to_owned();
        let initial = fmt_activity(&s["activity_status"]);
        assert_eq!(initial, "idle");

        let _ = run_cli_json(home, sock, &["session", "turn", &sid, "hello parity 1"]);
        wait_activity_equals(&client, &sid, &format!("{driver}:s1-t1"), "done").await;
        // Repeated CLI `session activity` reads never clear `done`.
        for _ in 0..2 {
            let act = run_cli_json(home, sock, &["session", "activity", &sid]);
            assert_eq!(fmt_activity(&act["activity_status"]), "done");
        }

        let _ = run_cli_json(home, sock, &["session", "turn", &sid, "hello parity 2"]);
        wait_activity_equals(&client, &sid, &format!("{driver}:s1-t2"), "done").await;

        let closed = run_cli_json(home, sock, &["session", "close", &sid]);
        assert_eq!(closed["status"], "closed");
        assert_eq!(fmt_activity(&closed["activity_status"]), "done");
        let seq = collect_activity_sequence(&client, &sid, initial).await;
        let sse_transitions = collect_sse_activity_transitions(&client, &sid, 4).await;
        assert_eq!(
            sse_transitions,
            seq[1..],
            "{driver}: SSE vs timeline mismatch"
        );
        results.push(("basic_lifecycle", seq));
    }

    // Scenario 2: Interactive permission approval (`idle -> working -> blocked/permission -> working -> done`).
    {
        let s: Value = client
            .post_json(
                "/v2/sessions",
                &json!({
                    "workspace": ws,
                    "driver": driver,
                    "access": "workspace_write",
                    "approval_policy": "interactive"
                }),
            )
            .await
            .expect("create perm session");
        let sid = s["session_id"].as_str().unwrap().to_owned();
        let initial = fmt_activity(&s["activity_status"]);
        let _: Value = client
            .post_json(
                &format!("/v2/sessions/{sid}/turns"),
                &json!({ "text": "parity_permission" }),
            )
            .await
            .expect("submit parity_permission");
        wait_activity_equals(
            &client,
            &sid,
            &format!("{driver}:s2-blk"),
            "blocked/permission",
        )
        .await;

        let list: Value = client
            .get_json(&format!(
                "/v2/sessions/{sid}/interactions?pending_only=true"
            ))
            .await
            .expect("list interactions");
        let rec = &list["interactions"][0];
        let allow_id = rec["decisions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|d| d["kind"] == "allow_once" || d["kind"] == "allow_session")
            .expect("allow decision")["decision_id"]
            .as_str()
            .unwrap()
            .to_owned();
        let _: Value = client
            .post_json(
                &format!(
                    "/v2/sessions/{sid}/interactions/{}/answer",
                    rec["interaction_id"].as_str().unwrap()
                ),
                &json!({
                    "turn_id": rec["turn_id"],
                    "session_generation": rec["session_generation"],
                    "expected_interaction_revision": list["interaction_revision"],
                    "expected_session_revision": list["session_revision"],
                    "decision_id": allow_id
                }),
            )
            .await
            .expect("answer permission");
        wait_activity_equals(&client, &sid, &format!("{driver}:s2-done"), "done").await;
        let _: Value = client
            .delete_json(&format!("/v2/sessions/{sid}"))
            .await
            .expect("close perm session");
        results.push((
            "permission_approval",
            collect_activity_sequence(&client, &sid, initial).await,
        ));
    }

    // Scenario 3: Turn interrupt (`idle -> working -> done`).
    {
        let s: Value = client
            .post_json(
                "/v2/sessions",
                &json!({
                    "workspace": ws,
                    "driver": driver,
                    "access": "read_only",
                    "approval_policy": "interactive"
                }),
            )
            .await
            .expect("create interrupt session");
        let sid = s["session_id"].as_str().unwrap().to_owned();
        let initial = fmt_activity(&s["activity_status"]);
        let t: Value = client
            .post_json(
                &format!("/v2/sessions/{sid}/turns"),
                &json!({ "text": "interrupt_me" }),
            )
            .await
            .expect("submit interrupt_me");
        wait_activity_equals(&client, &sid, &format!("{driver}:s3-work"), "working").await;
        let tid = t["turn_id"].as_str().unwrap();
        let _: Value = client
            .post_empty(&format!("/v2/sessions/{sid}/turns/{tid}/interrupt"))
            .await
            .expect("interrupt turn");
        wait_activity_equals(&client, &sid, &format!("{driver}:s3-done"), "done").await;
        let _: Value = client
            .delete_json(&format!("/v2/sessions/{sid}"))
            .await
            .expect("close interrupt session");
        results.push((
            "turn_interrupt",
            collect_activity_sequence(&client, &sid, initial).await,
        ));
    }

    // Scenario 4: Classified errors (`idle -> working -> blocked/auth -> error`).
    {
        let s: Value = client
            .post_json(
                "/v2/sessions",
                &json!({
                    "workspace": ws,
                    "driver": driver,
                    "access": "read_only",
                    "approval_policy": "interactive"
                }),
            )
            .await
            .expect("create error session");
        let sid = s["session_id"].as_str().unwrap().to_owned();
        let initial = fmt_activity(&s["activity_status"]);
        let _: Value = client
            .post_json(
                &format!("/v2/sessions/{sid}/turns"),
                &json!({ "text": "classified_errors" }),
            )
            .await
            .expect("submit classified_errors");
        wait_activity_equals(&client, &sid, &format!("{driver}:s4-err"), "error").await;
        let _: Value = client
            .delete_json(&format!("/v2/sessions/{sid}"))
            .await
            .expect("close error session");
        results.push((
            "classified_errors",
            collect_activity_sequence(&client, &sid, initial).await,
        ));
    }

    // Scenario 5: Unexpected process exit (`idle -> working -> error`).
    {
        let s: Value = client
            .post_json(
                "/v2/sessions",
                &json!({
                    "workspace": ws,
                    "driver": driver,
                    "access": "read_only",
                    "approval_policy": "interactive"
                }),
            )
            .await
            .expect("create exit session");
        let sid = s["session_id"].as_str().unwrap().to_owned();
        let initial = fmt_activity(&s["activity_status"]);
        let _: Value = client
            .post_json(
                &format!("/v2/sessions/{sid}/turns"),
                &json!({ "text": "ack_then_exit" }),
            )
            .await
            .expect("submit ack_then_exit");
        wait_activity_equals(&client, &sid, &format!("{driver}:s5-err"), "error").await;
        results.push((
            "unexpected_exit",
            collect_activity_sequence(&client, &sid, initial).await,
        ));
    }

    // Scenario 6: Clean close while `working` emits `activity_status_changed(done)` BEFORE `session_closed`.
    {
        let s: Value = client
            .post_json(
                "/v2/sessions",
                &json!({
                    "workspace": ws,
                    "driver": driver,
                    "access": "read_only",
                    "approval_policy": "interactive"
                }),
            )
            .await
            .expect("create close-working session");
        let sid = s["session_id"].as_str().unwrap().to_owned();
        let initial = fmt_activity(&s["activity_status"]);
        let _: Value = client
            .post_json(
                &format!("/v2/sessions/{sid}/turns"),
                &json!({ "text": "interrupt_me" }),
            )
            .await
            .expect("submit interrupt_me for close");
        wait_activity_equals(&client, &sid, &format!("{driver}:s6-work"), "working").await;
        let closed: Value = client
            .delete_json(&format!("/v2/sessions/{sid}"))
            .await
            .expect("close while working");
        assert_eq!(closed["status"], "closed");
        assert_eq!(fmt_activity(&closed["activity_status"]), "done");

        let tl: Value = client
            .get_json(&format!("/v2/sessions/{sid}/timeline?limit=50"))
            .await
            .expect("close timeline");
        let items = tl["items"].as_array().unwrap();
        let closed_pos = items
            .iter()
            .position(|i| i["kind"] == "session_closed")
            .unwrap();
        let prev_item = &items[closed_pos - 1];
        assert_eq!(
            prev_item["kind"], "activity_status_changed",
            "{driver}: expected activity_status_changed immediately before session_closed: {items:?}"
        );
        assert_eq!(
            fmt_activity(&prev_item["payload"]["current"]),
            "done",
            "{driver}: pre-close activity_status_changed must target `done`: {prev_item}"
        );
        results.push((
            "clean_close_working",
            collect_activity_sequence(&client, &sid, initial).await,
        ));
    }

    // Scenario 7: Daemon restart recovery & resume (`working` -> SIGTERM/restart -> `idle` -> resume -> `working` -> `done`).
    {
        let rec_home = TempDir::new(&format!("rec-{driver}"));
        let rec_sock = rec_home.path().join("run").join("dolgorae.sock");
        let daemon1 = spawn_daemon(rec_home.path(), &rec_sock, envs);
        let rec_client = UdsClient::new(rec_sock.clone());

        let s: Value = rec_client
            .post_json(
                "/v2/sessions",
                &json!({
                    "workspace": ws,
                    "driver": driver,
                    "access": "workspace_write",
                    "approval_policy": "interactive"
                }),
            )
            .await
            .expect("create recovery session");
        let sid = s["session_id"].as_str().unwrap().to_owned();
        let initial = fmt_activity(&s["activity_status"]);
        let _: Value = rec_client
            .post_json(
                &format!("/v2/sessions/{sid}/turns"),
                &json!({ "text": "parity_permission" }),
            )
            .await
            .expect("submit parity_permission for restart");
        wait_activity_equals(
            &rec_client,
            &sid,
            &format!("{driver}:s7-blk"),
            "blocked/permission",
        )
        .await;

        daemon1.stop_sigterm();
        let daemon2 = spawn_daemon(rec_home.path(), &rec_sock, envs);
        let after_restart: Value = rec_client
            .get_json(&format!("/v2/sessions/{sid}"))
            .await
            .expect("get after restart");
        assert_eq!(after_restart["status"], "idle");
        assert_eq!(fmt_activity(&after_restart["activity_status"]), "idle");
        assert_eq!(after_restart["pending_interaction_count"], 0);

        let resumed: Value = rec_client
            .post_json(&format!("/v2/sessions/{sid}/resume"), &json!({}))
            .await
            .expect("resume after restart");
        assert_eq!(resumed["status"], "active");
        assert_eq!(fmt_activity(&resumed["activity_status"]), "idle");

        let _: Value = rec_client
            .post_json(
                &format!("/v2/sessions/{sid}/turns"),
                &json!({ "text": "after restart ok" }),
            )
            .await
            .expect("turn after resume");
        wait_activity_equals(&rec_client, &sid, &format!("{driver}:s7-done"), "done").await;
        let seq = collect_activity_sequence(&rec_client, &sid, initial).await;
        let _: Value = rec_client
            .delete_json(&format!("/v2/sessions/{sid}"))
            .await
            .expect("close recovered");
        daemon2.stop_sigterm();
        results.push(("restart_recovery_resume", seq));
    }

    results
}

#[tokio::test]
#[ignore = "deploy-tier"]
async fn deploy_five_driver_activity_status_parity() {
    let home = TempDir::new("main-home");
    let ws = TempDir::new("ws");
    let bins = TempDir::new("bins");
    let sock = home.path().join("run").join("dolgorae.sock");

    let fake_codex = make_python_wrapper(
        bins.path(),
        "fake-codex",
        "crates/drivers/driver-codex-app/tests/fake_codex.py",
    );
    let fake_claude = make_python_wrapper(
        bins.path(),
        "fake-claude",
        "crates/drivers/driver-claude-wire/tests/fake_claude.py",
    );
    let fake_agy = make_python_wrapper(
        bins.path(),
        "fake-agy",
        "crates/drivers/driver-agy-acp/tests/fake_agy_acp.py",
    );
    let fake_grok = make_python_wrapper(
        bins.path(),
        "fake-grok",
        "crates/drivers/driver-grok-acp/tests/fake_grok_acp.py",
    );
    let fake_zcode = make_fake_zcode(bins.path(), home.path());
    let envs = [
        ("DOLGORAE_CODEX_BIN", fake_codex.as_path()),
        ("DOLGORAE_CLAUDE_BIN", fake_claude.as_path()),
        ("DOLGORAE_AGY_BIN", fake_agy.as_path()),
        ("DOLGORAE_GROK_BIN", fake_grok.as_path()),
        ("DOLGORAE_ZCODE_APP_BUNDLE", fake_zcode.as_path()),
        (driver_zcode_app::ACCEPT_UNSIGNED_BUNDLE_ENV, Path::new("1")),
        // The daemon of the restart scenario has its own home, but needs the same fake login.
        ("HOME", home.path()),
    ];

    let daemon = spawn_daemon(home.path(), &sock, &envs);

    let codex = run_driver_parity_suite(home.path(), ws.path(), &sock, &envs, "codex-app").await;
    let claude = run_driver_parity_suite(home.path(), ws.path(), &sock, &envs, "claude-wire").await;
    let agy = run_driver_parity_suite(home.path(), ws.path(), &sock, &envs, "agy-acp").await;
    let grok = run_driver_parity_suite(home.path(), ws.path(), &sock, &envs, "grok-acp").await;
    let zcode = run_driver_parity_suite(home.path(), ws.path(), &sock, &envs, "zcode-app").await;

    let expected: Vec<(&str, Vec<String>)> = vec![
        (
            "basic_lifecycle",
            vec!["idle", "working", "done", "working", "done"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
        ),
        (
            "permission_approval",
            vec!["idle", "working", "blocked/permission", "working", "done"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
        ),
        (
            "turn_interrupt",
            vec!["idle", "working", "done"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
        ),
        (
            "classified_errors",
            vec!["idle", "working", "blocked/auth", "error"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
        ),
        (
            "unexpected_exit",
            vec!["idle", "working", "error"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
        ),
        (
            "clean_close_working",
            vec!["idle", "working", "done"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
        ),
        (
            "restart_recovery_resume",
            vec![
                "idle",
                "working",
                "blocked/permission",
                "idle",
                "working",
                "done",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
        ),
    ];

    assert_eq!(codex, expected, "codex-app activity_status parity mismatch");
    assert_eq!(
        claude, expected,
        "claude-wire activity_status parity mismatch"
    );
    assert_eq!(agy, expected, "agy-acp activity_status parity mismatch");
    assert_eq!(grok, expected, "grok-acp activity_status parity mismatch");
    assert_eq!(zcode, expected, "zcode-app activity_status parity mismatch");
    assert_eq!(codex, claude);
    assert_eq!(codex, agy);
    assert_eq!(codex, grok);
    assert_eq!(codex, zcode);

    // Additional `blocked/question` parity across the drivers supporting UserQuestion
    let client = UdsClient::new(sock.clone());
    let mut question_seqs = Vec::new();
    for driver in ["codex-app", "claude-wire", "zcode-app"] {
        let s: Value = client
            .post_json(
                "/v2/sessions",
                &json!({
                    "workspace": ws.path(),
                    "driver": driver,
                    "access": "workspace_write",
                    "approval_policy": "interactive"
                }),
            )
            .await
            .expect("create question session");
        let sid = s["session_id"].as_str().unwrap().to_owned();
        let initial = fmt_activity(&s["activity_status"]);
        let _: Value = client
            .post_json(
                &format!("/v2/sessions/{sid}/turns"),
                &json!({ "text": "parity_question" }),
            )
            .await
            .expect("submit parity_question");
        wait_activity_equals(
            &client,
            &sid,
            &format!("{driver}:q-blk"),
            "blocked/question",
        )
        .await;

        let list: Value = client
            .get_json(&format!(
                "/v2/sessions/{sid}/interactions?pending_only=true"
            ))
            .await
            .expect("list question interaction");
        let rec = &list["interactions"][0];
        let q_id = rec["kind"]["questions"][0]["id"]
            .as_str()
            .unwrap()
            .to_owned();
        let submit_id = rec["decisions"][0]["decision_id"]
            .as_str()
            .unwrap()
            .to_owned();
        let _: Value = client
            .post_json(
                &format!(
                    "/v2/sessions/{sid}/interactions/{}/answer",
                    rec["interaction_id"].as_str().unwrap()
                ),
                &json!({
                    "turn_id": rec["turn_id"],
                    "session_generation": rec["session_generation"],
                    "expected_interaction_revision": list["interaction_revision"],
                    "expected_session_revision": list["session_revision"],
                    "decision_id": submit_id,
                    "answers": { q_id: ["Yes"] }
                }),
            )
            .await
            .expect("answer question");
        wait_activity_equals(&client, &sid, &format!("{driver}:q-done"), "done").await;
        let seq = collect_activity_sequence(&client, &sid, initial).await;
        let _: Value = client
            .delete_json(&format!("/v2/sessions/{sid}"))
            .await
            .expect("close question session");
        question_seqs.push((driver, seq));
    }
    let expected_q: Vec<String> = vec!["idle", "working", "blocked/question", "working", "done"]
        .into_iter()
        .map(str::to_owned)
        .collect();
    for (driver, seq) in question_seqs {
        assert_eq!(seq, expected_q, "{driver} user_question parity mismatch");
    }

    daemon.stop_sigterm();
}

/// Authorized opt-in live parity smoke test across local `codex-app`, `claude-wire`,
/// `agy-acp`, and `grok-acp` CLIs inside isolated temporary homes. `zcode-app` reads its login
/// from `HOME`, so its daemon uses the real one; only the Dolgorae home and socket are temporary.
#[tokio::test]
#[ignore = "deploy-tier"]
async fn deploy_live_five_driver_activity_status_parity() {
    assert!(
        std::env::var("DOLGORAE_LIVE_SMOKE").as_deref() == Ok("1"),
        "DOLGORAE_LIVE_SMOKE=1 is required to run deploy_live_* external provider/LLM E2E tests"
    );
    let home = TempDir::new("live-home");
    let ws = TempDir::new("live-ws");
    let sock = home.path().join("run").join("dolgorae.sock");
    let daemon = spawn_daemon(home.path(), &sock, &[]);
    let zcode_home = TempDir::new("live-zcode-home");
    let zcode_sock = zcode_home.path().join("run").join("dolgorae.sock");
    let real_home = PathBuf::from(std::env::var_os("HOME").expect("HOME"));
    let zcode_daemon = spawn_daemon(zcode_home.path(), &zcode_sock, &[("HOME", &real_home)]);

    let mut sequences = Vec::new();
    for (driver, sock) in [
        ("codex-app", &sock),
        ("claude-wire", &sock),
        ("agy-acp", &sock),
        ("grok-acp", &sock),
        ("zcode-app", &zcode_sock),
    ] {
        let client = UdsClient::new(sock.clone());
        let s: Value = client
            .post_json(
                "/v2/sessions",
                &json!({
                    "workspace": ws.path(),
                    "driver": driver,
                    "access": "read_only",
                    "approval_policy": "auto_deny"
                }),
            )
            .await
            .expect("start live session");
        let sid = s["session_id"].as_str().unwrap().to_owned();
        let initial = fmt_activity(&s["activity_status"]);
        let _: Value = client
            .post_json(
                &format!("/v2/sessions/{sid}/turns"),
                &json!({ "text": "Reply with the single word OK." }),
            )
            .await
            .expect("submit live turn");
        wait_activity_equals(&client, &sid, &format!("{driver}:live-done"), "done").await;
        let seq = collect_activity_sequence(&client, &sid, initial).await;
        let _: Value = client
            .delete_json(&format!("/v2/sessions/{sid}"))
            .await
            .expect("close live session");
        sequences.push((driver, seq));
    }

    let expected: Vec<String> = vec!["idle", "working", "done"]
        .into_iter()
        .map(str::to_owned)
        .collect();
    for (driver, seq) in sequences {
        assert_eq!(seq, expected, "live {driver} parity mismatch");
    }

    daemon.stop_sigterm();
    zcode_daemon.stop_sigterm();
}

/// Offline 5-driver end-to-end verification for `TASK-153`:
/// - `GET /v2/capabilities` advertises `features.caller_mcp_attach_verification` accurately
///   across all five drivers (`true` on `codex-app` & `claude-wire`, `false` on `agy-acp`,
///   `grok-acp`, and `zcode-app`).
/// - Default / `true` rejects caller `mcp_servers` with `501 DRIVER_UNSUPPORTED` on
///   `agy-acp`, `grok-acp`, and `zcode-app`.
/// - Explicit `require_mcp_attach_verification: false` launches, forwards `AQUARIUM_CONTEXT`
///   into `mcpServers[].env`, applies the silent `allow` rule under `auto_deny`, and reports
///   `effective_settings.mcp_servers.evidence == "unverified"` (`attached: true, tool_count: 0,
///   runs_outside_provider_sandbox: true`).
/// - `zcode-app` rejects invalid MCP server names (`400`) and enforces the `ToolList::Deny`
///   `config_isolation` requirement when caller `mcp_servers` are present.
#[tokio::test]
#[ignore = "deploy-tier"]
async fn deploy_five_driver_caller_mcp_forwarding_and_capabilities() {
    let home = TempDir::new("t153-home");
    let ws = TempDir::new("t153-ws");
    let bins = TempDir::new("t153-bins");
    let logs = TempDir::new("t153-logs");
    let sock = home.path().join("run").join("dolgorae.sock");

    let agy_log = logs.path().join("agy.jsonl");
    let grok_log = logs.path().join("grok.jsonl");
    let zcode_log = logs.path().join("zcode.jsonl");

    let fake_codex = make_python_wrapper(
        bins.path(),
        "fake-codex",
        "crates/drivers/driver-codex-app/tests/fake_codex.py",
    );
    let fake_claude = make_python_wrapper(
        bins.path(),
        "fake-claude",
        "crates/drivers/driver-claude-wire/tests/fake_claude.py",
    );
    let fake_agy = make_python_wrapper(
        bins.path(),
        "fake-agy",
        "crates/drivers/driver-agy-acp/tests/fake_agy_acp.py",
    );
    let fake_grok = make_python_wrapper(
        bins.path(),
        "fake-grok",
        "crates/drivers/driver-grok-acp/tests/fake_grok_acp.py",
    );
    let fake_zcode = make_fake_zcode(bins.path(), home.path());
    // Enable JSONL frame recording on fake_zcode_app.py via bundle fake.json.
    let fake_zcode_cfg_path = fake_zcode.join("Contents/Resources/fake.json");
    let zcfg = json!({
        "record": zcode_log.to_str().unwrap(),
        "expected_key": "fake-zcode-plan-key",
        "version": "0.18.4",
    });
    fs::write(&fake_zcode_cfg_path, serde_json::to_string(&zcfg).unwrap())
        .expect("write zcode fake.json");

    let envs = [
        ("DOLGORAE_CODEX_BIN", fake_codex.as_path()),
        ("DOLGORAE_CLAUDE_BIN", fake_claude.as_path()),
        ("DOLGORAE_AGY_BIN", fake_agy.as_path()),
        ("DOLGORAE_GROK_BIN", fake_grok.as_path()),
        ("DOLGORAE_ZCODE_APP_BUNDLE", fake_zcode.as_path()),
        (driver_zcode_app::ACCEPT_UNSIGNED_BUNDLE_ENV, Path::new("1")),
        ("FAKE_AGY_LOG", agy_log.as_path()),
        ("FAKE_GROK_LOG", grok_log.as_path()),
        ("HOME", home.path()),
    ];
    let daemon = spawn_daemon(home.path(), &sock, &envs);
    let client = UdsClient::new(sock.clone());

    // 1. Verify GET /v2/capabilities advertises caller_mcp_attach_verification for all 5 drivers.
    let caps: Value = client
        .get_json("/v2/capabilities")
        .await
        .expect("get capabilities");
    let drivers = caps["drivers"].as_array().expect("drivers array");
    for (driver_id, expected_flag) in [
        ("codex-app", true),
        ("claude-wire", true),
        ("agy-acp", false),
        ("grok-acp", false),
        ("zcode-app", false),
    ] {
        let entry = drivers
            .iter()
            .find(|d| d["driver_id"] == driver_id)
            .unwrap_or_else(|| panic!("missing driver {driver_id} in capabilities: {caps}"));
        assert_eq!(
            entry["features"]["caller_mcp_attach_verification"],
            json!(expected_flag),
            "driver={driver_id} capabilities mismatch: {entry}"
        );
    }

    // 2. Verify all 3 unverified drivers: default/true -> 501; false -> launch + AQUARIUM_CONTEXT
    //    forwarding + silent allow rule + evidence == "unverified".
    let canary_secret = "T153_E2E_SECRET_CANARY_991";
    for (driver_id, log_path) in [
        ("agy-acp", &agy_log),
        ("grok-acp", &grok_log),
        ("zcode-app", &zcode_log),
    ] {
        // Default (omitted) and explicit true must fail with 501 DRIVER_UNSUPPORTED.
        for body in [
            json!({
                "workspace": ws.path(),
                "driver": driver_id,
                "mcp_servers": [{ "name": "caller_mcp", "command": "/bin/echo" }]
            }),
            json!({
                "workspace": ws.path(),
                "driver": driver_id,
                "mcp_servers": [{ "name": "caller_mcp", "command": "/bin/echo" }],
                "require_mcp_attach_verification": true
            }),
        ] {
            let err = client
                .post_json::<_, Value>("/v2/sessions", &body)
                .await
                .expect_err("default/true must fail closed");
            assert_eq!(
                err.code,
                dolgorae_core::ErrorCode::DriverUnsupported,
                "driver={driver_id} err={err:?}"
            );
        }

        // Opt-in require_mcp_attach_verification: false succeeds.
        let snap: Value = client
            .post_json(
                "/v2/sessions",
                &json!({
                    "workspace": ws.path(),
                    "driver": driver_id,
                    "access": "read_only",
                    "approval_policy": "auto_deny",
                    "mailbox_tools": "self_only",
                    "context_refs": ["aq:doksuri:task:t153"],
                    "mcp_servers": [{
                        "name": "caller_mcp",
                        "command": "/bin/echo",
                        "args": ["--stdio"],
                        "env": { "API_TOKEN": canary_secret }
                    }],
                    "require_mcp_attach_verification": false
                }),
            )
            .await
            .unwrap_or_else(|e| panic!("driver={driver_id} opt-in forward failed: {e:?}"));
        let sid = snap["session_id"].as_str().unwrap().to_owned();
        assert_eq!(
            snap["effective_settings"]["mcp_servers"],
            json!({
                "value": [{
                    "name": "caller_mcp",
                    "attached": true,
                    "tool_count": 0,
                    "runs_outside_provider_sandbox": true
                }],
                "evidence": "unverified"
            }),
            "driver={driver_id} effective_settings.mcp_servers mismatch"
        );
        assert_eq!(
            snap["effective_settings"]["approval_behavior"]["value"]["mcp_allow_enforcer"],
            "dolgorae",
            "driver={driver_id} mcp_allow_enforcer mismatch"
        );
        assert!(
            !serde_json::to_string(&snap)
                .unwrap()
                .contains(canary_secret),
            "driver={driver_id} leaked secret in snapshot"
        );

        // Submit `mcp_allow_mix` turn under `auto_deny`: caller_mcp + dolgorae are silently
        // allowed while ambient_mcp is denied (exactly 1 denied interaction).
        let _: Value = client
            .post_json(
                &format!("/v2/sessions/{sid}/turns"),
                &json!({ "text": "mcp_allow_mix" }),
            )
            .await
            .unwrap_or_else(|e| panic!("driver={driver_id} turn failed: {e:?}"));
        wait_activity_equals(&client, &sid, &format!("{driver_id}:t153-mcp"), "done").await;
        let after: Value = client
            .get_json(&format!("/v2/sessions/{sid}"))
            .await
            .expect("get session after turn");
        assert_eq!(
            after["effective_settings"]["approval_behavior"]["value"]["denied_interactions_count"],
            json!(1),
            "driver={driver_id} expected exactly 1 denied ambient_mcp interaction: {after}"
        );
        let _: Value = client
            .delete_json(&format!("/v2/sessions/{sid}"))
            .await
            .expect("close session");

        // Verify the driver wire log received `caller_mcp` with composed AQUARIUM_CONTEXT in env.
        let raw_log = fs::read_to_string(log_path).unwrap_or_else(|e| {
            panic!("driver={driver_id} missing log {}: {e}", log_path.display())
        });
        let mut saw_caller_mcp_ctx = false;
        for line in raw_log.lines() {
            let Ok(v) = serde_json::from_str::<Value>(line) else {
                continue;
            };
            let params = v
                .pointer("/msg/params")
                .or_else(|| v.pointer("/frame/params"));
            if let Some(servers) = params.and_then(|p| p["mcpServers"].as_array()) {
                for srv in servers {
                    if srv["name"] == "caller_mcp"
                        && let Some(env_arr) = srv["env"].as_array()
                    {
                        let has_ctx = env_arr.iter().any(|kv| {
                            kv["name"] == "AQUARIUM_CONTEXT"
                                && kv["value"]
                                    .as_str()
                                    .is_some_and(|s| s.contains("aq:doksuri:task:t153"))
                        });
                        if has_ctx {
                            saw_caller_mcp_ctx = true;
                        }
                    }
                }
            }
        }
        assert!(
            saw_caller_mcp_ctx,
            "driver={driver_id} wire log did not show caller_mcp with AQUARIUM_CONTEXT"
        );
    }

    // 3. ZCode-specific invariants with opt-in caller MCP forwarding:
    //    a) Invalid server name (`__`) rejected with 400 BAD_REQUEST.
    let bad_zcode_name = client
        .post_json::<_, Value>(
            "/v2/sessions",
            &json!({
                "workspace": ws.path(),
                "driver": "zcode-app",
                "mcp_servers": [{ "name": "bad__name", "command": "/bin/echo" }],
                "require_mcp_attach_verification": false
            }),
        )
        .await
        .expect_err("zcode double-underscore server name must fail");
    assert_eq!(bad_zcode_name.code, dolgorae_core::ErrorCode::BadRequest);

    //    b) Enforced `tool_surface` with non-empty caller `mcp_servers` switches ZCode to
    //       `ToolList::Deny`, so omitting `config_isolation` fails 501 while enabling
    //       `config_isolation: { value: true, required: true }` succeeds.
    let zcode_no_iso = client
        .post_json::<_, Value>(
            "/v2/sessions",
            &json!({
                "workspace": ws.path(),
                "driver": "zcode-app",
                "access": "read_only",
                "constraints": {
                    "tool_surface": {
                        "value": { "native_tools": "workspace_files", "allowed_mcp_servers": ["caller_mcp"] },
                        "required": true
                    }
                },
                "mcp_servers": [{ "name": "caller_mcp", "command": "/bin/echo" }],
                "require_mcp_attach_verification": false
            }),
        )
        .await
        .expect_err("zcode required tool_surface with caller mcp without config_isolation must fail");
    assert_eq!(
        zcode_no_iso.code,
        dolgorae_core::ErrorCode::DriverUnsupported
    );

    let zcode_with_iso: Value = client
        .post_json(
            "/v2/sessions",
            &json!({
                "workspace": ws.path(),
                "driver": "zcode-app",
                "access": "read_only",
                "constraints": {
                    "config_isolation": { "value": true, "required": true },
                    "tool_surface": {
                        "value": { "native_tools": "workspace_files", "allowed_mcp_servers": ["caller_mcp"] },
                        "required": true
                    }
                },
                "mcp_servers": [{ "name": "caller_mcp", "command": "/bin/echo" }],
                "require_mcp_attach_verification": false
            }),
        )
        .await
        .expect("zcode required tool_surface with config_isolation + caller mcp succeeds");
    assert_eq!(
        zcode_with_iso["effective_settings"]["tool_surface"]["evidence"],
        "dolgorae_enforced"
    );
    assert_eq!(
        zcode_with_iso["effective_settings"]["mcp_servers"]["evidence"],
        "unverified"
    );
    let _: Value = client
        .delete_json(&format!(
            "/v2/sessions/{}",
            zcode_with_iso["session_id"].as_str().unwrap()
        ))
        .await
        .expect("close isolated zcode session");

    daemon.stop_sigterm();
}
