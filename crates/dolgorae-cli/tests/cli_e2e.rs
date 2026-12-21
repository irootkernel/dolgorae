//! Black-box CLI subprocess E2E tests for `dolgorae`.
//!
//! Spawns real `dolgorae serve`, CLI commands, and `dolgorae mcp --scoped`
//! subprocesses against isolated TempDir homes/sockets and offline fake driver
//! scripts (`fake_codex.py`, `fake_claude.py`, `fake_agy_acp.py`, `fake_grok_acp.py`,
//! `fake_zcode_app.py`). Zero live calls.

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

static TEMP_SEQ: AtomicU64 = AtomicU64::new(1);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = PathBuf::from("/tmp").join(format!("dg-c-{label}-{}-{seq}", std::process::id()));
        fs::create_dir_all(&dir).expect("create temp dir");
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).expect("chmod 0700");
        Self { path: dir }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

struct ChildGuard {
    child: Option<Child>,
}

impl ChildGuard {
    fn new(child: Child) -> Self {
        Self { child: Some(child) }
    }

    fn id(&self) -> u32 {
        self.child.as_ref().expect("child alive").id()
    }

    fn wait_exit(mut self, timeout: Duration) -> std::process::ExitStatus {
        let mut child = self.child.take().expect("child");
        let start = Instant::now();
        loop {
            if let Some(status) = child.try_wait().expect("try_wait") {
                return status;
            }
            if start.elapsed() > timeout {
                let _ = child.kill();
                panic!("child process did not exit within {timeout:?}");
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

fn dolgorae_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_dolgorae"))
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root")
        .to_path_buf()
}

fn make_python_wrapper(dir: &Path, name: &str, script_rel: &str) -> PathBuf {
    let script = workspace_root().join(script_rel);
    assert!(
        script.is_file(),
        "fake driver script missing: {}",
        script.display()
    );
    let wrapper = dir.join(name);
    let content = format!("#!/bin/sh\nexec python3 '{}' \"$@\"\n", script.display());
    fs::write(&wrapper, content).expect("write wrapper");
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o755)).expect("chmod +x");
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

fn run_cli_json(home: &Path, sock: &Path, envs: &[(&str, &Path)], args: &[&str]) -> Value {
    let mut cmd = Command::new(dolgorae_bin());
    cmd.env("HOME", home)
        .env("DOLGORAE_HOME", home)
        .env("DOLGORAE_SOCKET", sock)
        .arg("--home")
        .arg(home)
        .arg("--socket")
        .arg(sock)
        .arg("--json")
        .args(args);
    for (k, v) in envs {
        cmd.env(k, v);
    }
    let out = cmd.output().expect("run dolgorae cli");
    assert!(
        out.status.success(),
        "cli {:?} failed ({:?}): stdout={} stderr={}",
        args,
        out.status,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).expect("cli stdout valid JSON")
}

/// Without a daemon the CLI probes the drivers itself. One unusable installation must not hide the
/// others, so the signature check stays on here and refuses the fake ZCode bundle.
#[test]
fn cli_driver_list_without_daemon_reports_an_unsigned_zcode_bundle_as_unavailable() {
    let home = TempDir::new("home");
    let bins = TempDir::new("fake-bins");
    let fakes = [
        ("DOLGORAE_CODEX_BIN", "driver-codex-app/tests/fake_codex.py"),
        (
            "DOLGORAE_CLAUDE_BIN",
            "driver-claude-wire/tests/fake_claude.py",
        ),
        ("DOLGORAE_AGY_BIN", "driver-agy-acp/tests/fake_agy_acp.py"),
        (
            "DOLGORAE_GROK_BIN",
            "driver-grok-acp/tests/fake_grok_acp.py",
        ),
    ]
    .map(|(name, script)| {
        let script = format!("crates/drivers/{script}");
        (name, make_python_wrapper(bins.path(), name, &script))
    });
    let bundle = make_fake_zcode(bins.path(), home.path());
    let mut envs: Vec<(&str, &Path)> = fakes.iter().map(|(k, v)| (*k, v.as_path())).collect();
    envs.push(("DOLGORAE_ZCODE_APP_BUNDLE", &bundle));

    let sock = home.path().join("no-daemon.sock");
    let listed = run_cli_json(home.path(), &sock, &envs, &["driver", "list"]);
    let listed = listed.as_array().expect("drivers array");
    assert_eq!(listed.len(), 5);
    for driver in listed {
        let is_zcode = driver["driver_id"] == "zcode-app";
        assert_eq!(driver["available"], !is_zcode, "{driver}");
        if is_zcode {
            let reason = driver["unavailable_reason"].as_str().expect("reason");
            assert!(reason.contains("code signature check"), "{reason}");
        }
    }
}

#[test]
fn cli_serve_duplicate_lock_headless_session_scoped_mcp_and_sigterm() {
    let home = TempDir::new("home");
    let ws = TempDir::new("ws");
    let bins = TempDir::new("fake-bins");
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
    let driver_envs = [
        ("DOLGORAE_CODEX_BIN", fake_codex.as_path()),
        ("DOLGORAE_CLAUDE_BIN", fake_claude.as_path()),
        ("DOLGORAE_AGY_BIN", fake_agy.as_path()),
        ("DOLGORAE_GROK_BIN", fake_grok.as_path()),
        ("DOLGORAE_ZCODE_APP_BUNDLE", fake_zcode.as_path()),
    ];

    // Add a workspace role for `role list`.
    fs::create_dir_all(ws.path().join(".dolgorae/roles")).unwrap();
    fs::write(
        ws.path().join(".dolgorae/roles/qa.md"),
        "---\ndriver: codex-app\naccess: read_only\napproval_policy: auto_deny\n---\nVerify output.",
    )
    .unwrap();

    // 1. Spawn real `dolgorae serve` subprocess with FAKE_CODEX_LOG to verify
    //    real injected DOLGORAE_ACTOR_TOKEN authentication in `dolgorae mcp --scoped`.
    let codex_log = home.path().join("fake_codex.jsonl");
    let mut serve_cmd = Command::new(dolgorae_bin());
    serve_cmd
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .env("DOLGORAE_CODEX_BIN", &fake_codex)
        .env("DOLGORAE_CLAUDE_BIN", &fake_claude)
        .env("DOLGORAE_AGY_BIN", &fake_agy)
        .env("DOLGORAE_GROK_BIN", &fake_grok)
        // An inherited value would replace the fake with a real program.
        .env_remove(driver_zcode_app::BIN_ENV)
        .env("DOLGORAE_ZCODE_APP_BUNDLE", &fake_zcode)
        .env(driver_zcode_app::ACCEPT_UNSIGNED_BUNDLE_ENV, "1")
        .env("FAKE_CODEX_LOG", &codex_log)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .arg("serve")
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let daemon = ChildGuard::new(serve_cmd.spawn().expect("spawn dolgorae serve"));

    // Wait for daemon socket to appear and answer `/v2/capabilities`.
    let start = Instant::now();
    while !sock.exists() {
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "daemon socket did not appear in time"
        );
        std::thread::sleep(Duration::from_millis(25));
    }

    // 2. CLI `driver list` & `role list` over live daemon.
    let drivers = run_cli_json(home.path(), &sock, &driver_envs, &["driver", "list"]);
    let driver_arr = drivers.as_array().expect("drivers array");
    assert_eq!(driver_arr.len(), 5);
    assert!(
        driver_arr.iter().all(|d| d["available"] == json!(true)),
        "all 5 offline fake drivers should probe available: {drivers}"
    );

    let roles = run_cli_json(
        home.path(),
        &sock,
        &driver_envs,
        &["role", "list", "--workspace", ws.path().to_str().unwrap()],
    );
    assert_eq!(roles["roles"][0]["name"], "qa");

    // 3. Haeryong headless pattern: `session start` with `auto-deny` + `output-schema`.
    let schema = r#"{"type":"object","required":["ok"],"properties":{"ok":{"type":"boolean"}}}"#;
    let started = run_cli_json(
        home.path(),
        &sock,
        &driver_envs,
        &[
            "session",
            "start",
            "--workspace",
            ws.path().to_str().unwrap(),
            "--driver",
            "codex-app",
            "--approval-policy",
            "auto-deny",
            "--output-schema",
            schema,
        ],
    );
    let sid = started["session_id"].as_str().unwrap().to_owned();
    assert_eq!(started["status"], "active");

    // 4. Duplicate `dolgorae serve` on same home MUST exit non-zero while first session stays active!
    let dup = Command::new(dolgorae_bin())
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .arg("serve")
        .output()
        .expect("run duplicate serve");
    assert!(
        !dup.status.success(),
        "duplicate dolgorae serve must exit non-zero"
    );

    let still_active = run_cli_json(home.path(), &sock, &driver_envs, &["session", "get", &sid]);
    assert_eq!(still_active["status"], "active");
    assert_eq!(still_active["session_generation"], 1);

    // 5. Submit turn, wait, read timeline, and close session cleanly via CLI.
    let turn = run_cli_json(
        home.path(),
        &sock,
        &driver_envs,
        &["session", "turn", &sid, "hello headless"],
    );
    assert!(!turn["turn_id"].as_str().unwrap().is_empty());

    let waited = run_cli_json(
        home.path(),
        &sock,
        &driver_envs,
        &["session", "wait", &sid, "--timeout-ms", "5000"],
    );
    assert_eq!(waited["timed_out"], json!(false));

    let timeline = run_cli_json(
        home.path(),
        &sock,
        &driver_envs,
        &["session", "timeline", &sid],
    );
    assert!(
        timeline["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|i| i["kind"] == "turn_completed"),
        "expected turn_completed in timeline: {timeline}"
    );

    let closed = run_cli_json(
        home.path(),
        &sock,
        &driver_envs,
        &["session", "close", &sid],
    );
    assert_eq!(closed["status"], "closed");

    // 5b. The same cycle on `zcode-app`, whose login and app bundle are resolved by the daemon.
    let zcode = |args: &[&str]| run_cli_json(home.path(), &sock, &driver_envs, args);
    let workspace = ws.path().to_str().unwrap();
    let started = zcode(&[
        "session",
        "start",
        "--workspace",
        workspace,
        "--driver",
        "zcode-app",
        "--approval-policy",
        "auto-deny",
    ]);
    let zcode_sid = started["session_id"].as_str().unwrap();
    zcode(&["session", "turn", zcode_sid, "basic_stream"]);
    let waited = zcode(&["session", "wait", zcode_sid, "--timeout-ms", "10000"]);
    assert_eq!(waited["timed_out"], json!(false));
    let timeline = zcode(&["session", "timeline", zcode_sid]);
    let items = timeline["items"].as_array().unwrap();
    assert!(
        items.iter().any(|i| i["kind"] == "turn_completed"),
        "expected turn_completed in timeline: {timeline}"
    );
    assert!(!timeline.to_string().contains("fake-zcode-plan-key"));
    assert_eq!(zcode(&["session", "close", zcode_sid])["status"], "closed");

    // 6. Real `dolgorae mcp --scoped` subprocess:
    //    (a) fails closed when DOLGORAE_ACTOR_TOKEN is missing!
    let mcp_no_tok = Command::new(dolgorae_bin())
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .env_remove("DOLGORAE_ACTOR_TOKEN")
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .arg("mcp")
        .arg("--scoped")
        .output()
        .expect("run mcp --scoped without token");
    assert!(
        !mcp_no_tok.status.success(),
        "mcp --scoped must fail closed without token"
    );

    //    (b) with a delegating session, verify `dolgorae mcp` (External Host) + `dolgorae mcp --scoped`
    //        over real stdio pipes against the live `dolgorae serve` subprocess!
    let mut mcp_child = Command::new(dolgorae_bin())
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .env("DOLGORAE_ACTOR_TOKEN", "forged-e2e-token")
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .arg("mcp")
        .arg("--scoped")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn dolgorae mcp --scoped");

    {
        let stdin = mcp_child.stdin.as_mut().unwrap();
        let stdout = mcp_child.stdout.as_mut().unwrap();
        let mut reader = BufReader::new(stdout);

        writeln!(
            stdin,
            "{}",
            json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}})
        )
        .unwrap();
        writeln!(
            stdin,
            "{}",
            json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}})
        )
        .unwrap();
        writeln!(
            stdin,
            "{}",
            json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"actor_mailbox_read","arguments":{}}})
        )
        .unwrap();
        stdin.flush().unwrap();

        let mut l1 = String::new();
        let mut l2 = String::new();
        let mut l3 = String::new();
        reader.read_line(&mut l1).unwrap();
        reader.read_line(&mut l2).unwrap();
        reader.read_line(&mut l3).unwrap();

        let r1: Value = serde_json::from_str(&l1).unwrap();
        let r2: Value = serde_json::from_str(&l2).unwrap();
        let r3: Value = serde_json::from_str(&l3).unwrap();
        assert_eq!(r1["result"]["protocolVersion"], "2025-03-26");
        assert_eq!(r2["result"]["tools"].as_array().unwrap().len(), 7);
        assert_eq!(r3["result"]["isError"], json!(true));
        let err_payload: Value =
            serde_json::from_str(r3["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(err_payload["error"]["code"], "UNAUTHORIZED");
    }
    drop(mcp_child.stdin.take());
    let mcp_status = mcp_child.wait().expect("wait mcp child");
    assert!(mcp_status.success());

    //    (c) Start a delegating session, extract the REAL injected DOLGORAE_ACTOR_TOKEN
    //        from fake_codex.jsonl, and authenticate a real `dolgorae mcp --scoped` subprocess!
    let deleg = run_cli_json(
        home.path(),
        &sock,
        &driver_envs,
        &[
            "session",
            "start",
            "--workspace",
            ws.path().to_str().unwrap(),
            "--driver",
            "codex-app",
            "--allow-delegation",
        ],
    );
    let deleg_sid = deleg["session_id"].as_str().unwrap().to_owned();

    let log_text = fs::read_to_string(&codex_log).expect("read fake_codex log");
    let real_token = log_text
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .find_map(|entry| {
            entry
                .pointer("/msg/params/config/mcp_servers/dolgorae/env/DOLGORAE_ACTOR_TOKEN")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .expect("dolgorae serve injected DOLGORAE_ACTOR_TOKEN into thread/start config");

    let mut auth_mcp = Command::new(dolgorae_bin())
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .env("DOLGORAE_ACTOR_TOKEN", &real_token)
        .env("DOLGORAE_SESSION_ID", &deleg_sid)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .arg("mcp")
        .arg("--scoped")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn authenticated dolgorae mcp --scoped");

    {
        let stdin = auth_mcp.stdin.as_mut().unwrap();
        let stdout = auth_mcp.stdout.as_mut().unwrap();
        let mut reader = BufReader::new(stdout);

        writeln!(
            stdin,
            "{}",
            json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"actor_mailbox_read","arguments":{}}})
        )
        .unwrap();
        stdin.flush().unwrap();

        let mut resp_line = String::new();
        reader.read_line(&mut resp_line).unwrap();
        let resp: Value = serde_json::from_str(&resp_line).unwrap();
        assert_eq!(
            resp["result"]["isError"],
            json!(false),
            "authenticated scoped MCP actor_mailbox_read must succeed: {resp}"
        );
    }
    drop(auth_mcp.stdin.take());
    assert!(auth_mcp.wait().expect("wait auth mcp").success());

    // Keep `deleg_sid` ACTIVE across SIGTERM to verify B3: graceful shutdown
    // detaches active sessions to resumable `idle` (NOT `closed`)!

    // 7. SIGTERM clean shutdown unlinks socket and exits 0 cleanly!
    let pid = daemon.id().to_string();
    let kill_status = Command::new("kill")
        .arg("-TERM")
        .arg(&pid)
        .status()
        .expect("send SIGTERM");
    assert!(kill_status.success());
    let daemon_status = daemon.wait_exit(Duration::from_secs(5));
    assert!(
        daemon_status.success(),
        "daemon should exit cleanly on SIGTERM: {daemon_status:?}"
    );
    assert!(
        !sock.exists(),
        "socket must be cleanly unlinked on SIGTERM shutdown"
    );

    // 8. Restart `dolgorae serve` on same home -> `deleg_sid` MUST be `idle`
    //    (resumable!) and resume cleanly back to `active`!
    let mut restart_cmd = Command::new(dolgorae_bin());
    restart_cmd
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .env("DOLGORAE_CODEX_BIN", &fake_codex)
        .env("DOLGORAE_CLAUDE_BIN", &fake_claude)
        .env("DOLGORAE_AGY_BIN", &fake_agy)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .arg("serve")
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let daemon2 = ChildGuard::new(restart_cmd.spawn().expect("restart dolgorae serve"));
    let start2 = Instant::now();
    while !sock.exists() {
        assert!(
            start2.elapsed() < Duration::from_secs(5),
            "restarted socket missing"
        );
        std::thread::sleep(Duration::from_millis(25));
    }

    let detached = run_cli_json(
        home.path(),
        &sock,
        &driver_envs,
        &["session", "get", &deleg_sid],
    );
    assert_eq!(
        detached["status"], "idle",
        "clean SIGTERM must detach active session to resumable idle, not closed: {detached}"
    );
    assert_eq!(detached["session_generation"], 2);

    let resumed = run_cli_json(
        home.path(),
        &sock,
        &driver_envs,
        &["session", "resume", &deleg_sid],
    );
    assert_eq!(resumed["status"], "active");
    assert_eq!(resumed["session_generation"], 3);

    let _ = run_cli_json(
        home.path(),
        &sock,
        &driver_envs,
        &["session", "close", &deleg_sid],
    );

    let pid2 = daemon2.id().to_string();
    assert!(
        Command::new("kill")
            .arg("-TERM")
            .arg(&pid2)
            .status()
            .unwrap()
            .success()
    );
    assert!(daemon2.wait_exit(Duration::from_secs(5)).success());
    assert!(!sock.exists());
}

#[test]
fn cli_version_flags_and_subcommand_emit_consistent_v_prefixed_version() {
    let expected_version = format!("v{}", env!("CARGO_PKG_VERSION"));
    let expected_human = format!("dolgorae {expected_version}\n");

    for args in [&["--version"][..], &["-V"][..], &["version"][..]] {
        let out = Command::new(dolgorae_bin())
            .args(args)
            .output()
            .expect("run dolgorae version");
        assert!(
            out.status.success(),
            "cli {args:?} failed ({:?}): stderr={}",
            out.status,
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(
            String::from_utf8_lossy(&out.stdout),
            expected_human,
            "unexpected stdout for {args:?}"
        );
        assert!(
            out.stderr.is_empty(),
            "expected empty stderr for {args:?}, got: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    let out = Command::new(dolgorae_bin())
        .args(["version", "--json"])
        .output()
        .expect("run dolgorae version --json");
    assert!(
        out.status.success(),
        "cli version --json failed ({:?}): stderr={}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        out.stderr.is_empty(),
        "expected empty stderr for version --json, got: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let payload: Value =
        serde_json::from_slice(&out.stdout).expect("version --json stdout valid JSON");
    assert_eq!(payload["name"], json!("dolgorae"));
    assert_eq!(payload["version"], json!(expected_version));
    assert_eq!(payload["api_version"], json!("v2"));
}

#[test]
fn cli_artifact_read_raw_and_json_pagination_are_lossless() {
    let home = TempDir::new("art-home");
    let sock = home.path().join("run").join("dolgorae.sock");

    let mut serve_cmd = Command::new(dolgorae_bin());
    serve_cmd
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .arg("serve")
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let daemon = ChildGuard::new(serve_cmd.spawn().expect("spawn dolgorae serve"));

    let start = Instant::now();
    while !sock.exists() {
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "daemon socket did not appear in time"
        );
        std::thread::sleep(Duration::from_millis(25));
    }

    // Multi-byte UTF-8 payload intentionally without a trailing newline.
    let original_str = "abc한글🐬dolgorae-끝-🌊-end";
    let original_bytes = original_str.as_bytes().to_vec();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build tokio runtime");
    let client = dolgorae_api::UdsClient::new(sock.clone());
    let uploaded = rt
        .block_on(client.post_artifact_bytes("text/plain; charset=utf-8", original_bytes.clone()))
        .expect("upload utf-8 artifact");

    // 1a. Non-JSON full read: exact raw bytes, no spurious trailing '\n', no U+FFFD.
    let full_out = Command::new(dolgorae_bin())
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .args([
            "--home",
            home.path().to_str().unwrap(),
            "--socket",
            sock.to_str().unwrap(),
            "artifact",
            "read",
            &uploaded.artifact_id,
        ])
        .output()
        .expect("run raw full artifact read");
    assert!(
        full_out.status.success(),
        "raw full read failed: stderr={}",
        String::from_utf8_lossy(&full_out.stderr)
    );
    assert_eq!(full_out.stdout, original_bytes);
    let full_reup = rt
        .block_on(client.post_artifact_bytes("text/plain; charset=utf-8", full_out.stdout))
        .expect("reupload raw full read");
    assert_eq!(full_reup.sha256, uploaded.sha256);

    // 1b. Non-JSON unaligned chunk reads (5 bytes cuts inside 3-byte '한' and 4-byte '🐬').
    let mut raw_reconstructed = Vec::new();
    let mut raw_offset = 0usize;
    while raw_offset < original_bytes.len() {
        let out = Command::new(dolgorae_bin())
            .env("HOME", home.path())
            .env("DOLGORAE_HOME", home.path())
            .env("DOLGORAE_SOCKET", &sock)
            .args([
                "--home",
                home.path().to_str().unwrap(),
                "--socket",
                sock.to_str().unwrap(),
                "artifact",
                "read",
                &uploaded.artifact_id,
                "--offset",
                &raw_offset.to_string(),
                "--max-bytes",
                "5",
            ])
            .output()
            .expect("run raw chunk artifact read");
        assert!(
            out.status.success(),
            "raw chunk read failed at offset {raw_offset}: stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            !out.stdout.is_empty(),
            "expected non-empty raw chunk at offset {raw_offset}"
        );
        assert!(
            !out.stdout.windows(3).any(|w| w == [0xef, 0xbf, 0xbd]),
            "raw stdout must not emit UTF-8 replacement bytes"
        );
        raw_offset += out.stdout.len();
        raw_reconstructed.extend_from_slice(&out.stdout);
    }
    assert_eq!(raw_reconstructed, original_bytes);
    let chunk_reup = rt
        .block_on(client.post_artifact_bytes("text/plain; charset=utf-8", raw_reconstructed))
        .expect("reupload raw chunked read");
    assert_eq!(chunk_reup.sha256, uploaded.sha256);

    // 2. `--json artifact read` with unaligned max_bytes=5 advances losslessly via next_offset
    //    using UTF-8 boundary alignment until eof == true.
    let mut json_reconstructed = String::new();
    let mut next_offset = 0u64;
    let mut page_count = 0usize;
    loop {
        let page = run_cli_json(
            home.path(),
            &sock,
            &[],
            &[
                "artifact",
                "read",
                &uploaded.artifact_id,
                "--offset",
                &next_offset.to_string(),
                "--max-bytes",
                "5",
            ],
        );
        page_count += 1;
        assert!(page_count <= 32, "pagination failed to terminate");
        assert_eq!(page["artifact_id"], json!(uploaded.artifact_id));
        assert_eq!(page["offset"], json!(next_offset));
        assert_eq!(
            page["encoding"],
            json!("utf-8"),
            "expected UTF-8 aligned page at offset {next_offset}: {page}"
        );
        let content = page["content"].as_str().expect("string content");
        let byte_len = page["byte_len"].as_u64().expect("byte_len");
        assert_eq!(byte_len as usize, content.len());
        assert_eq!(
            page["next_offset"].as_u64().expect("next_offset"),
            next_offset + byte_len
        );
        json_reconstructed.push_str(content);
        next_offset = page["next_offset"].as_u64().unwrap();
        if page["eof"].as_bool().expect("eof bool") {
            break;
        }
        assert!(byte_len > 0, "non-EOF page must make forward progress");
    }
    assert!(page_count > 1, "expected multi-page JSON pagination");
    assert_eq!(json_reconstructed, original_str);
    let json_reup = rt
        .block_on(
            client
                .post_artifact_bytes("text/plain; charset=utf-8", json_reconstructed.into_bytes()),
        )
        .expect("reupload json paginated read");
    assert_eq!(json_reup.sha256, uploaded.sha256);

    // 3. `--json artifact read` starting mid-codepoint (offset 4 lands on continuation byte of '한')
    //    must fall back losslessly to `encoding == "hex"` matching the exact raw slice bytes.
    let mid_offset = 4usize;
    let mid_len = 5usize;
    let mid_page = run_cli_json(
        home.path(),
        &sock,
        &[],
        &[
            "artifact",
            "read",
            &uploaded.artifact_id,
            "--offset",
            &mid_offset.to_string(),
            "--max-bytes",
            &mid_len.to_string(),
        ],
    );
    assert_eq!(mid_page["encoding"], json!("hex"));
    assert_eq!(mid_page["offset"], json!(mid_offset));
    assert_eq!(mid_page["byte_len"], json!(mid_len));
    assert_eq!(mid_page["next_offset"], json!(mid_offset + mid_len));
    assert_eq!(mid_page["eof"], json!(false));
    let expected_hex: String = original_bytes[mid_offset..mid_offset + mid_len]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    assert_eq!(mid_page["content"], json!(expected_hex));

    let pid = daemon.id().to_string();
    assert!(
        Command::new("kill")
            .arg("-TERM")
            .arg(&pid)
            .status()
            .unwrap()
            .success()
    );
    assert!(daemon.wait_exit(Duration::from_secs(5)).success());
    assert!(!sock.exists());
}

#[test]
fn cli_session_start_ambient_merge_diagnostics_and_list_filters() {
    let home = TempDir::new("ctx-cli-home");
    let ws1 = TempDir::new("ctx-cli-ws1");
    let ws2 = TempDir::new("ctx-cli-ws2");
    let fake_bin = TempDir::new("ctx-cli-bin");

    let codex_wrap = make_python_wrapper(
        fake_bin.path(),
        "fake-codex",
        "crates/drivers/driver-codex-app/tests/fake_codex.py",
    );
    let claude_wrap = make_python_wrapper(
        fake_bin.path(),
        "fake-claude",
        "crates/drivers/driver-claude-wire/tests/fake_claude.py",
    );
    let agy_wrap = make_python_wrapper(
        fake_bin.path(),
        "fake-agy",
        "crates/drivers/driver-agy-acp/tests/fake_agy_acp.py",
    );
    let sock = home.path().join("run").join("dolgorae.sock");

    // Seed AQUARIUM_CONTEXT on `dolgorae serve` itself to prove the daemon NEVER reads it (D13).
    let daemon = ChildGuard::new(
        Command::new(dolgorae_bin())
            .env("HOME", home.path())
            .env("DOLGORAE_HOME", home.path())
            .env("DOLGORAE_SOCKET", &sock)
            .env("DOLGORAE_CODEX_BIN", &codex_wrap)
            .env("DOLGORAE_CLAUDE_BIN", &claude_wrap)
            .env("DOLGORAE_AGY_BIN", &agy_wrap)
            .env(
                "AQUARIUM_CONTEXT",
                r#"{"v":1,"refs":["aq:daemon:poison:should-never-be-read"]}"#,
            )
            .arg("--home")
            .arg(home.path())
            .arg("--socket")
            .arg(&sock)
            .arg("serve")
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn dolgorae serve"),
    );

    // Wait for socket to be ready.
    let start = Instant::now();
    while !sock.exists() {
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "daemon socket did not appear"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
    let client = dolgorae_api::UdsClient::new(sock.clone());
    let rt = tokio::runtime::Runtime::new().unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if rt.block_on(client.get_json::<Value>("/v2/health")).is_ok() {
            break;
        }
        assert!(Instant::now() < deadline, "daemon health timeout");
        std::thread::sleep(Duration::from_millis(25));
    }

    let run_start_with_env =
        |ambient: Option<&str>, extra_args: &[&str]| -> (bool, String, String) {
            let mut cmd = Command::new(dolgorae_bin());
            cmd.env("HOME", home.path())
                .env("DOLGORAE_HOME", home.path())
                .env("DOLGORAE_SOCKET", &sock)
                .env_remove("AQUARIUM_CONTEXT")
                .arg("--home")
                .arg(home.path())
                .arg("--socket")
                .arg(&sock)
                .arg("--json")
                .arg("session")
                .arg("start");
            if let Some(val) = ambient {
                cmd.env("AQUARIUM_CONTEXT", val);
            }
            cmd.args(extra_args);
            let out = cmd.output().expect("run dolgorae session start");
            (
                out.status.success(),
                String::from_utf8_lossy(&out.stdout).into_owned(),
                String::from_utf8_lossy(&out.stderr).into_owned(),
            )
        };

    // 1. No CLI ambient & no explicit ref -> context_refs == [] (proves daemon ignored its own AQUARIUM_CONTEXT).
    let (ok, stdout, stderr) = run_start_with_env(
        None,
        &[
            "--workspace",
            ws1.path().to_str().unwrap(),
            "--driver",
            "codex-app",
        ],
    );
    assert!(ok, "plain start failed: {stderr}");
    let s_plain: Value = serde_json::from_str(&stdout).expect("json");
    assert_eq!(s_plain["context_refs"], json!([]));
    assert!(stderr.trim().is_empty(), "unexpected stderr: {stderr}");

    // 2. Valid ambient + explicit --context-ref: explicit first, ambient second, deduped, zero stderr warning.
    let (ok, stdout, stderr) = run_start_with_env(
        Some(r#"{"v":1,"refs":["aq:gul:tab:dup-1","aq:podway:task:amb-2"]}"#),
        &[
            "--workspace",
            ws1.path().to_str().unwrap(),
            "--driver",
            "codex-app",
            "--context-ref",
            "aq:gaori:run:exp-1",
            "--context-ref",
            "aq:gul:tab:dup-1",
        ],
    );
    assert!(ok, "valid merge failed: {stderr}");
    let s_merged: Value = serde_json::from_str(&stdout).expect("json");
    assert_eq!(
        s_merged["context_refs"],
        json!([
            "aq:gaori:run:exp-1",
            "aq:gul:tab:dup-1",
            "aq:podway:task:amb-2"
        ])
    );
    assert!(stderr.trim().is_empty(), "unexpected stderr: {stderr}");

    // 3. Unparseable ambient -> succeeds with exactly 1 stderr diagnostic and valid JSON stdout.
    let (ok, stdout, stderr) = run_start_with_env(
        Some("{not json"),
        &[
            "--workspace",
            ws1.path().to_str().unwrap(),
            "--driver",
            "codex-app",
            "--context-ref",
            "aq:gaori:run:exp-only",
        ],
    );
    assert!(ok);
    let s_unparse: Value = serde_json::from_str(&stdout).expect("valid json stdout");
    assert_eq!(s_unparse["context_refs"], json!(["aq:gaori:run:exp-only"]));
    assert_eq!(stderr.lines().count(), 1, "expected 1 diagnostic: {stderr}");

    // 4. v != 1 -> succeeds with 1 stderr diagnostic.
    let (ok, stdout, stderr) = run_start_with_env(
        Some(r#"{"v":2,"refs":["aq:podway:task:ignored"]}"#),
        &[
            "--workspace",
            ws1.path().to_str().unwrap(),
            "--driver",
            "codex-app",
        ],
    );
    assert!(ok);
    let s_v2: Value = serde_json::from_str(&stdout).expect("valid json stdout");
    assert_eq!(s_v2["context_refs"], json!([]));
    assert_eq!(stderr.lines().count(), 1, "expected 1 diagnostic: {stderr}");

    // 5. Mixed invalid + valid ambient refs -> keeps valid, drops invalid, 1 stderr diagnostic.
    let (ok, stdout, stderr) = run_start_with_env(
        Some(r#"{"v":1,"refs":["bad-ref","aq:podway:task:good-1",42]}"#),
        &[
            "--workspace",
            ws1.path().to_str().unwrap(),
            "--driver",
            "codex-app",
        ],
    );
    assert!(ok);
    let s_mixed: Value = serde_json::from_str(&stdout).expect("valid json stdout");
    assert_eq!(s_mixed["context_refs"], json!(["aq:podway:task:good-1"]));
    assert_eq!(stderr.lines().count(), 1, "expected 1 diagnostic: {stderr}");

    // 6. Overflow beyond 16 refs -> keeps 16, drops overflow, 1 stderr diagnostic.
    let amb_refs: Vec<String> = (0..17).map(|i| format!("aq:podway:task:ovf-{i}")).collect();
    let amb_ovf = json!({ "v": 1, "refs": amb_refs }).to_string();
    let (ok, stdout, stderr) = run_start_with_env(
        Some(&amb_ovf),
        &[
            "--workspace",
            ws2.path().to_str().unwrap(),
            "--driver",
            "codex-app",
            "--context-ref",
            "aq:gaori:run:slot-0",
        ],
    );
    assert!(ok);
    let s_ovf: Value = serde_json::from_str(&stdout).expect("valid json stdout");
    let ovf_arr = s_ovf["context_refs"].as_array().unwrap();
    assert_eq!(ovf_arr.len(), 16);
    assert_eq!(ovf_arr[0], "aq:gaori:run:slot-0");
    assert_eq!(ovf_arr[15], "aq:podway:task:ovf-14");
    assert_eq!(stderr.lines().count(), 1, "expected 1 diagnostic: {stderr}");

    // 7. Malformed explicit --context-ref fails closed before calling daemon.
    let (ok, _stdout, _stderr) = run_start_with_env(
        None,
        &[
            "--workspace",
            ws1.path().to_str().unwrap(),
            "--driver",
            "codex-app",
            "--context-ref",
            "not-a-valid-ref",
        ],
    );
    assert!(!ok, "malformed explicit --context-ref must fail closed");

    // 8. Delete ws2 and verify `dolgorae session list --workspace <deleted> --context-ref <ref>`.
    let ws2_path_str = ws2.path().to_str().unwrap().to_owned();
    drop(ws2);
    let listed = run_cli_json(
        home.path(),
        &sock,
        &[],
        &[
            "session",
            "list",
            "--workspace",
            &ws2_path_str,
            "--context-ref",
            "aq:gaori:run:slot-0",
        ],
    );
    assert_eq!(listed["sessions"].as_array().unwrap().len(), 1);
    assert_eq!(listed["sessions"][0]["session_id"], s_ovf["session_id"]);

    // 9. Regression (H1-F4): human-readable CLI session get & list include context_refs.
    let human_get = Command::new(dolgorae_bin())
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .args(["session", "get", s_merged["session_id"].as_str().unwrap()])
        .output()
        .expect("human session get");
    assert!(human_get.status.success());
    let human_get_out = String::from_utf8_lossy(&human_get.stdout);
    assert!(
        human_get_out
            .contains("context_refs=[aq:gaori:run:exp-1,aq:gul:tab:dup-1,aq:podway:task:amb-2]"),
        "human session get missing context_refs: {human_get_out}"
    );

    let human_list = Command::new(dolgorae_bin())
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .args(["session", "list", "--context-ref", "aq:gaori:run:exp-1"])
        .output()
        .expect("human session list");
    assert!(human_list.status.success());
    let human_list_out = String::from_utf8_lossy(&human_list.stdout);
    assert!(
        human_list_out
            .contains("context_refs=[aq:gaori:run:exp-1,aq:gul:tab:dup-1,aq:podway:task:amb-2]"),
        "human session list missing context_refs: {human_list_out}"
    );

    let pid = daemon.id().to_string();
    assert!(
        Command::new("kill")
            .arg("-TERM")
            .arg(&pid)
            .status()
            .unwrap()
            .success()
    );
    assert!(daemon.wait_exit(Duration::from_secs(5)).success());
}

#[test]
fn e2e_context_propagation_filters_probe_resume_and_mcp_injection() {
    let home = TempDir::new("ctx-e2e-home");
    let ws = TempDir::new("ctx-e2e-ws");
    let fake_bin = TempDir::new("ctx-e2e-bin");

    let codex_wrap = make_python_wrapper(
        fake_bin.path(),
        "fake-codex",
        "crates/drivers/driver-codex-app/tests/fake_codex.py",
    );
    let claude_wrap = make_python_wrapper(
        fake_bin.path(),
        "fake-claude",
        "crates/drivers/driver-claude-wire/tests/fake_claude.py",
    );
    let agy_wrap = make_python_wrapper(
        fake_bin.path(),
        "fake-agy",
        "crates/drivers/driver-agy-acp/tests/fake_agy_acp.py",
    );
    let grok_wrap = make_python_wrapper(
        fake_bin.path(),
        "fake-grok",
        "crates/drivers/driver-grok-acp/tests/fake_grok_acp.py",
    );
    let codex_log = home.path().join("fake_codex.jsonl");
    let codex_env_dump = home.path().join("codex_env.jsonl");
    let claude_env_dump = home.path().join("claude_env.jsonl");
    let agy_env_dump = home.path().join("agy_env.jsonl");
    let grok_env_dump = home.path().join("grok_env.jsonl");
    let zcode_env_dump = home.path().join("zcode_env.jsonl");
    let zcode_bundle = make_fake_zcode(fake_bin.path(), home.path());
    fs::write(
        zcode_bundle.join("Contents/Resources/fake.json"),
        json!({
            "record": zcode_env_dump,
            "record_env": ["AQUARIUM_CONTEXT", "DOLGORAE_ACTOR_TOKEN"],
        })
        .to_string(),
    )
    .expect("configure the fake ZCode");
    let sock = home.path().join("run").join("dolgorae.sock");

    // Seed poisoned AQUARIUM_CONTEXT and DOLGORAE_ACTOR_TOKEN on `dolgorae serve` itself (R3-19).
    let daemon = ChildGuard::new(
        Command::new(dolgorae_bin())
            .env("HOME", home.path())
            .env("DOLGORAE_HOME", home.path())
            .env("DOLGORAE_SOCKET", &sock)
            .env("DOLGORAE_CODEX_BIN", &codex_wrap)
            .env("DOLGORAE_CLAUDE_BIN", &claude_wrap)
            .env("DOLGORAE_AGY_BIN", &agy_wrap)
            .env("DOLGORAE_GROK_BIN", &grok_wrap)
            .env_remove(driver_zcode_app::BIN_ENV)
            .env("DOLGORAE_ZCODE_APP_BUNDLE", &zcode_bundle)
            .env(driver_zcode_app::ACCEPT_UNSIGNED_BUNDLE_ENV, "1")
            .env("FAKE_CODEX_LOG", &codex_log)
            .env("FAKE_CODEX_ENV_DUMP", &codex_env_dump)
            .env("FAKE_CLAUDE_ENV_DUMP", &claude_env_dump)
            .env("FAKE_AGY_ENV_DUMP", &agy_env_dump)
            .env("FAKE_GROK_ENV_DUMP", &grok_env_dump)
            .env(
                "AQUARIUM_CONTEXT",
                r#"{"v":1,"refs":["aq:daemon:poison:must-never-leak"]}"#,
            )
            .env("DOLGORAE_ACTOR_TOKEN", "poisoned-daemon-actor-token")
            .arg("--home")
            .arg(home.path())
            .arg("--socket")
            .arg(&sock)
            .arg("serve")
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn dolgorae serve"),
    );

    let start = Instant::now();
    while !sock.exists() {
        assert!(start.elapsed() < Duration::from_secs(5), "socket timeout");
        std::thread::sleep(Duration::from_millis(25));
    }
    let client = dolgorae_api::UdsClient::new(sock.clone());
    let rt = tokio::runtime::Runtime::new().unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if rt.block_on(client.get_json::<Value>("/v2/health")).is_ok() {
            break;
        }
        assert!(Instant::now() < deadline, "health timeout");
        std::thread::sleep(Duration::from_millis(25));
    }

    // 1. `dolgorae driver list` triggers probe() across all 5 drivers; every probe must scrub
    //    inherited AQUARIUM_CONTEXT and DOLGORAE_ACTOR_TOKEN (R3-19).
    let drv_list = run_cli_json(home.path(), &sock, &[], &["driver", "list"]);
    assert_eq!(drv_list.as_array().unwrap().len(), 5);
    for (label, dump_path) in [
        ("codex", &codex_env_dump),
        ("claude", &claude_env_dump),
        ("agy", &agy_env_dump),
        ("grok", &grok_env_dump),
        ("zcode", &zcode_env_dump),
    ] {
        let recs: Vec<Value> = fs::read_to_string(dump_path)
            .unwrap_or_else(|e| panic!("read {label} probe dump: {e}"))
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert!(!recs.is_empty(), "{label} probe did not dump env record");
        for r in &recs {
            // The ZCode fake records these two variables under one key.
            let r = r.get("env").unwrap_or(r);
            assert!(
                r["AQUARIUM_CONTEXT"].is_null(),
                "{label} probe leaked AQUARIUM_CONTEXT: {r}"
            );
            assert!(
                r["DOLGORAE_ACTOR_TOKEN"].is_null(),
                "{label} probe leaked DOLGORAE_ACTOR_TOKEN: {r}"
            );
        }
    }

    // 2. `dolgorae session start` with ambient AQUARIUM_CONTEXT + explicit --context-ref + --allow-delegation.
    let start_out = Command::new(dolgorae_bin())
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .env(
            "AQUARIUM_CONTEXT",
            r#"{"v":1,"refs":["aq:podway:task:amb-140","aq:dolgorae:session:sess-outer-140"]}"#,
        )
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .arg("--json")
        .args([
            "session",
            "start",
            "--workspace",
            ws.path().to_str().unwrap(),
            "--driver",
            "codex-app",
            "--allow-delegation",
            "--context-ref",
            "aq:gaori:run:exp-140",
        ])
        .output()
        .expect("session start");
    assert!(
        start_out.status.success(),
        "start failed: {}",
        String::from_utf8_lossy(&start_out.stderr)
    );
    let snap: Value = serde_json::from_slice(&start_out.stdout).expect("start json");
    let sid = snap["session_id"].as_str().unwrap().to_owned();
    let root_sid = snap["root_session_id"].as_str().unwrap().to_owned();
    assert_eq!(
        snap["context_refs"],
        json!([
            "aq:gaori:run:exp-140",
            "aq:podway:task:amb-140",
            "aq:dolgorae:session:sess-outer-140"
        ])
    );

    // 3. `dolgorae session list` matches both --workspace and --context-ref filters.
    let filtered = run_cli_json(
        home.path(),
        &sock,
        &[],
        &[
            "session",
            "list",
            "--workspace",
            ws.path().to_str().unwrap(),
            "--context-ref",
            "aq:podway:task:amb-140",
        ],
    );
    assert_eq!(filtered["sessions"].as_array().unwrap().len(), 1);
    assert_eq!(filtered["sessions"][0]["session_id"], sid);

    // 4. Verify actual fake provider process env received composed AQUARIUM_CONTEXT
    //    (own 2 + non-Dolgorae stored refs, excluding outer Dolgorae ref and daemon poison)
    //    and NO DOLGORAE_ACTOR_TOKEN.
    let expected_exported = format!(
        r#"{{"v":1,"refs":["aq:dolgorae:session:{sid}","aq:dolgorae:root-session:{root_sid}","aq:gaori:run:exp-140","aq:podway:task:amb-140"]}}"#
    );
    let codex_recs: Vec<Value> = fs::read_to_string(&codex_env_dump)
        .expect("read codex env dump")
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let start_env = codex_recs
        .iter()
        .find(|r| r["args"] == json!(["app-server", "--stdio"]))
        .expect("codex app-server start env record");
    assert_eq!(start_env["AQUARIUM_CONTEXT"], expected_exported);
    assert!(start_env["DOLGORAE_ACTOR_TOKEN"].is_null());

    // 5. Verify injected scoped MCP server entry carries the exact same AQUARIUM_CONTEXT.
    let log_text = fs::read_to_string(&codex_log).expect("read fake_codex log");
    let injected_mcp_ctx = log_text
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .find_map(|entry| {
            entry
                .pointer("/msg/params/config/mcp_servers/dolgorae/env/AQUARIUM_CONTEXT")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .expect("injected MCP server entry must include AQUARIUM_CONTEXT");
    assert_eq!(injected_mcp_ctx, expected_exported);

    // 6. `dolgorae session resume` spawns provider again with the exact composed AQUARIUM_CONTEXT
    //    and without DOLGORAE_ACTOR_TOKEN.
    let resumed = run_cli_json(home.path(), &sock, &[], &["session", "resume", &sid]);
    assert_eq!(resumed["context_refs"], snap["context_refs"]);

    let codex_recs_after: Vec<Value> = fs::read_to_string(&codex_env_dump)
        .expect("read codex env dump after resume")
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let app_server_recs: Vec<&Value> = codex_recs_after
        .iter()
        .filter(|r| r["args"] == json!(["app-server", "--stdio"]))
        .collect();
    assert_eq!(
        app_server_recs.len(),
        2,
        "expected start + resume provider spawns: {app_server_recs:?}"
    );
    assert_eq!(app_server_recs[1]["AQUARIUM_CONTEXT"], expected_exported);
    assert!(app_server_recs[1]["DOLGORAE_ACTOR_TOKEN"].is_null());

    // 7. Start two distractor sessions (same workspace + different ref; different workspace +
    //    same ref) to prove --workspace and --context-ref actually narrow results.
    let ws_other = TempDir::new("ws-ctx-other");
    let snap_same_ws = run_cli_json(
        home.path(),
        &sock,
        &[],
        &[
            "session",
            "start",
            "--workspace",
            ws.path().to_str().unwrap(),
            "--driver",
            "codex-app",
            "--context-ref",
            "aq:podway:task:other-140",
        ],
    );
    let sid_same_ws = snap_same_ws["session_id"].as_str().unwrap().to_owned();
    let snap_other_ws = run_cli_json(
        home.path(),
        &sock,
        &[],
        &[
            "session",
            "start",
            "--workspace",
            ws_other.path().to_str().unwrap(),
            "--driver",
            "codex-app",
            "--context-ref",
            "aq:podway:task:amb-140",
        ],
    );
    let sid_other_ws = snap_other_ws["session_id"].as_str().unwrap().to_owned();

    let list_ids = |args: &[&str]| -> std::collections::BTreeSet<String> {
        run_cli_json(home.path(), &sock, &[], args)["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s["session_id"].as_str().unwrap().to_owned())
            .collect()
    };
    assert_eq!(list_ids(&["session", "list"]).len(), 3);
    assert_eq!(
        list_ids(&[
            "session",
            "list",
            "--workspace",
            ws.path().to_str().unwrap()
        ]),
        [sid.clone(), sid_same_ws].into_iter().collect()
    );
    assert_eq!(
        list_ids(&["session", "list", "--context-ref", "aq:podway:task:amb-140"]),
        [sid.clone(), sid_other_ws].into_iter().collect()
    );
    assert_eq!(
        list_ids(&[
            "session",
            "list",
            "--workspace",
            ws.path().to_str().unwrap(),
            "--context-ref",
            "aq:podway:task:amb-140",
        ]),
        [sid].into_iter().collect()
    );

    let pid = daemon.id().to_string();
    assert!(
        Command::new("kill")
            .arg("-TERM")
            .arg(&pid)
            .status()
            .unwrap()
            .success()
    );
    assert!(daemon.wait_exit(Duration::from_secs(5)).success());
}

#[test]
fn cli_session_turns_and_turn_get_json_and_human() {
    let home = TempDir::new("t128-home");
    let ws = TempDir::new("t128-ws");
    let bins = TempDir::new("t128-bins");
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
    let driver_envs = [
        ("DOLGORAE_CODEX_BIN", fake_codex.as_path()),
        ("DOLGORAE_CLAUDE_BIN", fake_claude.as_path()),
        ("DOLGORAE_AGY_BIN", fake_agy.as_path()),
        ("DOLGORAE_GROK_BIN", fake_grok.as_path()),
    ];

    let mut serve_cmd = Command::new(dolgorae_bin());
    serve_cmd
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .env("DOLGORAE_CODEX_BIN", &fake_codex)
        .env("DOLGORAE_CLAUDE_BIN", &fake_claude)
        .env("DOLGORAE_AGY_BIN", &fake_agy)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .arg("serve")
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let daemon = ChildGuard::new(serve_cmd.spawn().expect("spawn dolgorae serve"));

    let start = Instant::now();
    while !sock.exists() {
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "daemon socket did not appear in time"
        );
        std::thread::sleep(Duration::from_millis(25));
    }

    // Start an agy-acp session with output_schema (non-native -> dolgorae_enforced).
    let schema =
        r#"{"type":"object","required":["verdict"],"properties":{"verdict":{"type":"string"}}}"#;
    let started = run_cli_json(
        home.path(),
        &sock,
        &driver_envs,
        &[
            "session",
            "start",
            "--workspace",
            ws.path().to_str().unwrap(),
            "--driver",
            "agy-acp",
            "--approval-policy",
            "auto-deny",
            "--output-schema",
            schema,
        ],
    );
    let sid = started["session_id"].as_str().unwrap().to_owned();
    assert_eq!(
        started["effective_settings"]["output_schema"],
        json!({
            "value": { "configured": true, "native_enforcement": false },
            "evidence": "dolgorae_enforced"
        })
    );

    // Submit a turn whose fake assistant text does not match the JSON schema -> OUTPUT_SCHEMA_MISMATCH.
    let turn = run_cli_json(
        home.path(),
        &sock,
        &driver_envs,
        &["session", "turn", &sid, "CLI_SECRET_PROMPT_T128"],
    );
    let tid = turn["turn_id"].as_str().unwrap().to_owned();
    let waited = run_cli_json(
        home.path(),
        &sock,
        &driver_envs,
        &["session", "wait", &sid, "--timeout-ms", "5000"],
    );
    assert_eq!(waited["timed_out"], json!(false));

    // Verify `session turns --json` and `session turn-get --json`.
    let turns_json = run_cli_json(
        home.path(),
        &sock,
        &driver_envs,
        &["session", "turns", &sid],
    );
    assert_eq!(turns_json["session_id"], sid);
    let turns_arr = turns_json["turns"].as_array().unwrap();
    assert_eq!(turns_arr.len(), 1);
    assert_eq!(turns_arr[0]["turn_id"], tid);
    assert_eq!(turns_arr[0]["status"], "failed");
    assert_eq!(turns_arr[0]["error_code"], "OUTPUT_SCHEMA_MISMATCH");
    assert_eq!(turns_arr[0]["denied_interactions_count"], 0);
    let turns_str = serde_json::to_string(&turns_json).unwrap();
    assert!(!turns_str.contains("CLI_SECRET_PROMPT_T128"));
    assert!(turns_arr[0].get("input_text").is_none());
    assert!(turns_arr[0].get("structured_output").is_none());

    let single_json = run_cli_json(
        home.path(),
        &sock,
        &driver_envs,
        &["session", "turn-get", &sid, &tid],
    );
    assert_eq!(single_json, turns_arr[0]);

    // Verify human-readable output for both commands.
    let turns_human = Command::new(dolgorae_bin())
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .args(["session", "turns", &sid])
        .output()
        .expect("run human session turns");
    assert!(turns_human.status.success());
    let turns_human_str = String::from_utf8_lossy(&turns_human.stdout);
    assert!(turns_human_str.contains(&format!("turn={tid}")));
    assert!(turns_human_str.contains("status=failed"));
    assert!(turns_human_str.contains("error_code=OUTPUT_SCHEMA_MISMATCH"));
    assert!(!turns_human_str.contains("CLI_SECRET_PROMPT_T128"));

    let single_human = Command::new(dolgorae_bin())
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .args(["session", "turn-get", &sid, &tid])
        .output()
        .expect("run human session turn-get");
    assert!(single_human.status.success());
    assert_eq!(
        String::from_utf8_lossy(&single_human.stdout),
        turns_human_str
    );

    // Turn 2 on the same `output_schema` session: `approval_all` hits a permission request
    // auto-denied by `auto-deny` and finishes without output -> `completed_after_denial` / `DENIED_INTERACTION`
    // (proving denial-ended precedes missing-output `output_schema` mismatch).
    let dturn1 = run_cli_json(
        home.path(),
        &sock,
        &driver_envs,
        &["session", "turn", &sid, "approval_all"],
    );
    let dtid1 = dturn1["turn_id"].as_str().unwrap().to_owned();
    let dwaited1 = run_cli_json(
        home.path(),
        &sock,
        &driver_envs,
        &["session", "wait", &sid, "--timeout-ms", "5000"],
    );
    assert_eq!(dwaited1["timed_out"], json!(false));

    let turns_after_deny = run_cli_json(
        home.path(),
        &sock,
        &driver_envs,
        &["session", "turns", &sid],
    );
    let turns_arr2 = turns_after_deny["turns"].as_array().unwrap();
    assert_eq!(turns_arr2.len(), 2);
    assert_eq!(turns_arr2[1]["turn_id"], dtid1);
    assert_eq!(turns_arr2[1]["status"], "completed_after_denial");
    assert_eq!(turns_arr2[1]["error_code"], "DENIED_INTERACTION");
    assert_eq!(turns_arr2[1]["denied_interactions_count"], 1);
    let dt1_single = run_cli_json(
        home.path(),
        &sock,
        &driver_envs,
        &["session", "turn-get", &sid, &dtid1],
    );
    assert_eq!(dt1_single, turns_arr2[1]);

    // Missing turn or unknown session returns non-zero exit code.
    let missing = Command::new(dolgorae_bin())
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .args(["session", "turn-get", &sid, "does-not-exist"])
        .output()
        .expect("run missing turn-get");
    assert!(!missing.status.success());
    let missing_sess = Command::new(dolgorae_bin())
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .args(["session", "turns", "no-such-session"])
        .output()
        .expect("run unknown session turns");
    assert!(!missing_sess.status.success());

    // Also verify post-denial `OUTPUT_SCHEMA_MISMATCH` via `agy-acp` AND `claude-wire`
    // denial-ended no-output (`completed_after_denial` / `DENIED_INTERACTION`) in CLI E2E.
    let pid = daemon.id().to_string();
    assert!(
        Command::new("kill")
            .arg("-TERM")
            .arg(&pid)
            .status()
            .unwrap()
            .success()
    );
    assert!(daemon.wait_exit(Duration::from_secs(5)).success());

    let home2 = TempDir::new("t128-deny-mismatch-home");
    let sock2 = home2.path().join("run").join("dolgorae.sock");
    let real_fake_agy = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../drivers/driver-agy-acp/tests/fake_agy_acp.py")
        .canonicalize()
        .expect("fake_agy_acp path");
    let post_deny_agy = bins.path().join("fake-agy-post-denial");
    let agy_script = format!(
        r#"#!/usr/bin/env python3
import json, subprocess, sys
p = subprocess.Popen([sys.executable, {path:?}, *sys.argv[1:]], stdout=subprocess.PIPE)
assert p.stdout is not None
saw_perm = False
last_sid = None
for raw in p.stdout:
    try:
        obj = json.loads(raw.decode("utf-8"))
        if isinstance(obj, dict):
            if obj.get("method") == "session/request_permission":
                saw_perm = True
                last_sid = (obj.get("params") or {{}}).get("sessionId")
            elif saw_perm and isinstance(obj.get("result"), dict) and obj["result"].get("stopReason") == "end_turn":
                chunk = {{
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {{
                        "sessionId": last_sid,
                        "update": {{
                            "sessionUpdate": "agent_message_chunk",
                            "content": {{"type": "text", "text": "POST_DENIAL_NON_JSON_SECRET"}},
                        }},
                    }},
                }}
                sys.stdout.buffer.write((json.dumps(chunk) + "\n").encode("utf-8"))
                sys.stdout.buffer.flush()
                saw_perm = False
    except Exception:
        pass
    sys.stdout.buffer.write(raw)
    sys.stdout.buffer.flush()
sys.exit(p.wait())
"#,
        path = real_fake_agy.to_str().unwrap()
    );
    std::fs::write(&post_deny_agy, agy_script).expect("write agy wrapper");

    let real_fake_claude = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../drivers/driver-claude-wire/tests/fake_claude.py")
        .canonicalize()
        .expect("fake_claude path");
    let no_out_claude = bins.path().join("fake-claude-no-out");
    let claude_script = format!(
        r#"#!/usr/bin/env python3
import json, subprocess, sys
p = subprocess.Popen([sys.executable, {path:?}, *sys.argv[1:]], stdout=subprocess.PIPE)
assert p.stdout is not None
for raw in p.stdout:
    try:
        obj = json.loads(raw.decode("utf-8"))
        if isinstance(obj, dict) and obj.get("type") == "result" and obj.get("subtype") == "success":
            obj["result"] = None
            raw = (json.dumps(obj) + "\n").encode("utf-8")
    except Exception:
        pass
    sys.stdout.buffer.write(raw)
    sys.stdout.buffer.flush()
sys.exit(p.wait())
"#,
        path = real_fake_claude.to_str().unwrap()
    );
    std::fs::write(&no_out_claude, claude_script).expect("write claude wrapper");

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&post_deny_agy, std::fs::Permissions::from_mode(0o755))
            .expect("chmod agy wrapper");
        std::fs::set_permissions(&no_out_claude, std::fs::Permissions::from_mode(0o755))
            .expect("chmod claude wrapper");
    }
    let fake_zcode = make_fake_zcode(bins.path(), home2.path());
    let driver_envs2 = [
        ("DOLGORAE_CODEX_BIN", fake_codex.as_path()),
        ("DOLGORAE_CLAUDE_BIN", no_out_claude.as_path()),
        ("DOLGORAE_AGY_BIN", post_deny_agy.as_path()),
        ("DOLGORAE_GROK_BIN", fake_grok.as_path()),
        ("DOLGORAE_ZCODE_APP_BUNDLE", fake_zcode.as_path()),
    ];
    let mut serve_cmd2 = Command::new(dolgorae_bin());
    serve_cmd2
        .env("HOME", home2.path())
        .env("DOLGORAE_HOME", home2.path())
        .env("DOLGORAE_SOCKET", &sock2)
        .env("DOLGORAE_CODEX_BIN", &fake_codex)
        .env("DOLGORAE_CLAUDE_BIN", &no_out_claude)
        .env("DOLGORAE_AGY_BIN", &post_deny_agy)
        .env("DOLGORAE_GROK_BIN", &fake_grok)
        .env_remove(driver_zcode_app::BIN_ENV)
        .env("DOLGORAE_ZCODE_APP_BUNDLE", &fake_zcode)
        .env(driver_zcode_app::ACCEPT_UNSIGNED_BUNDLE_ENV, "1")
        .arg("--home")
        .arg(home2.path())
        .arg("--socket")
        .arg(&sock2)
        .arg("serve")
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let daemon2 = ChildGuard::new(serve_cmd2.spawn().expect("spawn dolgorae serve2"));
    let start2 = Instant::now();
    while !sock2.exists() {
        assert!(start2.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(25));
    }

    let denied_sess = run_cli_json(
        home2.path(),
        &sock2,
        &driver_envs2,
        &[
            "session",
            "start",
            "--workspace",
            ws.path().to_str().unwrap(),
            "--driver",
            "agy-acp",
            "--approval-policy",
            "auto-deny",
            "--output-schema",
            schema,
        ],
    );
    let dsid = denied_sess["session_id"].as_str().unwrap().to_owned();
    let dturn = run_cli_json(
        home2.path(),
        &sock2,
        &driver_envs2,
        &["session", "turn", &dsid, "approval_all"],
    );
    let dtid = dturn["turn_id"].as_str().unwrap().to_owned();
    let dwaited = run_cli_json(
        home2.path(),
        &sock2,
        &driver_envs2,
        &["session", "wait", &dsid, "--timeout-ms", "5000"],
    );
    assert_eq!(dwaited["timed_out"], json!(false));

    let dturns = run_cli_json(
        home2.path(),
        &sock2,
        &driver_envs2,
        &["session", "turns", &dsid],
    );
    assert_eq!(dturns["turns"].as_array().unwrap().len(), 1);
    assert_eq!(dturns["turns"][0]["status"], "failed");
    assert_eq!(dturns["turns"][0]["error_code"], "OUTPUT_SCHEMA_MISMATCH");
    assert_eq!(dturns["turns"][0]["denied_interactions_count"], 1);
    assert!(
        !serde_json::to_string(&dturns)
            .unwrap()
            .contains("POST_DENIAL_NON_JSON_SECRET")
    );

    let dsingle = run_cli_json(
        home2.path(),
        &sock2,
        &driver_envs2,
        &["session", "turn-get", &dsid, &dtid],
    );
    assert_eq!(dsingle, dturns["turns"][0]);

    // Also preserve claude-wire denial-ended no-output verification on `home2`.
    let cl_sess = run_cli_json(
        home2.path(),
        &sock2,
        &driver_envs2,
        &[
            "session",
            "start",
            "--workspace",
            ws.path().to_str().unwrap(),
            "--driver",
            "claude-wire",
            "--approval-policy",
            "auto-deny",
        ],
    );
    let cl_sid = cl_sess["session_id"].as_str().unwrap().to_owned();
    let cl_turn = run_cli_json(
        home2.path(),
        &sock2,
        &driver_envs2,
        &[
            "session",
            "turn",
            &cl_sid,
            r#"SCENARIO:can_use_tool:Bash:{"command":"false"}"#,
        ],
    );
    let cl_tid = cl_turn["turn_id"].as_str().unwrap().to_owned();
    let cl_waited = run_cli_json(
        home2.path(),
        &sock2,
        &driver_envs2,
        &["session", "wait", &cl_sid, "--timeout-ms", "5000"],
    );
    assert_eq!(cl_waited["timed_out"], json!(false));
    let cl_single = run_cli_json(
        home2.path(),
        &sock2,
        &driver_envs2,
        &["session", "turn-get", &cl_sid, &cl_tid],
    );
    assert_eq!(cl_single["status"], "completed_after_denial");
    assert_eq!(cl_single["error_code"], "DENIED_INTERACTION");
    assert_eq!(cl_single["denied_interactions_count"], 1);
    assert!(
        !serde_json::to_string(&cl_single)
            .unwrap()
            .contains("SCENARIO:can_use_tool")
    );

    // Also verify grok-acp denial-ended turn (real Grok ends with stopReason: "cancelled" without
    // cancellationCategory) maps to `completed_after_denial` / `DENIED_INTERACTION` end-to-end.
    let gr_sess = run_cli_json(
        home2.path(),
        &sock2,
        &driver_envs2,
        &[
            "session",
            "start",
            "--workspace",
            ws.path().to_str().unwrap(),
            "--driver",
            "grok-acp",
            "--approval-policy",
            "auto-deny",
        ],
    );
    let gr_sid = gr_sess["session_id"].as_str().unwrap().to_owned();
    let gr_turn = run_cli_json(
        home2.path(),
        &sock2,
        &driver_envs2,
        &["session", "turn", &gr_sid, "approval_all"],
    );
    let gr_tid = gr_turn["turn_id"].as_str().unwrap().to_owned();
    let gr_waited = run_cli_json(
        home2.path(),
        &sock2,
        &driver_envs2,
        &["session", "wait", &gr_sid, "--timeout-ms", "5000"],
    );
    assert_eq!(gr_waited["timed_out"], json!(false));
    let gr_single = run_cli_json(
        home2.path(),
        &sock2,
        &driver_envs2,
        &["session", "turn-get", &gr_sid, &gr_tid],
    );
    assert_eq!(gr_single["status"], "completed_after_denial");
    assert_eq!(gr_single["error_code"], "DENIED_INTERACTION");
    assert_eq!(gr_single["denied_interactions_count"], 1);

    // After a denial, ZCode explains it in a final answer and ends the turn with `success`, so the
    // turn is `completed` and only the count shows the denial.
    let zc_sess = run_cli_json(
        home2.path(),
        &sock2,
        &driver_envs2,
        &[
            "session",
            "start",
            "--workspace",
            ws.path().to_str().unwrap(),
            "--driver",
            "zcode-app",
            "--approval-policy",
            "auto-deny",
        ],
    );
    let zc_sid = zc_sess["session_id"].as_str().unwrap().to_owned();
    let zc_turn = run_cli_json(
        home2.path(),
        &sock2,
        &driver_envs2,
        &["session", "turn", &zc_sid, "readonly_file"],
    );
    let zc_tid = zc_turn["turn_id"].as_str().unwrap().to_owned();
    let zc_waited = run_cli_json(
        home2.path(),
        &sock2,
        &driver_envs2,
        &["session", "wait", &zc_sid, "--timeout-ms", "5000"],
    );
    assert_eq!(zc_waited["timed_out"], json!(false));
    let zc_single = run_cli_json(
        home2.path(),
        &sock2,
        &driver_envs2,
        &["session", "turn-get", &zc_sid, &zc_tid],
    );
    assert_eq!(zc_single["status"], "completed");
    assert_eq!(zc_single["error_code"], Value::Null);
    assert_eq!(zc_single["denied_interactions_count"], 1);

    let pid2 = daemon2.id().to_string();
    assert!(
        Command::new("kill")
            .arg("-TERM")
            .arg(&pid2)
            .status()
            .unwrap()
            .success()
    );
    assert!(daemon2.wait_exit(Duration::from_secs(5)).success());
}

#[test]
fn cli_session_purge_and_exit_proof_json_and_human() {
    let home = TempDir::new("t129-home");
    let ws = TempDir::new("t129-ws");
    let bins = TempDir::new("t129-bins");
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

    let mut serve_cmd = Command::new(dolgorae_bin());
    serve_cmd
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .env("DOLGORAE_CODEX_BIN", &fake_codex)
        .env("DOLGORAE_CLAUDE_BIN", &fake_claude)
        .env("DOLGORAE_AGY_BIN", &fake_agy)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .arg("serve")
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let daemon = ChildGuard::new(serve_cmd.spawn().expect("spawn dolgorae serve"));

    let start = Instant::now();
    while !sock.exists() {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "daemon socket did not appear"
        );
        std::thread::sleep(Duration::from_millis(25));
    }

    let started = run_cli_json(
        home.path(),
        &sock,
        &[],
        &[
            "session",
            "start",
            "--workspace",
            ws.path().to_str().unwrap(),
            "--driver",
            "codex-app",
        ],
    );
    let sid = started["session_id"].as_str().unwrap().to_owned();
    assert!(started.get("exit_proof").is_none());

    // Purging active session fails with non-zero exit code.
    let active_purge = Command::new(dolgorae_bin())
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .args(["session", "purge", &sid])
        .output()
        .expect("run active session purge");
    assert!(!active_purge.status.success());

    // Close session in human-readable mode and verify exit_proof is formatted.
    let close_human = Command::new(dolgorae_bin())
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .args(["session", "close", &sid])
        .output()
        .expect("run human session close");
    assert!(close_human.status.success());
    let close_human_str = String::from_utf8_lossy(&close_human.stdout);
    assert!(
        close_human_str.contains("exit_proof=(") && close_human_str.contains("pgid_empty="),
        "expected formatted exit_proof on human session close: {close_human_str}"
    );

    // JSON `session get` reports persisted exit_proof with separate leader_exit & pgid_empty.
    let fetched = run_cli_json(home.path(), &sock, &[], &["session", "get", &sid]);
    assert_eq!(fetched["status"], "closed");
    assert!(fetched["exit_proof"]["leader_exit"]["kind"].is_string());
    assert!(fetched["exit_proof"]["pgid_empty"].is_string());

    // Human-readable `session get` also formats exit_proof.
    let get_human = Command::new(dolgorae_bin())
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .args(["session", "get", &sid])
        .output()
        .expect("run human session get");
    assert!(get_human.status.success());
    assert!(String::from_utf8_lossy(&get_human.stdout).contains("exit_proof=("));

    // Purge session with --json and verify confirmation payload.
    let purged = run_cli_json(home.path(), &sock, &[], &["session", "purge", &sid]);
    assert_eq!(purged["session_id"], sid);
    assert_eq!(purged["purged"], json!(true));
    assert!(purged["deleted_events"].as_u64().unwrap() >= 2);

    // Repeat purge fails non-zero (404 NOT_FOUND).
    let repeat_purge = Command::new(dolgorae_bin())
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .args(["session", "purge", &sid])
        .output()
        .expect("run repeat session purge");
    assert!(!repeat_purge.status.success());

    let pid = daemon.id().to_string();
    assert!(
        Command::new("kill")
            .arg("-TERM")
            .arg(&pid)
            .status()
            .unwrap()
            .success()
    );
    assert!(daemon.wait_exit(Duration::from_secs(5)).success());
}

#[test]
fn cli_session_start_inline_instructions_json_human_and_unpaired_flags() {
    let home = TempDir::new("t130-home");
    let ws = TempDir::new("t130-ws");
    let bins = TempDir::new("t130-bins");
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

    let mut serve_cmd = Command::new(dolgorae_bin());
    serve_cmd
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .env("DOLGORAE_CODEX_BIN", &fake_codex)
        .env("DOLGORAE_CLAUDE_BIN", &fake_claude)
        .env("DOLGORAE_AGY_BIN", &fake_agy)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .arg("serve")
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let daemon = ChildGuard::new(serve_cmd.spawn().expect("spawn dolgorae serve"));

    let start = Instant::now();
    while !sock.exists() {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "daemon socket did not appear"
        );
        std::thread::sleep(Duration::from_millis(25));
    }

    let text = "Keep docs synchronized with code.";
    let expected_sha = dolgorae_core::parse_inline_instructions("doc-sync", text).unwrap();

    // 1. JSON start with paired --instructions-name and --instructions-text.
    let started = run_cli_json(
        home.path(),
        &sock,
        &[],
        &[
            "session",
            "start",
            "--workspace",
            ws.path().to_str().unwrap(),
            "--driver",
            "codex-app",
            "--instructions-name",
            "doc-sync",
            "--instructions-text",
            text,
        ],
    );
    let sid = started["session_id"].as_str().unwrap().to_owned();
    assert!(started["role"].is_null());
    assert_eq!(started["instruction_name"], "doc-sync");
    assert_eq!(started["instruction_sha256"], expected_sha);

    // 2. Human-readable `session get` prints instruction_name and instruction_sha256.
    let get_human = Command::new(dolgorae_bin())
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .args(["session", "get", &sid])
        .output()
        .expect("run human session get");
    assert!(get_human.status.success());
    let get_human_str = String::from_utf8_lossy(&get_human.stdout);
    assert!(
        get_human_str.contains("instruction_name=doc-sync")
            && get_human_str.contains(&format!("instruction_sha256={expected_sha}")),
        "expected instruction metadata in human output: {get_human_str}"
    );

    // 3. Human-readable `session start` also prints instruction_name and instruction_sha256.
    let start_human = Command::new(dolgorae_bin())
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .args([
            "session",
            "start",
            "--workspace",
            ws.path().to_str().unwrap(),
            "--driver",
            "codex-app",
            "--instructions-name",
            "doc-sync",
            "--instructions-text",
            text,
        ])
        .output()
        .expect("run human session start");
    assert!(start_human.status.success());
    let start_human_str = String::from_utf8_lossy(&start_human.stdout);
    assert!(
        start_human_str.contains("instruction_name=doc-sync")
            && start_human_str.contains(&format!("instruction_sha256={expected_sha}")),
        "expected instruction metadata in human start output: {start_human_str}"
    );

    // 4. Unpaired --instructions-name or --instructions-text fails cleanly non-zero.
    for unpaired in [
        vec![
            "session",
            "start",
            "--workspace",
            ws.path().to_str().unwrap(),
            "--driver",
            "codex-app",
            "--instructions-name",
            "only-name",
        ],
        vec![
            "session",
            "start",
            "--workspace",
            ws.path().to_str().unwrap(),
            "--driver",
            "codex-app",
            "--instructions-text",
            "only text",
        ],
    ] {
        let out = Command::new(dolgorae_bin())
            .env("HOME", home.path())
            .env("DOLGORAE_HOME", home.path())
            .env("DOLGORAE_SOCKET", &sock)
            .arg("--home")
            .arg(home.path())
            .arg("--socket")
            .arg(&sock)
            .args(&unpaired)
            .output()
            .expect("run unpaired instructions flag");
        assert!(!out.status.success(), "expected failure for {unpaired:?}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("--instructions-name") && stderr.contains("--instructions-text"),
            "expected clear pairing error, got: {stderr}"
        );
    }

    // 5. Supplying both --role and inline instructions fails non-zero.
    let both_out = Command::new(dolgorae_bin())
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .args([
            "session",
            "start",
            "--workspace",
            ws.path().to_str().unwrap(),
            "--driver",
            "codex-app",
            "--role",
            "qa",
            "--instructions-name",
            "doc-sync",
            "--instructions-text",
            text,
        ])
        .output()
        .expect("run role + inline");
    assert!(!both_out.status.success());

    let pid = daemon.id().to_string();
    assert!(
        Command::new("kill")
            .arg("-TERM")
            .arg(&pid)
            .status()
            .unwrap()
            .success()
    );
    assert!(daemon.wait_exit(Duration::from_secs(5)).success());
}

#[test]
fn cli_mailbox_tools_kind_human_output_and_scoped_self_only_mcp() {
    let home = TempDir::new("t131-home");
    let ws = TempDir::new("t131-ws");
    let bins = TempDir::new("t131-bins");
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

    let mut serve_cmd = Command::new(dolgorae_bin());
    serve_cmd
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .env("DOLGORAE_CODEX_BIN", &fake_codex)
        .env("DOLGORAE_CLAUDE_BIN", &fake_claude)
        .env("DOLGORAE_AGY_BIN", &fake_agy)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .arg("serve")
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let daemon = ChildGuard::new(serve_cmd.spawn().expect("spawn dolgorae serve"));

    let start = Instant::now();
    while !sock.exists() {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "daemon socket did not appear"
        );
        std::thread::sleep(Duration::from_millis(25));
    }

    // 1. Start session with --mailbox-tools self_only and verify mailbox_output_available=true.
    let started = run_cli_json(
        home.path(),
        &sock,
        &[],
        &[
            "session",
            "start",
            "--workspace",
            ws.path().to_str().unwrap(),
            "--driver",
            "codex-app",
            "--mailbox-tools",
            "self_only",
        ],
    );
    let sid = started["session_id"].as_str().unwrap().to_owned();
    assert_eq!(started["mailbox_tools"], "self_only");
    assert_eq!(
        started["effective_settings"]["mailbox_output_available"]["value"],
        json!(true)
    );

    let get_human = Command::new(dolgorae_bin())
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .args(["session", "get", &sid])
        .output()
        .expect("human session get");
    assert!(get_human.status.success());
    assert!(
        String::from_utf8_lossy(&get_human.stdout).contains("mailbox_output_available=true"),
        "expected mailbox_output_available=true in human output"
    );

    // 2. Send a typed note via CLI `session mailbox-send --kind note`.
    let sent = run_cli_json(
        home.path(),
        &sock,
        &[],
        &[
            "session",
            "mailbox-send",
            &sid,
            "cli note body",
            "--kind",
            "note",
            "--subject",
            "cli-subj",
        ],
    );
    assert_eq!(sent["kind"], "note");
    assert_eq!(sent["sender_kind"], "host");

    // 3. `dolgorae mcp --scoped --mailbox-profile self-only` lists only the 2 mailbox tools.
    let mut mcp_child = Command::new(dolgorae_bin())
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .env("DOLGORAE_ACTOR_TOKEN", "dummy-token-for-list")
        .env("DOLGORAE_SESSION_ID", &sid)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .args(["mcp", "--scoped", "--mailbox-profile", "self-only"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn scoped self-only mcp");
    {
        use std::io::Write;
        let stdin = mcp_child.stdin.as_mut().unwrap();
        writeln!(
            stdin,
            "{}",
            json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}})
        )
        .unwrap();
    }
    let mcp_out = mcp_child.wait_with_output().expect("mcp output");
    assert!(mcp_out.status.success());
    let resp: Value = serde_json::from_slice(&mcp_out.stdout).expect("parse mcp json");
    let tool_names: Vec<&str> = resp["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert_eq!(tool_names, vec!["actor_mailbox_send", "actor_mailbox_read"]);

    let pid = daemon.id().to_string();
    assert!(
        Command::new("kill")
            .arg("-TERM")
            .arg(&pid)
            .status()
            .unwrap()
            .success()
    );
    assert!(daemon.wait_exit(Duration::from_secs(5)).success());
}

#[test]
fn task120_cli_session_activity_json_and_human_output() {
    let home = TempDir::new("t120-cli-home");
    let ws = TempDir::new("t120-cli-ws");
    let bins = TempDir::new("t120-cli-bins");
    let sock = home.path().join("run").join("dolgorae.sock");

    let fake_codex = make_python_wrapper(
        bins.path(),
        "fake-codex",
        "crates/drivers/driver-codex-app/tests/fake_codex.py",
    );

    let mut serve_cmd = Command::new(dolgorae_bin());
    serve_cmd
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .env("DOLGORAE_CODEX_BIN", &fake_codex)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .arg("serve")
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let daemon = ChildGuard::new(serve_cmd.spawn().expect("spawn dolgorae serve"));

    let start = Instant::now();
    while !sock.exists() {
        assert!(start.elapsed() < Duration::from_secs(10));
        std::thread::sleep(Duration::from_millis(25));
    }

    let started = run_cli_json(
        home.path(),
        &sock,
        &[],
        &[
            "session",
            "start",
            "--workspace",
            ws.path().to_str().unwrap(),
            "--driver",
            "codex-app",
        ],
    );
    let sid = started["session_id"].as_str().unwrap().to_owned();
    assert_eq!(started["status"], "active");
    assert_eq!(started["activity_status"]["state"], "idle");
    assert!(started["activity_status"].get("blocked_kind").is_none());

    // `dolgorae session activity <id> --json` and human output while idle
    let act_idle = run_cli_json(home.path(), &sock, &[], &["session", "activity", &sid]);
    assert_eq!(act_idle["session_id"], sid);
    assert_eq!(act_idle["status"], "active");
    assert_eq!(act_idle["activity_status"]["state"], "idle");

    let act_idle_human = Command::new(dolgorae_bin())
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .args(["session", "activity", &sid])
        .output()
        .expect("run human session activity");
    assert!(act_idle_human.status.success());
    let human_str = String::from_utf8_lossy(&act_idle_human.stdout);
    assert!(
        human_str.contains("activity=idle") && human_str.contains("lifecycle=active"),
        "unexpected human output: {human_str}"
    );

    // Run a turn and wait -> `activity` becomes `done` in both `session activity` and `session get`/`list`
    let _turn = run_cli_json(
        home.path(),
        &sock,
        &[],
        &["session", "turn", &sid, "hello world"],
    );
    let _waited = run_cli_json(
        home.path(),
        &sock,
        &[],
        &["session", "wait", &sid, "--timeout-ms", "5000"],
    );
    let act_done = run_cli_json(home.path(), &sock, &[], &["session", "activity", &sid]);
    assert_eq!(act_done["activity_status"]["state"], "done");
    assert_eq!(act_done["status"], "active");

    let get_human = Command::new(dolgorae_bin())
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .args(["session", "get", &sid])
        .output()
        .expect("run human session get");
    assert!(get_human.status.success());
    assert!(String::from_utf8_lossy(&get_human.stdout).contains("activity=done"));

    let list_human = Command::new(dolgorae_bin())
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .args(["session", "list"])
        .output()
        .expect("run human session list");
    assert!(list_human.status.success());
    assert!(String::from_utf8_lossy(&list_human.stdout).contains("activity=done"));

    let closed = run_cli_json(home.path(), &sock, &[], &["session", "close", &sid]);
    assert_eq!(closed["status"], "closed");
    assert_eq!(closed["activity_status"]["state"], "done");

    let pid = daemon.id().to_string();
    assert!(
        Command::new("kill")
            .arg("-TERM")
            .arg(&pid)
            .status()
            .unwrap()
            .success()
    );
    assert!(daemon.wait_exit(Duration::from_secs(5)).success());
}

#[test]
fn cli_session_answer_optional_expected_session_revision() {
    let home = TempDir::new("t155-home");
    let ws = TempDir::new("t155-ws");
    let bins = TempDir::new("t155-bins");
    let sock = home.path().join("run").join("dolgorae.sock");

    let fake_codex = make_python_wrapper(
        bins.path(),
        "fake-codex",
        "crates/drivers/driver-codex-app/tests/fake_codex.py",
    );

    let mut serve_cmd = Command::new(dolgorae_bin());
    serve_cmd
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .env("DOLGORAE_CODEX_BIN", &fake_codex)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .arg("serve")
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let daemon = ChildGuard::new(serve_cmd.spawn().expect("spawn dolgorae serve"));

    let start = Instant::now();
    while !sock.exists() {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "daemon socket did not appear"
        );
        std::thread::sleep(Duration::from_millis(25));
    }

    let started = run_cli_json(
        home.path(),
        &sock,
        &[],
        &[
            "session",
            "start",
            "--workspace",
            ws.path().to_str().unwrap(),
            "--driver",
            "codex-app",
            "--access",
            "workspace-write",
            "--approval-policy",
            "interactive",
        ],
    );
    let sid = started["session_id"].as_str().unwrap().to_owned();

    // Turn 1: answer WITHOUT `--expected-session-revision`.
    let _t1 = run_cli_json(
        home.path(),
        &sock,
        &[],
        &["session", "turn", &sid, "parity_permission"],
    );
    let mut pending1 = None;
    let deadline1 = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline1 {
        let ilist = run_cli_json(home.path(), &sock, &[], &["session", "interactions", &sid]);
        if let Some(arr) = ilist["interactions"].as_array()
            && !arr.is_empty()
        {
            pending1 = Some(ilist);
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    let ilist1 = pending1.expect("turn 1 pending interaction appeared");
    let rec1 = &ilist1["interactions"][0];
    let iid1 = rec1["interaction_id"].as_str().unwrap().to_owned();
    let tid1 = rec1["turn_id"].as_str().unwrap().to_owned();
    let gen1 = rec1["session_generation"].as_u64().unwrap().to_string();
    let irev1 = ilist1["interaction_revision"].as_u64().unwrap().to_string();
    let allow_id1 = rec1["decisions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|d| d["kind"] == "allow_once" || d["kind"] == "allow_session")
        .expect("allow decision")["decision_id"]
        .as_str()
        .unwrap()
        .to_owned();

    let ans1 = run_cli_json(
        home.path(),
        &sock,
        &[],
        &[
            "session",
            "answer",
            &sid,
            &iid1,
            "--turn-id",
            &tid1,
            "--session-generation",
            &gen1,
            "--expected-interaction-revision",
            &irev1,
            "--decision-id",
            &allow_id1,
        ],
    );
    assert_eq!(ans1["status"], "resolved");
    let waited1 = run_cli_json(
        home.path(),
        &sock,
        &[],
        &["session", "wait", &sid, "--timeout-ms", "5000"],
    );
    assert_eq!(waited1["timed_out"], json!(false));

    // Turn 2: answer WITH explicit `--expected-session-revision`.
    let _t2 = run_cli_json(
        home.path(),
        &sock,
        &[],
        &["session", "turn", &sid, "parity_permission"],
    );
    let mut pending2 = None;
    let deadline2 = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline2 {
        let ilist = run_cli_json(home.path(), &sock, &[], &["session", "interactions", &sid]);
        if let Some(arr) = ilist["interactions"].as_array()
            && !arr.is_empty()
        {
            pending2 = Some(ilist);
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    let ilist2 = pending2.expect("turn 2 pending interaction appeared");
    let rec2 = &ilist2["interactions"][0];
    let iid2 = rec2["interaction_id"].as_str().unwrap().to_owned();
    let tid2 = rec2["turn_id"].as_str().unwrap().to_owned();
    let gen2 = rec2["session_generation"].as_u64().unwrap().to_string();
    let irev2_u64 = ilist2["interaction_revision"].as_u64().unwrap();
    let srev2_u64 = ilist2["session_revision"].as_u64().unwrap();
    assert!(
        irev2_u64 < srev2_u64,
        "co-fired activity_status_changed must place interaction_revision ({irev2_u64}) strictly below session_revision ({srev2_u64})"
    );
    let irev2 = irev2_u64.to_string();
    let allow_id2 = rec2["decisions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|d| d["kind"] == "allow_once" || d["kind"] == "allow_session")
        .expect("allow decision")["decision_id"]
        .as_str()
        .unwrap()
        .to_owned();

    let ans2 = run_cli_json(
        home.path(),
        &sock,
        &[],
        &[
            "session",
            "answer",
            &sid,
            &iid2,
            "--turn-id",
            &tid2,
            "--session-generation",
            &gen2,
            "--expected-interaction-revision",
            &irev2,
            "--expected-session-revision",
            &irev2,
            "--decision-id",
            &allow_id2,
        ],
    );
    assert_eq!(ans2["status"], "resolved");
    let waited2 = run_cli_json(
        home.path(),
        &sock,
        &[],
        &["session", "wait", &sid, "--timeout-ms", "5000"],
    );
    assert_eq!(waited2["timed_out"], json!(false));

    let closed = run_cli_json(home.path(), &sock, &[], &["session", "close", &sid]);
    assert_eq!(closed["status"], "closed");

    let pid = daemon.id().to_string();
    assert!(
        Command::new("kill")
            .arg("-TERM")
            .arg(&pid)
            .status()
            .unwrap()
            .success()
    );
    assert!(daemon.wait_exit(Duration::from_secs(5)).success());
}

#[test]
fn task156_cli_session_turn_result_and_config_template() {
    // 1. Verify tracked /config.template.yaml and .gitignore entry.
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let tpl = fs::read_to_string(repo_root.join("config.template.yaml"))
        .expect("read config.template.yaml");
    assert!(tpl.contains("schema: aquarium.repo-config/v1"));
    assert!(tpl.contains("isolation_dir: /path/to/_scratch/dolgorae"));
    let gitignore = fs::read_to_string(repo_root.join(".gitignore")).expect("read .gitignore");
    assert!(
        gitignore.lines().any(|l| l.trim() == "/config.yaml"),
        ".gitignore must ignore /config.yaml"
    );

    // 2. End-to-end CLI `dolgorae session turn-result` (both --json and human-readable).
    let home = TempDir::new("t156-cli-home");
    let ws = TempDir::new("t156-cli-ws");
    let bins = TempDir::new("t156-cli-bins");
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

    let mut serve_cmd = Command::new(dolgorae_bin());
    serve_cmd
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .env("DOLGORAE_CODEX_BIN", &fake_codex)
        .env("DOLGORAE_CLAUDE_BIN", &fake_claude)
        .env("DOLGORAE_AGY_BIN", &fake_agy)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .arg("serve")
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let daemon = ChildGuard::new(serve_cmd.spawn().expect("spawn dolgorae serve"));

    let start = Instant::now();
    while !sock.exists() {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "daemon socket did not appear"
        );
        std::thread::sleep(Duration::from_millis(25));
    }

    let started = run_cli_json(
        home.path(),
        &sock,
        &[],
        &[
            "session",
            "start",
            "--workspace",
            ws.path().to_str().unwrap(),
            "--driver",
            "codex-app",
            "--context-ref",
            "aq:doksuri:task:TASK-156",
        ],
    );
    let sid = started["session_id"].as_str().unwrap().to_owned();

    let accepted = run_cli_json(
        home.path(),
        &sock,
        &[],
        &["session", "turn", &sid, "basic_stream"],
    );
    let tid = accepted["turn_id"].as_str().unwrap().to_owned();

    let waited = run_cli_json(
        home.path(),
        &sock,
        &[],
        &["session", "wait", &sid, "--timeout-ms", "5000"],
    );
    assert_eq!(waited["timed_out"], json!(false));

    // JSON mode
    let res_json = run_cli_json(
        home.path(),
        &sock,
        &[],
        &["session", "turn-result", &sid, &tid],
    );
    assert_eq!(res_json["session_id"], sid);
    assert_eq!(res_json["turn"]["turn_id"], tid);
    assert_eq!(res_json["turn"]["status"], "completed");
    assert_eq!(res_json["assistant_output_pruned"], false);
    assert_eq!(
        res_json["assistant_message"]["inline_text"],
        "{\"ok\":true}"
    );
    assert_eq!(
        res_json["assistant_message"]["structured_output_omitted"],
        false
    );
    assert!(res_json.get("context_refs").is_none());

    // Human-readable mode
    let res_human = Command::new(dolgorae_bin())
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .args(["session", "turn-result", &sid, &tid])
        .output()
        .expect("run human session turn-result");
    assert!(res_human.status.success());
    let human_str = String::from_utf8_lossy(&res_human.stdout);
    assert!(
        human_str.contains(&format!("turn={tid}"))
            && human_str.contains("status=completed")
            && human_str.contains("pruned=false")
            && human_str.contains("assistant cursor=")
            && human_str.contains("{\"ok\":true}"),
        "unexpected human turn-result output: {human_str}"
    );

    // Non-zero exit on unknown turn
    let bad_out = Command::new(dolgorae_bin())
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .args(["session", "turn-result", &sid, "no-such-turn"])
        .output()
        .expect("run unknown turn-result");
    assert!(!bad_out.status.success());

    let pid = daemon.id().to_string();
    assert!(
        Command::new("kill")
            .arg("-TERM")
            .arg(&pid)
            .status()
            .unwrap()
            .success()
    );
    assert!(daemon.wait_exit(Duration::from_secs(5)).success());
}
