//! Black-box CLI subprocess E2E tests for `dolgorae`.
//!
//! Spawns real `dolgorae serve`, CLI commands, and `dolgorae mcp --scoped`
//! subprocesses against isolated `TestTempDir` homes/sockets and offline fake
//! driver scripts (`fake_codex.py`, `fake_claude.py`, `fake_agy_acp.py`,
//! `fake_grok_acp.py`, `fake_zcode_app.py`). Zero live calls.

mod support;

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use serde_json::{Value, json};
use support::{
    DaemonHarness, TestTempDir, dolgorae_bin, make_fake_zcode, make_python_wrapper, run_cli_json,
    run_cli_json_with_envs,
};

/// Without a daemon the CLI probes the drivers itself. One unusable installation must not hide the
/// others, so the signature check stays on here and refuses the fake ZCode bundle.
#[test]
fn cli_driver_list_without_daemon_reports_an_unsigned_zcode_bundle_as_unavailable() {
    let home = TestTempDir::new("home");
    let bins = TestTempDir::new("fake-bins");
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
    let listed = run_cli_json_with_envs(home.path(), &sock, &envs, &["driver", "list"]);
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
    let home = TestTempDir::new("home");
    let ws = TestTempDir::new("ws");
    let bins = TestTempDir::new("fake-bins");
    let sock = home.path().join("run").join("dolgorae.sock");

    // 0. Real-binary exit-code contract: 0 (--help/--version), 1 (unpaired --instructions-*), 2 (--bogus).
    for args in [&["--help"][..], &["--version"][..]] {
        let out = Command::new(dolgorae_bin())
            .args(args)
            .output()
            .expect("run real binary exit 0 check");
        assert_eq!(out.status.code(), Some(0), "expected exit 0 for {args:?}");
    }
    let unpaired_out = Command::new(dolgorae_bin())
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .args([
            "session",
            "start",
            "--workspace",
            ws.path().to_str().unwrap(),
            "--instructions-name",
            "only-name",
        ])
        .output()
        .expect("run real binary unpaired instructions check");
    assert_eq!(
        unpaired_out.status.code(),
        Some(1),
        "expected exit 1 for unpaired --instructions-name, stderr={}",
        String::from_utf8_lossy(&unpaired_out.stderr)
    );
    let bogus_out = Command::new(dolgorae_bin())
        .arg("--bogus")
        .output()
        .expect("run real binary unknown flag check");
    assert_eq!(
        bogus_out.status.code(),
        Some(2),
        "expected exit 2 for --bogus, stderr={}",
        String::from_utf8_lossy(&bogus_out.stderr)
    );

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
    let codex_log = home.path().join("fake_codex.jsonl");
    let driver_envs = [
        ("DOLGORAE_CODEX_BIN", fake_codex.as_path()),
        ("DOLGORAE_CLAUDE_BIN", fake_claude.as_path()),
        ("DOLGORAE_AGY_BIN", fake_agy.as_path()),
        ("DOLGORAE_GROK_BIN", fake_grok.as_path()),
        ("DOLGORAE_ZCODE_APP_BUNDLE", fake_zcode.as_path()),
        (driver_zcode_app::ACCEPT_UNSIGNED_BUNDLE_ENV, Path::new("1")),
        ("FAKE_CODEX_LOG", codex_log.as_path()),
    ];

    // Add a workspace role for `role list`.
    fs::create_dir_all(ws.path().join(".dolgorae/roles")).unwrap();
    fs::write(
        ws.path().join(".dolgorae/roles/qa.md"),
        "---\ndriver: codex-app\naccess: read_only\napproval_policy: auto_deny\n---\nVerify output.",
    )
    .unwrap();

    // 1. Spawn real `dolgorae serve` subprocess via DaemonHarness (stderr drain + /v2/health).
    let daemon = DaemonHarness::spawn(home.path(), &sock, &driver_envs);

    // 2. CLI `driver list` & `role list` over live daemon (`driver list` omits fake/unsigned envs
    //    so it fails if it falls back to local probing instead of querying the daemon over UDS).
    let drivers = run_cli_json(home.path(), &sock, &["driver", "list"]);
    let driver_arr = drivers.as_array().expect("drivers array");
    assert_eq!(driver_arr.len(), 5);
    assert!(
        driver_arr.iter().all(|d| d["available"] == json!(true)),
        "all 5 offline fake drivers should probe available: {drivers}"
    );

    let roles = run_cli_json_with_envs(
        home.path(),
        &sock,
        &driver_envs,
        &["role", "list", "--workspace", ws.path().to_str().unwrap()],
    );
    assert_eq!(roles["roles"][0]["name"], "qa");

    // 3. Haeryong headless pattern: `session start` with `auto-deny` + `output-schema`.
    let schema = r#"{"type":"object","required":["ok"],"properties":{"ok":{"type":"boolean"}}}"#;
    let started = run_cli_json_with_envs(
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

    let still_active =
        run_cli_json_with_envs(home.path(), &sock, &driver_envs, &["session", "get", &sid]);
    assert_eq!(still_active["status"], "active");
    assert_eq!(still_active["session_generation"], 1);

    // 5. Submit turn, wait, read timeline, and close session cleanly via CLI.
    let turn = run_cli_json_with_envs(
        home.path(),
        &sock,
        &driver_envs,
        &["session", "turn", &sid, "hello headless"],
    );
    assert!(!turn["turn_id"].as_str().unwrap().is_empty());

    let waited = run_cli_json_with_envs(
        home.path(),
        &sock,
        &driver_envs,
        &["session", "wait", &sid, "--timeout-ms", "5000"],
    );
    assert_eq!(waited["timed_out"], json!(false));

    let timeline = run_cli_json_with_envs(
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

    let closed = run_cli_json_with_envs(
        home.path(),
        &sock,
        &driver_envs,
        &["session", "close", &sid],
    );
    assert_eq!(closed["status"], "closed");

    // 5b. The same cycle on `zcode-app`, whose login and app bundle are resolved by the daemon.
    let zcode = |args: &[&str]| run_cli_json_with_envs(home.path(), &sock, &driver_envs, args);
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

    //    (b) with forged token, `tools/list` returns 7 tools and `tools/call` fails UNAUTHORIZED.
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

    //    (b2) Verify real-binary CLI parsing/mapping for `--scoped --mailbox-profile self-only`:
    //         `tools/list` exposes strictly the 2 mailbox tools.
    let mut mcp_self_child = Command::new(dolgorae_bin())
        .env("HOME", home.path())
        .env("DOLGORAE_HOME", home.path())
        .env("DOLGORAE_SOCKET", &sock)
        .env("DOLGORAE_ACTOR_TOKEN", "forged-e2e-token")
        .arg("--home")
        .arg(home.path())
        .arg("--socket")
        .arg(&sock)
        .args(["mcp", "--scoped", "--mailbox-profile", "self-only"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn dolgorae mcp --scoped --mailbox-profile self-only");
    {
        let stdin = mcp_self_child.stdin.as_mut().unwrap();
        let stdout = mcp_self_child.stdout.as_mut().unwrap();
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
        stdin.flush().unwrap();
        let mut l1 = String::new();
        let mut l2 = String::new();
        reader.read_line(&mut l1).unwrap();
        reader.read_line(&mut l2).unwrap();
        let r2: Value = serde_json::from_str(&l2).unwrap();
        let mut names: Vec<&str> = r2["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap())
            .collect();
        names.sort_unstable();
        assert_eq!(names, vec!["actor_mailbox_read", "actor_mailbox_send"]);
    }
    drop(mcp_self_child.stdin.take());
    assert!(mcp_self_child.wait().expect("wait self-only mcp").success());

    //    (c) Start a delegating session, extract the REAL injected DOLGORAE_ACTOR_TOKEN
    //        from fake_codex.jsonl, and authenticate a real `dolgorae mcp --scoped` subprocess!
    let deleg = run_cli_json_with_envs(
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

    // 7. SIGTERM clean shutdown unlinks socket and exits 0 cleanly!
    let daemon_status = daemon.stop_sigterm();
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
    let restart_envs = [
        ("DOLGORAE_CODEX_BIN", fake_codex.as_path()),
        ("DOLGORAE_CLAUDE_BIN", fake_claude.as_path()),
        ("DOLGORAE_AGY_BIN", fake_agy.as_path()),
    ];
    let daemon2 = DaemonHarness::spawn(home.path(), &sock, &restart_envs);

    let detached = run_cli_json_with_envs(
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

    let resumed = run_cli_json_with_envs(
        home.path(),
        &sock,
        &driver_envs,
        &["session", "resume", &deleg_sid],
    );
    assert_eq!(resumed["status"], "active");
    assert_eq!(resumed["session_generation"], 3);

    let _ = run_cli_json_with_envs(
        home.path(),
        &sock,
        &driver_envs,
        &["session", "close", &deleg_sid],
    );

    assert!(daemon2.stop_sigterm().success());
    assert!(!sock.exists());
}

fn wrap_with_env_dump(
    dir: &Path,
    name: &str,
    target: &Path,
    dump_path: &Path,
    keys: &[&str],
) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let path = dir.join(name);
    let script = format!(
        "#!/usr/bin/env python3\nimport json, os, sys\n\
         dump = {dump}\n\
         target = {target}\n\
         rec = {{'args': sys.argv[1:]}}\n\
         for k in {keys}:\n    rec[k] = os.environ.get(k)\n\
         with open(dump, 'a', encoding='utf-8') as fh:\n    fh.write(json.dumps(rec) + '\\n')\n\
         os.execv(target, [target, *sys.argv[1:]])\n",
        dump = serde_json::to_string(&dump_path.to_string_lossy()).unwrap(),
        target = serde_json::to_string(&target.to_string_lossy()).unwrap(),
        keys = serde_json::to_string(keys).unwrap(),
    );
    fs::write(&path, script).expect("write env dump wrapper");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).expect("chmod wrapper");
    path
}

#[test]
fn e2e_context_propagation_filters_probe_resume_and_mcp_injection() {
    const SEEDED_ENV_VARS: [(&str, &str); 21] = [
        ("OPENAI_API_KEY", "poison-openai"),
        ("ANTHROPIC_API_KEY", "poison-anthropic"),
        ("CLAUDE_API_KEY", "poison-claude"),
        ("ANTHROPIC_AUTH_TOKEN", "poison-anthropic-token"),
        ("CLAUDE_CODE_USE_BEDROCK", "1"),
        ("CLAUDE_CODE_USE_VERTEX", "1"),
        ("CLAUDE_CODE_USE_FOUNDRY", "1"),
        ("GEMINI_API_KEY", "poison-gemini"),
        ("GOOGLE_API_KEY", "poison-google"),
        ("GOOGLE_GENAI_USE_VERTEXAI", "1"),
        ("XAI_API_KEY", "poison-xai"),
        ("CURSOR_API_KEY", "poison-cursor"),
        ("ZCODE_RUNTIME_ENV", "poison-zcode"),
        ("ZAI_OAUTH_ORIGIN", "http://127.0.0.1:9"),
        ("BIGMODEL_API_BASE_URL", "http://127.0.0.1:9"),
        ("NODE_OPTIONS", "--max-old-space-size=4096"),
        ("VERCEL_OIDC_TOKEN", "keep-vercel-oidc"),
        ("AI_GATEWAY_API_KEY", "keep-ai-gateway"),
        ("ZAI_API_KEY", "keep-zai"),
        ("GLM_API_KEY", "keep-glm"),
        ("BIGMODEL_API_KEY", "keep-bigmodel"),
    ];

    let home = TestTempDir::new("ctx-e2e-home");
    let ws = TestTempDir::new("ctx-e2e-ws");
    let fake_bin = TestTempDir::new("ctx-e2e-bin");

    let mut dump_keys = vec!["AQUARIUM_CONTEXT", "DOLGORAE_ACTOR_TOKEN"];
    dump_keys.extend(SEEDED_ENV_VARS.iter().map(|(k, _)| *k));

    let codex_log = home.path().join("fake_codex.jsonl");
    let codex_env_dump = home.path().join("codex_env.jsonl");
    let claude_env_dump = home.path().join("claude_env.jsonl");
    let agy_env_dump = home.path().join("agy_env.jsonl");
    let grok_env_dump = home.path().join("grok_env.jsonl");
    let zcode_env_dump = home.path().join("zcode_env.jsonl");

    let codex_raw = make_python_wrapper(
        fake_bin.path(),
        "fake-codex-raw",
        "crates/drivers/driver-codex-app/tests/fake_codex.py",
    );
    let claude_raw = make_python_wrapper(
        fake_bin.path(),
        "fake-claude-raw",
        "crates/drivers/driver-claude-wire/tests/fake_claude.py",
    );
    let agy_raw = make_python_wrapper(
        fake_bin.path(),
        "fake-agy-raw",
        "crates/drivers/driver-agy-acp/tests/fake_agy_acp.py",
    );
    let grok_raw = make_python_wrapper(
        fake_bin.path(),
        "fake-grok-raw",
        "crates/drivers/driver-grok-acp/tests/fake_grok_acp.py",
    );
    let codex_wrap = wrap_with_env_dump(
        fake_bin.path(),
        "fake-codex",
        &codex_raw,
        &codex_env_dump,
        &dump_keys,
    );
    let claude_wrap = wrap_with_env_dump(
        fake_bin.path(),
        "fake-claude",
        &claude_raw,
        &claude_env_dump,
        &dump_keys,
    );
    let agy_wrap = wrap_with_env_dump(
        fake_bin.path(),
        "fake-agy",
        &agy_raw,
        &agy_env_dump,
        &dump_keys,
    );
    let grok_wrap = wrap_with_env_dump(
        fake_bin.path(),
        "fake-grok",
        &grok_raw,
        &grok_env_dump,
        &dump_keys,
    );
    let zcode_bundle = make_fake_zcode(fake_bin.path(), home.path());
    fs::write(
        zcode_bundle.join("Contents/Resources/fake.json"),
        json!({
            "record": zcode_env_dump,
            "record_env": dump_keys,
        })
        .to_string(),
    )
    .expect("configure the fake ZCode");
    let sock = home.path().join("run").join("dolgorae.sock");

    // Seed poisoned AQUARIUM_CONTEXT, DOLGORAE_ACTOR_TOKEN, per-driver auth/endpoint overrides,
    // and runtime vars on `dolgorae serve` itself (R3-19, TASK-163).
    let mut serve_envs = vec![
        ("DOLGORAE_CODEX_BIN", codex_wrap.as_path()),
        ("DOLGORAE_CLAUDE_BIN", claude_wrap.as_path()),
        ("DOLGORAE_AGY_BIN", agy_wrap.as_path()),
        ("DOLGORAE_GROK_BIN", grok_wrap.as_path()),
        ("DOLGORAE_ZCODE_APP_BUNDLE", zcode_bundle.as_path()),
        (driver_zcode_app::ACCEPT_UNSIGNED_BUNDLE_ENV, Path::new("1")),
        ("FAKE_CODEX_LOG", codex_log.as_path()),
        (
            "AQUARIUM_CONTEXT",
            Path::new(r#"{"v":1,"refs":["aq:daemon:poison:must-never-leak"]}"#),
        ),
        (
            "DOLGORAE_ACTOR_TOKEN",
            Path::new("poisoned-daemon-actor-token"),
        ),
    ];
    for (k, v) in SEEDED_ENV_VARS {
        serve_envs.push((k, Path::new(v)));
    }
    let daemon = DaemonHarness::spawn(home.path(), &sock, &serve_envs);

    // 1. `dolgorae driver list` triggers probe() across all 5 drivers; every probe must scrub
    //    inherited AQUARIUM_CONTEXT, DOLGORAE_ACTOR_TOKEN, and its own auth/endpoint overrides
    //    while preserving foreign provider keys and runtime vars verbatim (R3-19, TASK-163).
    let assert_scoped_env = |label: &str, r: &Value, denied: &[&str]| {
        for key in denied {
            assert!(
                r[*key].is_null(),
                "{label} leaked own denied var {key}: {r}"
            );
        }
        for (key, expected) in SEEDED_ENV_VARS {
            if !denied.contains(&key) {
                assert_eq!(
                    r[key], expected,
                    "{label} failed to preserve foreign/runtime var {key}: {r}"
                );
            }
        }
    };
    let drv_list = run_cli_json(home.path(), &sock, &["driver", "list"]);
    assert_eq!(drv_list.as_array().unwrap().len(), 5);
    for (label, dump_path, denied) in [
        ("codex", &codex_env_dump, &["OPENAI_API_KEY"][..]),
        (
            "claude",
            &claude_env_dump,
            &[
                "ANTHROPIC_API_KEY",
                "CLAUDE_API_KEY",
                "ANTHROPIC_AUTH_TOKEN",
                "CLAUDE_CODE_USE_BEDROCK",
                "CLAUDE_CODE_USE_VERTEX",
                "CLAUDE_CODE_USE_FOUNDRY",
            ][..],
        ),
        (
            "agy",
            &agy_env_dump,
            &[
                "GEMINI_API_KEY",
                "GOOGLE_API_KEY",
                "GOOGLE_GENAI_USE_VERTEXAI",
            ][..],
        ),
        (
            "grok",
            &grok_env_dump,
            &["XAI_API_KEY", "CURSOR_API_KEY"][..],
        ),
        (
            "zcode",
            &zcode_env_dump,
            &[
                "ZCODE_RUNTIME_ENV",
                "ZAI_OAUTH_ORIGIN",
                "BIGMODEL_API_BASE_URL",
            ][..],
        ),
    ] {
        let recs: Vec<Value> = fs::read_to_string(dump_path)
            .unwrap_or_else(|e| panic!("read {label} probe dump: {e}"))
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert!(!recs.is_empty(), "{label} probe did not dump env record");
        for r in &recs {
            // The ZCode fake records env variables under one key.
            let r = r.get("env").unwrap_or(r);
            assert!(
                r["AQUARIUM_CONTEXT"].is_null(),
                "{label} probe leaked AQUARIUM_CONTEXT: {r}"
            );
            assert!(
                r["DOLGORAE_ACTOR_TOKEN"].is_null(),
                "{label} probe leaked DOLGORAE_ACTOR_TOKEN: {r}"
            );
            assert_scoped_env(&format!("{label} probe"), r, denied);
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
    assert_scoped_env("codex start", start_env, &["OPENAI_API_KEY"]);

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
    let resumed = run_cli_json(home.path(), &sock, &["session", "resume", &sid]);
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
    assert_scoped_env("codex resume", app_server_recs[1], &["OPENAI_API_KEY"]);

    // 7. Start two distractor sessions (same workspace + different ref; different workspace +
    //    same ref) to prove --workspace and --context-ref actually narrow results.
    let ws_other = TestTempDir::new("ws-ctx-other");
    let snap_same_ws = run_cli_json(
        home.path(),
        &sock,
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
        run_cli_json(home.path(), &sock, args)["sessions"]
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

    assert!(daemon.stop_sigterm().success());
}

/// Fast single-daemon system E2E smoke verifying `session turns`, `session turn-get`,
/// and `session turn-result` (JSON + human-readable + error exit codes) over real binaries.
#[test]
fn cli_e2e_turn_records_and_turn_result_smoke() {
    let home = TestTempDir::new("t156-cli-home");
    let ws = TestTempDir::new("t156-cli-ws");
    let bins = TestTempDir::new("t156-cli-bins");
    let sock = home.path().join("run").join("dolgorae.sock");

    let fake_codex = make_python_wrapper(
        bins.path(),
        "fake-codex",
        "crates/drivers/driver-codex-app/tests/fake_codex.py",
    );
    let serve_envs = [("DOLGORAE_CODEX_BIN", fake_codex.as_path())];
    let daemon = DaemonHarness::spawn(home.path(), &sock, &serve_envs);

    let started = run_cli_json(
        home.path(),
        &sock,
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
        &["session", "turn", &sid, "basic_stream"],
    );
    let tid = accepted["turn_id"].as_str().unwrap().to_owned();

    let waited = run_cli_json(
        home.path(),
        &sock,
        &["session", "wait", &sid, "--timeout-ms", "5000"],
    );
    assert_eq!(waited["timed_out"], json!(false));

    // `session turns` and `session turn-get` JSON mode
    let turns_json = run_cli_json(home.path(), &sock, &["session", "turns", &sid]);
    assert_eq!(turns_json["session_id"], sid);
    let turns_arr = turns_json["turns"].as_array().unwrap();
    assert_eq!(turns_arr.len(), 1);
    assert_eq!(turns_arr[0]["turn_id"], tid);
    assert_eq!(turns_arr[0]["status"], "completed");
    let single_json = run_cli_json(home.path(), &sock, &["session", "turn-get", &sid, &tid]);
    assert_eq!(single_json, turns_arr[0]);

    // `session turn-result` JSON mode
    let res_json = run_cli_json(home.path(), &sock, &["session", "turn-result", &sid, &tid]);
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

    // Non-zero exit on unknown turn and unknown session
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

    assert!(daemon.stop_sigterm().success());
}

/// Controlled panic-retention check confirming `DaemonHarness` + `TestTempDir` preserve
/// `state.db`, drained `daemon-stderr.log`, and `*.jsonl` wire logs on panic (cleaning up
/// the single dir afterward).
#[test]
fn daemon_harness_preserves_state_db_and_stderr_log_on_panic() {
    let mut captured_home = None;
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let home = TestTempDir::new("panic-ret");
        let sock = home.path().join("run").join("dolgorae.sock");
        captured_home = Some(home.path().to_path_buf());
        let daemon = DaemonHarness::spawn(home.path(), &sock, &[("RUST_LOG", Path::new("info"))]);
        fs::write(home.path().join("wire.jsonl"), "{\"event\":\"probe\"}\n")
            .expect("write wire.jsonl");
        assert!(home.path().join("state.db").is_file());
        assert!(daemon.stderr_log().is_file());
        panic!("controlled panic to verify artifact retention");
    }));
    assert!(res.is_err(), "expected controlled panic");

    let preserved = captured_home.expect("captured home path");
    let state_db = preserved.join("state.db");
    let stderr_log = preserved.join("daemon-stderr.log");
    let wire_log = preserved.join("wire.jsonl");
    let state_db_exists = state_db.is_file();
    let wire_log_exists = wire_log.is_file();
    let stderr_text = fs::read_to_string(&stderr_log).unwrap_or_default();
    let _ = fs::remove_dir_all(&preserved);

    assert!(
        state_db_exists,
        "state.db must be preserved after panic at {}",
        state_db.display()
    );
    assert!(
        wire_log_exists,
        "wire.jsonl must be preserved after panic at {}",
        wire_log.display()
    );
    assert!(
        stderr_text.contains("dolgorae serve listening"),
        "daemon-stderr.log must contain drained tracing output, got: {stderr_text}"
    );
}

/// Heavy multi-daemon 5-driver denial and post-denial `OUTPUT_SCHEMA_MISMATCH` matrix
/// tiered into `make test-deploy-e2e` (`test-deploy-e2e-system`).
#[test]
#[ignore = "deploy-tier"]
fn deploy_five_driver_denial_and_post_denial_schema_mismatch_matrix() {
    let home = TestTempDir::new("t128-home");
    let ws = TestTempDir::new("t128-ws");
    let bins = TestTempDir::new("t128-bins");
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

    let daemon = DaemonHarness::spawn(home.path(), &sock, &driver_envs);

    // Start an agy-acp session with output_schema (non-native -> dolgorae_enforced).
    let schema =
        r#"{"type":"object","required":["verdict"],"properties":{"verdict":{"type":"string"}}}"#;
    let started = run_cli_json_with_envs(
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
    let turn = run_cli_json_with_envs(
        home.path(),
        &sock,
        &driver_envs,
        &["session", "turn", &sid, "CLI_SECRET_PROMPT_T128"],
    );
    let tid = turn["turn_id"].as_str().unwrap().to_owned();
    let waited = run_cli_json_with_envs(
        home.path(),
        &sock,
        &driver_envs,
        &["session", "wait", &sid, "--timeout-ms", "5000"],
    );
    assert_eq!(waited["timed_out"], json!(false));

    // Verify `session turns --json` and `session turn-get --json`.
    let turns_json = run_cli_json_with_envs(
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

    let single_json = run_cli_json_with_envs(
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
    let dturn1 = run_cli_json_with_envs(
        home.path(),
        &sock,
        &driver_envs,
        &["session", "turn", &sid, "approval_all"],
    );
    let dtid1 = dturn1["turn_id"].as_str().unwrap().to_owned();
    let dwaited1 = run_cli_json_with_envs(
        home.path(),
        &sock,
        &driver_envs,
        &["session", "wait", &sid, "--timeout-ms", "5000"],
    );
    assert_eq!(dwaited1["timed_out"], json!(false));

    let turns_after_deny = run_cli_json_with_envs(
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
    let dt1_single = run_cli_json_with_envs(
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

    assert!(daemon.stop_sigterm().success());

    // Also verify post-denial `OUTPUT_SCHEMA_MISMATCH` via `agy-acp` AND `claude-wire`
    // denial-ended no-output (`completed_after_denial` / `DENIED_INTERACTION`) in CLI E2E.
    let home2 = TestTempDir::new("t128-dm-home");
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
    fs::write(&post_deny_agy, agy_script).expect("write agy wrapper");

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
    fs::write(&no_out_claude, claude_script).expect("write claude wrapper");

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&post_deny_agy, fs::Permissions::from_mode(0o755))
            .expect("chmod agy wrapper");
        fs::set_permissions(&no_out_claude, fs::Permissions::from_mode(0o755))
            .expect("chmod claude wrapper");
    }
    let fake_zcode = make_fake_zcode(bins.path(), home2.path());
    let driver_envs2 = [
        ("DOLGORAE_CODEX_BIN", fake_codex.as_path()),
        ("DOLGORAE_CLAUDE_BIN", no_out_claude.as_path()),
        ("DOLGORAE_AGY_BIN", post_deny_agy.as_path()),
        ("DOLGORAE_GROK_BIN", fake_grok.as_path()),
        ("DOLGORAE_ZCODE_APP_BUNDLE", fake_zcode.as_path()),
        (driver_zcode_app::ACCEPT_UNSIGNED_BUNDLE_ENV, Path::new("1")),
    ];
    let daemon2 = DaemonHarness::spawn(home2.path(), &sock2, &driver_envs2);

    let denied_sess = run_cli_json_with_envs(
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
    let dturn = run_cli_json_with_envs(
        home2.path(),
        &sock2,
        &driver_envs2,
        &["session", "turn", &dsid, "approval_all"],
    );
    let dtid = dturn["turn_id"].as_str().unwrap().to_owned();
    let dwaited = run_cli_json_with_envs(
        home2.path(),
        &sock2,
        &driver_envs2,
        &["session", "wait", &dsid, "--timeout-ms", "5000"],
    );
    assert_eq!(dwaited["timed_out"], json!(false));

    let dturns = run_cli_json_with_envs(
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

    let dsingle = run_cli_json_with_envs(
        home2.path(),
        &sock2,
        &driver_envs2,
        &["session", "turn-get", &dsid, &dtid],
    );
    assert_eq!(dsingle, dturns["turns"][0]);

    // Also preserve claude-wire denial-ended no-output verification on `home2`.
    let cl_sess = run_cli_json_with_envs(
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
    let cl_turn = run_cli_json_with_envs(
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
    let cl_waited = run_cli_json_with_envs(
        home2.path(),
        &sock2,
        &driver_envs2,
        &["session", "wait", &cl_sid, "--timeout-ms", "5000"],
    );
    assert_eq!(cl_waited["timed_out"], json!(false));
    let cl_single = run_cli_json_with_envs(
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
    let gr_sess = run_cli_json_with_envs(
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
    let gr_turn = run_cli_json_with_envs(
        home2.path(),
        &sock2,
        &driver_envs2,
        &["session", "turn", &gr_sid, "approval_all"],
    );
    let gr_tid = gr_turn["turn_id"].as_str().unwrap().to_owned();
    let gr_waited = run_cli_json_with_envs(
        home2.path(),
        &sock2,
        &driver_envs2,
        &["session", "wait", &gr_sid, "--timeout-ms", "5000"],
    );
    assert_eq!(gr_waited["timed_out"], json!(false));
    let gr_single = run_cli_json_with_envs(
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
    let zc_sess = run_cli_json_with_envs(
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
    let zc_turn = run_cli_json_with_envs(
        home2.path(),
        &sock2,
        &driver_envs2,
        &["session", "turn", &zc_sid, "readonly_file"],
    );
    let zc_tid = zc_turn["turn_id"].as_str().unwrap().to_owned();
    let zc_waited = run_cli_json_with_envs(
        home2.path(),
        &sock2,
        &driver_envs2,
        &["session", "wait", &zc_sid, "--timeout-ms", "5000"],
    );
    assert_eq!(zc_waited["timed_out"], json!(false));
    let zc_single = run_cli_json_with_envs(
        home2.path(),
        &sock2,
        &driver_envs2,
        &["session", "turn-get", &zc_sid, &zc_tid],
    );
    assert_eq!(zc_single["status"], "completed");
    assert_eq!(zc_single["error_code"], Value::Null);
    assert_eq!(zc_single["denied_interactions_count"], 1);

    assert!(daemon2.stop_sigterm().success());
}
