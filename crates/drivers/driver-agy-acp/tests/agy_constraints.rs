//! Dedicated `TASK-133` session constraint contract integration tests for `driver-agy-acp`.

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use dolgorae_driver_runtime::sha256_file;
use dolgorae_spi::test_support::TestTempDir;
use dolgorae_spi::*;
use driver_agy_acp::AgyDriver;
use serde_json::{Value, json};

fn fake_agy_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fake_agy_acp.py")
}

struct TempDirGuard(TestTempDir);

impl TempDirGuard {
    fn new(label: &str) -> Self {
        Self(TestTempDir::new(label))
    }

    fn path(&self) -> &Path {
        self.0.path()
    }

    fn make_wrapper(&self, name: &str, envs: &[(&str, &str)]) -> PathBuf {
        let script = self.0.join(name);
        let mut lines = vec!["#!/bin/sh".to_owned()];
        for (k, v) in envs {
            lines.push(format!("export {k}='{}'", v.replace('\'', "'\\''")));
        }
        lines.push(format!(
            "exec python3 '{}' \"$@\"",
            fake_agy_bin().display()
        ));
        fs::write(&script, lines.join("\n") + "\n").expect("write wrapper");
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).expect("chmod wrapper");
        script
    }
}

fn base_spec(workspace: PathBuf, access: AccessMode, policy: ApprovalPolicy) -> SessionSpec {
    SessionSpec {
        workspace,
        role_instructions: Some("Be concise.".to_owned()),
        model: Some("gemini-2.5-pro".to_owned()),
        effort: None,
        access,
        approval_policy: policy,
        output_schema: None,
        mcp_servers: Vec::new(),
        env: BTreeMap::new(),
        constraints: SessionConstraints::default(),
    }
}

fn read_wire_log(log_path: &Path) -> Vec<Value> {
    fs::read_to_string(log_path)
        .expect("read wire log")
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).expect("valid json"))
        .collect()
}

async fn drain_turn(rx: &mut EventReceiver) -> Vec<NormalizedEvent> {
    let mut events = Vec::new();
    loop {
        let ev = tokio::time::timeout(Duration::from_secs(10), rx.recv())
            .await
            .expect("event timeout")
            .expect("event stream open");
        let done = matches!(ev, NormalizedEvent::TurnCompleted { .. });
        events.push(ev);
        if done {
            return events;
        }
    }
}

fn plain_turn(text: &str) -> TurnInput {
    TurnInput {
        text: text.to_owned(),
        effort: None,
        attachments: Vec::new(),
        output_schema_override: None,
    }
}

#[tokio::test]
async fn unconstrained_session_preserves_legacy_argv_params_and_default_mode() {
    let dir = TempDirGuard::new("unconstrained");
    let log = dir.path().join("wire.jsonl");
    let bin = dir.make_wrapper("agy-log.sh", &[("FAKE_AGY_LOG", &log.to_string_lossy())]);
    let driver = AgyDriver::with_binary(bin);

    // 1. Unconstrained WorkspaceWrite start_session: exact legacy argv, no set_mode.
    let s1 = driver
        .start_session(base_spec(
            dir.path().to_path_buf(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::AutoApproveScoped,
        ))
        .await
        .expect("unconstrained start");
    let sid = s1.provider_session_id().to_owned();
    let eff1 = s1.effective_settings();
    assert_eq!(
        eff1.auth_mode,
        EffectiveAuthMode::provider_reported(AuthMode::Subscription)
    );
    assert_eq!(
        eff1.read_roots,
        EffectiveSetting::dolgorae_enforced(Vec::new())
    );
    assert_eq!(
        eff1.mcp_servers,
        EffectiveSetting::dolgorae_enforced(Vec::new())
    );
    assert_eq!(eff1.web_search, EffectiveSetting::provider_reported(true));
    assert_eq!(eff1.config_isolation, ConfigIsolationReport::default());
    s1.close().await.expect("close s1");

    // 2. Unconstrained resume_session: exact legacy argv and session/resume params.
    let s2 = driver
        .resume_session(ResumeSpec {
            provider_session_id: sid.clone(),
            workspace: dir.path().to_path_buf(),
            role_instructions: None,
            model: None,
            effort: None,
            access: AccessMode::WorkspaceWrite,
            approval_policy: ApprovalPolicy::AutoApproveScoped,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: SessionConstraints::default(),
        })
        .await
        .expect("unconstrained resume");
    s2.close().await.expect("close s2");

    let records = read_wire_log(&log);
    let expected_cwd = fs::canonicalize(dir.path()).expect("canonicalize workspace");
    let spawn_recs: Vec<&Value> = records.iter().filter(|r| r["event"] == "argv").collect();
    assert_eq!(spawn_recs.len(), 2);
    for rec in spawn_recs {
        assert_eq!(
            rec["argv"],
            json!(["acp", "--stdio", "--process-per-session"]),
            "unconstrained session must emit exact legacy argv"
        );
        let logged_cwd = PathBuf::from(rec["cwd"].as_str().expect("spawn cwd logged"));
        assert_eq!(
            fs::canonicalize(&logged_cwd).unwrap_or(logged_cwd),
            expected_cwd,
            "spawn cwd must match canonical spec.workspace to prevent parent AGENTS.md leakage"
        );
    }
    assert!(
        !records
            .iter()
            .any(|r| r["event"] == "stdin" && r["msg"]["method"] == "session/set_mode"),
        "WorkspaceWrite must keep default mode without calling session/set_mode"
    );
    let resume_call = records
        .iter()
        .find(|r| r["event"] == "stdin" && r["msg"]["method"] == "session/resume")
        .expect("session/resume");
    assert_eq!(resume_call["msg"]["params"]["sessionId"], json!(sid));
}

#[tokio::test]
async fn config_isolation_wires_gemini_dir_0700_and_cleans_up_on_close_drop_and_error() {
    let dir = TempDirGuard::new("iso");
    let log = dir.path().join("iso.jsonl");
    let bin = dir.make_wrapper("agy-iso.sh", &[("FAKE_AGY_LOG", &log.to_string_lossy())]);
    let driver = AgyDriver::with_binary(bin);

    // 0. config_isolation: required(true) fails with Unsupported (Group 1 remains unverified on Agy).
    let mut req_spec = base_spec(
        dir.path().to_path_buf(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoApproveScoped,
    );
    req_spec.constraints.config_isolation = Some(Constraint::required(true));
    assert!(matches!(
        driver.start_session(req_spec).await,
        Err(DriverError::Unsupported(_))
    ));

    // 1. config_isolation: optional(true) creates 0700 dir, passes flags, reports unverified, cleans up on close().
    let mut spec = base_spec(
        dir.path().to_path_buf(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoApproveScoped,
    );
    spec.constraints.config_isolation = Some(Constraint::optional(true));
    let session = driver.start_session(spec).await.expect("isolated start");
    let eff = session.effective_settings();
    assert_eq!(
        eff.config_isolation.group_1.evidence,
        SettingEvidence::Unverified
    );
    let g1 = eff.config_isolation.group_1.value.as_ref().expect("g1");
    assert!(!g1.isolated && !g1.hooks_removed && g1.plugins_removed && g1.user_mcp_servers_removed);
    assert_eq!(
        eff.config_isolation.group_2.evidence,
        SettingEvidence::Unverified
    );
    let g2 = eff.config_isolation.group_2.value.as_ref().expect("g2");
    assert!(g2.instructions_removed && g2.skills_removed && !g2.memory_removed);

    let records = read_wire_log(&log);
    let first_dir = PathBuf::from(
        records
            .iter()
            .find(|r| r["event"] == "argv")
            .expect("req argv")["parsed"]["gemini_dir"]
            .as_str()
            .expect("req gemini_dir"),
    );
    assert!(
        !first_dir.exists(),
        "rejected required config_isolation must clean up its temp dir"
    );
    let parsed = &records
        .iter()
        .rfind(|r| r["event"] == "argv")
        .expect("argv")["parsed"];
    let gemini_dir = PathBuf::from(parsed["gemini_dir"].as_str().expect("gemini_dir flag"));
    assert_eq!(parsed["include_default_customizations"], json!(false));
    assert!(
        gemini_dir.is_dir(),
        "isolated --gemini-dir must exist while session is active"
    );
    let mode = fs::metadata(&gemini_dir)
        .expect("stat")
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(
        mode, 0o700,
        "isolated --gemini-dir must have 0700 permissions"
    );

    session.close().await.expect("close");
    assert!(
        !gemini_dir.exists(),
        "isolated --gemini-dir must be removed on close()"
    );

    // 2. Drop also removes isolated --gemini-dir.
    let log_drop = dir.path().join("iso-drop.jsonl");
    let bin_drop = dir.make_wrapper(
        "agy-drop.sh",
        &[("FAKE_AGY_LOG", &log_drop.to_string_lossy())],
    );
    let mut spec_drop = base_spec(
        dir.path().to_path_buf(),
        AccessMode::ReadOnly,
        ApprovalPolicy::AutoDeny,
    );
    spec_drop.constraints.config_isolation = Some(Constraint::optional(true));
    let s_drop = AgyDriver::with_binary(bin_drop)
        .start_session(spec_drop)
        .await
        .expect("drop start");
    let drop_dir = PathBuf::from(
        read_wire_log(&log_drop)[0]["parsed"]["gemini_dir"]
            .as_str()
            .expect("drop gemini_dir"),
    );
    assert!(drop_dir.is_dir());
    drop(s_drop);
    assert!(
        !drop_dir.exists(),
        "isolated --gemini-dir must be removed on Drop"
    );

    // 3. Handshake failure (usage_billed) also cleans up isolated --gemini-dir.
    let log_err = dir.path().join("iso-err.jsonl");
    let bin_err = dir.make_wrapper(
        "agy-err.sh",
        &[
            ("FAKE_AGY_LOG", &log_err.to_string_lossy()),
            ("FAKE_AGY_TIER_MODE", "usage_billed"),
        ],
    );
    let mut spec_err = base_spec(
        dir.path().to_path_buf(),
        AccessMode::ReadOnly,
        ApprovalPolicy::AutoDeny,
    );
    spec_err.constraints.config_isolation = Some(Constraint::optional(true));
    let err = AgyDriver::with_binary(bin_err)
        .start_session(spec_err)
        .await
        .err()
        .expect("usage_billed must fail");
    assert_eq!(err.kind(), DriverErrorKind::Auth);
    let err_dir = PathBuf::from(
        read_wire_log(&log_err)[0]["parsed"]["gemini_dir"]
            .as_str()
            .expect("err gemini_dir"),
    );
    assert!(
        !err_dir.exists(),
        "isolated --gemini-dir must be cleaned up on handshake error"
    );

    // 4. config_isolation: false passes no isolation flags.
    let log_false = dir.path().join("iso-false.jsonl");
    let bin_false = dir.make_wrapper(
        "agy-false.sh",
        &[("FAKE_AGY_LOG", &log_false.to_string_lossy())],
    );
    let mut spec_false = base_spec(
        dir.path().to_path_buf(),
        AccessMode::ReadOnly,
        ApprovalPolicy::AutoDeny,
    );
    spec_false.constraints.config_isolation = Some(Constraint::required(false));
    let s_false = AgyDriver::with_binary(bin_false)
        .start_session(spec_false)
        .await
        .expect("false start");
    assert_eq!(
        s_false
            .effective_settings()
            .config_isolation
            .group_1
            .value
            .as_ref()
            .map(|g| g.isolated),
        Some(false)
    );
    s_false.close().await.expect("close false");
    assert!(read_wire_log(&log_false)[0]["parsed"]["gemini_dir"].is_null());

    // 5. Spawn error also cleans up isolated --gemini-dir (verified via isolated TMPDIR child).
    let iso_tmp = dir.path().join("spawn-tmp");
    fs::create_dir_all(&iso_tmp).unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .env("TMPDIR", &iso_tmp)
        .env("DG_TEST_SPAWN_ERR_TMPDIR", &iso_tmp)
        .args([
            "--exact",
            "spawn_error_cleans_up_isolated_dir_helper",
            "--nocapture",
        ])
        .status()
        .expect("run spawn-error cleanup child");
    assert!(status.success());
    let leaked: Vec<_> = fs::read_dir(&iso_tmp)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|e| {
            e.file_name()
                .to_string_lossy()
                .starts_with("dolgorae-agy-gemini")
        })
        .collect();
    assert!(
        leaked.is_empty(),
        "spawn error leaked temp dirs: {leaked:?}"
    );
}

#[tokio::test]
async fn spawn_error_cleans_up_isolated_dir_helper() {
    if std::env::var("DG_TEST_SPAWN_ERR_TMPDIR").is_err() {
        return;
    }
    let dir = TempDirGuard::new("spawn-err");
    let missing_bin = dir.path().join("does-not-exist-agy-bin");
    let mut spec = base_spec(
        dir.path().to_path_buf(),
        AccessMode::ReadOnly,
        ApprovalPolicy::AutoDeny,
    );
    spec.constraints.config_isolation = Some(Constraint::optional(true));
    assert!(
        AgyDriver::with_binary(missing_bin)
            .start_session(spec)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn auth_mode_mapping_and_usage_billed_rejection_before_creation_returns() {
    let dir = TempDirGuard::new("auth");

    // Ultra subscription tier -> Subscription (ProviderReported).
    let ultra_bin = dir.make_wrapper("ultra.sh", &[("FAKE_AGY_TIER_MODE", "ultra")]);
    let s_ultra = AgyDriver::with_binary(ultra_bin)
        .start_session(base_spec(
            dir.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .expect("ultra start");
    assert_eq!(
        s_ultra.effective_settings().auth_mode,
        EffectiveAuthMode::provider_reported(AuthMode::Subscription)
    );
    s_ultra.close().await.expect("close ultra");

    // Usage-billed tier -> rejected immediately with DriverError::Classified(Auth).
    let billed_bin = dir.make_wrapper("billed.sh", &[("FAKE_AGY_TIER_MODE", "usage_billed")]);
    let err = AgyDriver::with_binary(billed_bin)
        .start_session(base_spec(
            dir.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .err()
        .expect("usage_billed must fail pre-creation");
    assert_eq!(err.kind(), DriverErrorKind::Auth);
    assert_eq!(err.native_code(), Some("gemini-api-key"));

    // Login required -> ProviderReported(LoginRequired).
    let login_bin = dir.make_wrapper("login.sh", &[("FAKE_AGY_TIER_MODE", "login_required")]);
    let s_login = AgyDriver::with_binary(login_bin)
        .start_session(base_spec(
            dir.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .expect("login_required start");
    assert_eq!(
        s_login.effective_settings().auth_mode,
        EffectiveAuthMode::provider_reported(AuthMode::LoginRequired)
    );
    s_login.close().await.expect("close login");

    // Missing and ambiguous `_meta.antigravity.tier` -> Unknown + Unverified.
    for mode in ["missing", "ambiguous"] {
        let bin = dir.make_wrapper(&format!("{mode}.sh"), &[("FAKE_AGY_TIER_MODE", mode)]);
        let s = AgyDriver::with_binary(bin)
            .start_session(base_spec(
                dir.path().to_path_buf(),
                AccessMode::ReadOnly,
                ApprovalPolicy::AutoDeny,
            ))
            .await
            .expect("unknown auth start");
        assert_eq!(
            s.effective_settings().auth_mode,
            EffectiveAuthMode::unknown()
        );
        s.close().await.expect("close");
    }
}

#[tokio::test]
async fn unverified_boundaries_sandbox_flag_and_web_search_decoupling() {
    let dir = TempDirGuard::new("bounds");
    let log = dir.path().join("bounds.jsonl");
    let bin = dir.make_wrapper("agy-bounds.sh", &[("FAKE_AGY_LOG", &log.to_string_lossy())]);
    let driver = AgyDriver::with_binary(bin);

    // 1. Optional unverified constraints proceed honestly and pass `--sandbox` for write_scope/network.
    let mut opt = base_spec(
        dir.path().to_path_buf(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoApproveScoped,
    );
    opt.constraints.write_scope = Some(Constraint::optional(WriteScope::WorkspaceOnly));
    opt.constraints.read_scope = Some(Constraint::optional(ReadScope::WorkspaceOnly));
    opt.constraints.network_access = Some(Constraint::optional(false));
    opt.constraints.non_persistent_history = Some(Constraint::optional(true));
    opt.constraints.web_search = Some(Constraint::optional(false));
    opt.constraints.tool_surface = Some(Constraint::optional(ToolSurfaceConstraint {
        native_tools: NativeToolGroup::WorkspaceFiles,
        allowed_mcp_servers: Vec::new(),
    }));
    let s = driver.start_session(opt).await.expect("optional start");
    let eff = s.effective_settings();
    assert_eq!(eff.write_scope, EffectiveSetting::unverified_null());
    assert_eq!(eff.read_scope, EffectiveSetting::unverified_null());
    assert_eq!(eff.network_access, EffectiveSetting::unverified_null());
    assert_eq!(
        eff.non_persistent_history,
        EffectiveSetting::unverified_null()
    );
    assert_eq!(eff.web_search, EffectiveSetting::unverified(Some(true)));
    assert_eq!(eff.tool_surface.evidence, SettingEvidence::Unverified);
    let ts = eff
        .tool_surface
        .value
        .as_ref()
        .expect("tool_surface report");
    assert!(ts.remaining_native_tools.iter().any(|t| t == "read"));
    assert!(ts.remaining_native_tools.iter().any(|t| t == "search_web"));
    assert!(
        ts.remaining_native_tools
            .iter()
            .any(|t| t == "invoke_subagent")
    );
    s.close().await.expect("close");
    assert_eq!(read_wire_log(&log)[0]["parsed"]["sandbox"], json!(true));

    // 2. Decoupling: `web_search: optional(false)` degrades only `web_search`; optional constraints preserve reports.
    let mut dec = base_spec(
        dir.path().to_path_buf(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoApproveScoped,
    );
    dec.constraints.config_isolation = Some(Constraint::optional(true));
    dec.constraints.web_search = Some(Constraint::optional(false));
    dec.constraints.tool_surface = Some(Constraint::optional(ToolSurfaceConstraint {
        native_tools: NativeToolGroup::Full,
        allowed_mcp_servers: Vec::new(),
    }));
    let s_dec = driver
        .start_session(dec)
        .await
        .expect("full surface + decoupled web_search");
    let eff_dec = s_dec.effective_settings();
    assert_eq!(eff_dec.web_search, EffectiveSetting::unverified(Some(true)));
    assert_eq!(
        eff_dec.config_isolation.group_1.evidence,
        SettingEvidence::Unverified
    );
    assert_eq!(eff_dec.tool_surface.evidence, SettingEvidence::Unverified);
    s_dec.close().await.expect("close dec");

    // 3. `web_search: required(false)` fails with DriverError::Unsupported; `required(true)` succeeds.
    let mut ws_req_false = base_spec(
        dir.path().to_path_buf(),
        AccessMode::ReadOnly,
        ApprovalPolicy::AutoDeny,
    );
    ws_req_false.constraints.web_search = Some(Constraint::required(false));
    assert!(matches!(
        driver.start_session(ws_req_false).await,
        Err(DriverError::Unsupported(_))
    ));
    let mut ws_req_true = base_spec(
        dir.path().to_path_buf(),
        AccessMode::ReadOnly,
        ApprovalPolicy::AutoDeny,
    );
    ws_req_true.constraints.web_search = Some(Constraint::required(true));
    let s_ws_true = driver
        .start_session(ws_req_true)
        .await
        .expect("web_search true");
    assert_eq!(
        s_ws_true.effective_settings().web_search,
        EffectiveSetting::provider_reported(true)
    );
    s_ws_true.close().await.expect("close ws true");

    // 4. Required read_scope fails with Unsupported.
    let mut rs_req = base_spec(
        dir.path().to_path_buf(),
        AccessMode::ReadOnly,
        ApprovalPolicy::AutoDeny,
    );
    rs_req.constraints.read_scope = Some(Constraint::required(ReadScope::WorkspaceOnly));
    assert!(matches!(
        driver.start_session(rs_req).await,
        Err(DriverError::Unsupported(_))
    ));
}

#[tokio::test]
async fn read_roots_add_dir_validation_isolation_gate_and_write_denial() {
    let dir = TempDirGuard::new("rr");
    let ws = dir.path().join("ws");
    let ro = dir.path().join("ro");
    fs::create_dir_all(&ws).unwrap();
    fs::create_dir_all(&ro).unwrap();

    let driver_plain = AgyDriver::with_binary(fake_agy_bin());
    // Invalid / missing read_roots fail with InvalidConfig before spawning.
    let mut bad = base_spec(ws.clone(), AccessMode::ReadOnly, ApprovalPolicy::AutoDeny);
    bad.constraints.read_roots = Some(Constraint::required(vec!["/missing-dg-rr-133".into()]));
    assert!(matches!(
        driver_plain.start_session(bad).await,
        Err(DriverError::InvalidConfig(_))
    ));

    // Required read_roots fails with Unsupported (Agy lacks provider-enforced read_roots isolation).
    let mut req_rr = base_spec(ws.clone(), AccessMode::ReadOnly, ApprovalPolicy::AutoDeny);
    req_rr.constraints.config_isolation = Some(Constraint::optional(true));
    req_rr.constraints.read_roots = Some(Constraint::required(vec![
        ro.to_string_lossy().into_owned(),
    ]));
    assert!(matches!(
        driver_plain.start_session(req_rr).await,
        Err(DriverError::Unsupported(_))
    ));

    // Prepare symlink + .. and dangling symlink inside workspace pointing into `ro`.
    let ro_sub = ro.join("sub");
    fs::create_dir_all(&ro_sub).unwrap();
    std::os::unix::fs::symlink(&ro_sub, ws.join("sublink")).unwrap();
    std::os::unix::fs::symlink(ro.join("dangling_new.txt"), ws.join("dlink")).unwrap();
    let extra_edits = format!(
        "{},{}",
        ws.join("sublink/../trav_new.txt").to_string_lossy(),
        ws.join("dlink").to_string_lossy()
    );

    // Optional read_roots under WorkspaceWrite + AutoApproveScoped:
    // - passes `--add-dir <ro>` and reports `{ value: null, evidence: "unverified" }`
    // - allows `read` inside `ro`
    // - HARD-DENIES `edit` inside `ro` (direct, symlink+.., and dangling symlink)
    // - allows `edit` inside `ws`
    let log = dir.path().join("rr.jsonl");
    let bin = dir.make_wrapper(
        "agy-rr.sh",
        &[
            ("FAKE_AGY_LOG", &log.to_string_lossy()),
            ("FAKE_AGY_EXTRA_EDIT_PATHS", &extra_edits),
        ],
    );
    let driver = AgyDriver::with_binary(bin);
    let ro_str = ro.to_string_lossy().into_owned();
    let mut spec = base_spec(
        ws.clone(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoApproveScoped,
    );
    spec.constraints.config_isolation = Some(Constraint::optional(true));
    spec.constraints.read_roots = Some(Constraint::optional(vec![ro_str.clone()]));

    let mut session = driver
        .start_session(spec)
        .await
        .expect("optional read_roots start");
    assert_eq!(
        session.effective_settings().read_roots,
        EffectiveSetting::unverified_null()
    );
    let mut rx = session.take_events().expect("events");
    session
        .send_turn(plain_turn("read_roots_access"))
        .await
        .expect("turn");
    let _ = drain_turn(&mut rx).await;
    session.close().await.expect("close");

    let canon_ro = fs::canonicalize(&ro).expect("canon ro");
    let recs = read_wire_log(&log);
    assert_eq!(
        recs[0]["parsed"]["add_dirs"],
        json!([canon_ro.to_string_lossy()])
    );
    let reply_opt = |tag: &str| {
        recs.iter()
            .find(|r| r["event"] == "perm_reply" && r["tag"] == tag)
            .and_then(|r| r["resp"]["result"]["outcome"]["optionId"].as_str())
            .map(str::to_owned)
    };
    assert_eq!(reply_opt("read_ro").as_deref(), Some("allow"));
    assert_eq!(
        reply_opt("edit_ro").as_deref(),
        Some("deny"),
        "writes targeting read_roots MUST be denied"
    );
    assert_eq!(
        reply_opt("edit_extra_0").as_deref(),
        Some("deny"),
        "symlink+.. write into read_roots MUST be denied"
    );
    assert_eq!(
        reply_opt("edit_extra_1").as_deref(),
        Some("deny"),
        "dangling symlink write into read_roots MUST be denied"
    );
    assert_eq!(reply_opt("edit_ws").as_deref(), Some("allow"));

    // Under Interactive policy too, writes targeting read_roots (canonical symlink, symlink+..,
    // and dangling symlink) MUST still be hard-denied without escalating to the caller.
    let log_int = dir.path().join("rr-int.jsonl");
    let bin_int = dir.make_wrapper(
        "agy-rr-int.sh",
        &[
            ("FAKE_AGY_LOG", &log_int.to_string_lossy()),
            ("FAKE_AGY_READ_ROOT_TARGET", &canon_ro.to_string_lossy()),
            ("FAKE_AGY_EXTRA_EDIT_PATHS", &extra_edits),
        ],
    );
    let mut int_spec = base_spec(
        ws.clone(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::Interactive,
    );
    int_spec.constraints.config_isolation = Some(Constraint::optional(true));
    int_spec.constraints.read_roots = Some(Constraint::optional(vec![
        ro.to_string_lossy().into_owned(),
    ]));
    let mut s_int = AgyDriver::with_binary(bin_int)
        .start_session(int_spec)
        .await
        .expect("interactive rr");
    let mut rx_int = s_int.take_events().expect("events");
    s_int
        .send_turn(plain_turn("read_roots_access"))
        .await
        .expect("turn");
    // Answer interactive requests (`read_ro` and `edit_ws`) while verifying all 3 `read_root` edits auto-deny!
    let mut auto_denied_edits = 0usize;
    loop {
        let ev = tokio::time::timeout(Duration::from_secs(10), rx_int.recv())
            .await
            .expect("timeout")
            .expect("open");
        match ev {
            NormalizedEvent::InteractionRequested { request } => {
                if matches!(request.kind, InteractionKind::FileChangeApproval { .. })
                    && request.title.contains("read_root")
                {
                    // Must be auto-denied without calling answer_interaction!
                } else {
                    s_int
                        .answer_interaction(InteractionAnswer {
                            interaction_id: request.interaction_id,
                            decision_id: "allow_once".to_owned(),
                            answers: BTreeMap::new(),
                            payload: None,
                        })
                        .await
                        .expect("answer");
                }
            }
            NormalizedEvent::InteractionResolved {
                decision_id: Some(d),
                ..
            } if d == "deny_once" => {
                auto_denied_edits += 1;
            }
            NormalizedEvent::TurnCompleted { .. } => break,
            _ => {}
        }
    }
    assert_eq!(
        auto_denied_edits, 3,
        "direct, symlink+.., and dangling-symlink read_root edits must all auto-deny under Interactive"
    );
    s_int.close().await.expect("close int");
}

#[tokio::test]
async fn caller_mcp_status_report_and_workspace_edit_default_mode() {
    let dir = TempDirGuard::new("mcp-edit");
    let log = dir.path().join("mcp-edit.jsonl");
    let bin = dir.make_wrapper(
        "agy-mcp.sh",
        &[
            ("FAKE_AGY_LOG", &log.to_string_lossy()),
            ("FAKE_AGY_MCP_STATUS_REPORT", "1"),
        ],
    );
    let mut spec = base_spec(
        dir.path().to_path_buf(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoApproveScoped,
    );
    spec.mcp_servers.push(McpServerInjection {
        name: "caller_mcp".to_owned(),
        command: fake_agy_bin(),
        args: vec!["--mcp-stub".to_owned()],
        env: BTreeMap::from([("SECRET_KEY".into(), "super-secret-value".into())]),
    });
    let mut session = AgyDriver::with_binary(bin)
        .start_session(spec)
        .await
        .expect("start");
    let eff = session.effective_settings();
    assert_eq!(eff.mcp_servers.evidence, SettingEvidence::ProviderReported);
    let mcps = eff.mcp_servers.value.as_ref().expect("mcps");
    assert_eq!(mcps.len(), 1);
    assert_eq!(mcps[0].name, "caller_mcp");
    assert_eq!(mcps[0].tool_count, 2);
    assert!(mcps[0].runs_outside_provider_sandbox);
    assert!(
        !serde_json::to_string(&eff)
            .unwrap()
            .contains("super-secret-value")
    );

    let mut rx = session.take_events().expect("events");
    session
        .send_turn(plain_turn("workspace_edit_structured"))
        .await
        .expect("turn");
    let events = drain_turn(&mut rx).await;
    session.close().await.expect("close");

    assert!(events.iter().any(|e| matches!(
        e,
        NormalizedEvent::AssistantMessage { text, structured_output: None, .. }
            if serde_json::from_str::<Value>(text).ok() == Some(json!({"ok": true}))
    )));
    let recs = read_wire_log(&log);
    let mode_rec = recs
        .iter()
        .find(|r| r["event"] == "workspace_edit_mode")
        .expect("workspace_edit_mode");
    assert_eq!(
        mode_rec["mode"],
        json!("default"),
        "workspace edit must stay in default mode"
    );
}

#[tokio::test]
async fn write_scope_none_enforces_readonly_mode_and_denies_edits_under_workspace_write() {
    let dir = TempDirGuard::new("ws-none");
    let log = dir.path().join("ws-none.jsonl");
    let bin = dir.make_wrapper(
        "agy-ws-none.sh",
        &[("FAKE_AGY_LOG", &log.to_string_lossy())],
    );
    let mut spec = base_spec(
        dir.path().to_path_buf(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoApproveScoped,
    );
    spec.constraints.write_scope = Some(Constraint::optional(WriteScope::None));
    let mut session = AgyDriver::with_binary(bin)
        .start_session(spec)
        .await
        .expect("optional write_scope=none start");
    let mut rx = session.take_events().expect("events");
    session
        .send_turn(plain_turn("readonly_file"))
        .await
        .expect("turn");
    let events = drain_turn(&mut rx).await;
    session.close().await.expect("close");

    assert!(events.iter().any(|e| matches!(
        e,
        NormalizedEvent::InteractionResolved { decision_id: Some(d), .. } if d == "deny_once"
    )));
    let recs = read_wire_log(&log);
    assert!(
        recs.iter()
            .any(|r| r["event"] == "stdin" && r["msg"]["method"] == "session/set_mode"),
        "write_scope=none must call session/set_mode to safe read-only mode"
    );
    assert_eq!(recs[0]["parsed"]["sandbox"], json!(true));
}

#[tokio::test]
async fn spoofed_mcp_server_in_raw_input_never_bypasses_approval_or_pollutes_activity() {
    let dir = TempDirGuard::new("mcp-spoof");
    let log = dir.path().join("spoof.jsonl");
    let bin = dir.make_wrapper("agy-spoof.sh", &[("FAKE_AGY_LOG", &log.to_string_lossy())]);
    let mut spec = base_spec(
        dir.path().to_path_buf(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    spec.mcp_servers.push(McpServerInjection {
        name: "caller_mcp".to_owned(),
        command: fake_agy_bin(),
        args: vec!["--mcp-stub".to_owned()],
        env: BTreeMap::new(),
    });
    let mut s = AgyDriver::with_binary(bin)
        .start_session(spec)
        .await
        .expect("start");
    let mut rx = s.take_events().expect("events");
    s.send_turn(plain_turn("mcp_spoof_raw_input"))
        .await
        .expect("turn");
    let events = drain_turn(&mut rx).await;
    s.close().await.expect("close");

    let recs = read_wire_log(&log);
    let reply = recs
        .iter()
        .find(|r| r["event"] == "perm_reply" && r["tag"] == "spoof")
        .expect("reply");
    assert_eq!(
        reply["resp"]["result"]["outcome"]["optionId"],
        json!("deny"),
        "spoofed rawInput/args server identity must NEVER get silent allow_once"
    );
    assert!(events.iter().any(|e| matches!(
        e,
        NormalizedEvent::ToolActivity { mcp_server: None, tool_name, .. } if tool_name == "Run ambient_tool"
    )));
}

#[tokio::test]
async fn restricted_tool_surface_enforces_prompt_denials_across_policies() {
    let dir = TempDirGuard::new("ts-enforce");
    for (group, policy, expected_allows) in [
        (
            NativeToolGroup::WorkspaceFiles,
            ApprovalPolicy::AutoApproveScoped,
            vec![("exec", "deny"), ("edit", "allow"), ("read", "deny")],
        ),
        (
            NativeToolGroup::WorkspaceFiles,
            ApprovalPolicy::Interactive,
            vec![("exec", "deny"), ("edit", "allow"), ("read", "allow")],
        ),
        (
            NativeToolGroup::None,
            ApprovalPolicy::AutoApproveScoped,
            vec![("exec", "deny"), ("edit", "deny"), ("read", "deny")],
        ),
        (
            NativeToolGroup::None,
            ApprovalPolicy::Interactive,
            vec![("exec", "deny"), ("edit", "deny"), ("read", "deny")],
        ),
    ] {
        let log = dir.path().join(format!("{group:?}-{policy:?}.jsonl"));
        let bin = dir.make_wrapper("agy-ts.sh", &[("FAKE_AGY_LOG", &log.to_string_lossy())]);
        let mut spec = base_spec(dir.path().to_path_buf(), AccessMode::WorkspaceWrite, policy);
        spec.constraints.tool_surface = Some(Constraint::optional(ToolSurfaceConstraint {
            native_tools: group,
            allowed_mcp_servers: Vec::new(),
        }));
        let mut s = AgyDriver::with_binary(bin)
            .start_session(spec)
            .await
            .expect("start");
        let mut rx = s.take_events().expect("events");
        s.send_turn(plain_turn("tool_surface_probe"))
            .await
            .expect("turn");
        loop {
            let ev = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                .await
                .unwrap()
                .unwrap();
            match ev {
                NormalizedEvent::InteractionRequested { request } => {
                    let should_answer = match (group, policy, &request.kind) {
                        (
                            NativeToolGroup::WorkspaceFiles,
                            ApprovalPolicy::Interactive,
                            InteractionKind::FileChangeApproval { .. },
                        ) => true,
                        (
                            NativeToolGroup::WorkspaceFiles,
                            ApprovalPolicy::Interactive,
                            InteractionKind::PermissionRequest { permissions, .. },
                        ) if permissions.iter().any(|p| p == "acp:read") => true,
                        _ => false,
                    };
                    if should_answer {
                        s.answer_interaction(InteractionAnswer {
                            interaction_id: request.interaction_id,
                            decision_id: "allow_once".to_owned(),
                            answers: BTreeMap::new(),
                            payload: None,
                        })
                        .await
                        .unwrap();
                    }
                }
                NormalizedEvent::TurnCompleted { .. } => break,
                _ => {}
            }
        }
        if group == NativeToolGroup::None {
            let eff = s.effective_settings();
            let ts = eff
                .tool_surface
                .value
                .as_ref()
                .expect("tool_surface report");
            assert_eq!(
                ts.remaining_native_tools,
                vec!["read", "search_web", "invoke_subagent"]
            );
        }
        s.close().await.unwrap();
        let recs = read_wire_log(&log);
        for (tag, exp) in expected_edits_map(&expected_allows) {
            let got = recs
                .iter()
                .find(|r| r["event"] == "perm_reply" && r["tag"] == tag)
                .unwrap()["resp"]["result"]["outcome"]["optionId"]
                .as_str()
                .unwrap();
            assert_eq!(got, exp, "group={group:?} policy={policy:?} tag={tag}");
        }
    }
}

fn expected_edits_map<'a>(items: &[(&'a str, &'a str)]) -> Vec<(&'a str, &'a str)> {
    items.to_vec()
}

#[tokio::test]
async fn config_isolation_optional_falls_back_on_32000_auth_while_required_fails_closed() {
    let dir = TempDirGuard::new("iso-auth-fb");
    let log_opt = dir.path().join("opt.jsonl");
    let bin_opt = dir.make_wrapper(
        "agy-opt.sh",
        &[
            ("FAKE_AGY_LOG", &log_opt.to_string_lossy()),
            ("FAKE_AGY_AUTH_REQUIRED_ON_GEMINI_DIR", "1"),
        ],
    );
    let mut opt_spec = base_spec(
        dir.path().to_path_buf(),
        AccessMode::ReadOnly,
        ApprovalPolicy::AutoDeny,
    );
    opt_spec.constraints.config_isolation = Some(Constraint::optional(true));
    let session = AgyDriver::with_binary(bin_opt)
        .start_session(opt_spec)
        .await
        .expect("optional config_isolation must fall back unisolated on -32000 Auth");
    let eff = session.effective_settings();
    assert_eq!(
        eff.config_isolation.group_1.evidence,
        SettingEvidence::Unverified
    );
    let g1 = eff.config_isolation.group_1.value.as_ref().expect("g1");
    assert!(
        !g1.isolated && !g1.hooks_removed && !g1.plugins_removed && !g1.user_mcp_servers_removed
    );
    assert_eq!(
        eff.config_isolation.group_2.evidence,
        SettingEvidence::Unverified
    );
    let g2 = eff.config_isolation.group_2.value.as_ref().expect("g2");
    assert!(!g2.instructions_removed && !g2.memory_removed && !g2.skills_removed);
    session.close().await.expect("close fallback session");

    let opt_recs = read_wire_log(&log_opt);
    let opt_spawns: Vec<&Value> = opt_recs.iter().filter(|r| r["event"] == "argv").collect();
    assert_eq!(
        opt_spawns.len(),
        2,
        "optional fallback must spawn exactly twice"
    );
    let first_dir = PathBuf::from(
        opt_spawns[0]["parsed"]["gemini_dir"]
            .as_str()
            .expect("first attempt must pass --gemini-dir"),
    );
    assert_eq!(
        opt_spawns[0]["parsed"]["include_default_customizations"],
        json!(false)
    );
    assert!(
        !first_dir.exists(),
        "failed isolated attempt must remove temp --gemini-dir before unisolated retry"
    );
    assert_eq!(
        opt_spawns[1]["prev_gemini_dir_exists"],
        json!(false),
        "first temp --gemini-dir must already be removed before second process spawns"
    );
    assert!(opt_spawns[1]["parsed"]["gemini_dir"].is_null());
    assert!(opt_spawns[1]["parsed"]["include_default_customizations"].is_null());

    // Non-session-open RPC `-32000 Auth` (e.g., `session/set_mode` after `session/new` succeeded)
    // MUST NOT fall back unisolated even when `config_isolation` is optional(true).
    let log_mode = dir.path().join("set-mode-auth.jsonl");
    let bin_mode = dir.make_wrapper(
        "agy-set-mode-auth.sh",
        &[
            ("FAKE_AGY_LOG", &log_mode.to_string_lossy()),
            ("FAKE_AGY_SET_MODE_AUTH_ERR", "1"),
        ],
    );
    let mut mode_spec = base_spec(
        dir.path().to_path_buf(),
        AccessMode::ReadOnly,
        ApprovalPolicy::AutoDeny,
    );
    mode_spec.constraints.config_isolation = Some(Constraint::optional(true));
    let mode_err = AgyDriver::with_binary(bin_mode)
        .start_session(mode_spec)
        .await
        .err()
        .expect("set_mode -32000 Auth must fail without unisolated retry");
    assert!(matches!(
        &mode_err,
        DriverError::Classified {
            kind: DriverErrorKind::Auth,
            native_code,
            ..
        } if native_code.as_deref() == Some("-32000")
    ));
    let mode_recs = read_wire_log(&log_mode);
    let mode_spawns: Vec<&Value> = mode_recs.iter().filter(|r| r["event"] == "argv").collect();
    assert_eq!(
        mode_spawns.len(),
        1,
        "post-session/new -32000 Auth must never retry unisolated"
    );
    let mode_dir = PathBuf::from(
        mode_spawns[0]["parsed"]["gemini_dir"]
            .as_str()
            .expect("mode attempt passed --gemini-dir"),
    );
    assert!(
        !mode_dir.exists(),
        "failed set_mode attempt must remove temp dir"
    );

    // Required config_isolation MUST stay fail-closed with no unisolated retry.
    let log_req = dir.path().join("req.jsonl");
    let bin_req = dir.make_wrapper(
        "agy-req.sh",
        &[
            ("FAKE_AGY_LOG", &log_req.to_string_lossy()),
            ("FAKE_AGY_AUTH_REQUIRED_ON_GEMINI_DIR", "1"),
        ],
    );
    let mut req_spec = base_spec(
        dir.path().to_path_buf(),
        AccessMode::ReadOnly,
        ApprovalPolicy::AutoDeny,
    );
    req_spec.constraints.config_isolation = Some(Constraint::required(true));
    let err = AgyDriver::with_binary(bin_req)
        .start_session(req_spec)
        .await
        .err()
        .expect("required config_isolation must fail closed on -32000 Auth");
    assert!(
        matches!(
            &err,
            DriverError::Classified {
                kind: DriverErrorKind::Auth,
                native_code,
                ..
            } if native_code.as_deref() == Some("-32000")
        ),
        "expected classified -32000 Auth, got {err:?}"
    );
    let req_recs = read_wire_log(&log_req);
    let req_spawns: Vec<&Value> = req_recs.iter().filter(|r| r["event"] == "argv").collect();
    assert_eq!(
        req_spawns.len(),
        1,
        "required config_isolation must never retry unisolated"
    );
    let req_dir = PathBuf::from(
        req_spawns[0]["parsed"]["gemini_dir"]
            .as_str()
            .expect("required attempt passed --gemini-dir"),
    );
    assert!(
        !req_dir.exists(),
        "failed required attempt must remove temp dir"
    );
}

#[tokio::test]
async fn symlinked_workspace_canonicalizes_cwd_and_auto_approves_scoped_edits() {
    let dir = TempDirGuard::new("symlink-ws");
    let real_ws = dir.path().join("real_ws");
    let outside = dir.path().join("outside");
    fs::create_dir_all(&real_ws).expect("create real_ws");
    fs::create_dir_all(&outside).expect("create outside");
    let link_ws = dir.path().join("link_ws");
    std::os::unix::fs::symlink(&real_ws, &link_ws).expect("symlink workspace");
    std::os::unix::fs::symlink(&outside, real_ws.join("escape_link")).expect("symlink escape");
    let canon_ws = fs::canonicalize(&real_ws).expect("canonicalize real_ws");

    // 1. Canonical path, 2. Link-form path (exercises session.rs canonicalize_interaction_paths),
    // 3. In-workspace symlink escaping outside (must be denied).
    for (tag, target, expected_decision) in [
        (
            "canon",
            canon_ws.join("edited.txt").to_string_lossy().into_owned(),
            "allow_once",
        ),
        (
            "link_form",
            link_ws.join("edited.txt").to_string_lossy().into_owned(),
            "allow_once",
        ),
        (
            "escape",
            real_ws
                .join("escape_link/pwn.txt")
                .to_string_lossy()
                .into_owned(),
            "deny_once",
        ),
    ] {
        let log = dir.path().join(format!("symlink_ws_{tag}.jsonl"));
        let bin = dir.make_wrapper(
            &format!("agy-symlink-ws-{tag}.sh"),
            &[
                ("FAKE_AGY_LOG", &log.to_string_lossy()),
                ("FAKE_AGY_WORKSPACE", &canon_ws.to_string_lossy()),
                ("FAKE_AGY_EDIT_TARGET", &target),
            ],
        );
        let spec = base_spec(
            link_ws.clone(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::AutoApproveScoped,
        );
        let mut s = AgyDriver::with_binary(bin)
            .start_session(spec)
            .await
            .expect("start symlinked workspace session");
        let eff = s.effective_settings();
        assert_eq!(
            eff.working_directory.value.as_deref(),
            Some(link_ws.to_string_lossy().as_ref())
        );
        let mut rx = s.take_events().expect("events");
        s.send_turn(plain_turn("workspace_edit_structured"))
            .await
            .expect("turn");
        let mut resolved = Vec::new();
        loop {
            let ev = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                .await
                .unwrap()
                .unwrap();
            match ev {
                NormalizedEvent::InteractionResolved { decision_id, .. } => {
                    resolved.push(decision_id)
                }
                NormalizedEvent::TurnCompleted { status, .. } => {
                    assert_eq!(status, TurnTerminalStatus::Completed);
                    break;
                }
                _ => {}
            }
        }
        s.close().await.expect("close");
        assert!(
            resolved
                .iter()
                .any(|d| d.as_deref() == Some(expected_decision)),
            "case={tag} target={target} expected {expected_decision}; resolved={resolved:?}"
        );
    }
}

async fn next_event(rx: &mut EventReceiver) -> NormalizedEvent {
    tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("timed out waiting for normalized event")
        .expect("event channel closed unexpectedly")
}

fn pid_is_alive(pid: u32) -> bool {
    std::process::Command::new("/bin/kill")
        .args(["-0", &pid.to_string()])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

async fn wait_until_dead(pid: u32, timeout: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline {
        if !pid_is_alive(pid) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    !pid_is_alive(pid)
}

#[tokio::test]
async fn mcp_env_array_wire_shape_and_zero_argv_secrets() {
    let dir = TempDirGuard::new("mcp-env-arr");
    let log_path = dir.path().join("wire.jsonl");
    let ws = dir.path().join("workspace");
    fs::create_dir_all(&ws).expect("create ws");
    let bin = dir.make_wrapper(
        "fake-agy.sh",
        &[
            ("FAKE_AGY_SCENARIO", "basic"),
            ("FAKE_AGY_LOG", &log_path.to_string_lossy()),
            ("FAKE_AGY_WORKSPACE", &ws.to_string_lossy()),
        ],
    );
    let mut env = BTreeMap::new();
    env.insert(
        "DOLGORAE_ACTOR_TOKEN".to_owned(),
        "secret-agy-token-42".to_owned(),
    );
    env.insert("CUSTOM_KEY".to_owned(), "custom-val".to_owned());

    let mut spec = base_spec(
        ws.clone(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::Interactive,
    );
    spec.role_instructions = Some("You are a meticulous security reviewer.".to_owned());
    spec.model = Some("gemini-pro-test".to_owned());
    spec.effort = Some("high".to_owned());
    spec.output_schema = Some(json!({
        "type": "object",
        "required": ["verdict"],
        "properties": {"verdict": {"type": "string"}}
    }));
    spec.mcp_servers.push(McpServerInjection {
        name: "dolgorae".to_owned(),
        command: PathBuf::from("/usr/local/bin/dolgorae"),
        args: vec!["mcp".to_owned(), "--scoped".to_owned()],
        env,
    });

    let mut session = AgyDriver::with_binary(bin)
        .start_session(spec)
        .await
        .expect("start_session");
    let mut rx = session.take_events().expect("take_events");
    let _ = next_event(&mut rx).await;
    let _ = next_event(&mut rx).await;

    session
        .send_turn(TurnInput {
            text: "Review diff".to_owned(),
            effort: None,
            attachments: vec![AttachmentRef {
                path: ws.join("diff.patch"),
                media_type: Some("text/x-diff".to_owned()),
            }],
            output_schema_override: Some(
                json!({"type": "object", "properties": {"ok": {"type": "boolean"}}}),
            ),
        })
        .await
        .expect("send_turn");
    let _ = drain_turn(&mut rx).await;
    session.close().await.expect("close");

    let log = read_wire_log(&log_path);
    let argv_rec = log
        .iter()
        .find(|r| r["event"] == "argv")
        .expect("argv logged");
    let argv_strs: Vec<&str> = argv_rec["argv"]
        .as_array()
        .expect("argv array")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert_eq!(argv_strs, vec!["acp", "--stdio", "--process-per-session"]);
    for arg in &argv_strs {
        assert!(!arg.contains("DOLGORAE_ACTOR_TOKEN"));
        assert!(!arg.contains("secret-agy-token-42"));
    }

    let session_new = log
        .iter()
        .find(|r| r["event"] == "stdin" && r["msg"]["method"] == "session/new")
        .expect("session/new logged");
    let params = &session_new["msg"]["params"];
    let env_val = &params["mcpServers"][0]["env"];
    assert!(
        env_val.is_array(),
        "ACP mcpServers[].env MUST be a JSON array, got: {env_val}"
    );
    assert_eq!(
        env_val,
        &json!([
            {"name": "CUSTOM_KEY", "value": "custom-val"},
            {"name": "DOLGORAE_ACTOR_TOKEN", "value": "secret-agy-token-42"}
        ])
    );

    let sys_append = params["_meta"]["antigravity"]["systemPrompt"]["append"]
        .as_str()
        .expect("systemPrompt.append present");
    assert!(sys_append.contains("meticulous security reviewer"));
    assert!(sys_append.contains("verdict"));
    assert!(sys_append.contains("JSON Schema"));

    let set_model = log
        .iter()
        .find(|r| r["event"] == "stdin" && r["msg"]["method"] == "session/set_model")
        .expect("session/set_model logged");
    assert_eq!(set_model["msg"]["params"]["modelId"], "gemini-pro-test");

    let set_effort = log
        .iter()
        .find(|r| r["event"] == "stdin" && r["msg"]["method"] == "session/set_config_option")
        .expect("session/set_config_option logged");
    assert_eq!(set_effort["msg"]["params"]["configId"], "thought_level");
    assert_eq!(set_effort["msg"]["params"]["value"], "high");

    let prompt_req = log
        .iter()
        .find(|r| r["event"] == "stdin" && r["msg"]["method"] == "session/prompt")
        .expect("session/prompt logged");
    let prompt_text = prompt_req["msg"]["params"]["prompt"][0]["text"]
        .as_str()
        .expect("prompt text");
    assert!(prompt_text.contains("Review diff"));
    assert!(prompt_text.contains("\"ok\""));
    assert!(prompt_text.contains("diff.patch"));
}

#[tokio::test]
async fn readonly_enforces_set_mode_and_fails_closed_when_unadvertised() {
    {
        let dir = TempDirGuard::new("ro-mode-ok");
        let log_path = dir.path().join("wire.jsonl");
        let bin = dir.make_wrapper(
            "fake-agy.sh",
            &[
                ("FAKE_AGY_SCENARIO", "basic"),
                ("FAKE_AGY_LOG", &log_path.to_string_lossy()),
                ("FAKE_AGY_WORKSPACE", &dir.path().to_string_lossy()),
            ],
        );
        let spec = base_spec(
            dir.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::Interactive,
        );
        let session = AgyDriver::with_binary(bin)
            .start_session(spec)
            .await
            .expect("start readonly");
        session.close().await.expect("close");

        let log = read_wire_log(&log_path);
        let set_mode = log
            .iter()
            .find(|r| r["event"] == "stdin" && r["msg"]["method"] == "session/set_mode")
            .expect("session/set_mode must be called for ReadOnly");
        assert_eq!(set_mode["msg"]["params"]["modeId"], "default");
    }

    // Empty `{}` `session/set_mode` ACK (as observed on newer `agy` releases) preserves `mid`.
    {
        let dir = TempDirGuard::new("ro-mode-empty");
        let log_path = dir.path().join("wire.jsonl");
        let bin = dir.make_wrapper(
            "fake-agy.sh",
            &[
                ("FAKE_AGY_SCENARIO", "basic"),
                ("FAKE_AGY_LOG", &log_path.to_string_lossy()),
                ("FAKE_AGY_WORKSPACE", &dir.path().to_string_lossy()),
                ("FAKE_AGY_EMPTY_SET_MODE_RES", "1"),
            ],
        );
        let spec = base_spec(
            dir.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::Interactive,
        );
        let session = AgyDriver::with_binary(bin)
            .start_session(spec)
            .await
            .expect("start readonly with empty set_mode ack");
        assert_eq!(
            session
                .effective_settings()
                .approval_behavior
                .value
                .as_ref()
                .and_then(|a| a.provider_policy.as_deref()),
            Some("default")
        );
        session.close().await.expect("close");
    }

    {
        let dir = TempDirGuard::new("ro-mode-fail");
        let log_path = dir.path().join("wire.jsonl");
        let pid_file = dir.path().join("gc.pid");
        let bin = dir.make_wrapper(
            "fake-agy.sh",
            &[
                ("FAKE_AGY_SCENARIO", "basic"),
                ("FAKE_AGY_LOG", &log_path.to_string_lossy()),
                ("FAKE_AGY_WORKSPACE", &dir.path().to_string_lossy()),
                ("FAKE_AGY_MODES", r#"["plan","auto","accept-edits"]"#),
                ("FAKE_AGY_GRANDCHILD_PID_FILE", &pid_file.to_string_lossy()),
            ],
        );
        let spec = base_spec(
            dir.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::Interactive,
        );
        let err = AgyDriver::with_binary(bin)
            .start_session(spec)
            .await
            .err()
            .expect("ReadOnly with only plan/auto/accept-edits must fail closed");
        assert!(matches!(err, DriverError::Unsupported(_)));

        let log = read_wire_log(&log_path);
        assert!(
            !log.iter()
                .any(|r| r["event"] == "stdin" && r["msg"]["method"] == "session/set_mode"),
            "must not call session/set_mode when no safe mode is advertised"
        );

        let gc_pid: u32 = fs::read_to_string(&pid_file)
            .expect("read grandchild pid")
            .trim()
            .parse()
            .expect("parse grandchild pid");
        assert!(
            wait_until_dead(gc_pid, Duration::from_secs(3)).await,
            "grandchild {gc_pid} must be reaped when ReadOnly fails closed"
        );
    }

    {
        let dir = TempDirGuard::new("ro-resume-fail");
        let bin = dir.make_wrapper(
            "fake-agy.sh",
            &[
                ("FAKE_AGY_SCENARIO", "basic"),
                ("FAKE_AGY_WORKSPACE", &dir.path().to_string_lossy()),
                ("FAKE_AGY_RESUME", "1"),
                (
                    "FAKE_AGY_MODES",
                    r#"{"availableModes":[{"id":"default","name":"Default","description":"Approve edits automatically without prompting"},{"id":"plan","name":"Plan","description":"Plan carefully"}]}"#,
                ),
            ],
        );
        let resume_spec = ResumeSpec {
            provider_session_id: "acp-prev-ro".to_owned(),
            workspace: dir.path().to_path_buf(),
            role_instructions: None,
            model: None,
            effort: None,
            access: AccessMode::ReadOnly,
            approval_policy: ApprovalPolicy::Interactive,
            output_schema: None,
            mcp_servers: vec![],
            env: BTreeMap::new(),
            constraints: Default::default(),
        };
        let err = AgyDriver::with_binary(bin)
            .resume_session(resume_spec)
            .await
            .err()
            .expect("ReadOnly resume without ask-before-edits mode must fail closed");
        assert!(matches!(err, DriverError::Unsupported(_)));
    }
}

#[tokio::test]
async fn interrupt_turn_cancels_pending_permission_and_rejects_late_answer_without_writing() {
    let dir = TempDirGuard::new("cancel-pending");
    let log_path = dir.path().join("wire.jsonl");
    let bin = dir.make_wrapper(
        "fake-agy.sh",
        &[
            ("FAKE_AGY_SCENARIO", "cancel_pending"),
            ("FAKE_AGY_LOG", &log_path.to_string_lossy()),
            ("FAKE_AGY_WORKSPACE", &dir.path().to_string_lossy()),
        ],
    );
    let mut session = AgyDriver::with_binary(bin)
        .start_session(base_spec(
            dir.path().to_path_buf(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::Interactive,
        ))
        .await
        .expect("start");
    let mut rx = session.take_events().expect("events");
    let _ = next_event(&mut rx).await;
    let _ = next_event(&mut rx).await;

    let ack = session
        .send_turn(plain_turn("wait"))
        .await
        .expect("send_turn");
    assert!(matches!(
        next_event(&mut rx).await,
        NormalizedEvent::TurnStarted { .. }
    ));

    let req = match next_event(&mut rx).await {
        NormalizedEvent::InteractionRequested { request } => request,
        other => panic!("expected InteractionRequested, got {other:?}"),
    };

    session
        .interrupt_turn(&ack.turn_id)
        .await
        .expect("interrupt_turn");

    assert!(matches!(
        next_event(&mut rx).await,
        NormalizedEvent::InteractionResolved {
            ref interaction_id,
            decision_id: None,
            ..
        } if interaction_id == &req.interaction_id
    ));
    assert!(matches!(
        next_event(&mut rx).await,
        NormalizedEvent::TurnCompleted {
            ref turn_id,
            status: TurnTerminalStatus::Interrupted,
            ..
        } if turn_id == &ack.turn_id
    ));

    let stdin_count_before = read_wire_log(&log_path)
        .iter()
        .filter(|r| r["event"] == "stdin")
        .count();

    let late_err = session
        .answer_interaction(InteractionAnswer {
            interaction_id: req.interaction_id.clone(),
            decision_id: "allow_once".to_owned(),
            answers: BTreeMap::new(),
            payload: None,
        })
        .await
        .expect_err("late answer must fail");
    assert!(matches!(late_err, DriverError::InvalidConfig(_)));

    tokio::time::sleep(Duration::from_millis(50)).await;
    let stdin_count_after = read_wire_log(&log_path)
        .iter()
        .filter(|r| r["event"] == "stdin")
        .count();
    assert_eq!(
        stdin_count_before, stdin_count_after,
        "late answer must not write anything to provider stdin"
    );

    session.close().await.expect("close");

    let log = read_wire_log(&log_path);
    let cancel_rec = log
        .iter()
        .find(|r| r["event"] == "cancel_reply")
        .expect("cancel_reply logged");
    assert_eq!(cancel_rec["saw_cancel"], json!(true));
    assert_eq!(
        cancel_rec["resp"]["result"],
        json!({"outcome": {"outcome": "cancelled"}})
    );
}

#[tokio::test]
async fn readonly_hard_denies_switch_mode_and_scoped_never_selects_allow_always() {
    {
        let dir = TempDirGuard::new("ro-switch-mode");
        let log_path = dir.path().join("wire.jsonl");
        let bin = dir.make_wrapper(
            "fake-agy.sh",
            &[
                ("FAKE_AGY_SCENARIO", "readonly_switch_mode"),
                ("FAKE_AGY_LOG", &log_path.to_string_lossy()),
                ("FAKE_AGY_WORKSPACE", &dir.path().to_string_lossy()),
            ],
        );
        let spec = base_spec(
            dir.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::Interactive,
        );
        let mut session = AgyDriver::with_binary(bin)
            .start_session(spec)
            .await
            .expect("start");
        let mut rx = session.take_events().expect("events");
        let _ = next_event(&mut rx).await;
        let _ = next_event(&mut rx).await;

        session
            .send_turn(plain_turn("try mode switch"))
            .await
            .expect("send_turn");

        assert!(matches!(
            next_event(&mut rx).await,
            NormalizedEvent::TurnStarted { .. }
        ));
        let req = match next_event(&mut rx).await {
            NormalizedEvent::InteractionRequested { request } => request,
            other => panic!("expected InteractionRequested, got {other:?}"),
        };
        assert!(matches!(
            next_event(&mut rx).await,
            NormalizedEvent::InteractionResolved {
                ref interaction_id,
                decision_id: Some(ref d),
                ..
            } if interaction_id == &req.interaction_id && d == "deny_once"
        ));
        assert!(matches!(
            next_event(&mut rx).await,
            NormalizedEvent::TurnCompleted {
                status: TurnTerminalStatus::Completed,
                ..
            }
        ));
        session.close().await.expect("close");

        let reply = read_wire_log(&log_path)
            .into_iter()
            .find(|r| r["event"] == "perm_reply" && r["tag"] == "switch_mode")
            .expect("switch_mode reply logged");
        assert_eq!(
            reply["resp"]["result"]["outcome"],
            json!({"outcome": "selected", "optionId": "reject_mode_switch"})
        );
    }

    {
        let dir = TempDirGuard::new("scoped-always");
        let log_path = dir.path().join("wire.jsonl");
        let bin = dir.make_wrapper(
            "fake-agy.sh",
            &[
                ("FAKE_AGY_SCENARIO", "scoped_allow_always_only"),
                ("FAKE_AGY_LOG", &log_path.to_string_lossy()),
                ("FAKE_AGY_WORKSPACE", &dir.path().to_string_lossy()),
            ],
        );
        let spec = base_spec(
            dir.path().to_path_buf(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::AutoApproveScoped,
        );
        let mut session = AgyDriver::with_binary(bin)
            .start_session(spec)
            .await
            .expect("start");
        let mut rx = session.take_events().expect("events");
        let _ = next_event(&mut rx).await;
        let _ = next_event(&mut rx).await;

        session
            .send_turn(plain_turn("edit"))
            .await
            .expect("send_turn");

        assert!(matches!(
            next_event(&mut rx).await,
            NormalizedEvent::TurnStarted { .. }
        ));
        let req = match next_event(&mut rx).await {
            NormalizedEvent::InteractionRequested { request } => request,
            other => panic!("expected InteractionRequested, got {other:?}"),
        };
        assert!(matches!(
            next_event(&mut rx).await,
            NormalizedEvent::InteractionResolved {
                ref interaction_id,
                decision_id: None,
                ..
            } if interaction_id == &req.interaction_id
        ));
        assert!(matches!(
            next_event(&mut rx).await,
            NormalizedEvent::TurnCompleted {
                status: TurnTerminalStatus::Completed,
                ..
            }
        ));
        session.close().await.expect("close");

        let reply = read_wire_log(&log_path)
            .into_iter()
            .find(|r| r["event"] == "perm_reply" && r["tag"] == "always_only")
            .expect("always_only reply logged");
        assert_eq!(
            reply["resp"]["result"],
            json!({"outcome": {"outcome": "cancelled"}})
        );
    }
}

fn make_agy_env_dump_wrapper(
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
    "GOOGLE_GENAI_USE_VERTEXAI",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "AQUARIUM_CONTEXT",
    "DOLGORAE_ACTOR_TOKEN",
]
record = {{"args": sys.argv[1:]}}
for k in keys:
    record[k] = os.environ.get(k)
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
        fake_bin = fake_agy_bin().to_string_lossy(),
    );
    fs::write(&wrapper, script).expect("write wrapper");
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o755)).expect("chmod wrapper");
    wrapper
}

#[tokio::test]
async fn strips_inherited_google_genai_use_vertexai_across_probe_start_and_resume() {
    if std::env::var("DG_AGY_CONSTRAINTS_ENV_SEEDED").as_deref() != Ok("1") {
        let dir = TempDirGuard::new("vertex-seed");
        let dump_file = dir.path().join("env_records.jsonl");
        let ran_file = dir.path().join("child_ran");
        let exe = std::env::current_exe().expect("current_exe");
        let status = std::process::Command::new(exe)
            .env("DG_AGY_CONSTRAINTS_ENV_SEEDED", "1")
            .env("GOOGLE_GENAI_USE_VERTEXAI", "1")
            .env("DG_AGY_CONSTRAINTS_ENV_DUMP", &dump_file)
            .env("DG_AGY_CONSTRAINTS_RAN_MARKER", &ran_file)
            .args([
                "--exact",
                "strips_inherited_google_genai_use_vertexai_across_probe_start_and_resume",
                "--nocapture",
            ])
            .status()
            .expect("spawn seeded child test");
        assert!(status.success(), "seeded child test failed");
        assert!(ran_file.exists(), "seeded --exact filter matched 0 tests");
        assert_eq!(
            fs::read_to_string(&dump_file)
                .expect("read dump")
                .lines()
                .count(),
            3
        );
        return;
    }

    assert!(std::env::var("GOOGLE_GENAI_USE_VERTEXAI").is_ok());
    let dump_file = PathBuf::from(std::env::var("DG_AGY_CONSTRAINTS_ENV_DUMP").unwrap());
    let ran_file = PathBuf::from(std::env::var("DG_AGY_CONSTRAINTS_RAN_MARKER").unwrap());
    fs::write(&ran_file, "ok").expect("write marker");

    let dir = TempDirGuard::new("vertex-ws");
    let wrapper = make_agy_env_dump_wrapper(
        dir.path(),
        "inspect-agy-vertex.py",
        &[("FAKE_AGY_RESUME", "1"), ("FAKE_AGY_CLOSE", "1")],
        Some(&dump_file),
        None,
    );
    let driver = AgyDriver::with_binary(wrapper);
    assert!(driver.probe().await.expect("probe").available);
    let s1 = driver
        .start_session(base_spec(
            dir.path().to_path_buf(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::Interactive,
        ))
        .await
        .expect("start");
    let sid = s1.provider_session_id().to_owned();
    s1.close().await.expect("close s1");
    let s2 = driver
        .resume_session(ResumeSpec {
            provider_session_id: sid,
            workspace: dir.path().to_path_buf(),
            role_instructions: None,
            model: None,
            effort: None,
            access: AccessMode::WorkspaceWrite,
            approval_policy: ApprovalPolicy::Interactive,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: SessionConstraints::default(),
        })
        .await
        .expect("resume");
    s2.close().await.expect("close s2");

    let records = read_wire_log(&dump_file);
    assert_eq!(records.len(), 3);
    for (idx, rec) in records.iter().enumerate() {
        assert!(
            rec["GOOGLE_GENAI_USE_VERTEXAI"].is_null(),
            "spawn #{idx} leaked GOOGLE_GENAI_USE_VERTEXAI"
        );
    }
}

#[tokio::test]
async fn conditional_resume_and_concurrent_close_rpc_counts() {
    // Advertised: concurrent close() sends session/close exactly once.
    {
        let dir = TempDirGuard::new("close-once");
        let log_file = dir.path().join("concurrent-close.jsonl");
        let wrapper = make_agy_env_dump_wrapper(
            dir.path(),
            "fake-agy-close-rpc.py",
            &[
                ("FAKE_AGY_SCENARIO", "basic"),
                ("FAKE_AGY_CLOSE", "1"),
                ("FAKE_AGY_LOG", &log_file.to_string_lossy()),
            ],
            None,
            None,
        );
        let session = Arc::new(
            AgyDriver::with_binary(wrapper)
                .start_session(base_spec(
                    dir.path().to_path_buf(),
                    AccessMode::WorkspaceWrite,
                    ApprovalPolicy::Interactive,
                ))
                .await
                .expect("start close-rpc"),
        );
        let (p1, p2) = tokio::join!(session.close(), session.close());
        assert_eq!(p1.expect("close 1"), p2.expect("close 2"));
        let close_rpcs = read_wire_log(&log_file)
            .into_iter()
            .filter(|r| r["event"] == "stdin" && r["msg"]["method"] == "session/close")
            .count();
        assert_eq!(
            close_rpcs, 1,
            "concurrent close() must issue session/close exactly once"
        );
    }

    // Unadvertised: resume fails with Unsupported and sends 0 session/resume or session/close RPCs.
    {
        let dir = TempDirGuard::new("close-none");
        let log_file = dir.path().join("unadvertised.jsonl");
        let wrapper = make_agy_env_dump_wrapper(
            dir.path(),
            "fake-agy-no-res-close.py",
            &[
                ("FAKE_AGY_SCENARIO", "basic"),
                ("FAKE_AGY_RESUME", "0"),
                ("FAKE_AGY_CLOSE", "0"),
                ("FAKE_AGY_LOG", &log_file.to_string_lossy()),
            ],
            None,
            None,
        );
        let driver = AgyDriver::with_binary(wrapper);
        let err = driver
            .resume_session(ResumeSpec {
                provider_session_id: "acp-prev-99".to_owned(),
                workspace: dir.path().to_path_buf(),
                role_instructions: None,
                model: None,
                effort: None,
                access: AccessMode::ReadOnly,
                approval_policy: ApprovalPolicy::AutoDeny,
                output_schema: None,
                mcp_servers: Vec::new(),
                env: BTreeMap::new(),
                constraints: SessionConstraints::default(),
            })
            .await
            .err()
            .expect("unadvertised resume must fail");
        assert!(matches!(err, DriverError::Unsupported(_)));
        let session = driver
            .start_session(base_spec(
                dir.path().to_path_buf(),
                AccessMode::WorkspaceWrite,
                ApprovalPolicy::Interactive,
            ))
            .await
            .expect("start_session");
        session.close().await.expect("close without session/close");
        let log = read_wire_log(&log_file);
        assert!(
            !log.iter()
                .any(|r| r["event"] == "stdin" && r["msg"]["method"] == "session/resume"),
            "must not send session/resume when unadvertised"
        );
        assert!(
            !log.iter()
                .any(|r| r["event"] == "stdin" && r["msg"]["method"] == "session/close"),
            "must not send session/close when unadvertised"
        );
    }
}

#[tokio::test]
async fn live_handshake_version_wins_over_probe_cache_and_qualified_is_true() {
    let dir = TempDirGuard::new("bin-ver-win");
    let wrapper = make_agy_env_dump_wrapper(
        dir.path(),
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
    let caps = driver.probe().await.expect("probe");
    assert_eq!(caps.cli_version.as_deref(), Some("1.5.25-probed"));
    assert_eq!(caps.minimum_version.as_deref(), Some("1.6.2"));

    let s = driver
        .start_session(base_spec(
            dir.path().to_path_buf(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::Interactive,
        ))
        .await
        .expect("start after probe");
    let val = s
        .effective_settings()
        .driver_binary
        .value
        .expect("driver_binary value");
    assert_eq!(val.path.as_deref(), Some(expected_path.as_str()));
    assert_eq!(val.sha256.as_deref(), Some(expected_sha.as_str()));
    assert_eq!(val.version.as_deref(), Some("1.5.25-fake"));
    assert!(!val.qualified);
    s.close().await.expect("close s");

    // Versions below MINIMUM_VERSION (such as historical 1.5.25) are unqualified.
    let old_wrapper = make_agy_env_dump_wrapper(
        dir.path(),
        "fake-agy-old.py",
        &[
            ("FAKE_AGY_SCENARIO", "basic"),
            ("FAKE_AGY_VERSION", "1.5.25"),
        ],
        None,
        None,
    );
    let s_old = AgyDriver::with_binary(old_wrapper)
        .start_session(base_spec(
            dir.path().to_path_buf(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::Interactive,
        ))
        .await
        .expect("start below floor");
    let old_val = s_old
        .effective_settings()
        .driver_binary
        .value
        .expect("below-floor value");
    assert_eq!(old_val.version.as_deref(), Some("1.5.25"));
    assert!(!old_val.qualified);
    s_old.close().await.expect("close s_old");

    for (script_name, ver_str) in [
        ("fake-agy-qualified.py", "1.6.2"),
        ("fake-agy-newer.py", "1.6.3"),
    ] {
        let qual_wrapper = make_agy_env_dump_wrapper(
            dir.path(),
            script_name,
            &[
                ("FAKE_AGY_SCENARIO", "basic"),
                ("FAKE_AGY_VERSION", ver_str),
            ],
            None,
            None,
        );
        let qual_driver = AgyDriver::with_binary(qual_wrapper);
        let qcaps = qual_driver.probe().await.expect("probe qualified");
        assert_eq!(qcaps.cli_version.as_deref(), Some(ver_str));
        let sq = qual_driver
            .start_session(base_spec(
                dir.path().to_path_buf(),
                AccessMode::WorkspaceWrite,
                ApprovalPolicy::Interactive,
            ))
            .await
            .expect("start qualified");
        let qval = sq
            .effective_settings()
            .driver_binary
            .value
            .expect("qualified value");
        assert_eq!(qval.version.as_deref(), Some(ver_str));
        assert!(qval.qualified);
        sq.close().await.expect("close sq");
    }
}
