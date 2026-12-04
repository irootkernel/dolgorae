use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use dolgorae_driver_runtime::sha256_file;
use dolgorae_spi::{
    AccessMode, AgentDriver, ApprovalPolicy, AuthMode, Constraint, DriverError, DriverErrorKind,
    EffectiveAuthMode, EffectiveSetting, McpServerInjection, OutputSchemaReport, ReadScope,
    ResumeSpec, SessionConstraints, SessionSpec, SettingEvidence, WriteScope,
};
use driver_codex_app::CodexDriver;
use serde_json::{Value, json};
use uuid::Uuid;

fn fake_codex_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fake_codex.py")
}

struct TempDir(PathBuf);
impl TempDir {
    fn new(label: &str) -> Self {
        let p =
            std::env::temp_dir().join(format!("dolgorae-codex-c124-{label}-{}", Uuid::now_v7()));
        fs::create_dir_all(&p).expect("mkdir");
        Self(p)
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

/// Wrapper executable that sets extra env vars before exec'ing `fake_codex.py`.
fn make_wrapper(dir: &Path, name: &str, envs: &[(&str, &str)]) -> PathBuf {
    let script_path = dir.join(name);
    let mut lines = vec!["#!/bin/sh".to_owned()];
    for (k, v) in envs {
        lines.push(format!("export {k}='{v}'"));
    }
    lines.push(format!("exec '{}' \"$@\"", fake_codex_bin().display()));
    fs::write(&script_path, lines.join("\n") + "\n").expect("write wrapper");
    fs::set_permissions(&script_path, fs::Permissions::from_mode(0o755)).expect("chmod");
    script_path
}

fn base_spec(ws: &Path, access: AccessMode, approval_policy: ApprovalPolicy) -> SessionSpec {
    SessionSpec {
        workspace: ws.to_path_buf(),
        role_instructions: Some("Be concise.".to_owned()),
        model: Some("gpt-5".to_owned()),
        effort: Some("high".to_owned()),
        access,
        approval_policy,
        output_schema: None,
        mcp_servers: Vec::new(),
        env: BTreeMap::new(),
        constraints: SessionConstraints::default(),
    }
}

fn read_logged_thread_start(log_path: &Path) -> Value {
    let raw = fs::read_to_string(log_path).expect("read fake codex log");
    raw.lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .find(|v| v["dir"] == "in" && v["msg"]["method"] == "thread/start")
        .expect("thread/start frame logged")["msg"]["params"]
        .clone()
}

#[tokio::test]
async fn unconstrained_session_sends_exact_legacy_thread_start_params_and_reports_identity() {
    let tmp = TempDir::new("unconstrained");
    let log_file = tmp.path().join("wire.jsonl");
    let wrapper = make_wrapper(
        tmp.path(),
        "codex-log.sh",
        &[("FAKE_CODEX_LOG", log_file.to_str().unwrap())],
    );
    let driver = CodexDriver::with_binary(wrapper.clone());

    let caps = driver.probe().await.expect("probe");
    assert!(caps.available);
    assert!(caps.qualified_versions.is_empty());

    let spec = base_spec(
        tmp.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoApproveScoped,
    );
    let session = driver.start_session(spec).await.expect("start");
    let eff = session.effective_settings();

    // Verify account/read preceded thread/start on the wire.
    let start_methods: Vec<String> = fs::read_to_string(&log_file)
        .expect("read start log")
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter(|v| v["dir"] == "in")
        .filter_map(|v| v["msg"]["method"].as_str().map(str::to_owned))
        .collect();
    let start_acct_pos = start_methods
        .iter()
        .position(|m| m == "account/read")
        .expect("account/read called during start");
    let start_pos = start_methods
        .iter()
        .position(|m| m == "thread/start")
        .expect("thread/start called during start");
    assert!(
        start_acct_pos < start_pos,
        "account/read must precede thread/start"
    );

    // Unconstrained thread/start MUST emit the exact legacy key set (no ephemeral, no sandbox_workspace_write, no empty config).
    let params = read_logged_thread_start(&log_file);
    assert_eq!(
        params,
        json!({
            "cwd": tmp.path().to_string_lossy(),
            "sandbox": "workspace-write",
            "approvalPolicy": "on-request",
            "model": "gpt-5",
            "developerInstructions": "Be concise.",
        })
    );

    // Effective settings report truthful observations.
    assert_eq!(
        eff.working_directory,
        EffectiveSetting::provider_reported(tmp.path().to_string_lossy().into_owned())
    );
    // Unconstrained workspaceWrite leaves /tmp writable -> write_scope is unverified null.
    assert_eq!(eff.write_scope, EffectiveSetting::unverified_null());
    assert_eq!(eff.read_scope, EffectiveSetting::unverified_null());
    assert_eq!(
        eff.non_persistent_history,
        EffectiveSetting::provider_reported(false)
    );
    assert_eq!(
        eff.auth_mode,
        EffectiveAuthMode::provider_reported(AuthMode::Subscription)
    );
    assert_eq!(
        eff.model,
        EffectiveSetting::provider_reported("gpt-5".to_owned())
    );
    // N1: spec.effort is "high" while thread/start default reasoningEffort is "medium",
    // so effective effort MUST NOT falsely claim provider_reported("medium"); it reports unverified("high").
    assert_eq!(
        eff.effort,
        EffectiveSetting::unverified(Some("high".to_owned()))
    );
    assert_eq!(
        eff.output_schema,
        EffectiveSetting::dolgorae_enforced(OutputSchemaReport {
            configured: false,
            native_enforcement: false,
        })
    );
    let bin = eff.driver_binary.value.expect("driver_binary value");
    assert_eq!(
        eff.driver_binary.evidence,
        SettingEvidence::DolgoraeEnforced
    );
    assert_eq!(
        bin.sha256.as_deref(),
        Some(sha256_file(&wrapper).expect("sha").as_str())
    );
    assert_eq!(bin.version.as_deref(), Some("codex-cli 0.172.0-fake"));
    assert!(!bin.qualified);

    session.close().await.expect("close");

    // Unconstrained session WITH mcp_servers emits only config.mcp_servers (no sandbox_workspace_write, no ephemeral).
    let mcp_log = tmp.path().join("wire-mcp.jsonl");
    let mcp_wrapper = make_wrapper(
        tmp.path(),
        "codex-log-mcp.sh",
        &[("FAKE_CODEX_LOG", mcp_log.to_str().unwrap())],
    );
    let mut mcp_spec = base_spec(
        tmp.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoApproveScoped,
    );
    mcp_spec.effort = None;
    mcp_spec.mcp_servers = vec![McpServerInjection {
        name: "dolgorae".to_owned(),
        command: PathBuf::from("dolgorae"),
        args: vec!["mcp".to_owned(), "--scoped".to_owned()],
        env: BTreeMap::from([("DOLGORAE_ACTOR_TOKEN".to_owned(), "tok-1".to_owned())]),
    }];
    let mcp_session = CodexDriver::with_binary(mcp_wrapper)
        .start_session(mcp_spec)
        .await
        .expect("unconstrained with mcp");
    // When spec.effort is None, thread/start default reasoningEffort ("medium") IS provider_reported.
    assert_eq!(
        mcp_session.effective_settings().effort,
        EffectiveSetting::provider_reported("medium".to_owned())
    );
    let mcp_params = read_logged_thread_start(&mcp_log);
    assert_eq!(
        mcp_params,
        json!({
            "cwd": tmp.path().to_string_lossy(),
            "sandbox": "workspace-write",
            "approvalPolicy": "on-request",
            "model": "gpt-5",
            "developerInstructions": "Be concise.",
            "config": {
                "mcp_servers": {
                    "dolgorae": {
                        "command": "dolgorae",
                        "args": ["mcp", "--scoped"],
                        "env": { "DOLGORAE_ACTOR_TOKEN": "tok-1" }
                    }
                }
            }
        })
    );
    mcp_session.close().await.expect("close mcp");
}

#[tokio::test]
async fn constrained_session_sets_tempdir_exclusions_network_ephemeral_and_handles_required_vs_optional()
 {
    let tmp = TempDir::new("constrained");
    let log_file = tmp.path().join("wire.jsonl");
    let wrapper = make_wrapper(
        tmp.path(),
        "codex-constrained.sh",
        &[("FAKE_CODEX_LOG", log_file.to_str().unwrap())],
    );
    let driver = CodexDriver::with_binary(wrapper);

    // 1. Supported required constraints succeed and are reported with provider_reported evidence.
    let mut spec = base_spec(
        tmp.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    spec.output_schema = Some(json!({"type": "object"}));
    spec.constraints = SessionConstraints {
        write_scope: Some(Constraint::required(WriteScope::WorkspaceOnly)),
        read_scope: Some(Constraint::optional(ReadScope::WorkspaceOnly)),
        network_access: Some(Constraint::required(false)),
        non_persistent_history: Some(Constraint::required(true)),
    };
    let session = driver.start_session(spec).await.expect("constrained start");
    let params = read_logged_thread_start(&log_file);
    assert_eq!(params["ephemeral"], json!(true));
    assert_eq!(
        params["config"]["sandbox_workspace_write"],
        json!({
            "writable_roots": [],
            "exclude_slash_tmp": true,
            "exclude_tmpdir_env_var": true,
            "network_access": false
        })
    );
    assert_eq!(session.session_capabilities().resume, Some(false));

    let eff = session.effective_settings();
    assert_eq!(
        eff.write_scope,
        EffectiveSetting::provider_reported(WriteScope::WorkspaceOnly)
    );
    assert_eq!(eff.read_scope, EffectiveSetting::unverified_null());
    assert_eq!(
        eff.network_access,
        EffectiveSetting::provider_reported(false)
    );
    assert_eq!(
        eff.non_persistent_history,
        EffectiveSetting::provider_reported(true)
    );
    assert_eq!(
        eff.output_schema,
        EffectiveSetting::provider_reported(OutputSchemaReport {
            configured: true,
            native_enforcement: true,
        })
    );
    session.close().await.expect("close");

    // 2. Unenforceable required read_scope fails creation before returning.
    let mut req_read = base_spec(tmp.path(), AccessMode::ReadOnly, ApprovalPolicy::AutoDeny);
    req_read.constraints.read_scope = Some(Constraint::required(ReadScope::WorkspaceOnly));
    let err = driver
        .start_session(req_read)
        .await
        .err()
        .expect("required read_scope must fail on codex");
    assert!(matches!(err, DriverError::Unsupported(_)));

    // 3. non_persistent_history: { value: false, required: true } succeeds on thread/start AND thread/resume.
    let mut non_eph = base_spec(
        tmp.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    non_eph.constraints = SessionConstraints {
        write_scope: Some(Constraint::required(WriteScope::WorkspaceOnly)),
        read_scope: None,
        network_access: Some(Constraint::required(false)),
        non_persistent_history: Some(Constraint::required(false)),
    };
    let s_persist = driver
        .start_session(non_eph.clone())
        .await
        .expect("non-ephemeral");
    let persist_prov_id = s_persist.provider_session_id().to_owned();
    assert_eq!(
        s_persist.effective_settings().non_persistent_history,
        EffectiveSetting::provider_reported(false)
    );
    assert_eq!(s_persist.session_capabilities().resume, Some(true));
    s_persist.close().await.expect("close");

    let resume_log = tmp.path().join("wire-resume.jsonl");
    let resume_wrapper = make_wrapper(
        tmp.path(),
        "codex-resume-log.sh",
        &[("FAKE_CODEX_LOG", resume_log.to_str().unwrap())],
    );
    let s_resumed = CodexDriver::with_binary(resume_wrapper)
        .resume_session(ResumeSpec {
            provider_session_id: persist_prov_id,
            workspace: non_eph.workspace.clone(),
            model: non_eph.model.clone(),
            effort: non_eph.effort.clone(),
            access: non_eph.access,
            approval_policy: non_eph.approval_policy,
            role_instructions: non_eph.role_instructions.clone(),
            output_schema: non_eph.output_schema.clone(),
            mcp_servers: non_eph.mcp_servers.clone(),
            env: non_eph.env.clone(),
            constraints: non_eph.constraints.clone(),
        })
        .await
        .expect("resuming persistent constrained session must succeed");
    // Verify account/read preceded thread/resume on the wire.
    let resume_methods: Vec<String> = fs::read_to_string(&resume_log)
        .expect("read resume log")
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter(|v| v["dir"] == "in")
        .filter_map(|v| v["msg"]["method"].as_str().map(str::to_owned))
        .collect();
    let acct_pos = resume_methods
        .iter()
        .position(|m| m == "account/read")
        .expect("account/read called during resume");
    let res_pos = resume_methods
        .iter()
        .position(|m| m == "thread/resume")
        .expect("thread/resume called during resume");
    assert!(
        acct_pos < res_pos,
        "account/read must precede thread/resume"
    );
    let eff_resumed = s_resumed.effective_settings();
    assert_eq!(
        eff_resumed.non_persistent_history,
        EffectiveSetting::provider_reported(false)
    );
    assert_eq!(
        eff_resumed.write_scope,
        EffectiveSetting::provider_reported(WriteScope::WorkspaceOnly)
    );
    assert_eq!(
        eff_resumed.network_access,
        EffectiveSetting::provider_reported(false)
    );
    assert_eq!(s_resumed.session_capabilities().resume, Some(true));
    s_resumed.close().await.expect("close resumed");

    // 3b. Missing thread.ephemeral in response stays honest unverified_null: required fails, optional proceeds.
    let omit_eph_wrapper = make_wrapper(
        tmp.path(),
        "codex-omit-eph.sh",
        &[("FAKE_CODEX_OMIT_EPHEMERAL", "1")],
    );
    let omit_eph_driver = CodexDriver::with_binary(omit_eph_wrapper);
    let mut req_eph = base_spec(tmp.path(), AccessMode::ReadOnly, ApprovalPolicy::AutoDeny);
    req_eph.constraints.non_persistent_history = Some(Constraint::required(true));
    assert!(matches!(
        omit_eph_driver.start_session(req_eph).await.err(),
        Some(DriverError::Unsupported(_))
    ));
    let mut opt_eph = base_spec(tmp.path(), AccessMode::ReadOnly, ApprovalPolicy::AutoDeny);
    opt_eph.constraints.non_persistent_history = Some(Constraint::optional(true));
    let s_opt_eph = omit_eph_driver
        .start_session(opt_eph)
        .await
        .expect("optional missing ephemeral proceeds");
    assert_eq!(
        s_opt_eph.effective_settings().non_persistent_history,
        EffectiveSetting::unverified_null()
    );
    s_opt_eph.close().await.expect("close opt_eph");

    // 3c. writableRoots validation: [cwd] succeeds; sibling-prefix <cwd>x, outside root, and omitted writableRoots all fail closed.
    let cwd_root_wrapper = make_wrapper(
        tmp.path(),
        "codex-cwd-root.sh",
        &[("FAKE_CODEX_WRITABLE_ROOTS_CWD", "1")],
    );
    let mut cwd_root_req = base_spec(
        tmp.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    cwd_root_req.constraints.write_scope = Some(Constraint::required(WriteScope::WorkspaceOnly));
    let s_cwd_root = CodexDriver::with_binary(cwd_root_wrapper)
        .start_session(cwd_root_req)
        .await
        .expect("writableRoots == [cwd] must satisfy workspace_only");
    assert_eq!(
        s_cwd_root.effective_settings().write_scope,
        EffectiveSetting::provider_reported(WriteScope::WorkspaceOnly)
    );
    s_cwd_root.close().await.expect("close cwd_root");

    let sibling_prefix = format!("{}x", tmp.path().to_string_lossy());
    for (label, env_pair) in [
        (
            "codex-extra-root.sh",
            ("FAKE_CODEX_EXTRA_WRITABLE_ROOT", "/tmp/outside-extra-root"),
        ),
        (
            "codex-sibling-root.sh",
            ("FAKE_CODEX_EXTRA_WRITABLE_ROOT", sibling_prefix.as_str()),
        ),
        (
            "codex-omit-roots.sh",
            ("FAKE_CODEX_OMIT_WRITABLE_ROOTS", "1"),
        ),
    ] {
        let w = make_wrapper(tmp.path(), label, &[env_pair]);
        let mut r = base_spec(
            tmp.path(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::AutoDeny,
        );
        r.constraints.write_scope = Some(Constraint::required(WriteScope::WorkspaceOnly));
        assert!(
            matches!(
                CodexDriver::with_binary(w).start_session(r).await.err(),
                Some(DriverError::Unsupported(_))
            ),
            "{label} must fail closed for required workspace_only"
        );
    }
    assert!(matches!(
        omit_eph_driver
            .resume_session(ResumeSpec {
                provider_session_id: "thread-missing-eph".to_owned(),
                workspace: non_eph.workspace,
                model: non_eph.model,
                effort: non_eph.effort,
                access: non_eph.access,
                approval_policy: non_eph.approval_policy,
                role_instructions: non_eph.role_instructions,
                output_schema: non_eph.output_schema,
                mcp_servers: non_eph.mcp_servers,
                env: non_eph.env,
                constraints: SessionConstraints {
                    non_persistent_history: Some(Constraint::required(false)),
                    ..SessionConstraints::default()
                },
            })
            .await
            .err(),
        Some(DriverError::Unsupported(_))
    ));

    // 4. Provider ignores sandbox config: required fails, optional preserves observed conflicting value with unverified evidence.
    let ignore_wrapper = make_wrapper(
        tmp.path(),
        "codex-ignore-sb.sh",
        &[("FAKE_CODEX_IGNORE_SANDBOX_CONFIG", "1")],
    );
    let ignore_driver = CodexDriver::with_binary(ignore_wrapper);

    let mut req_ws = base_spec(
        tmp.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    req_ws.constraints.write_scope = Some(Constraint::required(WriteScope::WorkspaceOnly));
    assert!(matches!(
        ignore_driver.start_session(req_ws).await.err(),
        Some(DriverError::Unsupported(_))
    ));

    let mut opt_mismatch = base_spec(
        tmp.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    opt_mismatch.constraints.write_scope = Some(Constraint::optional(WriteScope::WorkspaceOnly));
    opt_mismatch.constraints.network_access = Some(Constraint::optional(false));
    let s_opt = ignore_driver
        .start_session(opt_mismatch)
        .await
        .expect("optional mismatch proceeds");
    let eff_opt = s_opt.effective_settings();
    assert_eq!(eff_opt.write_scope, EffectiveSetting::unverified_null());
    // Provider reported networkAccess: true while caller asked false (optional): preserve observed `true` with unverified evidence.
    assert_eq!(
        eff_opt.network_access,
        EffectiveSetting::unverified(Some(true))
    );
    s_opt.close().await.expect("close");
}

#[tokio::test]
async fn account_read_auth_modes_reject_usage_billed_and_handle_login_required_and_fallback() {
    let tmp = TempDir::new("auth-modes");

    // 1. usage_billed (`apiKey`) fails creation before returning with classified Auth error.
    let api_key_wrapper = make_wrapper(
        tmp.path(),
        "codex-apikey.sh",
        &[("FAKE_CODEX_AUTH_MODE", "apiKey")],
    );
    let err = CodexDriver::with_binary(api_key_wrapper)
        .start_session(base_spec(
            tmp.path(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .err()
        .expect("usage_billed must fail creation");
    assert_eq!(err.kind(), DriverErrorKind::Auth);
    assert_eq!(err.native_code(), Some("apiKey"));

    // 2. login_required reports login_required with provider_reported evidence.
    let login_wrapper = make_wrapper(
        tmp.path(),
        "codex-login.sh",
        &[("FAKE_CODEX_AUTH_MODE", "login_required")],
    );
    let s_login = CodexDriver::with_binary(login_wrapper)
        .start_session(base_spec(
            tmp.path(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .expect("login_required start");
    assert_eq!(
        s_login.effective_settings().auth_mode,
        EffectiveAuthMode::provider_reported(AuthMode::LoginRequired)
    );
    s_login.close().await.expect("close");

    // 3. -32601 unsupported method falls back to unknown/unverified (never null).
    let unsup_wrapper = make_wrapper(
        tmp.path(),
        "codex-unsup-acct.sh",
        &[("FAKE_CODEX_AUTH_MODE", "unsupported")],
    );
    let s_unsup = CodexDriver::with_binary(unsup_wrapper)
        .start_session(base_spec(
            tmp.path(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .expect("unsupported account/read falls back");
    assert_eq!(
        s_unsup.effective_settings().auth_mode,
        EffectiveAuthMode::unknown()
    );
    s_unsup.close().await.expect("close");

    // 4. Non--32601 account/read RPC error (e.g. -32000) fails closed instead of falling back.
    let err_wrapper = make_wrapper(
        tmp.path(),
        "codex-acct-err.sh",
        &[("FAKE_CODEX_AUTH_MODE", "rpc_error")],
    );
    let rpc_err = CodexDriver::with_binary(err_wrapper)
        .start_session(base_spec(
            tmp.path(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .err()
        .expect("non--32601 account/read error must fail closed");
    assert_eq!(rpc_err.native_code(), Some("-32000"));
}
