use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use dolgorae_driver_runtime::sha256_file;
use dolgorae_spi::{
    AccessMode, AgentDriver, ApprovalPolicy, AuthMode, ConfigIsolationGroup1,
    ConfigIsolationReport, Constraint, DriverError, DriverErrorKind, EffectiveAuthMode,
    EffectiveSetting, McpServerInjection, NativeToolGroup, OutputSchemaReport, ReadScope,
    ResumeSpec, SessionConstraints, SessionSpec, SettingEvidence, ToolSurfaceConstraint,
    ToolSurfaceEnforcer, ToolSurfaceForm, WriteScope,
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
    assert!(
        !start_methods
            .iter()
            .any(|m| m == "mcpServerStatus/list" || m == "skills/list"),
        "unconstrained start must not call mcpServerStatus/list or skills/list: {start_methods:?}"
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
    assert_eq!(eff.tool_surface, EffectiveSetting::unverified_null());
    assert_eq!(eff.web_search, EffectiveSetting::unverified_null());
    assert_eq!(eff.config_isolation, ConfigIsolationReport::default());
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

    let prov_id = session.provider_session_id().to_owned();
    session.close().await.expect("close");

    // Unconstrained thread/resume MUST emit the exact legacy key set (no config, no ephemeral,
    // no mcpServerStatus/list, no skills/list).
    let resume_log = tmp.path().join("wire-resume.jsonl");
    let resume_wrapper = make_wrapper(
        tmp.path(),
        "codex-log-resume.sh",
        &[("FAKE_CODEX_LOG", resume_log.to_str().unwrap())],
    );
    let res_spec = base_spec(
        tmp.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoApproveScoped,
    );
    let res_session = CodexDriver::with_binary(resume_wrapper)
        .resume_session(ResumeSpec {
            provider_session_id: prov_id.clone(),
            workspace: res_spec.workspace,
            role_instructions: res_spec.role_instructions,
            model: res_spec.model,
            effort: res_spec.effort,
            access: res_spec.access,
            approval_policy: res_spec.approval_policy,
            output_schema: res_spec.output_schema,
            mcp_servers: res_spec.mcp_servers,
            env: res_spec.env,
            constraints: res_spec.constraints,
        })
        .await
        .expect("unconstrained resume");
    let res_methods = read_logged_methods(&resume_log);
    assert!(
        !res_methods
            .iter()
            .any(|m| m == "mcpServerStatus/list" || m == "skills/list"),
        "unconstrained resume must not call mcpServerStatus/list or skills/list: {res_methods:?}"
    );
    let res_acct_pos = res_methods
        .iter()
        .position(|m| m == "account/read")
        .expect("account/read called during resume");
    let res_pos = res_methods
        .iter()
        .position(|m| m == "thread/resume")
        .expect("thread/resume called during resume");
    assert!(
        res_acct_pos < res_pos,
        "account/read must precede thread/resume"
    );
    assert_eq!(
        read_logged_method_params(&resume_log, "thread/resume"),
        json!({
            "threadId": prov_id,
            "cwd": tmp.path().to_string_lossy(),
            "sandbox": "workspace-write",
            "approvalPolicy": "on-request",
            "model": "gpt-5",
            "developerInstructions": "Be concise.",
        })
    );
    res_session.close().await.expect("close resume");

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
        ..SessionConstraints::default()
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
    assert_eq!(eff.tool_surface, EffectiveSetting::unverified_null());
    assert_eq!(eff.web_search, EffectiveSetting::unverified_null());
    assert_eq!(eff.config_isolation, ConfigIsolationReport::default());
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
        ..SessionConstraints::default()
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

    // 1. usage_billed (`apiKey`) fails creation before thread/start is ever called.
    let api_key_log = tmp.path().join("apikey.jsonl");
    let api_key_wrapper = make_wrapper(
        tmp.path(),
        "codex-apikey.sh",
        &[
            ("FAKE_CODEX_AUTH_MODE", "apiKey"),
            ("FAKE_CODEX_LOG", api_key_log.to_str().unwrap()),
        ],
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
    let api_key_methods: Vec<String> = fs::read_to_string(&api_key_log)
        .expect("read apikey log")
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter(|v| v["dir"] == "in")
        .filter_map(|v| v["msg"]["method"].as_str().map(str::to_owned))
        .collect();
    assert!(
        api_key_methods.iter().any(|m| m == "account/read"),
        "account/read must be called before apiKey rejection: {api_key_methods:?}"
    );
    assert!(
        !api_key_methods.iter().any(|m| m == "thread/start"),
        "thread/start must never be called after apiKey rejection: {api_key_methods:?}"
    );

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

    // 4. Non--32601 account/read RPC error (e.g. -32000) fails closed without calling thread/start.
    let err_log = tmp.path().join("rpc-err.jsonl");
    let err_wrapper = make_wrapper(
        tmp.path(),
        "codex-acct-err.sh",
        &[
            ("FAKE_CODEX_AUTH_MODE", "rpc_error"),
            ("FAKE_CODEX_LOG", err_log.to_str().unwrap()),
        ],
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
    let err_methods: Vec<String> = fs::read_to_string(&err_log)
        .expect("read rpc_error log")
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter(|v| v["dir"] == "in")
        .filter_map(|v| v["msg"]["method"].as_str().map(str::to_owned))
        .collect();
    assert!(
        err_methods.iter().any(|m| m == "account/read"),
        "account/read must be called before RPC error rejection: {err_methods:?}"
    );
    assert!(
        !err_methods.iter().any(|m| m == "thread/start"),
        "thread/start must never be called after account/read RPC error: {err_methods:?}"
    );

    // 5. Missing account payload (`unknown`) and unrecognized account.type both fall back to AuthMode::Unknown.
    for mode in ["unknown", "unrecognized"] {
        let w = make_wrapper(
            tmp.path(),
            &format!("codex-auth-{mode}.sh"),
            &[("FAKE_CODEX_AUTH_MODE", mode)],
        );
        let s = CodexDriver::with_binary(w)
            .start_session(base_spec(
                tmp.path(),
                AccessMode::ReadOnly,
                ApprovalPolicy::AutoDeny,
            ))
            .await
            .expect("unknown/unrecognized account.type falls back cleanly");
        assert_eq!(
            s.effective_settings().auth_mode,
            EffectiveAuthMode::unknown(),
            "mode={mode} must report AuthMode::Unknown"
        );
        s.close().await.expect("close");
    }
}

fn read_logged_methods(log_path: &Path) -> Vec<String> {
    fs::read_to_string(log_path)
        .expect("read log")
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter(|v| v["dir"] == "in")
        .filter_map(|v| v["msg"]["method"].as_str().map(str::to_owned))
        .collect()
}

fn read_logged_method_params(log_path: &Path, method: &str) -> Value {
    fs::read_to_string(log_path)
        .expect("read log")
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .find(|v| v["dir"] == "in" && v["msg"]["method"] == method)
        .unwrap_or_else(|| panic!("{method} frame logged"))["msg"]["params"]
        .clone()
}

#[tokio::test]
async fn task125_config_isolation_groups_and_fail_closed_pagination() {
    let tmp = TempDir::new("t125-iso");

    // 1. config_isolation: { value: true, required: true } enforces Group 1, reports partial Group 2
    //    (AGENTS.md + skills), disables all ambient user MCP servers (even if tool_surface allows one),
    //    and succeeds on both thread/start and thread/resume.
    let log_iso = tmp.path().join("iso.jsonl");
    let iso_wrapper = make_wrapper(
        tmp.path(),
        "codex-iso.sh",
        &[
            ("FAKE_CODEX_LOG", log_iso.to_str().unwrap()),
            ("FAKE_CODEX_USER_MCPS", "user_a,user_b"),
            ("FAKE_CODEX_SKILLS", "skill_one,skill_two"),
            ("FAKE_CODEX_DISABLED_PLUGINS", "plug-x"),
        ],
    );
    let mut spec = base_spec(
        tmp.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    spec.constraints = SessionConstraints {
        write_scope: Some(Constraint::required(WriteScope::WorkspaceOnly)),
        network_access: Some(Constraint::required(false)),
        tool_surface: Some(Constraint::required(ToolSurfaceConstraint {
            native_tools: NativeToolGroup::WorkspaceFiles,
            // Even when tool_surface allows `user_a`, Group 1 config_isolation disables ALL ambient user MCPs.
            allowed_mcp_servers: vec!["user_a".into()],
        })),
        config_isolation: Some(Constraint::required(true)),
        ..SessionConstraints::default()
    };
    let s = CodexDriver::with_binary(iso_wrapper)
        .start_session(spec.clone())
        .await
        .expect("Group 1 enforced with partial Group 2 must succeed");
    let params = read_logged_thread_start(&log_iso);
    assert_eq!(
        params["config"]["features"],
        json!({
            "shell_tool": false,
            "unified_exec": false,
            "shell_snapshot": false,
            "hooks": false,
            "plugins": false,
            "apps": false,
            "memories": false
        })
    );
    assert_eq!(params["config"]["agents"], json!({ "enabled": false }));
    assert_eq!(
        params["config"]["apps"],
        json!({ "_default": { "enabled": false } })
    );
    assert_eq!(params["config"]["web_search"], json!("disabled"));
    assert_eq!(
        params["config"]["mcp_servers"],
        json!({
            "user_a": { "enabled": false },
            "user_b": { "enabled": false }
        })
    );
    let eff = s.effective_settings();
    assert_eq!(
        eff.config_isolation.group_1,
        EffectiveSetting::dolgorae_enforced(ConfigIsolationGroup1 {
            isolated: true,
            hooks_removed: true,
            plugins_removed: true,
            user_mcp_servers_removed: true,
            disabled_plugin_ids: vec!["plug-x".into()],
            disabled_user_mcp_servers: vec!["user_a".into(), "user_b".into()],
        })
    );
    assert_eq!(
        eff.config_isolation.group_2.evidence,
        SettingEvidence::ProviderReported
    );
    let g2 = eff.config_isolation.group_2.value.as_ref().expect("g2");
    assert!(!g2.isolated && !g2.instructions_removed && g2.memory_removed && !g2.skills_removed);
    assert_eq!(
        g2.loaded_instruction_sources,
        vec!["/home/fake/.codex/AGENTS.md".to_owned()]
    );
    assert_eq!(
        g2.remaining_skills,
        vec!["skill_one".to_owned(), "skill_two".to_owned()]
    );
    assert_eq!(eff.web_search, EffectiveSetting::dolgorae_enforced(false));
    let ts_val = eff.tool_surface.value.as_ref().expect("tool_surface");
    assert_eq!(eff.tool_surface.evidence, SettingEvidence::DolgoraeEnforced);
    assert_eq!(ts_val.form, ToolSurfaceForm::Contained);
    assert_eq!(ts_val.enforcer, ToolSurfaceEnforcer::Provider);
    assert!(ts_val.allowed_mcp_servers.is_empty());
    assert_eq!(
        ts_val.remaining_native_tools,
        vec!["apply_patch".to_owned(), "functions.exec".to_owned()]
    );
    let prov_id = s.provider_session_id().to_owned();
    s.close().await.expect("close");

    // Resume carries identical per-thread config overrides.
    let log_res = tmp.path().join("iso-resume.jsonl");
    let res_wrapper = make_wrapper(
        tmp.path(),
        "codex-iso-res.sh",
        &[
            ("FAKE_CODEX_LOG", log_res.to_str().unwrap()),
            ("FAKE_CODEX_USER_MCPS", "user_a"),
        ],
    );
    let s_res = CodexDriver::with_binary(res_wrapper)
        .resume_session(ResumeSpec {
            provider_session_id: prov_id,
            workspace: spec.workspace,
            role_instructions: spec.role_instructions,
            model: spec.model,
            effort: spec.effort,
            access: spec.access,
            approval_policy: spec.approval_policy,
            output_schema: spec.output_schema,
            mcp_servers: spec.mcp_servers,
            env: spec.env,
            constraints: spec.constraints,
        })
        .await
        .expect("resume with isolation");
    let res_params = read_logged_method_params(&log_res, "thread/resume");
    assert_eq!(
        res_params["config"]["features"],
        json!({
            "shell_tool": false,
            "unified_exec": false,
            "shell_snapshot": false,
            "hooks": false,
            "plugins": false,
            "apps": false,
            "memories": false
        })
    );
    assert_eq!(res_params["config"]["agents"], json!({ "enabled": false }));
    assert_eq!(
        res_params["config"]["apps"],
        json!({ "_default": { "enabled": false } })
    );
    assert_eq!(res_params["config"]["web_search"], json!("disabled"));
    assert_eq!(
        res_params["config"]["mcp_servers"],
        json!({ "user_a": { "enabled": false } })
    );
    s_res.close().await.expect("close res");

    // 2. config_isolation: { value: false, required: true } sends NO isolation overrides and skips skills/list.
    let log_no_iso = tmp.path().join("no-iso.jsonl");
    let no_iso_wrapper = make_wrapper(
        tmp.path(),
        "codex-no-iso.sh",
        &[("FAKE_CODEX_LOG", log_no_iso.to_str().unwrap())],
    );
    let mut no_iso = base_spec(tmp.path(), AccessMode::ReadOnly, ApprovalPolicy::AutoDeny);
    no_iso.constraints.config_isolation = Some(Constraint::required(false));
    let s_no_iso = CodexDriver::with_binary(no_iso_wrapper)
        .start_session(no_iso)
        .await
        .expect("config_isolation=false succeeds");
    let no_iso_methods = read_logged_methods(&log_no_iso);
    assert!(
        !no_iso_methods
            .iter()
            .any(|m| m == "skills/list" || m == "mcpServerStatus/list")
    );
    let no_iso_params = read_logged_thread_start(&log_no_iso);
    assert!(no_iso_params.get("config").is_none());
    assert_eq!(
        s_no_iso.effective_settings().config_isolation.group_1,
        EffectiveSetting::dolgorae_enforced(ConfigIsolationGroup1 {
            isolated: false,
            ..ConfigIsolationGroup1::default()
        })
    );
    s_no_iso.close().await.expect("close no_iso");

    // 3. Fail-closed Group 1 when mcpServerStatus/list returns -32601, another RPC error (-32000),
    //    or exceeds the 16-page cap (truncated).
    for (label, env_key, expect_partial_disable) in [
        (
            "codex-mcp-unsup.sh",
            "FAKE_CODEX_MCP_STATUS_UNSUPPORTED",
            false,
        ),
        (
            "codex-mcp-rpc-err.sh",
            "FAKE_CODEX_MCP_STATUS_RPC_ERROR",
            false,
        ),
        (
            "codex-mcp-trunc.sh",
            "FAKE_CODEX_MCP_STATUS_INFINITE_PAGES",
            true,
        ),
    ] {
        let log_path = tmp.path().join(format!("{label}.jsonl"));
        let w = make_wrapper(
            tmp.path(),
            label,
            &[
                (env_key, "1"),
                ("FAKE_CODEX_LOG", log_path.to_str().unwrap()),
            ],
        );
        let drv = CodexDriver::with_binary(w);
        let mut req = base_spec(tmp.path(), AccessMode::ReadOnly, ApprovalPolicy::AutoDeny);
        req.constraints.config_isolation = Some(Constraint::required(true));
        assert!(
            matches!(
                drv.start_session(req).await.err(),
                Some(DriverError::Unsupported(_))
            ),
            "{label} required config_isolation must fail closed"
        );
        let _ = fs::remove_file(&log_path);
        let mut opt = base_spec(tmp.path(), AccessMode::ReadOnly, ApprovalPolicy::AutoDeny);
        opt.constraints.config_isolation = Some(Constraint::optional(true));
        let s_opt = drv.start_session(opt).await.expect("optional proceeds");
        let g1_eff = s_opt.effective_settings().config_isolation.group_1;
        assert_eq!(g1_eff.evidence, SettingEvidence::Unverified);
        let g1_val = g1_eff.value.expect("g1");
        assert!(!g1_val.user_mcp_servers_removed);
        if expect_partial_disable {
            let page_calls = read_logged_methods(&log_path)
                .iter()
                .filter(|m| m.as_str() == "mcpServerStatus/list")
                .count();
            assert_eq!(
                page_calls, 16,
                "infinite pagination must stop after exactly 16 mcpServerStatus/list calls"
            );
            assert!(
                g1_val.disabled_user_mcp_servers.len() == 16
                    && g1_val
                        .disabled_user_mcp_servers
                        .contains(&"paged_srv_0".to_owned()),
                "truncated discovery must still disable pages 1-16 ambient MCPs: {:?}",
                g1_val.disabled_user_mcp_servers
            );
            let logged = read_logged_thread_start(&log_path);
            assert_eq!(
                logged["config"]["mcp_servers"]["paged_srv_0"],
                json!({ "enabled": false })
            );
        }
        s_opt.close().await.expect("close");
    }

    // 4. Group 2 evidence downgrades to unverified when EITHER skills/list fails OR instructionSources is omitted.
    for (label, env_key) in [
        ("codex-no-skills.sh", "FAKE_CODEX_SKILLS_UNSUPPORTED"),
        ("codex-no-inst.sh", "FAKE_CODEX_OMIT_INSTRUCTION_SOURCES"),
    ] {
        let w = make_wrapper(tmp.path(), label, &[(env_key, "1")]);
        let mut req = base_spec(tmp.path(), AccessMode::ReadOnly, ApprovalPolicy::AutoDeny);
        req.constraints.config_isolation = Some(Constraint::required(true));
        let s_g2 = CodexDriver::with_binary(w)
            .start_session(req)
            .await
            .expect("Group 1 still enforced; Group 2 partial/unverified must not fail creation");
        assert_eq!(
            s_g2.effective_settings().config_isolation.group_1.evidence,
            SettingEvidence::DolgoraeEnforced
        );
        assert_eq!(
            s_g2.effective_settings().config_isolation.group_2.evidence,
            SettingEvidence::Unverified
        );
        s_g2.close().await.expect("close");
    }
}

#[tokio::test]
async fn task125_tool_surface_modes_functions_exec_boundary_and_web_search_decoupling() {
    let tmp = TempDir::new("t125-ts");

    // 1. native_tools: none under ReadOnly succeeds; under WorkspaceWrite fails required (apply_patch can write).
    let base_w = make_wrapper(tmp.path(), "codex-ts.sh", &[]);
    let drv = CodexDriver::with_binary(base_w);
    let mut none_ro = base_spec(tmp.path(), AccessMode::ReadOnly, ApprovalPolicy::AutoDeny);
    none_ro.constraints.tool_surface = Some(Constraint::required(ToolSurfaceConstraint {
        native_tools: NativeToolGroup::None,
        allowed_mcp_servers: vec![],
    }));
    let s_ro = drv
        .start_session(none_ro)
        .await
        .expect("none + read_only succeeds");
    assert_eq!(
        s_ro.effective_settings().tool_surface.evidence,
        SettingEvidence::DolgoraeEnforced
    );
    s_ro.close().await.expect("close");

    let mut none_ww = base_spec(
        tmp.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    none_ww.constraints.tool_surface = Some(Constraint::required(ToolSurfaceConstraint {
        native_tools: NativeToolGroup::None,
        allowed_mcp_servers: vec![],
    }));
    assert!(matches!(
        drv.start_session(none_ww).await.err(),
        Some(DriverError::Unsupported(_))
    ));

    // 2a. Internal Dolgorae mailbox MCP ("dolgorae") is governed by delegation policy, not tool_surface:
    //     restricted or full tool_surface with allowed_mcp_servers: [] succeeds with DolgoraeEnforced
    //     and omits "dolgorae" from effective tool_surface.allowed_mcp_servers.
    for native_tools in [NativeToolGroup::WorkspaceFiles, NativeToolGroup::Full] {
        let mut with_internal = base_spec(
            tmp.path(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::AutoDeny,
        );
        with_internal.mcp_servers.push(McpServerInjection {
            name: "dolgorae".into(),
            command: PathBuf::from("dolgorae"),
            args: vec![],
            env: BTreeMap::new(),
        });
        with_internal.constraints.tool_surface =
            Some(Constraint::required(ToolSurfaceConstraint {
                native_tools,
                allowed_mcp_servers: vec![],
            }));
        let s_int = drv
            .start_session(with_internal)
            .await
            .expect("internal dolgorae mailbox must not fail allowed_mcp_servers: []");
        let ts_int = s_int.effective_settings().tool_surface;
        assert_eq!(ts_int.evidence, SettingEvidence::DolgoraeEnforced);
        assert!(ts_int.value.expect("ts").allowed_mcp_servers.is_empty());
        s_int.close().await.expect("close");
    }

    // 2b. Caller-declared MCP server ("caller_mcp") in spec.mcp_servers: allowed -> DolgoraeEnforced
    //     (no unverified downgrade); omitted from allowed_mcp_servers -> required fails Unsupported.
    let mut with_caller = base_spec(
        tmp.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    with_caller.mcp_servers.push(McpServerInjection {
        name: "caller_mcp".into(),
        command: PathBuf::from("caller-mcp"),
        args: vec![],
        env: BTreeMap::new(),
    });
    with_caller.constraints.tool_surface = Some(Constraint::required(ToolSurfaceConstraint {
        native_tools: NativeToolGroup::WorkspaceFiles,
        allowed_mcp_servers: vec!["caller_mcp".into()],
    }));
    let s_caller = drv
        .start_session(with_caller.clone())
        .await
        .expect("caller_mcp in allowed_mcp_servers succeeds with DolgoraeEnforced");
    let ts_caller = s_caller.effective_settings().tool_surface;
    assert_eq!(ts_caller.evidence, SettingEvidence::DolgoraeEnforced);
    assert_eq!(
        ts_caller.value.expect("ts").allowed_mcp_servers,
        vec!["caller_mcp".to_owned()]
    );
    s_caller.close().await.expect("close");

    with_caller.constraints.tool_surface = Some(Constraint::required(ToolSurfaceConstraint {
        native_tools: NativeToolGroup::WorkspaceFiles,
        allowed_mcp_servers: vec![],
    }));
    assert!(matches!(
        drv.start_session(with_caller).await.err(),
        Some(DriverError::Unsupported(_))
    ));

    // 2c. tool_surface path fails closed on 16-page mcpServerStatus/list truncation (exact 16 calls).
    let ts_trunc_log = tmp.path().join("ts-trunc.jsonl");
    let ts_trunc_w = make_wrapper(
        tmp.path(),
        "codex-ts-trunc.sh",
        &[
            ("FAKE_CODEX_MCP_STATUS_INFINITE_PAGES", "1"),
            ("FAKE_CODEX_LOG", ts_trunc_log.to_str().unwrap()),
        ],
    );
    let ts_trunc_drv = CodexDriver::with_binary(ts_trunc_w);
    let mut ts_trunc_req = base_spec(
        tmp.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    ts_trunc_req.constraints.tool_surface = Some(Constraint::required(ToolSurfaceConstraint {
        native_tools: NativeToolGroup::WorkspaceFiles,
        allowed_mcp_servers: vec![],
    }));
    assert!(matches!(
        ts_trunc_drv.start_session(ts_trunc_req).await.err(),
        Some(DriverError::Unsupported(_))
    ));
    let _ = fs::remove_file(&ts_trunc_log);
    let mut ts_trunc_opt = base_spec(
        tmp.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    ts_trunc_opt.constraints.tool_surface = Some(Constraint::optional(ToolSurfaceConstraint {
        native_tools: NativeToolGroup::WorkspaceFiles,
        allowed_mcp_servers: vec![],
    }));
    let s_ts_trunc = ts_trunc_drv
        .start_session(ts_trunc_opt)
        .await
        .expect("optional tool_surface truncation proceeds");
    assert_eq!(
        s_ts_trunc.effective_settings().tool_surface.evidence,
        SettingEvidence::Unverified
    );
    assert_eq!(
        read_logged_methods(&ts_trunc_log)
            .iter()
            .filter(|m| m.as_str() == "mcpServerStatus/list")
            .count(),
        16
    );
    s_ts_trunc.close().await.expect("close");

    // 3. native_tools: full keeps shell/sub_agents/web_search enabled (form: Unrestricted) while disabling unallowed ambient MCP.
    let full_log = tmp.path().join("full.jsonl");
    let full_w = make_wrapper(
        tmp.path(),
        "codex-full.sh",
        &[
            ("FAKE_CODEX_LOG", full_log.to_str().unwrap()),
            ("FAKE_CODEX_USER_MCPS", "keep_me,drop_me"),
        ],
    );
    let mut full_spec = base_spec(
        tmp.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    full_spec.constraints.tool_surface = Some(Constraint::required(ToolSurfaceConstraint {
        native_tools: NativeToolGroup::Full,
        allowed_mcp_servers: vec!["keep_me".into()],
    }));
    let s_full = CodexDriver::with_binary(full_w)
        .start_session(full_spec)
        .await
        .expect("full tool_surface succeeds");
    let full_params = read_logged_thread_start(&full_log);
    assert!(full_params["config"].get("features").is_none());
    assert!(full_params["config"].get("agents").is_none());
    assert!(full_params["config"].get("web_search").is_none());
    assert_eq!(
        full_params["config"]["mcp_servers"],
        json!({ "drop_me": { "enabled": false } })
    );
    let full_ts = s_full
        .effective_settings()
        .tool_surface
        .value
        .expect("full report");
    assert_eq!(full_ts.form, ToolSurfaceForm::Unrestricted);
    assert_eq!(full_ts.allowed_mcp_servers, vec!["keep_me".to_owned()]);
    assert!(full_ts.remaining_native_tools.contains(&"shell".to_owned()));
    assert!(
        full_ts
            .remaining_native_tools
            .contains(&"web_search".to_owned())
    );
    s_full.close().await.expect("close");

    // 4. Explicit web_search: true sends web_search="live".
    let ws_live_log = tmp.path().join("ws-live.jsonl");
    let ws_live_w = make_wrapper(
        tmp.path(),
        "codex-ws-live.sh",
        &[("FAKE_CODEX_LOG", ws_live_log.to_str().unwrap())],
    );
    let mut ws_live = base_spec(
        tmp.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    ws_live.constraints.web_search = Some(Constraint::required(true));
    let s_live = CodexDriver::with_binary(ws_live_w)
        .start_session(ws_live)
        .await
        .expect("web_search=true succeeds");
    assert_eq!(
        read_logged_thread_start(&ws_live_log)["config"]["web_search"],
        json!("live")
    );
    assert_eq!(
        s_live.effective_settings().web_search,
        EffectiveSetting::dolgorae_enforced(true)
    );
    s_live.close().await.expect("close");

    // 5. Unremovable web_search 3-way decoupling against Codex fake.
    let unrem_w = make_wrapper(
        tmp.path(),
        "codex-unrem-ws.sh",
        &[("FAKE_CODEX_UNREMOVABLE_WEB_SEARCH", "1")],
    );
    let unrem_drv = CodexDriver::with_binary(unrem_w);

    // Path (c): web_search: { value: false, required: true } -> Unsupported.
    let mut req_c = base_spec(
        tmp.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    req_c.constraints.web_search = Some(Constraint::required(false));
    assert!(matches!(
        unrem_drv.start_session(req_c).await.err(),
        Some(DriverError::Unsupported(_))
    ));

    // Path (a): restricted tool_surface + web_search: None -> Unsupported when required.
    let mut req_a = base_spec(
        tmp.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    req_a.constraints.tool_surface = Some(Constraint::required(ToolSurfaceConstraint {
        native_tools: NativeToolGroup::WorkspaceFiles,
        allowed_mcp_servers: vec![],
    }));
    assert!(matches!(
        unrem_drv.start_session(req_a).await.err(),
        Some(DriverError::Unsupported(_))
    ));

    // Path (b): web_search: { value: false, required: false } decouples cleanly from tool_surface & network_access.
    let mut req_b = base_spec(
        tmp.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    req_b.constraints = SessionConstraints {
        network_access: Some(Constraint::required(false)),
        tool_surface: Some(Constraint::required(ToolSurfaceConstraint {
            native_tools: NativeToolGroup::WorkspaceFiles,
            allowed_mcp_servers: vec![],
        })),
        web_search: Some(Constraint::optional(false)),
        ..SessionConstraints::default()
    };
    let s_b = unrem_drv
        .start_session(req_b)
        .await
        .expect("decoupled web_search succeeds");
    let eff_b = s_b.effective_settings();
    assert_eq!(eff_b.web_search, EffectiveSetting::unverified(Some(true)));
    assert_eq!(
        eff_b.tool_surface.evidence,
        SettingEvidence::DolgoraeEnforced
    );
    assert_eq!(
        eff_b.network_access.evidence,
        SettingEvidence::ProviderReported
    );
    assert!(
        eff_b
            .tool_surface
            .value
            .expect("ts")
            .remaining_native_tools
            .contains(&"web_search".to_owned())
    );
    s_b.close().await.expect("close");
}
