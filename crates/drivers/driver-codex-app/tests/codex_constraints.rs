use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use dolgorae_driver_runtime::sha256_file;
use dolgorae_spi::test_support::TestTempDir;
use dolgorae_spi::{
    AccessMode, AgentDriver, ApprovalPolicy, AttachedMcpServer, AuthMode, ConfigIsolationGroup1,
    ConfigIsolationReport, Constraint, DeniedToolRequest, DriverError, DriverErrorKind,
    EffectiveAuthMode, EffectiveSetting, INTERNAL_MAILBOX_MCP_SERVER, InteractionAnswer,
    InteractionKind, McpAllowEnforcer, McpServerInjection, NativeToolGroup, NormalizedEvent,
    OutputSchemaReport, ReadScope, ResumeSpec, SessionConstraints, SessionSpec, SettingEvidence,
    ToolActivityOutcome, ToolActivityStatus, ToolSurfaceConstraint, ToolSurfaceEnforcer,
    ToolSurfaceForm, TurnInput, WriteScope,
};
use driver_codex_app::CodexDriver;
use serde_json::{Value, json};

fn fake_codex_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fake_codex.py")
}

struct TempDir(TestTempDir);
impl TempDir {
    fn new(label: &str) -> Self {
        Self(TestTempDir::new(label))
    }
    fn path(&self) -> &Path {
        self.0.path()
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
    assert_eq!(caps.qualified_versions, vec!["0.172.0".to_owned()]);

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
    assert_eq!(
        full_params["config"]["features"],
        json!({ "plugins": false, "apps": false })
    );
    assert_eq!(
        full_params["config"]["apps"],
        json!({ "_default": { "enabled": false } })
    );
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

#[tokio::test]
async fn task126_caller_mcp_attach_tool_counts_allow_rule_and_secret_redaction() {
    let tmp = TempDir::new("t126-mcp");
    let secret = "CODEX_MCP_SECRET_SENTINEL_7f3a9c";

    // 1. Caller-declared MCP servers with config_isolation + ambient collision + paged post-start attach check.
    let attach_log = tmp.path().join("attach.jsonl");
    let attach_w = make_wrapper(
        tmp.path(),
        "codex-t126-attach.sh",
        &[
            ("FAKE_CODEX_LOG", attach_log.to_str().unwrap()),
            ("FAKE_CODEX_USER_MCPS", "caller_mcp,ambient_other"),
            ("FAKE_CODEX_ATTACH_PAGED", "1"),
            (
                "FAKE_CODEX_ATTACH_TOOL_COUNTS",
                "caller_mcp=3,empty_tools_mcp=0",
            ),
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
        config_isolation: Some(Constraint::required(true)),
        tool_surface: Some(Constraint::required(ToolSurfaceConstraint {
            native_tools: NativeToolGroup::WorkspaceFiles,
            allowed_mcp_servers: vec!["caller_mcp".into(), "empty_tools_mcp".into()],
        })),
        ..SessionConstraints::default()
    };
    spec.mcp_servers = vec![
        McpServerInjection {
            name: "caller_mcp".into(),
            command: PathBuf::from("/usr/local/bin/caller-mcp"),
            args: vec!["--stdio".into()],
            env: BTreeMap::from([("API_TOKEN".into(), secret.into())]),
        },
        McpServerInjection {
            name: "empty_tools_mcp".into(),
            command: PathBuf::from("/usr/local/bin/empty-mcp"),
            args: vec![],
            env: BTreeMap::new(),
        },
    ];

    // Debug formatting must never leak env secrets.
    let spec_dbg = format!("{spec:?}");
    assert!(
        !spec_dbg.contains(secret),
        "SessionSpec Debug leaked secret"
    );

    let session = CodexDriver::with_binary(attach_w)
        .start_session(spec)
        .await
        .expect("caller mcp attach succeeds");
    let eff = session.effective_settings();
    assert_eq!(
        eff.mcp_servers,
        EffectiveSetting::provider_reported(vec![
            AttachedMcpServer {
                name: "caller_mcp".into(),
                attached: true,
                tool_count: 3,
                runs_outside_provider_sandbox: true,
            },
            AttachedMcpServer {
                name: "empty_tools_mcp".into(),
                attached: true,
                tool_count: 0,
                runs_outside_provider_sandbox: true,
            },
        ])
    );
    assert_eq!(
        eff.approval_behavior
            .value
            .as_ref()
            .expect("ab")
            .mcp_allow_enforcer,
        Some(McpAllowEnforcer::Dolgorae)
    );
    assert_eq!(eff.write_scope.evidence, SettingEvidence::ProviderReported);
    assert_eq!(
        eff.network_access.evidence,
        SettingEvidence::ProviderReported
    );
    assert_eq!(eff.tool_surface.evidence, SettingEvidence::DolgoraeEnforced);
    assert_eq!(
        eff.config_isolation.group_1.evidence,
        SettingEvidence::DolgoraeEnforced
    );
    assert!(!serde_json::to_string(&eff).unwrap().contains(secret));

    let raw_log = fs::read_to_string(&attach_log).expect("read attach log");
    let frames: Vec<Value> = raw_log
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).expect("json"))
        .collect();
    let argv_frame = frames.iter().find(|f| f["dir"] == "argv").expect("argv");
    assert!(
        !serde_json::to_string(argv_frame).unwrap().contains(secret),
        "secret must never appear in argv"
    );
    let ts_params = read_logged_thread_start(&attach_log);
    assert_eq!(
        ts_params["config"]["mcp_servers"]["caller_mcp"]["enabled"],
        json!(true)
    );
    assert_eq!(
        ts_params["config"]["mcp_servers"]["ambient_other"]["enabled"],
        json!(false)
    );
    assert!(
        frames.iter().any(|f| {
            f["dir"] == "in"
                && f["msg"]["method"] == "mcpServerStatus/list"
                && f["msg"]["params"]["threadId"].is_string()
        }),
        "post-start mcpServerStatus/list must pass threadId"
    );
    session.close().await.expect("close");

    // 2. Attach failure modes fail creation before a turn runs with Unsupported.
    for (label, env_pair) in [
        ("omit", ("FAKE_CODEX_ATTACH_OMIT", "caller_mcp")),
        ("failed", ("FAKE_CODEX_ATTACH_FAILED", "caller_mcp")),
        (
            "tools_err",
            (
                "FAKE_CODEX_ATTACH_TOOLS_ERROR",
                "caller_mcp=connect refused",
            ),
        ),
        ("no_tools", ("FAKE_CODEX_ATTACH_NO_TOOLS_OBJ", "caller_mcp")),
        ("rpc_err", ("FAKE_CODEX_ATTACH_STATUS_RPC_ERROR", "1")),
        (
            "truncated",
            ("FAKE_CODEX_ATTACH_STATUS_INFINITE_PAGES", "1"),
        ),
    ] {
        let pid_file = tmp.path().join(format!("fail-{label}.pid"));
        let fail_w = make_wrapper(
            tmp.path(),
            &format!("codex-fail-{label}.sh"),
            &[
                env_pair,
                ("FAKE_CODEX_PID_FILE", pid_file.to_str().unwrap()),
            ],
        );
        let mut fail_spec = base_spec(tmp.path(), AccessMode::ReadOnly, ApprovalPolicy::AutoDeny);
        fail_spec.mcp_servers.push(McpServerInjection {
            name: "caller_mcp".into(),
            command: PathBuf::from("/usr/local/bin/caller-mcp"),
            args: vec![],
            env: BTreeMap::new(),
        });
        assert!(
            matches!(
                CodexDriver::with_binary(fail_w)
                    .start_session(fail_spec)
                    .await
                    .err(),
                Some(DriverError::Unsupported(_))
            ),
            "attach failure mode '{label}' must return DriverError::Unsupported"
        );
        let pid = fs::read_to_string(&pid_file)
            .expect("pid recorded before attach failure")
            .trim()
            .to_owned();
        assert!(!pid.is_empty());
        let alive = std::process::Command::new("kill")
            .args(["-0", &pid])
            .status()
            .expect("kill -0")
            .success();
        assert!(
            !alive,
            "attach failure '{label}' must shut down spawned child process (pid {pid})"
        );
    }

    // 3. Silent `allow` rule across Interactive, AutoDeny, and AutoApproveScoped.
    for (tag, policy) in [
        ("interactive", ApprovalPolicy::Interactive),
        ("auto_deny", ApprovalPolicy::AutoDeny),
        ("auto_scoped", ApprovalPolicy::AutoApproveScoped),
    ] {
        let allow_log = tmp.path().join(format!("allow-{tag}.jsonl"));
        let allow_w = make_wrapper(
            tmp.path(),
            &format!("codex-allow-{tag}.sh"),
            &[("FAKE_CODEX_LOG", allow_log.to_str().unwrap())],
        );
        let mut s = base_spec(tmp.path(), AccessMode::ReadOnly, policy);
        s.mcp_servers = vec![
            McpServerInjection {
                name: INTERNAL_MAILBOX_MCP_SERVER.into(),
                command: PathBuf::from("dolgorae"),
                args: vec!["mcp".into(), "--scoped".into()],
                env: BTreeMap::new(),
            },
            McpServerInjection {
                name: "caller_mcp".into(),
                command: PathBuf::from("/usr/local/bin/caller-mcp"),
                args: vec![],
                env: BTreeMap::new(),
            },
        ];
        let mut sess = CodexDriver::with_binary(allow_w)
            .start_session(s)
            .await
            .expect("start allow session");
        let mut rx = sess.take_events().expect("events");
        sess.send_turn(TurnInput {
            text: "mcp_allow_mix".into(),
            effort: None,
            attachments: vec![],
            output_schema_override: None,
        })
        .await
        .expect("send turn");

        let mut seen_requested = Vec::new();
        let mut seen_resolved = Vec::new();
        while let Some(ev) = rx.recv().await {
            match ev {
                NormalizedEvent::InteractionRequested { request } => {
                    let srv = match &request.kind {
                        InteractionKind::McpElicitation { server_name, .. } => server_name.clone(),
                        other => format!("{other:?}"),
                    };
                    seen_requested.push((request.interaction_id.clone(), srv));
                    if policy == ApprovalPolicy::Interactive {
                        sess.answer_interaction(InteractionAnswer {
                            interaction_id: request.interaction_id,
                            decision_id: "deny_once".into(),
                            answers: BTreeMap::new(),
                            payload: None,
                        })
                        .await
                        .expect("answer ambient");
                    }
                }
                NormalizedEvent::InteractionResolved { interaction_id, .. } => {
                    seen_resolved.push(interaction_id);
                }
                NormalizedEvent::TurnCompleted { .. } => break,
                _ => {}
            }
        }
        sess.close().await.expect("close allow");

        assert_eq!(seen_requested.len(), 1);
        assert_eq!(
            seen_requested[0].1, "ambient_mcp",
            "policy {policy:?} must only surface ambient_mcp (never caller_mcp or dolgorae)"
        );
        assert_eq!(
            seen_resolved,
            vec![seen_requested[0].0.clone()],
            "policy {policy:?} must emit zero InteractionResolved events for allowed MCP servers"
        );
        let log_frames: Vec<Value> = fs::read_to_string(&allow_log)
            .unwrap()
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        let reply_for = |id: i64| -> Value {
            log_frames
                .iter()
                .find(|f| f["dir"] == "in" && f["msg"]["id"] == json!(id))
                .expect("reply logged")["msg"]["result"]
                .clone()
        };
        assert_eq!(reply_for(301), json!({ "action": "accept" }));
        assert_eq!(reply_for(302), json!({ "action": "accept" }));
        assert_eq!(reply_for(303), json!({ "action": "decline" }));
    }

    // 3b. Form-input and URL elicitations from an allowed caller MCP server are NOT bypassed.
    for (tag, policy) in [
        ("interactive", ApprovalPolicy::Interactive),
        ("auto_deny", ApprovalPolicy::AutoDeny),
        ("auto_scoped", ApprovalPolicy::AutoApproveScoped),
    ] {
        let fu_log = tmp.path().join(format!("form-url-{tag}.jsonl"));
        let fu_w = make_wrapper(
            tmp.path(),
            &format!("codex-form-url-{tag}.sh"),
            &[("FAKE_CODEX_LOG", fu_log.to_str().unwrap())],
        );
        let mut s = base_spec(tmp.path(), AccessMode::ReadOnly, policy);
        s.mcp_servers.push(McpServerInjection {
            name: "caller_mcp".into(),
            command: PathBuf::from("/usr/local/bin/caller-mcp"),
            args: vec![],
            env: BTreeMap::new(),
        });
        let mut sess = CodexDriver::with_binary(fu_w)
            .start_session(s)
            .await
            .expect("start form-url session");
        let mut rx = sess.take_events().expect("events");
        sess.send_turn(TurnInput {
            text: "mcp_allow_form_and_url".into(),
            effort: None,
            attachments: vec![],
            output_schema_override: None,
        })
        .await
        .expect("send turn");

        let mut surfaced_msgs = Vec::new();
        let mut resolved_count = 0usize;
        while let Some(ev) = rx.recv().await {
            match ev {
                NormalizedEvent::InteractionRequested { request } => {
                    if let InteractionKind::McpElicitation { message, .. } = &request.kind {
                        surfaced_msgs.push(message.clone());
                    }
                    if policy == ApprovalPolicy::Interactive {
                        sess.answer_interaction(InteractionAnswer {
                            interaction_id: request.interaction_id,
                            decision_id: "deny_once".into(),
                            answers: BTreeMap::new(),
                            payload: None,
                        })
                        .await
                        .expect("answer form/url");
                    }
                }
                NormalizedEvent::InteractionResolved { .. } => {
                    resolved_count += 1;
                }
                NormalizedEvent::TurnCompleted { .. } => break,
                _ => {}
            }
        }
        sess.close().await.expect("close form-url");

        assert_eq!(
            surfaced_msgs,
            vec![
                "Enter secret token".to_owned(),
                "Complete OAuth in browser".to_owned(),
            ],
            "policy {policy:?} must bypass approval-only 321 while surfacing form 322 & url 323"
        );
        assert_eq!(resolved_count, 2);
        let frames: Vec<Value> = fs::read_to_string(&fu_log)
            .unwrap()
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        let reply_for = |id: i64| -> Value {
            frames
                .iter()
                .find(|f| f["dir"] == "in" && f["msg"]["id"] == json!(id))
                .expect("reply")["msg"]["result"]
                .clone()
        };
        assert_eq!(reply_for(321), json!({ "action": "accept" }));
        assert_eq!(reply_for(322), json!({ "action": "decline" }));
        assert_eq!(reply_for(323), json!({ "action": "decline" }));
    }

    // 4. Missing wire serverName maps to "" and never falsely matches a caller server named "mcp".
    let named_log = tmp.path().join("named-mcp.jsonl");
    let named_w = make_wrapper(
        tmp.path(),
        "codex-named-mcp.sh",
        &[("FAKE_CODEX_LOG", named_log.to_str().unwrap())],
    );
    let mut named_spec = base_spec(tmp.path(), AccessMode::ReadOnly, ApprovalPolicy::AutoDeny);
    named_spec.mcp_servers.push(McpServerInjection {
        name: "mcp".into(),
        command: PathBuf::from("/usr/local/bin/mcp"),
        args: vec![],
        env: BTreeMap::new(),
    });
    let mut named_sess = CodexDriver::with_binary(named_w)
        .start_session(named_spec)
        .await
        .expect("start named mcp");
    let mut named_rx = named_sess.take_events().expect("events");
    named_sess
        .send_turn(TurnInput {
            text: "mcp_allow_named_mcp".into(),
            effort: None,
            attachments: vec![],
            output_schema_override: None,
        })
        .await
        .expect("send turn");
    let mut surfaced = Vec::new();
    while let Some(ev) = named_rx.recv().await {
        match ev {
            NormalizedEvent::InteractionRequested { request } => {
                surfaced.push((request.title, request.kind));
            }
            NormalizedEvent::TurnCompleted { .. } => break,
            _ => {}
        }
    }
    named_sess.close().await.expect("close named");
    assert_eq!(surfaced.len(), 1);
    assert_eq!(surfaced[0].0, "MCP elicitation from mcp");
    assert!(matches!(
        &surfaced[0].1,
        InteractionKind::McpElicitation { server_name, .. } if server_name.is_empty()
    ));

    // 5. Unconstrained parity: internal "dolgorae" only sends zero mcpServerStatus/list calls.
    let unc_log = tmp.path().join("unc-parity.jsonl");
    let unc_w = make_wrapper(
        tmp.path(),
        "codex-unc-parity.sh",
        &[("FAKE_CODEX_LOG", unc_log.to_str().unwrap())],
    );
    let mut unc_spec = base_spec(
        tmp.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::Interactive,
    );
    unc_spec.mcp_servers.push(McpServerInjection {
        name: INTERNAL_MAILBOX_MCP_SERVER.into(),
        command: PathBuf::from("dolgorae"),
        args: vec!["mcp".into(), "--scoped".into()],
        env: BTreeMap::new(),
    });
    let unc_sess = CodexDriver::with_binary(unc_w)
        .start_session(unc_spec)
        .await
        .expect("unconstrained start");
    assert_eq!(
        unc_sess.effective_settings().mcp_servers,
        EffectiveSetting::dolgorae_enforced(Vec::new())
    );
    unc_sess.close().await.expect("close unc");
    assert!(
        !fs::read_to_string(&unc_log)
            .unwrap()
            .contains("mcpServerStatus/list"),
        "unconstrained session without caller MCPs must skip mcpServerStatus/list"
    );
}

#[tokio::test]
async fn task126_carry_forwards_m1_m3_m6() {
    let tmp = TempDir::new("t126-carry");

    // m1: unparseable webSearch value fails closed to unverified_null (never dolgorae_enforced).
    for (idx, raw_val) in ["\"bogus_mode\"", "123"].into_iter().enumerate() {
        let w = make_wrapper(
            tmp.path(),
            &format!("codex-m1-{idx}.sh"),
            &[("FAKE_CODEX_RAW_WEB_SEARCH", raw_val)],
        );
        let drv = CodexDriver::with_binary(w);
        let mut opt = base_spec(
            tmp.path(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::AutoDeny,
        );
        opt.constraints.web_search = Some(Constraint::optional(false));
        let s = drv
            .start_session(opt)
            .await
            .expect("optional unparseable webSearch proceeds unverified");
        assert_eq!(
            s.effective_settings().web_search,
            EffectiveSetting::unverified_null()
        );
        s.close().await.expect("close");

        let mut req = base_spec(
            tmp.path(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::AutoDeny,
        );
        req.constraints.web_search = Some(Constraint::required(false));
        assert!(matches!(
            drv.start_session(req).await.err(),
            Some(DriverError::Unsupported(_))
        ));
    }

    // m3: non-Classified transport/exit error on skills/list propagates instead of returning Ok(None).
    let crash_w = make_wrapper(
        tmp.path(),
        "codex-m3-crash.sh",
        &[("FAKE_CODEX_SKILLS_EXIT_CRASH", "1")],
    );
    let mut ci_spec = base_spec(
        tmp.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    ci_spec.constraints.config_isolation = Some(Constraint::optional(true));
    let m3_err = CodexDriver::with_binary(crash_w)
        .start_session(ci_spec)
        .await
        .err()
        .expect("skills/list crash must propagate");
    assert!(
        matches!(
            m3_err,
            DriverError::ProcessExited(_) | DriverError::Io(_) | DriverError::Protocol(_)
        ),
        "expected transport/exit/protocol error on skills/list crash, got: {m3_err:?}"
    );

    // m6: mid-page mcpServerStatus/list RPC error preserves page-1 disables while failing closed.
    let mid_log = tmp.path().join("midpage.jsonl");
    let mid_w = make_wrapper(
        tmp.path(),
        "codex-m6-mid.sh",
        &[
            ("FAKE_CODEX_LOG", mid_log.to_str().unwrap()),
            ("FAKE_CODEX_MCP_STATUS_MIDPAGE_ERROR", "1"),
        ],
    );
    let mid_drv = CodexDriver::with_binary(mid_w);
    let mut mid_opt = base_spec(
        tmp.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    mid_opt.constraints.config_isolation = Some(Constraint::optional(true));
    let s_mid = mid_drv
        .start_session(mid_opt)
        .await
        .expect("optional mid-page error proceeds unverified");
    let g1 = s_mid.effective_settings().config_isolation.group_1;
    assert_eq!(g1.evidence, SettingEvidence::Unverified);
    assert_eq!(
        g1.value.expect("g1").disabled_user_mcp_servers,
        vec!["page1_srv".to_owned()]
    );
    assert_eq!(
        read_logged_thread_start(&mid_log)["config"]["mcp_servers"]["page1_srv"]["enabled"],
        json!(false)
    );
    s_mid.close().await.expect("close mid");

    // m6: tool_surface-only with -32601/-32000 fails closed to unverified (Unsupported if required).
    for (tag, env_k) in [
        ("unsub", "FAKE_CODEX_MCP_STATUS_UNSUPPORTED"),
        ("rpc", "FAKE_CODEX_MCP_STATUS_RPC_ERROR"),
    ] {
        let w = make_wrapper(
            tmp.path(),
            &format!("codex-m6-ts-{tag}.sh"),
            &[(env_k, "1")],
        );
        let mut ts = base_spec(
            tmp.path(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::AutoDeny,
        );
        ts.constraints.tool_surface = Some(Constraint::required(ToolSurfaceConstraint {
            native_tools: NativeToolGroup::WorkspaceFiles,
            allowed_mcp_servers: vec![],
        }));
        assert!(matches!(
            CodexDriver::with_binary(w).start_session(ts).await.err(),
            Some(DriverError::Unsupported(_))
        ));
    }

    // m6: resume_session with constraints + mcp_servers (caller + dolgorae) preserves overrides & silent allow.
    let res_log = tmp.path().join("resume-mcp.jsonl");
    let res_w = make_wrapper(
        tmp.path(),
        "codex-m6-resume.sh",
        &[
            ("FAKE_CODEX_LOG", res_log.to_str().unwrap()),
            ("FAKE_CODEX_USER_MCPS", "ambient_user"),
            ("FAKE_CODEX_ATTACH_TOOL_COUNTS", "caller_mcp=4"),
        ],
    );
    let resume_spec = ResumeSpec {
        provider_session_id: "thr-resume-126".into(),
        workspace: tmp.path().to_path_buf(),
        role_instructions: Some("Resume concise.".into()),
        model: Some("gpt-5".into()),
        effort: None,
        access: AccessMode::ReadOnly,
        approval_policy: ApprovalPolicy::AutoDeny,
        output_schema: None,
        mcp_servers: vec![
            McpServerInjection {
                name: INTERNAL_MAILBOX_MCP_SERVER.into(),
                command: PathBuf::from("dolgorae"),
                args: vec!["mcp".into(), "--scoped".into()],
                env: BTreeMap::new(),
            },
            McpServerInjection {
                name: "caller_mcp".into(),
                command: PathBuf::from("/usr/local/bin/caller-mcp"),
                args: vec![],
                env: BTreeMap::new(),
            },
        ],
        env: BTreeMap::new(),
        constraints: SessionConstraints {
            config_isolation: Some(Constraint::required(true)),
            ..SessionConstraints::default()
        },
    };
    let mut resumed = CodexDriver::with_binary(res_w)
        .resume_session(resume_spec)
        .await
        .expect("resume with constraints + mcp_servers succeeds");
    assert_eq!(
        resumed.effective_settings().mcp_servers,
        EffectiveSetting::provider_reported(vec![AttachedMcpServer {
            name: "caller_mcp".into(),
            attached: true,
            tool_count: 4,
            runs_outside_provider_sandbox: true,
        }])
    );
    assert_eq!(
        resumed
            .effective_settings()
            .approval_behavior
            .value
            .expect("ab")
            .mcp_allow_enforcer,
        Some(McpAllowEnforcer::Dolgorae)
    );
    let mut rx = resumed.take_events().expect("events");
    resumed
        .send_turn(TurnInput {
            text: "mcp_allow_mix".into(),
            effort: None,
            attachments: vec![],
            output_schema_override: None,
        })
        .await
        .expect("resumed turn");
    let mut surfaced = Vec::new();
    while let Some(ev) = rx.recv().await {
        match ev {
            NormalizedEvent::InteractionRequested { request } => {
                if let InteractionKind::McpElicitation { server_name, .. } = request.kind {
                    surfaced.push(server_name);
                }
            }
            NormalizedEvent::TurnCompleted { .. } => break,
            _ => {}
        }
    }
    resumed.close().await.expect("close resumed");
    assert_eq!(surfaced, vec!["ambient_mcp".to_owned()]);
}

#[tokio::test]
async fn task135_codex_read_roots_required_optional_empty_and_resume() {
    let tmp = TempDir::new("codex-t135-ro");
    let ro_dir = TempDir::new("codex-t135-extra");
    let log = tmp.path().join("t135-log.jsonl");
    let wrapper = make_wrapper(
        tmp.path(),
        "codex-t135.sh",
        &[("FAKE_CODEX_LOG", log.to_str().unwrap())],
    );
    let drv = CodexDriver::with_binary(wrapper);

    // Capabilities advertise read_roots: Some(false).
    let caps = drv.probe().await.expect("probe");
    assert_eq!(caps.features.read_roots, Some(false));

    // Unconstrained session reports dolgorae_enforced([]) and preserves wire parity.
    let unconstrained = base_spec(
        tmp.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    let s_uncon = drv
        .start_session(unconstrained)
        .await
        .expect("unconstrained");
    assert_eq!(
        s_uncon.effective_settings().read_roots,
        EffectiveSetting::dolgorae_enforced(Vec::new())
    );
    assert_eq!(
        s_uncon.effective_settings().read_scope,
        EffectiveSetting::unverified_null()
    );
    s_uncon.close().await.expect("close uncon");

    // Empty read_roots: [] with required: true succeeds and emits no extra thread/start fields.
    let _ = fs::remove_file(&log);
    let mut empty_spec = base_spec(
        tmp.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    empty_spec.constraints.read_roots = Some(Constraint::required(Vec::new()));
    let s_empty = drv
        .start_session(empty_spec)
        .await
        .expect("empty read_roots succeeds");
    assert_eq!(
        s_empty.effective_settings().read_roots,
        EffectiveSetting::dolgorae_enforced(Vec::new())
    );
    let empty_ts = read_logged_thread_start(&log);
    assert!(empty_ts.get("config").is_none());
    assert!(empty_ts.get("readRoots").is_none());
    assert!(empty_ts.get("readableRoots").is_none());
    s_empty.close().await.expect("close empty");

    // Non-empty read_roots in BOTH WorkspaceWrite and ReadOnly modes:
    // required: true -> DriverError::Unsupported (pre-turn),
    // required: false -> proceeds with unverified read_roots & read_scope and no wire drift.
    let ro_str = ro_dir.path().to_string_lossy().into_owned();
    for access in [AccessMode::WorkspaceWrite, AccessMode::ReadOnly] {
        let mut req_spec = base_spec(tmp.path(), access, ApprovalPolicy::AutoDeny);
        req_spec.constraints.read_roots = Some(Constraint::required(vec![ro_str.clone()]));
        assert!(
            matches!(
                drv.start_session(req_spec).await.err(),
                Some(DriverError::Unsupported(_))
            ),
            "required read_roots must fail Unsupported for access={access:?}"
        );

        let _ = fs::remove_file(&log);
        let mut opt_spec = base_spec(tmp.path(), access, ApprovalPolicy::AutoDeny);
        opt_spec.constraints.read_roots = Some(Constraint::optional(vec![ro_str.clone()]));
        let s_opt = drv
            .start_session(opt_spec)
            .await
            .expect("optional read_roots proceeds unverified");
        assert_eq!(
            s_opt.effective_settings().read_roots,
            EffectiveSetting::unverified_null()
        );
        assert_eq!(
            s_opt.effective_settings().read_scope,
            EffectiveSetting::unverified_null()
        );
        let opt_ts = read_logged_thread_start(&log);
        assert!(opt_ts.get("config").is_none());
        assert!(opt_ts.get("readRoots").is_none());
        assert!(opt_ts.get("readableRoots").is_none());
        s_opt.close().await.expect("close opt");
    }

    // Resume with non-empty read_roots: required: true -> Unsupported, required: false -> unverified.
    let mk_resume = |required: bool| ResumeSpec {
        provider_session_id: "thr-resume-135".into(),
        workspace: tmp.path().to_path_buf(),
        role_instructions: None,
        model: Some("gpt-5".into()),
        effort: None,
        access: AccessMode::WorkspaceWrite,
        approval_policy: ApprovalPolicy::AutoDeny,
        output_schema: None,
        mcp_servers: Vec::new(),
        env: BTreeMap::new(),
        constraints: SessionConstraints {
            read_roots: Some(Constraint {
                value: vec![ro_str.clone()],
                required,
            }),
            ..SessionConstraints::default()
        },
    };
    assert!(matches!(
        drv.resume_session(mk_resume(true)).await.err(),
        Some(DriverError::Unsupported(_))
    ));
    let s_res = drv
        .resume_session(mk_resume(false))
        .await
        .expect("optional resume succeeds unverified");
    assert_eq!(
        s_res.effective_settings().read_roots,
        EffectiveSetting::unverified_null()
    );
    assert_eq!(
        s_res.effective_settings().read_scope,
        EffectiveSetting::unverified_null()
    );
    s_res.close().await.expect("close resume");
}

#[tokio::test]
async fn task127_config_read_plugin_filter_and_user_agent_version_parity() {
    let tmp = TempDir::new("t127-live-align");

    // 1. driver_binary.version matches probe() identically when start_session() runs without prior probe().
    let bin = make_wrapper(tmp.path(), "codex-ver.sh", &[]);
    let s_no_probe = CodexDriver::with_binary(bin.clone())
        .start_session(base_spec(
            tmp.path(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .expect("start without probe");
    let drv_probed = CodexDriver::with_binary(bin);
    let caps = drv_probed.probe().await.expect("probe");
    assert_eq!(caps.qualified_versions, vec!["0.172.0".to_owned()]);
    let s_probed = drv_probed
        .start_session(base_spec(
            tmp.path(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .expect("start with probe");
    let b1 = s_no_probe
        .effective_settings()
        .driver_binary
        .value
        .expect("b1");
    let b2 = s_probed
        .effective_settings()
        .driver_binary
        .value
        .expect("b2");
    assert_eq!(b1.version.as_deref(), Some("codex-cli 0.172.0-fake"));
    assert_eq!(b1.version, b2.version);
    assert!(!b1.qualified && !b2.qualified);
    s_no_probe.close().await.expect("close no probe");
    s_probed.close().await.expect("close probed");

    // 2. config/read discovers exact user config.toml mcp_servers and skips pre-start mcpServerStatus/list.
    let log_cfg = tmp.path().join("cfg-read.jsonl");
    let cfg_bin = make_wrapper(
        tmp.path(),
        "codex-cfg-read.sh",
        &[
            ("FAKE_CODEX_LOG", log_cfg.to_str().unwrap()),
            ("FAKE_CODEX_CONFIG_READ_MCPS", "user_one,user_two"),
            ("FAKE_CODEX_INCLUDE_PLUGIN_AND_APP_MCPS", "1"),
        ],
    );
    let mut cfg_spec = base_spec(
        tmp.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoApproveScoped,
    );
    cfg_spec.constraints.config_isolation = Some(Constraint::required(true));
    let s_cfg = CodexDriver::with_binary(cfg_bin)
        .start_session(cfg_spec)
        .await
        .expect("config/read isolation succeeds");
    let cfg_params = read_logged_thread_start(&log_cfg);
    assert_eq!(
        cfg_params["config"]["mcp_servers"],
        json!({
            "user_one": { "enabled": false },
            "user_two": { "enabled": false }
        })
    );
    let cfg_methods = read_logged_methods(&log_cfg);
    assert!(cfg_methods.iter().any(|m| m == "config/read"));
    assert!(!cfg_methods.iter().any(|m| m == "mcpServerStatus/list"));
    let cfg_read_params = read_logged_method_params(&log_cfg, "config/read");
    assert_eq!(cfg_read_params["cwd"], json!(tmp.path().to_string_lossy()));
    s_cfg.close().await.expect("close cfg");

    // 2b. native_tools: Full + allowed_mcp_servers without config_isolation disables bundled plugins/apps
    //     while leaving shell/agents/web_search untouched.
    let log_full_cfg = tmp.path().join("full-cfg-read.jsonl");
    let full_cfg_bin = make_wrapper(
        tmp.path(),
        "codex-full-cfg-read.sh",
        &[
            ("FAKE_CODEX_LOG", log_full_cfg.to_str().unwrap()),
            ("FAKE_CODEX_CONFIG_READ_MCPS", "keep_me,drop_me"),
            ("FAKE_CODEX_INCLUDE_PLUGIN_AND_APP_MCPS", "1"),
        ],
    );
    let mut full_ts_spec = base_spec(
        tmp.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    full_ts_spec.constraints.tool_surface = Some(Constraint::required(ToolSurfaceConstraint {
        native_tools: NativeToolGroup::Full,
        allowed_mcp_servers: vec!["keep_me".into()],
    }));
    let s_full_cfg = CodexDriver::with_binary(full_cfg_bin)
        .start_session(full_ts_spec)
        .await
        .expect("native_tools: Full + allowed_mcp_servers succeeds");
    let full_cfg_params = read_logged_thread_start(&log_full_cfg);
    assert_eq!(
        full_cfg_params["config"]["mcp_servers"],
        json!({ "drop_me": { "enabled": false } })
    );
    assert_eq!(
        full_cfg_params["config"]["features"],
        json!({ "plugins": false, "apps": false })
    );
    assert_eq!(
        full_cfg_params["config"]["apps"],
        json!({ "_default": { "enabled": false } })
    );
    assert!(full_cfg_params["config"].get("agents").is_none());
    assert!(full_cfg_params["config"].get("web_search").is_none());
    assert_eq!(
        s_full_cfg.effective_settings().tool_surface.evidence,
        SettingEvidence::DolgoraeEnforced
    );
    s_full_cfg.close().await.expect("close full cfg");

    // 3. mcpServerStatus/list fallback filters out pluginId/httpOrigin servers and tool_surface disables plugins/apps.
    let log_fb = tmp.path().join("fb-filter.jsonl");
    let fb_bin = make_wrapper(
        tmp.path(),
        "codex-fb-filter.sh",
        &[
            ("FAKE_CODEX_LOG", log_fb.to_str().unwrap()),
            ("FAKE_CODEX_USER_MCPS", "user_only"),
            ("FAKE_CODEX_INCLUDE_PLUGIN_AND_APP_MCPS", "1"),
        ],
    );
    let mut ts_only = base_spec(
        tmp.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoApproveScoped,
    );
    ts_only.constraints.tool_surface = Some(Constraint::required(ToolSurfaceConstraint {
        native_tools: NativeToolGroup::WorkspaceFiles,
        allowed_mcp_servers: Vec::new(),
    }));
    let s_fb = CodexDriver::with_binary(fb_bin)
        .start_session(ts_only)
        .await
        .expect("fallback plugin/app filter succeeds");
    let fb_params = read_logged_thread_start(&log_fb);
    assert_eq!(
        fb_params["config"]["mcp_servers"],
        json!({ "user_only": { "enabled": false } })
    );
    assert_eq!(fb_params["config"]["features"]["plugins"], json!(false));
    assert_eq!(fb_params["config"]["features"]["apps"], json!(false));
    assert_eq!(
        fb_params["config"]["apps"],
        json!({ "_default": { "enabled": false } })
    );
    s_fb.close().await.expect("close fb");
}

fn read_jsonl_log(path: &Path) -> Vec<Value> {
    let raw = fs::read_to_string(path).unwrap_or_default();
    raw.lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str::<Value>(l).expect("valid jsonl"))
        .collect()
}

async fn drain_turn_events(rx: &mut dolgorae_spi::EventReceiver) -> Vec<NormalizedEvent> {
    let mut events = Vec::new();
    loop {
        let ev = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .expect("timed out waiting for event")
            .expect("event channel closed unexpectedly");
        let done = matches!(ev, NormalizedEvent::TurnCompleted { .. });
        events.push(ev);
        if done {
            break;
        }
    }
    events
}

#[tokio::test]
async fn mcp_actor_token_passed_via_stdin_never_in_argv() {
    let dir = TempDir::new("mcp-secret");
    let log = dir.path().join("transcript.jsonl");
    let wrapper = make_wrapper(
        dir.path(),
        "fake-codex-wrapper.sh",
        &[("FAKE_CODEX_LOG", log.to_str().unwrap())],
    );
    let secret_token = "SUPER_SECRET_ACTOR_TOKEN_991122";

    let mut env = BTreeMap::new();
    env.insert("DOLGORAE_ACTOR_TOKEN".to_owned(), secret_token.to_owned());

    let mut spec = base_spec(
        dir.path(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::Interactive,
    );
    spec.mcp_servers.push(McpServerInjection {
        name: "dolgorae".to_owned(),
        command: PathBuf::from("/usr/local/bin/dolgorae"),
        args: vec!["mcp".to_owned(), "--scoped".to_owned()],
        env,
    });

    let driver = CodexDriver::with_binary(wrapper);
    let session = driver.start_session(spec).await.expect("start session");
    session.close().await.expect("close");

    let transcript = read_jsonl_log(&log);
    let argv_record = transcript
        .iter()
        .find(|v| v["dir"] == "argv")
        .expect("argv recorded");
    let argv_str = serde_json::to_string(argv_record).expect("serialize argv");
    assert!(
        !argv_str.contains(secret_token),
        "DOLGORAE_ACTOR_TOKEN must NEVER appear in spawned argv: {argv_str}"
    );
    assert!(
        !argv_str.contains("mcp_servers"),
        "mcp_servers must NOT be passed in argv: {argv_str}"
    );

    let thread_start = transcript
        .iter()
        .find(|v| v["dir"] == "in" && v["msg"]["method"] == "thread/start")
        .expect("thread/start recorded");
    assert_eq!(
        thread_start["msg"]["params"]["config"]["mcp_servers"]["dolgorae"]["env"]["DOLGORAE_ACTOR_TOKEN"],
        secret_token
    );
}

#[tokio::test]
async fn server_request_resolved_emits_none_and_rejects_late_answer_without_stdin_write() {
    let dir = TempDir::new("resolved-race");
    let log = dir.path().join("transcript.jsonl");
    let wrapper = make_wrapper(
        dir.path(),
        "fake-codex-wrapper.sh",
        &[("FAKE_CODEX_LOG", log.to_str().unwrap())],
    );

    let driver = CodexDriver::with_binary(wrapper);
    let mut session = driver
        .start_session(base_spec(
            dir.path(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::Interactive,
        ))
        .await
        .expect("start session");
    let mut rx = session.take_events().expect("take events");

    session
        .send_turn(TurnInput {
            text: "server_resolved_race".to_owned(),
            effort: None,
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("send_turn");

    let events = drain_turn_events(&mut rx).await;
    let interaction_id = events
        .iter()
        .find_map(|e| match e {
            NormalizedEvent::InteractionRequested { request } => {
                Some(request.interaction_id.clone())
            }
            _ => None,
        })
        .expect("interaction requested");

    assert!(events.iter().any(|e| matches!(
        e,
        NormalizedEvent::InteractionResolved {
            interaction_id: iid,
            decision_id: None,
            ..
        } if iid == &interaction_id
    )));

    let err = session
        .answer_interaction(InteractionAnswer {
            interaction_id,
            decision_id: "allow_once".to_owned(),
            answers: BTreeMap::new(),
            payload: None,
        })
        .await
        .expect_err("late answer must fail");
    assert!(matches!(err, DriverError::InvalidConfig(_)));

    session.close().await.expect("close");

    let transcript = read_jsonl_log(&log);
    let any_reply_901 = transcript
        .iter()
        .any(|v| v["dir"] == "in" && v["msg"]["id"] == 901 && v["msg"]["method"].is_null());
    assert!(
        !any_reply_901,
        "late answer must not write a reply for server-resolved request 901"
    );
}

#[tokio::test]
async fn task136_codex_extended_tool_activity_web_search_actions_mcp_and_declined() {
    let dir = TempDir::new("t136-ext");
    let log = dir.path().join("transcript.jsonl");
    let wrapper = make_wrapper(
        dir.path(),
        "fake-codex-wrapper.sh",
        &[("FAKE_CODEX_LOG", log.to_str().unwrap())],
    );

    let driver = CodexDriver::with_binary(wrapper);
    let mut session = driver
        .start_session(base_spec(
            dir.path(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::Interactive,
        ))
        .await
        .expect("start_session");
    let mut rx = session.take_events().expect("take_events");

    session
        .send_turn(TurnInput {
            text: "tool_activity_extended".to_owned(),
            effort: None,
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("send_turn");
    let events = drain_turn_events(&mut rx).await;

    // 1. commandExecution Started vs Completed with commandActions (read, search, listFiles).
    assert!(events.iter().any(|e| matches!(
        e,
        NormalizedEvent::ToolActivity {
            item_id,
            tool_name,
            status: ToolActivityStatus::Started,
            outcome: Some(ToolActivityOutcome::Started),
            paths_read,
            ..
        } if item_id == "cmd-read-1"
            && tool_name == "command_execution"
            && paths_read == &vec!["README.md".to_owned()]
    )));
    assert!(events.iter().any(|e| matches!(
        e,
        NormalizedEvent::ToolActivity {
            item_id,
            tool_name,
            status: ToolActivityStatus::Completed,
            outcome: Some(ToolActivityOutcome::Completed),
            exit_status: Some(0),
            paths_read,
            paths_written,
            query,
            ..
        } if item_id == "cmd-read-1"
            && tool_name == "command_execution"
            && paths_read == &vec!["README.md".to_owned(), "src".to_owned(), "docs".to_owned()]
            && paths_written.is_empty()
            && query.as_deref() == Some("wal")
    )));

    // 2. fileChange populates paths_written (including move_path) and keeps legacy paths.
    assert!(events.iter().any(|e| matches!(
        e,
        NormalizedEvent::ToolActivity {
            item_id,
            tool_name,
            status: ToolActivityStatus::Completed,
            outcome: Some(ToolActivityOutcome::Completed),
            paths,
            paths_read,
            paths_written,
            ..
        } if item_id == "fc-write-1"
            && tool_name == "file_change"
            && paths == &vec!["src/old.rs".to_owned()]
            && paths_read.is_empty()
            && paths_written == &vec!["src/old.rs".to_owned(), "src/new.rs".to_owned()]
    )));

    // 3. mcpToolCall records mcp_server + tool_name without leaking arguments.
    assert!(events.iter().any(|e| matches!(
        e,
        NormalizedEvent::ToolActivity {
            item_id,
            tool_name,
            mcp_server,
            status: ToolActivityStatus::Completed,
            outcome: Some(ToolActivityOutcome::Completed),
            ..
        } if item_id == "mcp-call-1"
            && tool_name == "lookup_spec"
            && mcp_server.as_deref() == Some("docs_mcp")
    )));
    let serialized = serde_json::to_string(&events).unwrap();
    assert!(
        !serialized.contains("SUPER_SECRET_ARG"),
        "MCP tool call arguments must not leak into ToolActivity"
    );

    // 4. webSearch (search with deduplicated results, openPage, findInPage).
    assert!(events.iter().any(|e| matches!(
        e,
        NormalizedEvent::ToolActivity {
            item_id,
            tool_name,
            status: ToolActivityStatus::Started,
            outcome: Some(ToolActivityOutcome::Started),
            query,
            ..
        } if item_id == "ws-1"
            && tool_name == "web_search"
            && query.as_deref() == Some("sqlite wal mode")
    )));
    assert!(events.iter().any(|e| matches!(
        e,
        NormalizedEvent::ToolActivity {
            item_id,
            tool_name,
            status: ToolActivityStatus::Completed,
            outcome: Some(ToolActivityOutcome::Completed),
            query,
            urls,
            ..
        } if item_id == "ws-1"
            && tool_name == "web_search"
            && query.as_deref() == Some("sqlite wal mode")
            && urls == &vec![
                "https://sqlite.org/wal.html".to_owned(),
                "https://docs.rs/rusqlite".to_owned()
            ]
    )));
    assert!(events.iter().any(|e| matches!(
        e,
        NormalizedEvent::ToolActivity {
            item_id,
            tool_name,
            urls,
            ..
        } if item_id == "ws-open-1"
            && tool_name == "web_search"
            && urls == &vec!["https://sqlite.org/wal.html".to_owned()]
    )));
    assert!(events.iter().any(|e| matches!(
        e,
        NormalizedEvent::ToolActivity {
            item_id,
            tool_name,
            query,
            urls,
            ..
        } if item_id == "ws-find-1"
            && tool_name == "web_search"
            && query.as_deref() == Some("Connection")
            && urls == &vec!["https://docs.rs/rusqlite".to_owned()]
    )));

    // 5. imageView populates paths and paths_read.
    assert!(events.iter().any(|e| matches!(
        e,
        NormalizedEvent::ToolActivity {
            item_id,
            tool_name,
            paths,
            paths_read,
            paths_written,
            ..
        } if item_id == "img-1"
            && tool_name == "image_view"
            && paths == &vec!["assets/diagram.png".to_owned()]
            && paths_read == &vec!["assets/diagram.png".to_owned()]
            && paths_written.is_empty()
    )));

    // 6. Declined commandExecution (even with non-zero exitCode) & fileChange map to Failed + Denied,
    //    while failed or non-zero exitCode without declined map to Failed + Failed with denied: None.
    assert!(events.iter().any(|e| matches!(
        e,
        NormalizedEvent::ToolActivity {
            item_id,
            tool_name,
            status: ToolActivityStatus::Failed,
            outcome: Some(ToolActivityOutcome::Denied),
            exit_status: Some(1),
            denied: Some(DeniedToolRequest {
                kind,
                requested: Some(req),
                reason: Some(reason),
                ..
            }),
            ..
        } if item_id == "cmd-declined-1"
            && tool_name == "command_execution"
            && kind == "command_execution"
            && req == "rm -rf /tmp/forbidden"
            && reason == "declined"
    )));
    for (expected_id, expected_exit) in [("cmd-failed-1", 1), ("cmd-nonzero-1", 2)] {
        assert!(events.iter().any(|e| matches!(
            e,
            NormalizedEvent::ToolActivity {
                item_id,
                tool_name,
                status: ToolActivityStatus::Failed,
                outcome: Some(ToolActivityOutcome::Failed),
                exit_status: Some(code),
                denied: None,
                ..
            } if item_id == expected_id
                && tool_name == "command_execution"
                && *code == expected_exit
        )));
    }
    assert!(events.iter().any(|e| matches!(
        e,
        NormalizedEvent::ToolActivity {
            item_id,
            tool_name,
            status: ToolActivityStatus::Failed,
            outcome: Some(ToolActivityOutcome::Denied),
            denied: Some(DeniedToolRequest {
                kind,
                requested: Some(req),
                reason: Some(reason),
                ..
            }),
            ..
        } if item_id == "fc-declined-1"
            && tool_name == "file_change"
            && kind == "file_change"
            && req == "/etc/hosts"
            && reason == "declined"
    )));

    session.close().await.expect("close");
}

#[tokio::test]
async fn interactive_all_and_readonly_file_reply_wire_payloads() {
    // 1. interactive_all wire replies for request IDs 101-105.
    {
        let dir = TempDir::new("int-wire");
        let log = dir.path().join("transcript.jsonl");
        let wrapper = make_wrapper(
            dir.path(),
            "fake-codex-wrapper.sh",
            &[("FAKE_CODEX_LOG", log.to_str().unwrap())],
        );
        let mut session = CodexDriver::with_binary(wrapper)
            .start_session(base_spec(
                dir.path(),
                AccessMode::WorkspaceWrite,
                ApprovalPolicy::Interactive,
            ))
            .await
            .expect("start session");
        let mut rx = session.take_events().expect("take events");
        session
            .send_turn(TurnInput {
                text: "interactive_all".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            })
            .await
            .expect("send_turn");

        let mut seen = Vec::new();
        loop {
            let ev = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
                .await
                .expect("event timeout")
                .expect("channel open");
            match ev {
                NormalizedEvent::InteractionRequested { request } => match &request.kind {
                    InteractionKind::CommandApproval { .. } => {
                        seen.push("cmd");
                        session
                            .answer_interaction(InteractionAnswer {
                                interaction_id: request.interaction_id,
                                decision_id: "allow_once".to_owned(),
                                answers: BTreeMap::new(),
                                payload: None,
                            })
                            .await
                            .expect("allow cmd");
                    }
                    InteractionKind::FileChangeApproval { .. } => {
                        seen.push("file");
                        session
                            .answer_interaction(InteractionAnswer {
                                interaction_id: request.interaction_id,
                                decision_id: "deny_once".to_owned(),
                                answers: BTreeMap::new(),
                                payload: None,
                            })
                            .await
                            .expect("deny file");
                    }
                    InteractionKind::PermissionRequest { .. } => {
                        let ser = serde_json::to_string(&request).expect("ser");
                        assert!(
                            !ser.contains("SECRET_NATIVE_GRANT_PROFILE"),
                            "native grant value leaked into SPI: {ser}"
                        );
                        seen.push("perm");
                        session
                            .answer_interaction(InteractionAnswer {
                                interaction_id: request.interaction_id,
                                decision_id: "allow_session".to_owned(),
                                answers: BTreeMap::new(),
                                payload: None,
                            })
                            .await
                            .expect("allow perm");
                    }
                    InteractionKind::UserQuestion { .. } => {
                        assert!(request.protected);
                        seen.push("question");
                        let mut answers = BTreeMap::new();
                        answers.insert("q-secret".to_owned(), vec!["use-env".to_owned()]);
                        session
                            .answer_interaction(InteractionAnswer {
                                interaction_id: request.interaction_id,
                                decision_id: "submit".to_owned(),
                                answers,
                                payload: None,
                            })
                            .await
                            .expect("submit question");
                    }
                    InteractionKind::McpElicitation { .. } => {
                        seen.push("elicitation");
                        session
                            .answer_interaction(InteractionAnswer {
                                interaction_id: request.interaction_id,
                                decision_id: "allow_once".to_owned(),
                                answers: BTreeMap::new(),
                                payload: Some(json!({"confirmed": true})),
                            })
                            .await
                            .expect("accept elicitation");
                    }
                    other => panic!("unexpected kind: {other:?}"),
                },
                NormalizedEvent::TurnCompleted { .. } => break,
                _ => {}
            }
        }
        assert_eq!(seen, vec!["cmd", "file", "perm", "question", "elicitation"]);

        let transcript = read_jsonl_log(&log);
        let reply = |id: i64| -> Value {
            transcript
                .iter()
                .find(|v| v["dir"] == "in" && v["msg"]["id"] == id && v["msg"]["method"].is_null())
                .expect("reply logged")["msg"]["result"]
                .clone()
        };
        assert_eq!(reply(101)["decision"], "accept");
        assert_eq!(reply(102)["decision"], "decline");
        assert_eq!(reply(103)["scope"], "session");
        assert_eq!(
            reply(103)["permissions"]["opaqueNativeToken"],
            "SECRET_NATIVE_GRANT_PROFILE"
        );
        assert_eq!(
            reply(104)["answers"]["q-secret"]["answers"],
            json!(["use-env"])
        );
        assert_eq!(reply(105)["action"], "accept");
        assert_eq!(reply(105)["content"], json!({"confirmed": true}));
        session.close().await.expect("close");
    }

    // 2. readonly_file wire replies for 301, 302, 303 (-32601), 304 across both policies.
    for policy in [
        ApprovalPolicy::Interactive,
        ApprovalPolicy::AutoApproveScoped,
    ] {
        let dir = TempDir::new("ro-wire");
        let log = dir.path().join("transcript.jsonl");
        let wrapper = make_wrapper(
            dir.path(),
            "fake-codex-wrapper.sh",
            &[("FAKE_CODEX_LOG", log.to_str().unwrap())],
        );
        let mut session = CodexDriver::with_binary(wrapper)
            .start_session(base_spec(dir.path(), AccessMode::ReadOnly, policy))
            .await
            .expect("start readonly");
        let mut rx = session.take_events().expect("take events");
        session
            .send_turn(TurnInput {
                text: "readonly_file".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            })
            .await
            .expect("send_turn");
        let events = drain_turn_events(&mut rx).await;
        let denied_count = events
            .iter()
            .filter(|e| matches!(
                e,
                NormalizedEvent::InteractionResolved { decision_id: Some(d), .. } if d == "deny_once"
            ))
            .count();
        assert_eq!(denied_count, 3);
        assert!(events.iter().any(|e| matches!(
            e,
            NormalizedEvent::Unknown { event_type, .. } if event_type == "vendor/unknownReverseRequest"
        )));

        let transcript = read_jsonl_log(&log);
        assert_eq!(
            transcript
                .iter()
                .find(|v| v["dir"] == "in" && v["msg"]["method"] == "thread/start")
                .expect("thread/start")["msg"]["params"]["sandbox"],
            "read-only"
        );
        let reply = |id: i64| -> &Value {
            transcript
                .iter()
                .find(|v| v["dir"] == "in" && v["msg"]["id"] == id && v["msg"]["method"].is_null())
                .expect("reply logged")
        };
        assert_eq!(reply(301)["msg"]["result"]["decision"], "decline");
        assert_eq!(reply(302)["msg"]["result"]["permissions"], json!({}));
        assert_eq!(reply(304)["msg"]["result"]["permissions"], json!({}));
        assert_eq!(reply(303)["msg"]["error"]["code"], -32601);
        session.close().await.expect("close");
    }
}

#[tokio::test]
async fn auto_scoped_mix_enforces_ten_decisions_including_grant_root_escape() {
    let dir = TempDir::new("auto-scoped");
    let log = dir.path().join("transcript.jsonl");
    let wrapper = make_wrapper(
        dir.path(),
        "fake-codex-wrapper.sh",
        &[("FAKE_CODEX_LOG", log.to_str().unwrap())],
    );
    let mut session = CodexDriver::with_binary(wrapper)
        .start_session(base_spec(
            dir.path(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::AutoApproveScoped,
        ))
        .await
        .expect("start session");
    let mut rx = session.take_events().expect("take events");
    session
        .send_turn(TurnInput {
            text: "auto_scoped_mix".to_owned(),
            effort: None,
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("send_turn");
    let events = drain_turn_events(&mut rx).await;
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, NormalizedEvent::InteractionRequested { .. }))
            .count(),
        10
    );
    let decisions: Vec<Option<String>> = events
        .iter()
        .filter_map(|e| match e {
            NormalizedEvent::InteractionResolved { decision_id, .. } => Some(decision_id.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        decisions,
        vec![
            Some("allow_once".to_owned()), // 201 inside workspace file
            Some("deny_once".to_owned()),  // 202 ../escape.rs
            Some("deny_once".to_owned()),  // 203 command prompt requests sandbox escape
            Some("deny_once".to_owned()),  // 204 /etc cmd
            Some("deny_once".to_owned()),  // 205 permissions
            Some("deny_once".to_owned()),  // 206 elicitation
            Some("deny_once".to_owned()),  // 207 user question
            Some("deny_once".to_owned()),  // 208 networkApprovalContext command
            Some("deny_once".to_owned()),  // 209 grantRoot=/etc escapes workspace
            Some("deny_once".to_owned()),  // 210 nested kind.move_path=/etc/escaped.rs
        ]
    );
    let transcript = read_jsonl_log(&log);
    let reply = |id: i64| -> Value {
        transcript
            .iter()
            .find(|v| v["dir"] == "in" && v["msg"]["id"] == id && v["msg"]["method"].is_null())
            .expect("reply logged")["msg"]["result"]
            .clone()
    };
    assert_eq!(reply(201)["decision"], "accept");
    assert_eq!(reply(202)["decision"], "decline");
    assert_eq!(reply(203)["decision"], "decline");
    assert_eq!(reply(204)["decision"], "decline");
    assert_eq!(reply(205)["permissions"], json!({}));
    assert_eq!(reply(206)["action"], "decline");
    assert_eq!(reply(207)["answers"], json!({}));
    assert_eq!(reply(208)["decision"], "decline");
    assert_eq!(reply(209)["decision"], "decline");
    assert_eq!(reply(210)["decision"], "decline");
    session.close().await.expect("close");
}
