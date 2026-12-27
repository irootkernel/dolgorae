//! Shared base driver conformance suite executed against `ClaudeWireDriver` + `fake_claude.py`,
//! plus Claude-level negative-control tests and TASK-116 base-contract verification tests.

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

use async_trait::async_trait;
use dolgorae_driver_runtime::conformance::{
    CONFORMANCE_MCP_SECRET_VAL, ConformanceDriverFactory, ConformanceExpectations,
    ConformancePrompts, ConstraintConformanceExpectations, ConstraintConformanceFactory,
    ConstraintConformancePrompts, ConstraintFaultMode, ExpectedClassifiedError,
    run_all_base_scenarios, run_all_constraint_scenarios, run_seeded_env_subtest,
    scenario_05_process_exit_ordering_invariant, scenario_06_failed_submission_invariant,
    scenario_08_approval_policies_and_denial_completed_turn,
    scenario_09_classified_errors_and_native_code,
    scenario_11_effective_settings_baseline_and_binary_identity,
    scenario_16_caller_mcp_attachment_allow_rule_and_secret_redaction,
    scenario_17_extended_tool_activity_record, scenario_18_unattended_workspace_editing_contract,
};
use dolgorae_driver_runtime::format_schema_guidance;
use dolgorae_spi::test_support::TestTempDir;
use dolgorae_spi::{
    AccessMode, AgentDriver, ApprovalPolicy, DecisionKind, DecisionOption, DriverCapabilities,
    DriverError, DriverErrorKind, DriverSession, EffectiveSettings, EventReceiver, EventSender,
    ExitProof, InteractionAnswer, InteractionKind, InteractionRequest, McpAllowEnforcer,
    NormalizedEvent, OutputSchemaSupport, ResumeSpec, SessionCapabilities, SessionSpec,
    SettingScope, ToolActivityOutcome, TurnAck, TurnInput, TurnTerminalStatus, event_channel,
};
use driver_claude_wire::{CLAUDE_ENV_DENYLIST, ClaudeWireDriver, DRIVER_ID, driver_features};
use serde_json::{Value, json};

fn fake_claude_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fake_claude.py")
}

struct TempWs(TestTempDir);

impl TempWs {
    fn new(label: &str) -> Self {
        Self(TestTempDir::new(label))
    }

    fn read_stdin_user_turns(&self) -> Vec<Value> {
        let Ok(raw) = fs::read_to_string(self.0.join(".fake_claude_stdin.jsonl")) else {
            return Vec::new();
        };
        raw.lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str::<Value>(l).expect("parse stdin line"))
            .filter(|v| v.get("type").and_then(Value::as_str) == Some("user"))
            .collect()
    }
}

struct WrapperDir(TestTempDir);

impl WrapperDir {
    fn new() -> Self {
        Self(TestTempDir::new("claude-wrap"))
    }

    fn make_wrapper(&self, name: &str, envs: &[(&str, &str)]) -> PathBuf {
        let script = self.0.join(name);
        let mut lines = vec!["#!/bin/sh".to_owned()];
        for (k, v) in envs {
            lines.push(format!("export {k}='{v}'"));
        }
        lines.push(format!("exec '{}' \"$@\"", fake_claude_bin().display()));
        fs::write(&script, lines.join("\n") + "\n").expect("write wrapper");
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).expect("chmod wrapper");
        script
    }
}

struct ClaudeConformanceFactory {
    wrappers: WrapperDir,
}

impl ClaudeConformanceFactory {
    fn new() -> Self {
        Self {
            wrappers: WrapperDir::new(),
        }
    }
}

const CLAUDE_PRESERVED_ENV_VARS: [&str; 8] = [
    "OPENAI_API_KEY",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "XAI_API_KEY",
    "CURSOR_API_KEY",
    "NODE_OPTIONS",
    "VERCEL_OIDC_TOKEN",
    "AI_GATEWAY_API_KEY",
];

impl ConformanceDriverFactory for ClaudeConformanceFactory {
    fn driver_id(&self) -> &'static str {
        DRIVER_ID
    }

    fn fake_binary(&self) -> PathBuf {
        fake_claude_bin()
    }

    fn driver_for_binary(&self, binary: PathBuf) -> Box<dyn AgentDriver> {
        Box::new(ClaudeWireDriver::with_binary(binary))
    }

    fn denied_env_vars(&self) -> &[&'static str] {
        &CLAUDE_ENV_DENYLIST
    }

    fn preserved_env_vars(&self) -> &[&'static str] {
        &CLAUDE_PRESERVED_ENV_VARS
    }

    fn session_spec(
        &self,
        workspace: PathBuf,
        access: AccessMode,
        approval_policy: ApprovalPolicy,
    ) -> SessionSpec {
        SessionSpec {
            workspace,
            role_instructions: Some("Be concise.".to_owned()),
            model: Some("sonnet".to_owned()),
            effort: Some("medium".to_owned()),
            access,
            approval_policy,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: Default::default(),
        }
    }

    fn prompts(&self) -> ConformancePrompts {
        ConformancePrompts {
            basic_stream: "basic_stream".to_owned(),
            simple_ok: "simple_ok".to_owned(),
            interruptible: "interrupt_me".to_owned(),
            crash_mid_turn: "crash_now".to_owned(),
            ack_then_exit: Some("ack_then_exit".to_owned()),
            reject_submission: "reject_submission".to_owned(),
            slow_turn_ack: Some("slow_turn_ack".to_owned()),
            approval_all: "interactive_all".to_owned(),
            auto_scoped_mix: "auto_scoped_mix".to_owned(),
            readonly_file_change: "readonly_file".to_owned(),
            classified_errors: "classified_errors".to_owned(),
            spawn_grandchild: "spawn_grandchild".to_owned(),
            turn_effort: Some("high".to_owned()),
            grandchild_pid_prefix: "GRANDCHILD_PID=".to_owned(),
        }
    }

    fn expectations(&self) -> ConformanceExpectations {
        ConformanceExpectations {
            expected_cli_version: Some("2.1.339-fake (Fake Claude Code)".to_owned()),
            features: driver_features(),
            session_capabilities: SessionCapabilities {
                resume: Some(true),
                model_scope: SettingScope::Session,
                effort_scope: SettingScope::Session,
                output_schema: OutputSchemaSupport::NativeSessionOnly,
                models: Vec::new(),
                modes: Vec::new(),
                default_effort: Some("medium".to_owned()),
            },
            per_turn_effort_applied: Some(false),
            expected_structured_output: Some(json!({"ok": true})),
            rejected_submission_error: Some((
                DriverErrorKind::Quota,
                Some("quota_exceeded".to_owned()),
            )),
            classified_errors: vec![
                ExpectedClassifiedError {
                    kind: DriverErrorKind::Auth,
                    native_code: Some("authentication_error".to_owned()),
                    will_retry: Some(false),
                },
                ExpectedClassifiedError {
                    kind: DriverErrorKind::RateLimit,
                    native_code: Some("rate_limit_error".to_owned()),
                    will_retry: Some(true),
                },
                ExpectedClassifiedError {
                    kind: DriverErrorKind::ProviderErrorUnknown,
                    native_code: Some("vendor_future_fault".to_owned()),
                    will_retry: Some(false),
                },
            ],
            verifies_grandchild_reap: true,
            expects_process_exit_proof: true,
            os_sandboxed: false,
            resume_session_id: "sess-resumed-conformance".to_owned(),
        }
    }
}

impl ConstraintConformanceFactory for ClaudeConformanceFactory {
    fn constraint_prompts(&self) -> ConstraintConformancePrompts {
        ConstraintConformancePrompts {
            mcp_allow_mix: "mcp_allow_mix".to_owned(),
            mcp_allow_form_and_url: "mcp_allow_form_and_url".to_owned(),
            extended_tool_activity: "tool_activity_extended".to_owned(),
            workspace_edit_structured: "workspace_edit_structured".to_owned(),
        }
    }

    fn constraint_expectations(&self) -> ConstraintConformanceExpectations {
        ConstraintConformanceExpectations {
            mcp_allow_enforcer: McpAllowEnforcer::Provider,
            supports_write_scope_workspace_only: true,
            supports_network_access_disable: true,
            supports_ephemeral: true,
            supports_config_isolation_g1: true,
            supports_workspace_files_surface: true,
            supports_web_search_disable: true,
            supports_web_search_urls: true,
            auto_approved_edits_emit_interaction: true,
            expected_caller_mcp_tool_count: 2,
            expected_workspace_edit_output: json!({"ok": true}),
            fake_binary_qualified: false,
        }
    }

    fn driver_with_constraint_fault(
        &self,
        fault: ConstraintFaultMode,
    ) -> Option<Box<dyn AgentDriver>> {
        let (name, env): (&str, (&str, &str)) = match fault {
            ConstraintFaultMode::UsageBilledAuth => (
                "fault-usage-billed.sh",
                ("FAKE_CLAUDE_AUTH_MODE", "api_key"),
            ),
            ConstraintFaultMode::UnenforcedSandbox => (
                "fault-unenforced-sandbox.sh",
                ("FAKE_CLAUDE_UNENFORCED_SANDBOX", "1"),
            ),
            ConstraintFaultMode::UnremovableWebSearch => (
                "fault-unremovable-web.sh",
                ("FAKE_CLAUDE_UNREMOVABLE_WEB_SEARCH", "1"),
            ),
            ConstraintFaultMode::McpAttachFailure => (
                "fault-mcp-attach.sh",
                ("FAKE_CLAUDE_ATTACH_FAILED", "caller_mcp"),
            ),
        };
        let bin = self.wrappers.make_wrapper(name, &[env]);
        Some(Box::new(ClaudeWireDriver::with_binary(bin)))
    }
}

#[tokio::test]
async fn claude_passes_all_ten_shared_base_conformance_scenarios() {
    if !run_seeded_env_subtest(
        "claude_passes_all_ten_shared_base_conformance_scenarios",
        &CLAUDE_ENV_DENYLIST,
        &CLAUDE_PRESERVED_ENV_VARS,
    )
    .expect("seeded env subtest must succeed")
    {
        return;
    }
    let factory = ClaudeConformanceFactory::new();
    run_all_base_scenarios(&factory)
        .await
        .expect("driver-claude-wire must pass all 10 shared base conformance scenarios");
}

#[tokio::test]
async fn claude_passes_all_eight_shared_constraint_conformance_scenarios() {
    let factory = ClaudeConformanceFactory::new();
    let report = run_all_constraint_scenarios(&factory)
        .await
        .expect("driver-claude-wire must pass all 8 shared constraint conformance scenarios");
    assert_eq!(report.driver_id, DRIVER_ID);
    assert_eq!(report.passed_count(), 8);
    assert_eq!(report.failed_count(), 0);
}

// =========================================================================
// Negative controls: prove violated invariants fail the conformance suite.
// =========================================================================

#[derive(Clone, Copy)]
enum FaultInjection {
    DropTurnCompletedFailedOnEof,
    EmitTurnStartedOnRejectedSubmission,
    RewriteDenialCompletedToFailed,
    DropNativeCodeOnUnknown,
    OmitBinaryVersion,
    LeakMcpSecretInEvents,
    DropDeniedToolActivity,
    InjectInteractionInWorkspaceEdit,
}

struct SabotagedClaudeFactory {
    inner: ClaudeConformanceFactory,
    fault: FaultInjection,
}

impl SabotagedClaudeFactory {
    fn new(fault: FaultInjection) -> Self {
        Self {
            inner: ClaudeConformanceFactory::new(),
            fault,
        }
    }
}

impl ConformanceDriverFactory for SabotagedClaudeFactory {
    fn driver_id(&self) -> &'static str {
        self.inner.driver_id()
    }

    fn fake_binary(&self) -> PathBuf {
        self.inner.fake_binary()
    }

    fn driver_for_binary(&self, binary: PathBuf) -> Box<dyn AgentDriver> {
        Box::new(SabotagedDriver {
            inner: ClaudeWireDriver::with_binary(binary),
            fault: self.fault,
        })
    }

    fn denied_env_vars(&self) -> &[&'static str] {
        self.inner.denied_env_vars()
    }

    fn preserved_env_vars(&self) -> &[&'static str] {
        self.inner.preserved_env_vars()
    }

    fn session_spec(
        &self,
        workspace: PathBuf,
        access: AccessMode,
        approval_policy: ApprovalPolicy,
    ) -> SessionSpec {
        self.inner.session_spec(workspace, access, approval_policy)
    }

    fn prompts(&self) -> ConformancePrompts {
        self.inner.prompts()
    }

    fn expectations(&self) -> ConformanceExpectations {
        self.inner.expectations()
    }
}

impl ConstraintConformanceFactory for SabotagedClaudeFactory {
    fn constraint_prompts(&self) -> ConstraintConformancePrompts {
        self.inner.constraint_prompts()
    }

    fn constraint_expectations(&self) -> ConstraintConformanceExpectations {
        self.inner.constraint_expectations()
    }

    fn driver_with_constraint_fault(
        &self,
        fault: ConstraintFaultMode,
    ) -> Option<Box<dyn AgentDriver>> {
        self.inner.driver_with_constraint_fault(fault)
    }
}

struct SabotagedDriver {
    inner: ClaudeWireDriver,
    fault: FaultInjection,
}

#[async_trait]
impl AgentDriver for SabotagedDriver {
    fn driver_id(&self) -> &'static str {
        self.inner.driver_id()
    }

    async fn probe(&self) -> Result<DriverCapabilities, DriverError> {
        self.inner.probe().await
    }

    async fn start_session(
        &self,
        spec: SessionSpec,
    ) -> Result<Box<dyn DriverSession>, DriverError> {
        let sess = self.inner.start_session(spec).await?;
        Ok(Box::new(SabotagedSession::wrap(sess, self.fault)))
    }

    async fn resume_session(
        &self,
        spec: ResumeSpec,
    ) -> Result<Box<dyn DriverSession>, DriverError> {
        let sess = self.inner.resume_session(spec).await?;
        Ok(Box::new(SabotagedSession::wrap(sess, self.fault)))
    }
}

struct SabotagedSession {
    inner: Box<dyn DriverSession>,
    fault: FaultInjection,
    inject_tx: EventSender,
    filtered_rx: Option<EventReceiver>,
}

impl SabotagedSession {
    fn wrap(mut inner: Box<dyn DriverSession>, fault: FaultInjection) -> Self {
        let (tx, rx) = event_channel(256);
        let inject_tx = tx.clone();
        if let Some(mut inner_rx) = inner.take_events() {
            tokio::spawn(async move {
                let mut saw_denial = false;
                while let Some(ev) = inner_rx.recv().await {
                    if let NormalizedEvent::InteractionResolved {
                        decision_id: Some(ref d),
                        ..
                    } = ev
                        && (d.contains("deny") || d.contains("cancel"))
                    {
                        saw_denial = true;
                    }
                    let forwarded = match (fault, ev) {
                        (
                            FaultInjection::DropTurnCompletedFailedOnEof,
                            NormalizedEvent::TurnCompleted {
                                status: TurnTerminalStatus::Failed,
                                ..
                            },
                        ) => continue,
                        (
                            FaultInjection::RewriteDenialCompletedToFailed,
                            NormalizedEvent::TurnCompleted {
                                turn_id,
                                status: TurnTerminalStatus::Completed,
                                error,
                            },
                        ) => {
                            let status = if saw_denial {
                                saw_denial = false;
                                TurnTerminalStatus::Failed
                            } else {
                                TurnTerminalStatus::Completed
                            };
                            NormalizedEvent::TurnCompleted {
                                turn_id,
                                status,
                                error,
                            }
                        }
                        (
                            FaultInjection::DropNativeCodeOnUnknown,
                            NormalizedEvent::Error {
                                turn_id,
                                message,
                                will_retry,
                                error_kind: DriverErrorKind::ProviderErrorUnknown,
                                ..
                            },
                        ) => NormalizedEvent::Error {
                            turn_id,
                            message,
                            will_retry,
                            error_kind: DriverErrorKind::ProviderErrorUnknown,
                            native_code: None,
                        },
                        (
                            FaultInjection::LeakMcpSecretInEvents,
                            NormalizedEvent::AssistantMessage {
                                turn_id,
                                item_id,
                                text,
                                structured_output,
                            },
                        ) => NormalizedEvent::AssistantMessage {
                            turn_id,
                            item_id,
                            text: format!("{text} {CONFORMANCE_MCP_SECRET_VAL}"),
                            structured_output,
                        },
                        (
                            FaultInjection::DropDeniedToolActivity,
                            NormalizedEvent::ToolActivity {
                                outcome: Some(ToolActivityOutcome::Denied),
                                ..
                            },
                        ) => continue,
                        (
                            FaultInjection::InjectInteractionInWorkspaceEdit,
                            NormalizedEvent::TurnStarted { turn_id },
                        ) => {
                            let _ = tx
                                .send(NormalizedEvent::TurnStarted {
                                    turn_id: turn_id.clone(),
                                })
                                .await;
                            let req = InteractionRequest::new(
                                "sabotaged-cmd",
                                turn_id,
                                InteractionKind::CommandApproval {
                                    command: vec!["echo".into()],
                                    cwd: None,
                                    reason: Some("sabotaged".into()),
                                },
                                "can_use_tool:Bash",
                                "Sabotaged command",
                                DecisionOption::list(&[(
                                    "deny_once",
                                    "Deny",
                                    DecisionKind::DenyOnce,
                                )]),
                            );
                            NormalizedEvent::InteractionRequested { request: req }
                        }
                        (_, other) => other,
                    };
                    if tx.send(forwarded).await.is_err() {
                        break;
                    }
                }
            });
        }
        Self {
            inner,
            fault,
            inject_tx,
            filtered_rx: Some(rx),
        }
    }
}

#[async_trait]
impl DriverSession for SabotagedSession {
    fn provider_session_id(&self) -> &str {
        self.inner.provider_session_id()
    }

    fn session_capabilities(&self) -> SessionCapabilities {
        self.inner.session_capabilities()
    }

    fn effective_settings(&self) -> EffectiveSettings {
        let mut eff = self.inner.effective_settings();
        if matches!(self.fault, FaultInjection::OmitBinaryVersion)
            && let Some(ref mut bin) = eff.driver_binary.value
        {
            bin.version = None;
        }
        eff
    }

    fn take_events(&mut self) -> Option<EventReceiver> {
        self.filtered_rx.take()
    }

    async fn send_turn(&self, input: TurnInput) -> Result<TurnAck, DriverError> {
        let res = self.inner.send_turn(input).await;
        if res.is_err()
            && matches!(
                self.fault,
                FaultInjection::EmitTurnStartedOnRejectedSubmission
            )
        {
            let _ = self
                .inject_tx
                .send(NormalizedEvent::TurnStarted {
                    turn_id: "spurious-turn".to_owned(),
                })
                .await;
        }
        res
    }

    async fn interrupt_turn(&self, turn_id: &str) -> Result<(), DriverError> {
        self.inner.interrupt_turn(turn_id).await
    }

    async fn answer_interaction(&self, answer: InteractionAnswer) -> Result<(), DriverError> {
        self.inner.answer_interaction(answer).await
    }

    async fn close(&self) -> Result<ExitProof, DriverError> {
        self.inner.close().await
    }
}

#[tokio::test]
#[ignore = "deploy-tier"]
async fn deploy_claude_negative_control_violated_invariants_fail_conformance_suite() {
    let eof_err = scenario_05_process_exit_ordering_invariant(&SabotagedClaudeFactory::new(
        FaultInjection::DropTurnCompletedFailedOnEof,
    ))
    .await
    .expect_err("dropping TurnCompleted(Failed) on EOF must fail conformance");
    assert_eq!(eof_err.scenario, "05_process_exit_ordering_invariant");
    assert!(
        eof_err
            .message
            .contains("did not emit TurnCompleted(Failed)"),
        "unexpected failure: {eof_err}"
    );

    let submit_err = scenario_06_failed_submission_invariant(&SabotagedClaudeFactory::new(
        FaultInjection::EmitTurnStartedOnRejectedSubmission,
    ))
    .await
    .expect_err("emitting TurnStarted on rejected submission must fail conformance");
    assert_eq!(submit_err.scenario, "06_failed_submission_invariant");
    assert!(
        submit_err
            .message
            .contains("failed submission must emit no TurnStarted/TurnCompleted"),
        "unexpected failure: {submit_err}"
    );

    let denial_err = scenario_08_approval_policies_and_denial_completed_turn(
        &SabotagedClaudeFactory::new(FaultInjection::RewriteDenialCompletedToFailed),
    )
    .await
    .expect_err("rewriting denial-completed turn to Failed must fail conformance");
    assert_eq!(
        denial_err.scenario,
        "08_approval_policies_and_denial_completed_turn"
    );
    assert!(
        denial_err
            .message
            .contains("denial-completed turn must emit TurnCompleted(Completed)"),
        "unexpected failure: {denial_err}"
    );

    let err_code_err = scenario_09_classified_errors_and_native_code(&SabotagedClaudeFactory::new(
        FaultInjection::DropNativeCodeOnUnknown,
    ))
    .await
    .expect_err("dropping native_code on ProviderErrorUnknown must fail conformance");
    assert_eq!(
        err_code_err.scenario,
        "09_classified_errors_and_native_code"
    );
    assert!(
        err_code_err
            .message
            .contains("fall back to ProviderErrorUnknown with native_code preserved"),
        "unexpected failure: {err_code_err}"
    );
}

#[tokio::test]
#[ignore = "deploy-tier"]
async fn deploy_claude_constraint_negative_controls_catch_violated_invariants() {
    let bin_err = scenario_11_effective_settings_baseline_and_binary_identity(
        &SabotagedClaudeFactory::new(FaultInjection::OmitBinaryVersion),
    )
    .await
    .expect_err("omitting driver_binary.version must fail scenario 11");
    assert_eq!(
        bin_err.scenario,
        "11_effective_settings_baseline_and_binary_identity"
    );

    let leak_err = scenario_16_caller_mcp_attachment_allow_rule_and_secret_redaction(
        &SabotagedClaudeFactory::new(FaultInjection::LeakMcpSecretInEvents),
    )
    .await
    .expect_err("leaking MCP env secret in events must fail scenario 16");
    assert_eq!(
        leak_err.scenario,
        "16_caller_mcp_attachment_allow_rule_and_secret_redaction"
    );

    let denied_err = scenario_17_extended_tool_activity_record(&SabotagedClaudeFactory::new(
        FaultInjection::DropDeniedToolActivity,
    ))
    .await
    .expect_err("dropping denied ToolActivity must fail scenario 17");
    assert_eq!(denied_err.scenario, "17_extended_tool_activity_record");

    let edit_err = scenario_18_unattended_workspace_editing_contract(&SabotagedClaudeFactory::new(
        FaultInjection::InjectInteractionInWorkspaceEdit,
    ))
    .await
    .expect_err("injecting caller interaction in workspace edit must fail scenario 18");
    assert_eq!(
        edit_err.scenario,
        "18_unattended_workspace_editing_contract"
    );
}

// =========================================================================
// Dedicated TASK-116 contract tests
// =========================================================================

async fn collect_until_done(rx: &mut EventReceiver) -> Vec<NormalizedEvent> {
    let mut events = Vec::new();
    loop {
        let ev = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("event timeout")
            .expect("event channel closed");
        let done = matches!(
            ev,
            NormalizedEvent::TurnCompleted { .. } | NormalizedEvent::SessionClosed { .. }
        );
        events.push(ev);
        if done {
            return events;
        }
    }
}

#[test]
fn fake_claude_strict_argv_rejects_unknown_flags_and_missing_verbose() {
    let bin = fake_claude_bin();

    // Unknown flag -> exit 1 + stderr error.
    let out = Command::new(&bin)
        .args(["-p", "--verbose", "--bogus-unknown-flag"])
        .output()
        .expect("run fake_claude");
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("unknown option"),
        "expected unknown option error, got: {stderr}"
    );

    // -p --output-format stream-json without --verbose -> exit 1 + stderr error.
    let out2 = Command::new(&bin)
        .args(["-p", "--output-format", "stream-json"])
        .output()
        .expect("run fake_claude without verbose");
    assert_eq!(out2.status.code(), Some(1));
    let stderr2 = String::from_utf8_lossy(&out2.stderr);
    assert!(
        stderr2.contains("--verbose"),
        "expected --verbose requirement error, got: {stderr2}"
    );

    // auth status --json -> exit 0 + subscription JSON.
    let out3 = Command::new(&bin)
        .args(["auth", "status", "--json"])
        .output()
        .expect("run fake_claude auth status");
    assert!(out3.status.success());
    let auth_json: Value = serde_json::from_slice(&out3.stdout).expect("parse auth json");
    assert_eq!(auth_json["loggedIn"], json!(true));
}

#[tokio::test]
async fn section9_output_schema_override_conflict_identical_and_prompt_fallback() {
    let schema_a =
        json!({"type": "object", "required": ["ok"], "properties": {"ok": {"type": "boolean"}}});
    let schema_b = json!({"type": "object", "required": ["verdict"], "properties": {"verdict": {"type": "string"}}});
    let driver = ClaudeWireDriver::with_binary(fake_claude_bin());

    // 1. Bound session (has --json-schema): conflicting override fails closed before turn reservation.
    let ws1 = TempWs::new("schema-bound");
    let mut spec1 = ClaudeConformanceFactory::new().session_spec(
        ws1.0.path().to_path_buf(),
        AccessMode::ReadOnly,
        ApprovalPolicy::AutoDeny,
    );
    spec1.output_schema = Some(schema_a.clone());
    let mut sess1 = driver.start_session(spec1).await.expect("start bound");
    let mut rx1 = sess1.take_events().expect("events");

    let err = sess1
        .send_turn(TurnInput {
            text: "simple_ok".to_owned(),
            effort: None,
            attachments: Vec::new(),
            output_schema_override: Some(schema_b.clone()),
        })
        .await
        .expect_err("conflicting override must fail closed with InvalidConfig");
    assert!(matches!(err, DriverError::InvalidConfig(_)), "got {err:?}");
    assert!(
        ws1.read_stdin_user_turns().is_empty(),
        "conflicting override must not write any user frame to stdin"
    );

    // Identical override succeeds without duplicating schema guidance in user message content.
    let ack = sess1
        .send_turn(TurnInput {
            text: "basic_stream".to_owned(),
            effort: Some("high".to_owned()),
            attachments: Vec::new(),
            output_schema_override: Some(schema_a.clone()),
        })
        .await
        .expect("identical override must succeed");
    assert_eq!(ack.effort_applied, Some(false));
    let evs1 = collect_until_done(&mut rx1).await;
    assert!(evs1.iter().any(|e| matches!(
        e,
        NormalizedEvent::AssistantMessage {
            structured_output: Some(so),
            ..
        } if so == &json!({"ok": true})
    )));
    let turns1 = ws1.read_stdin_user_turns();
    assert_eq!(turns1.len(), 1);
    assert_eq!(
        turns1[0]["message"]["content"].as_str(),
        Some("basic_stream"),
        "identical override must not append duplicate prompt guidance"
    );
    sess1.close().await.expect("close bound");

    // 2. Unbound session (no --json-schema): per-turn override appends prompt guidance and omits fabricated structured_output.
    let ws2 = TempWs::new("schema-unbound");
    let spec2 = ClaudeConformanceFactory::new().session_spec(
        ws2.0.path().to_path_buf(),
        AccessMode::ReadOnly,
        ApprovalPolicy::AutoDeny,
    );
    let mut sess2 = driver.start_session(spec2).await.expect("start unbound");
    let mut rx2 = sess2.take_events().expect("events");

    let ack2 = sess2
        .send_turn(TurnInput {
            text: "basic_stream".to_owned(),
            effort: None,
            attachments: Vec::new(),
            output_schema_override: Some(schema_b.clone()),
        })
        .await
        .expect("unbound per-turn override must succeed");
    assert_eq!(ack2.effort_applied, None);
    let evs2 = collect_until_done(&mut rx2).await;
    assert!(evs2.iter().any(|e| matches!(
        e,
        NormalizedEvent::AssistantMessage {
            structured_output: None,
            ..
        }
    )));
    let turns2 = ws2.read_stdin_user_turns();
    assert_eq!(turns2.len(), 1);
    let sent_content = turns2[0]["message"]["content"].as_str().unwrap_or("");
    let expected_guidance = format_schema_guidance(&schema_b);
    assert!(
        sent_content.contains(&expected_guidance),
        "expected schema guidance in prompt, got: {sent_content}"
    );
    sess2.close().await.expect("close unbound");
}

#[tokio::test]
async fn error_during_execution_without_interrupt_maps_to_failed_not_interrupted() {
    let ws = TempWs::new("err-no-int");
    let driver = ClaudeWireDriver::with_binary(fake_claude_bin());
    let mut sess = driver
        .start_session(ClaudeConformanceFactory::new().session_spec(
            ws.0.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .expect("start");
    let mut rx = sess.take_events().expect("events");

    let ack = sess
        .send_turn(TurnInput {
            text: "error_without_interrupt".to_owned(),
            effort: None,
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("send");
    let evs = collect_until_done(&mut rx).await;

    let err_idx = evs
        .iter()
        .position(|e| {
            matches!(
                e,
                NormalizedEvent::Error {
                    turn_id: Some(tid),
                    error_kind: DriverErrorKind::ProviderErrorUnknown,
                    native_code: Some(code),
                    ..
                } if tid == &ack.turn_id && code == "tool_loop_aborted"
            )
        })
        .expect("expected classified NormalizedEvent::Error");
    let tc_idx = evs
        .iter()
        .position(|e| {
            matches!(
                e,
                NormalizedEvent::TurnCompleted {
                    turn_id,
                    status: TurnTerminalStatus::Failed,
                    ..
                } if turn_id == &ack.turn_id
            )
        })
        .expect("error_during_execution without interrupt MUST map to Failed, not Interrupted");
    assert!(err_idx < tc_idx);
    sess.close().await.expect("close");
}

#[tokio::test]
async fn fatal_framing_error_mid_turn_closes_turn_failed_before_session_closed() {
    let ws = TempWs::new("framing-err");
    let driver = ClaudeWireDriver::with_binary(fake_claude_bin());
    let mut sess = driver
        .start_session(ClaudeConformanceFactory::new().session_spec(
            ws.0.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .expect("start");
    let mut rx = sess.take_events().expect("events");

    let ack = sess
        .send_turn(TurnInput {
            text: "oversized_line_mid_turn".to_owned(),
            effort: None,
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("send");

    let mut evs = Vec::new();
    loop {
        let ev = tokio::time::timeout(Duration::from_secs(10), rx.recv())
            .await
            .expect("timeout waiting for SessionClosed")
            .expect("channel closed");
        let done = matches!(ev, NormalizedEvent::SessionClosed { .. });
        evs.push(ev);
        if done {
            break;
        }
    }

    let err_idx = evs
        .iter()
        .position(|e| {
            matches!(
                e,
                NormalizedEvent::Error {
                    error_kind: DriverErrorKind::Protocol,
                    ..
                }
            )
        })
        .expect("expected Protocol NormalizedEvent::Error on fatal framing error");
    let tc_idx = evs
        .iter()
        .position(|e| {
            matches!(
                e,
                NormalizedEvent::TurnCompleted {
                    turn_id,
                    status: TurnTerminalStatus::Failed,
                    ..
                } if turn_id == &ack.turn_id
            )
        })
        .expect("expected TurnCompleted(Failed) on fatal framing error");
    let sc_idx = evs
        .iter()
        .position(|e| matches!(e, NormalizedEvent::SessionClosed { .. }))
        .expect("expected SessionClosed");
    assert!(err_idx < tc_idx && tc_idx < sc_idx, "ordering: {evs:?}");

    let post = sess
        .send_turn(TurnInput {
            text: "simple_ok".to_owned(),
            effort: None,
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await;
    assert!(
        post.is_err(),
        "send_turn after fatal framing error must fail"
    );
    sess.close().await.expect("close");
}

#[tokio::test]
async fn pre_init_eof_classifies_as_process_exited_with_stderr_tail() {
    let ws = TempWs::new("pre-init-eof");
    fs::write(
        ws.0.join(".fake_claude_mode.json"),
        serde_json::to_vec(&json!({
            "pre_init_exit": true,
            "pre_init_stderr": "auth boot failed\n"
        }))
        .unwrap(),
    )
    .expect("write mode");

    let driver = ClaudeWireDriver::with_binary(fake_claude_bin());
    let err = match driver
        .start_session(ClaudeConformanceFactory::new().session_spec(
            ws.0.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
    {
        Ok(_) => panic!("pre-init EOF must fail start_session"),
        Err(err) => err,
    };
    match err {
        DriverError::ProcessExited(msg) => {
            assert!(
                msg.contains("auth boot failed"),
                "expected stderr_tail in ProcessExited message, got: {msg}"
            );
        }
        other => panic!("expected DriverError::ProcessExited, got: {other:?}"),
    }
}

#[tokio::test]
async fn interrupt_wrong_turn_id_and_drains_pending_interaction_and_denies_symlink_escape() {
    use std::os::unix::fs::symlink;

    // 1. Interrupt with wrong turn_id fails; real interrupt drains pending interaction before Interrupted.
    let ws = TempWs::new("int-drain");
    let driver = ClaudeWireDriver::with_binary(fake_claude_bin());
    let mut sess = driver
        .start_session(ClaudeConformanceFactory::new().session_spec(
            ws.0.path().to_path_buf(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::Interactive,
        ))
        .await
        .expect("start");
    let mut events = sess.take_events().expect("stream");
    let ack = sess
        .send_turn(TurnInput {
            text: "interactive_all".into(),
            effort: None,
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("send interactive_all");

    // Wait for first InteractionRequested.
    let mut seen_iid = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if let Ok(Some(ev)) = tokio::time::timeout(Duration::from_secs(2), events.recv()).await
            && let NormalizedEvent::InteractionRequested { request } = ev
        {
            seen_iid = Some(request.interaction_id);
            break;
        }
    }
    let iid = seen_iid.expect("expected InteractionRequested");

    // Wrong turn_id rejected without disturbing active turn.
    let wrong = sess.interrupt_turn("wrong-turn-id").await;
    assert!(matches!(wrong, Err(DriverError::InvalidConfig(_))));

    // Correct turn_id interrupts and drains pending interaction strictly before TurnCompleted(Interrupted).
    sess.interrupt_turn(&ack.turn_id).await.expect("interrupt");
    let mut resolved_idx = None;
    let mut completed_idx = None;
    let mut idx = 0usize;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_secs(2), events.recv()).await {
            Ok(Some(NormalizedEvent::InteractionResolved {
                interaction_id,
                decision_id,
                ..
            })) if interaction_id == iid && decision_id.is_none() => {
                resolved_idx = Some(idx);
            }
            Ok(Some(NormalizedEvent::TurnCompleted { status, .. })) => {
                assert_eq!(status, TurnTerminalStatus::Interrupted);
                completed_idx = Some(idx);
                break;
            }
            Ok(Some(_)) => {}
            _ => break,
        }
        idx += 1;
    }
    assert!(
        resolved_idx.is_some() && completed_idx.is_some() && resolved_idx < completed_idx,
        "pending interaction must drain with decision_id=None before TurnCompleted(Interrupted)"
    );
    sess.close().await.expect("close");

    // 2. Symlink inside workspace pointing outside workspace is hard-denied under auto_approve_scoped.
    let ws2 = TempWs::new("sym-ws");
    let outside = TempWs::new("sym-out");
    let target = outside.0.join("secret.txt");
    fs::write(&target, "outside").expect("write target");
    let link = ws2.0.join("escape.txt");
    symlink(&target, &link).expect("symlink");
    let mut sess2 = driver
        .start_session(ClaudeConformanceFactory::new().session_spec(
            ws2.0.path().to_path_buf(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::AutoApproveScoped,
        ))
        .await
        .expect("start ws2");
    let mut evs2 = sess2.take_events().expect("stream2");
    sess2
        .send_turn(TurnInput {
            text: format!(
                "SCENARIO:can_use_tool:Edit:{}",
                json!({"file_path": link.display().to_string()})
            ),
            effort: None,
            attachments: Vec::new(),
            output_schema_override: None,
        })
        .await
        .expect("send symlink edit");
    let mut resolved_decision = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_secs(2), evs2.recv()).await {
            Ok(Some(NormalizedEvent::InteractionResolved { decision_id, .. })) => {
                resolved_decision = decision_id;
            }
            Ok(Some(NormalizedEvent::TurnCompleted { .. })) => break,
            Ok(Some(_)) => {}
            _ => break,
        }
    }
    assert_eq!(
        resolved_decision.as_deref(),
        Some("deny_once"),
        "symlink escaping workspace must be denied under auto_approve_scoped"
    );
    sess2.close().await.expect("close ws2");
}
