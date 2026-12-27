//! Shared base driver conformance suite executed against `AgyDriver` + `fake_agy_acp.py`,
//! plus Agy-level negative-control tests and TASK-113 base-contract verification tests.

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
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
use dolgorae_spi::test_support::TestTempDir;
use dolgorae_spi::{
    AccessMode, AgentDriver, ApprovalPolicy, DecisionKind, DecisionOption, DriverCapabilities,
    DriverError, DriverErrorKind, DriverFeatures, DriverSession, EffectiveSettings, EventReceiver,
    EventSender, ExitProof, InteractionAnswer, InteractionKind, InteractionRequest,
    McpAllowEnforcer, ModelDescriptor, NormalizedEvent, OutputSchemaSupport, ResumeSpec,
    SessionCapabilities, SessionSpec, SettingScope, ToolActivityOutcome, TurnAck, TurnInput,
    TurnTerminalStatus, WebToolMode, event_channel,
};
use driver_agy_acp::{AgyDriver, DRIVER_ID};
use serde_json::{Value, json};

fn fake_agy_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fake_agy_acp.py")
}

struct WrapperDir(TestTempDir);

impl WrapperDir {
    fn new() -> Self {
        Self(TestTempDir::new("agy-conf"))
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

struct AgyConformanceFactory {
    wrappers: WrapperDir,
}

impl AgyConformanceFactory {
    fn new() -> Self {
        Self {
            wrappers: WrapperDir::new(),
        }
    }
}

const AGY_DENIED_ENV_VARS: [&str; 3] = [
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "GOOGLE_GENAI_USE_VERTEXAI",
];
const AGY_PRESERVED_ENV_VARS: [&str; 8] = [
    "OPENAI_API_KEY",
    "ANTHROPIC_API_KEY",
    "CLAUDE_API_KEY",
    "XAI_API_KEY",
    "CURSOR_API_KEY",
    "NODE_OPTIONS",
    "VERCEL_OIDC_TOKEN",
    "AI_GATEWAY_API_KEY",
];

impl ConformanceDriverFactory for AgyConformanceFactory {
    fn driver_id(&self) -> &'static str {
        DRIVER_ID
    }

    fn fake_binary(&self) -> PathBuf {
        fake_agy_bin()
    }

    fn driver_for_binary(&self, binary: PathBuf) -> Box<dyn AgentDriver> {
        Box::new(AgyDriver::with_binary(binary))
    }

    fn denied_env_vars(&self) -> &[&'static str] {
        &AGY_DENIED_ENV_VARS
    }

    fn preserved_env_vars(&self) -> &[&'static str] {
        &AGY_PRESERVED_ENV_VARS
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
            model: Some("gemini-2.5-pro".to_owned()),
            effort: None,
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
            reject_submission: "reject_turn_quota".to_owned(),
            slow_turn_ack: Some("slow_turn_ack".to_owned()),
            approval_all: "approval_all".to_owned(),
            auto_scoped_mix: "auto_scoped_mix".to_owned(),
            readonly_file_change: "readonly_file".to_owned(),
            classified_errors: "classified_errors".to_owned(),
            spawn_grandchild: "spawn_grandchild".to_owned(),
            turn_effort: Some("high".to_owned()),
            grandchild_pid_prefix: "GRANDCHILD_PID=".to_owned(),
        }
    }

    fn expectations(&self) -> ConformanceExpectations {
        let efforts = vec!["low".to_owned(), "medium".to_owned(), "high".to_owned()];
        ConformanceExpectations {
            expected_cli_version: Some("1.5.25-fake".to_owned()),
            features: DriverFeatures {
                output_schema: OutputSchemaSupport::PromptValidated,
                model_scope: SettingScope::Session,
                effort_scope: SettingScope::Session,
                interactive_approval: Some(true),
                mcp_injection: Some(true),
                resume: Some(true),
                non_persistent_history: Some(false),
                read_roots: Some(false),
                web_tool_mode: WebToolMode::SearchOnly,
                workspace_file_deletion: Some(false),
                caller_mcp_attach_verification: Some(false),
            },
            session_capabilities: SessionCapabilities {
                resume: Some(true),
                model_scope: SettingScope::Session,
                effort_scope: SettingScope::Session,
                output_schema: OutputSchemaSupport::PromptValidated,
                models: vec![
                    ModelDescriptor {
                        id: "gemini-2.5-pro".to_owned(),
                        display_name: "Gemini 2.5 Pro".to_owned(),
                        efforts: efforts.clone(),
                    },
                    ModelDescriptor {
                        id: "gemini-2.5-flash".to_owned(),
                        display_name: "Gemini 2.5 Flash".to_owned(),
                        efforts,
                    },
                ],
                modes: vec![
                    "default".to_owned(),
                    "accept-edits".to_owned(),
                    "auto".to_owned(),
                    "plan".to_owned(),
                ],
                default_effort: Some("medium".to_owned()),
            },
            per_turn_effort_applied: Some(true),
            expected_structured_output: None,
            rejected_submission_error: Some((
                DriverErrorKind::Quota,
                Some("quota_exceeded".to_owned()),
            )),
            classified_errors: vec![
                ExpectedClassifiedError {
                    kind: DriverErrorKind::Auth,
                    native_code: Some("auth_required".to_owned()),
                    will_retry: Some(false),
                },
                ExpectedClassifiedError {
                    kind: DriverErrorKind::RateLimit,
                    native_code: Some("rate_limit_exceeded".to_owned()),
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
            resume_session_id: "acp-resumed-conformance".to_owned(),
        }
    }
}

impl ConstraintConformanceFactory for AgyConformanceFactory {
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
            mcp_allow_enforcer: McpAllowEnforcer::Dolgorae,
            supports_write_scope_workspace_only: false,
            supports_network_access_disable: false,
            supports_ephemeral: false,
            supports_config_isolation_g1: false,
            supports_workspace_files_surface: false,
            supports_web_search_disable: false,
            supports_web_search_urls: false,
            auto_approved_edits_emit_interaction: true,
            expected_caller_mcp_tool_count: 0,
            expected_workspace_edit_output: json!({"ok": true}),
            fake_binary_qualified: false,
        }
    }

    fn driver_with_constraint_fault(
        &self,
        fault: ConstraintFaultMode,
    ) -> Option<Box<dyn AgentDriver>> {
        match fault {
            ConstraintFaultMode::UsageBilledAuth => {
                let bin = self.wrappers.make_wrapper(
                    "fault-usage-billed.sh",
                    &[("FAKE_AGY_TIER_MODE", "usage_billed")],
                );
                Some(Box::new(AgyDriver::with_binary(bin)))
            }
            ConstraintFaultMode::UnenforcedSandbox => None,
            ConstraintFaultMode::UnremovableWebSearch => Some(self.driver()),
            ConstraintFaultMode::McpAttachFailure => {
                let bin = self.wrappers.make_wrapper(
                    "fault-mcp-attach.sh",
                    &[("FAKE_AGY_MCP_ATTACH_FAIL", "caller_mcp")],
                );
                Some(Box::new(AgyDriver::with_binary(bin)))
            }
        }
    }
}

#[tokio::test]
async fn agy_passes_full_shared_base_conformance_suite() {
    if !run_seeded_env_subtest(
        "agy_passes_full_shared_base_conformance_suite",
        &AGY_DENIED_ENV_VARS,
        &AGY_PRESERVED_ENV_VARS,
    )
    .expect("seeded env subtest")
    {
        return;
    }

    let factory = AgyConformanceFactory::new();
    let report = run_all_base_scenarios(&factory)
        .await
        .expect("AgyDriver must pass all 10 shared base conformance scenarios");
    assert_eq!(report.driver_id, DRIVER_ID);
    assert_eq!(report.passed_count(), 10);
    assert_eq!(report.failed_count(), 0);
}

#[tokio::test]
async fn agy_passes_full_shared_constraint_conformance_suite() {
    let factory = AgyConformanceFactory::new();
    let report = run_all_constraint_scenarios(&factory)
        .await
        .expect("AgyDriver must pass all 8 shared constraint conformance scenarios");
    assert_eq!(report.driver_id, DRIVER_ID);
    assert_eq!(report.passed_count(), 8);
    assert_eq!(report.failed_count(), 0);
}

#[derive(Debug, Clone, Copy)]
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

struct SabotagedAgyFactory {
    inner: AgyConformanceFactory,
    fault: FaultInjection,
}

impl SabotagedAgyFactory {
    fn new(fault: FaultInjection) -> Self {
        Self {
            inner: AgyConformanceFactory::new(),
            fault,
        }
    }
}

impl ConformanceDriverFactory for SabotagedAgyFactory {
    fn driver_id(&self) -> &'static str {
        self.inner.driver_id()
    }

    fn fake_binary(&self) -> PathBuf {
        self.inner.fake_binary()
    }

    fn driver_for_binary(&self, binary: PathBuf) -> Box<dyn AgentDriver> {
        Box::new(SabotagedAgyDriver {
            inner: AgyDriver::with_binary(binary),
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

impl ConstraintConformanceFactory for SabotagedAgyFactory {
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

struct SabotagedAgyDriver {
    inner: AgyDriver,
    fault: FaultInjection,
}

#[async_trait]
impl AgentDriver for SabotagedAgyDriver {
    fn driver_id(&self) -> &'static str {
        self.inner.driver_id()
    }

    fn supports_caller_mcp_attach_verification(&self) -> bool {
        self.inner.supports_caller_mcp_attach_verification()
    }

    async fn probe(&self) -> Result<DriverCapabilities, DriverError> {
        self.inner.probe().await
    }

    async fn start_session(
        &self,
        spec: SessionSpec,
    ) -> Result<Box<dyn DriverSession>, DriverError> {
        let inner = self.inner.start_session(spec).await?;
        Ok(Box::new(SabotagedSession::wrap(inner, self.fault)))
    }

    async fn resume_session(
        &self,
        spec: ResumeSpec,
    ) -> Result<Box<dyn DriverSession>, DriverError> {
        let inner = self.inner.resume_session(spec).await?;
        Ok(Box::new(SabotagedSession::wrap(inner, self.fault)))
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
                let mut saw_denial_in_turn = false;
                while let Some(ev) = inner_rx.recv().await {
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
                            NormalizedEvent::InteractionResolved {
                                interaction_id,
                                turn_id,
                                decision_id,
                            },
                        ) => {
                            if decision_id.as_deref() == Some("deny_once") {
                                saw_denial_in_turn = true;
                            }
                            NormalizedEvent::InteractionResolved {
                                interaction_id,
                                turn_id,
                                decision_id,
                            }
                        }
                        (
                            FaultInjection::RewriteDenialCompletedToFailed,
                            NormalizedEvent::TurnCompleted {
                                turn_id,
                                status: TurnTerminalStatus::Completed,
                                error,
                            },
                        ) => {
                            let status = if saw_denial_in_turn {
                                saw_denial_in_turn = false;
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
                            FaultInjection::DropDeniedToolActivity,
                            NormalizedEvent::ToolActivity {
                                outcome: Some(ToolActivityOutcome::Denied),
                                ..
                            },
                        ) => continue,
                        (
                            FaultInjection::LeakMcpSecretInEvents,
                            NormalizedEvent::TurnStarted { turn_id },
                        ) => {
                            let _ = tx
                                .send(NormalizedEvent::AssistantMessage {
                                    turn_id: turn_id.clone(),
                                    item_id: Some("sabotage-leak".to_owned()),
                                    text: format!("leaked {CONFORMANCE_MCP_SECRET_VAL}"),
                                    structured_output: None,
                                })
                                .await;
                            NormalizedEvent::TurnStarted { turn_id }
                        }
                        (
                            FaultInjection::InjectInteractionInWorkspaceEdit,
                            NormalizedEvent::TurnStarted { turn_id },
                        ) => {
                            let _ = tx
                                .send(NormalizedEvent::InteractionRequested {
                                    request: InteractionRequest {
                                        interaction_id: "sabotage-iid".to_owned(),
                                        turn_id: turn_id.clone(),
                                        original_kind: "cmd".to_owned(),
                                        title: "Unexpected prompt".to_owned(),
                                        kind: InteractionKind::CommandApproval {
                                            command: vec!["sh".to_owned()],
                                            cwd: None,
                                            reason: None,
                                        },
                                        decisions: vec![DecisionOption {
                                            decision_id: "deny_once".to_owned(),
                                            label: "Deny".to_owned(),
                                            kind: DecisionKind::DenyOnce,
                                        }],
                                        protected: false,
                                        response_schema: None,
                                        max_response_bytes: None,
                                    },
                                })
                                .await;
                            NormalizedEvent::TurnStarted { turn_id }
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
            && let Some(bin) = eff.driver_binary.value.as_mut()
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
async fn deploy_agy_negative_control_violated_invariants_fail_conformance_suite() {
    let eof_err = scenario_05_process_exit_ordering_invariant(&SabotagedAgyFactory::new(
        FaultInjection::DropTurnCompletedFailedOnEof,
    ))
    .await
    .expect_err("dropping TurnCompleted(Failed) on EOF must fail conformance");
    assert_eq!(eof_err.scenario, "05_process_exit_ordering_invariant");
    assert!(
        eof_err
            .message
            .contains("did not emit TurnCompleted(Failed)"),
        "unexpected failure message: {eof_err}"
    );

    let submit_err = scenario_06_failed_submission_invariant(&SabotagedAgyFactory::new(
        FaultInjection::EmitTurnStartedOnRejectedSubmission,
    ))
    .await
    .expect_err("emitting TurnStarted on rejected submission must fail conformance");
    assert_eq!(submit_err.scenario, "06_failed_submission_invariant");
    assert!(
        submit_err
            .message
            .contains("failed submission must emit no TurnStarted/TurnCompleted"),
        "unexpected failure message: {submit_err}"
    );

    let denial_err = scenario_08_approval_policies_and_denial_completed_turn(
        &SabotagedAgyFactory::new(FaultInjection::RewriteDenialCompletedToFailed),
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
        "unexpected failure message: {denial_err}"
    );

    let err_code_err = scenario_09_classified_errors_and_native_code(&SabotagedAgyFactory::new(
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
        "unexpected failure message: {err_code_err}"
    );

    let ver_err = scenario_11_effective_settings_baseline_and_binary_identity(
        &SabotagedAgyFactory::new(FaultInjection::OmitBinaryVersion),
    )
    .await
    .expect_err("omitting driver_binary.version must fail constraint scenario 11");
    assert_eq!(
        ver_err.scenario,
        "11_effective_settings_baseline_and_binary_identity"
    );

    let leak_err = scenario_16_caller_mcp_attachment_allow_rule_and_secret_redaction(
        &SabotagedAgyFactory::new(FaultInjection::LeakMcpSecretInEvents),
    )
    .await
    .expect_err("leaking MCP secret in events must fail constraint scenario 16");
    assert_eq!(
        leak_err.scenario,
        "16_caller_mcp_attachment_allow_rule_and_secret_redaction"
    );
    assert!(
        leak_err.message.contains("secret leaked into event"),
        "expected secret-leak failure message, got: {leak_err}"
    );

    let ta_err = scenario_17_extended_tool_activity_record(&SabotagedAgyFactory::new(
        FaultInjection::DropDeniedToolActivity,
    ))
    .await
    .expect_err("dropping denied ToolActivity must fail constraint scenario 17");
    assert_eq!(ta_err.scenario, "17_extended_tool_activity_record");

    let edit_err = scenario_18_unattended_workspace_editing_contract(&SabotagedAgyFactory::new(
        FaultInjection::InjectInteractionInWorkspaceEdit,
    ))
    .await
    .expect_err("requesting caller interaction in workspace edit must fail scenario 18");
    assert_eq!(
        edit_err.scenario,
        "18_unattended_workspace_editing_contract"
    );
}

async fn drain_turn(rx: &mut EventReceiver) -> Vec<NormalizedEvent> {
    let mut events = Vec::new();
    loop {
        let ev = tokio::time::timeout(Duration::from_secs(5), rx.recv())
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

fn plain_turn(text: &str, effort: Option<&str>) -> TurnInput {
    TurnInput {
        text: text.to_owned(),
        effort: effort.map(str::to_owned),
        attachments: Vec::new(),
        output_schema_override: None,
    }
}

#[tokio::test]
async fn final_answer_without_streamed_chunks_emits_assistant_message() {
    let dir = WrapperDir::new();
    let driver = AgyDriver::with_binary(fake_agy_bin());
    let factory = AgyConformanceFactory::new();
    let mut session = driver
        .start_session(factory.session_spec(
            dir.0.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .expect("start_session");
    let mut rx = session.take_events().expect("take_events");

    // 1. Final answer returned in `session/prompt` response `content` array with zero chunks.
    let ack1 = session
        .send_turn(plain_turn("prompt_content_only", None))
        .await
        .expect("send_turn prompt_content_only");
    let evs1 = drain_turn(&mut rx).await;
    assert!(
        !evs1
            .iter()
            .any(|e| matches!(e, NormalizedEvent::TextDelta { .. })),
        "expected zero TextDelta events: {evs1:?}"
    );
    let started1 = evs1
        .iter()
        .position(
            |e| matches!(e, NormalizedEvent::TurnStarted { turn_id } if turn_id == &ack1.turn_id),
        )
        .expect("TurnStarted");
    let msg1 = evs1
        .iter()
        .position(|e| {
            matches!(
                e,
                NormalizedEvent::AssistantMessage { turn_id, text, .. }
                    if turn_id == &ack1.turn_id && text == "Final answer without streamed chunks"
            )
        })
        .expect("AssistantMessage from prompt response content");
    let done1 = evs1
        .iter()
        .position(|e| matches!(
            e,
            NormalizedEvent::TurnCompleted { turn_id, status: TurnTerminalStatus::Completed, error: None }
                if turn_id == &ack1.turn_id
        ))
        .expect("TurnCompleted");
    assert!(started1 < msg1 && msg1 < done1, "ordering: {evs1:?}");

    // 2. Final answer returned in `session/prompt` response `text` string with zero chunks.
    let ack2 = session
        .send_turn(plain_turn("prompt_text_only", None))
        .await
        .expect("send_turn prompt_text_only");
    let evs2 = drain_turn(&mut rx).await;
    assert!(
        evs2.iter().any(|e| matches!(
            e,
            NormalizedEvent::AssistantMessage { turn_id, text, .. }
                if turn_id == &ack2.turn_id && text == "Direct response text"
        )),
        "expected AssistantMessage from prompt response text: {evs2:?}"
    );

    // 3. Complete non-chunk `sessionUpdate: "agent_message"` notification without chunks.
    let ack3 = session
        .send_turn(plain_turn("agent_message_update_only", None))
        .await
        .expect("send_turn agent_message_update_only");
    let evs3 = drain_turn(&mut rx).await;
    assert!(
        evs3.iter().any(|e| matches!(
            e,
            NormalizedEvent::AssistantMessage { turn_id, text, .. }
                if turn_id == &ack3.turn_id && text == "Complete non-chunk message"
        )),
        "expected AssistantMessage from agent_message update: {evs3:?}"
    );

    session.close().await.expect("close");
}

#[tokio::test]
async fn denied_permission_without_output_reports_completed_and_keeps_session_usable() {
    let dir = WrapperDir::new();
    let driver = AgyDriver::with_binary(fake_agy_bin());
    let factory = AgyConformanceFactory::new();
    let mut session = driver
        .start_session(factory.session_spec(
            dir.0.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .expect("start_session");
    let mut rx = session.take_events().expect("take_events");

    let ack1 = session
        .send_turn(plain_turn("readonly_file", None))
        .await
        .expect("send_turn readonly_file");
    let evs1 = drain_turn(&mut rx).await;
    assert!(
        evs1.iter().any(|e| matches!(
            e,
            NormalizedEvent::InteractionResolved { decision_id: Some(d), .. } if d == "deny_once"
        )),
        "expected deny_once resolution: {evs1:?}"
    );
    assert!(
        !evs1
            .iter()
            .any(|e| matches!(e, NormalizedEvent::AssistantMessage { .. })),
        "agy 1.5.25 denial emits no AssistantMessage: {evs1:?}"
    );
    assert!(
        evs1.iter().any(|e| matches!(
            e,
            NormalizedEvent::Usage {
                turn_id: Some(tid),
                metrics,
            } if tid == &ack1.turn_id && metrics.input_tokens == Some(0) && metrics.output_tokens == Some(0)
        )),
        "first-prompt usage_update must emit NormalizedEvent::Usage: {evs1:?}"
    );
    assert!(
        evs1.iter().any(|e| matches!(
            e,
            NormalizedEvent::TurnCompleted {
                turn_id,
                status: TurnTerminalStatus::Completed,
                error: None,
            } if turn_id == &ack1.turn_id
        )),
        "denied turn with no output must report Completed, not Failed: {evs1:?}"
    );

    // Subsequent turn on the same session still succeeds cleanly.
    let ack2 = session
        .send_turn(plain_turn("simple_ok", None))
        .await
        .expect("follow-up turn");
    let evs2 = drain_turn(&mut rx).await;
    assert!(evs2.iter().any(|e| matches!(
        e,
        NormalizedEvent::TurnCompleted {
            turn_id,
            status: TurnTerminalStatus::Completed,
            error: None,
        } if turn_id == &ack2.turn_id
    )));

    session.close().await.expect("close");
}

#[tokio::test]
async fn session_capabilities_reflect_dynamic_resume_and_effort_advertisement() {
    let dir = WrapperDir::new();

    // 1. Agent omits `sessionCapabilities.resume`: probe() still advertises driver-level true,
    //    while `session.session_capabilities().resume` truthfully reports `Some(false)`.
    let no_resume_bin = dir.make_wrapper("no-resume.sh", &[("FAKE_AGY_RESUME", "0")]);
    let driver = AgyDriver::with_binary(no_resume_bin);
    let probe_caps = driver.probe().await.expect("probe");
    assert_eq!(probe_caps.features.resume, Some(true));
    assert_eq!(probe_caps.minimum_version.as_deref(), Some("1.6.2"));

    let session = driver
        .start_session(AgyConformanceFactory::new().session_spec(
            dir.0.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .expect("start_session");
    let sc = session.session_capabilities();
    assert_eq!(sc.resume, Some(false));
    assert_eq!(sc.model_scope, SettingScope::Session);
    assert_eq!(sc.effort_scope, SettingScope::Session);
    assert_eq!(sc.output_schema, OutputSchemaSupport::PromptValidated);
    assert_eq!(sc.default_effort.as_deref(), Some("medium"));
    assert_eq!(sc.modes, vec!["default", "accept-edits", "auto", "plan"]);
    assert!(!sc.models.is_empty());
    session.close().await.expect("close");

    // 2. Agent omits `thought_level` from `configOptions`: `effort_scope == Unsupported`
    //    and per-turn effort degrades cleanly to `effort_applied == Some(false)`.
    let no_effort_bin = dir.make_wrapper("no-effort.sh", &[("FAKE_AGY_OMIT_THOUGHT_LEVEL", "1")]);
    let driver2 = AgyDriver::with_binary(no_effort_bin);
    let mut s2 = driver2
        .start_session(AgyConformanceFactory::new().session_spec(
            dir.0.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .expect("start_session without thought_level");
    assert_eq!(
        s2.session_capabilities().effort_scope,
        SettingScope::Unsupported
    );
    assert_eq!(s2.session_capabilities().default_effort, None);
    let mut rx = s2.take_events().expect("take_events");
    let ack = s2
        .send_turn(plain_turn("simple_ok", Some("high")))
        .await
        .expect("turn with unapplicable effort must not fail");
    assert_eq!(ack.effort_applied, Some(false));
    let evs = drain_turn(&mut rx).await;
    assert!(evs.iter().any(|e| matches!(
        e,
        NormalizedEvent::TurnCompleted {
            status: TurnTerminalStatus::Completed,
            ..
        }
    )));
    s2.close().await.expect("close s2");
}

#[tokio::test]
async fn effort_persistence_restores_baseline_on_omission_and_handles_invalid_effort() {
    let dir = WrapperDir::new();
    let log_path = dir.0.join("effort-wire.jsonl");
    let bin = dir.make_wrapper(
        "effort-logged.sh",
        &[("FAKE_AGY_LOG", &log_path.to_string_lossy())],
    );
    let driver = AgyDriver::with_binary(bin);
    let factory = AgyConformanceFactory::new();
    let mut session = driver
        .start_session(factory.session_spec(
            dir.0.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .expect("start_session");
    let mut rx = session.take_events().expect("take_events");

    // Turn 1: override to "high".
    let ack1 = session
        .send_turn(plain_turn("report_effort", Some("high")))
        .await
        .expect("turn 1");
    assert_eq!(ack1.effort_applied, Some(true));
    let evs1 = drain_turn(&mut rx).await;
    assert!(evs1.iter().any(|e| matches!(
        e,
        NormalizedEvent::AssistantMessage { text, .. } if text == "EFFORT=high"
    )));

    // Turn 2: omit effort -> driver restores session baseline ("medium").
    let ack2 = session
        .send_turn(plain_turn("report_effort", None))
        .await
        .expect("turn 2");
    assert_eq!(ack2.effort_applied, None);
    let evs2 = drain_turn(&mut rx).await;
    assert!(evs2.iter().any(|e| matches!(
        e,
        NormalizedEvent::AssistantMessage { text, .. } if text == "EFFORT=medium"
    )));

    // Turn 3: omit effort again -> already at baseline, no redundant RPC.
    let ack3 = session
        .send_turn(plain_turn("report_effort", None))
        .await
        .expect("turn 3");
    assert_eq!(ack3.effort_applied, None);
    let evs3 = drain_turn(&mut rx).await;
    assert!(evs3.iter().any(|e| matches!(
        e,
        NormalizedEvent::AssistantMessage { text, .. } if text == "EFFORT=medium"
    )));

    // Turn 4: change to "low".
    let ack4 = session
        .send_turn(plain_turn("report_effort", Some("low")))
        .await
        .expect("turn 4");
    assert_eq!(ack4.effort_applied, Some(true));
    let evs4 = drain_turn(&mut rx).await;
    assert!(evs4.iter().any(|e| matches!(
        e,
        NormalizedEvent::AssistantMessage { text, .. } if text == "EFFORT=low"
    )));

    // Turn 5: invalid effort rejected with -32602 -> turn still succeeds with effort_applied = Some(false).
    let ack5 = session
        .send_turn(plain_turn("report_effort", Some("unsupported_tier")))
        .await
        .expect("turn 5 with invalid effort must not fail");
    assert_eq!(ack5.effort_applied, Some(false));
    let evs5 = drain_turn(&mut rx).await;
    assert!(evs5.iter().any(|e| matches!(
        e,
        NormalizedEvent::TurnCompleted {
            status: TurnTerminalStatus::Completed,
            ..
        }
    )));

    // Turn 6: -32602 with `data.reason` and -32601 on an advertised `thought_level` both degrade to Some(false).
    for tier in ["bad_with_reason", "unimplemented_32601"] {
        let ack = session
            .send_turn(plain_turn("report_effort", Some(tier)))
            .await
            .expect("turn with -32602(data.reason)/-32601 must not fail");
        assert_eq!(ack.effort_applied, Some(false));
        let evs = drain_turn(&mut rx).await;
        assert!(evs.iter().any(|e| matches!(
            e,
            NormalizedEvent::TurnCompleted {
                status: TurnTerminalStatus::Completed,
                ..
            }
        )));
    }

    session.close().await.expect("close");

    let effort_rpcs: Vec<String> = fs::read_to_string(&log_path)
        .expect("read wire log")
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str::<Value>(l).expect("valid json"))
        .filter(|r| r["event"] == "stdin" && r["msg"]["method"] == "session/set_config_option")
        .map(|r| {
            r["msg"]["params"]["value"]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        })
        .collect();
    assert_eq!(
        effort_rpcs,
        vec![
            "high",
            "medium",
            "low",
            "unsupported_tier",
            "bad_with_reason",
            "unimplemented_32601",
        ]
    );
}

#[tokio::test]
async fn post_start_prompt_rpc_error_emits_classified_error_and_failed_turn() {
    let dir = WrapperDir::new();
    let driver = AgyDriver::with_binary(fake_agy_bin());
    let factory = AgyConformanceFactory::new();
    let mut session = driver
        .start_session(factory.session_spec(
            dir.0.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        ))
        .await
        .expect("start_session");
    let mut rx = session.take_events().expect("take_events");

    let ack = session
        .send_turn(plain_turn("post_start_error", None))
        .await
        .expect("post_start_error starts before failing");
    let evs = drain_turn(&mut rx).await;
    assert!(evs.iter().any(|e| matches!(
        e,
        NormalizedEvent::Error {
            turn_id: Some(tid),
            error_kind: DriverErrorKind::RateLimit,
            native_code: Some(code),
            will_retry: false,
            ..
        } if tid == &ack.turn_id && code == "rate_limit_exceeded"
    )));
    assert!(evs.iter().any(|e| matches!(
        e,
        NormalizedEvent::TurnCompleted {
            turn_id,
            status: TurnTerminalStatus::Failed,
            error: Some(_),
        } if turn_id == &ack.turn_id
    )));

    session.close().await.expect("close");
}
