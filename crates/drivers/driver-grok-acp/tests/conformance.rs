//! Shared base and constraint conformance suite executed against `GrokAcpDriver`
//! + `fake_grok_acp.py`, plus negative-control and final-answer fallback tests.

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
use driver_grok_acp::{DRIVER_ID, GrokAcpDriver};
use serde_json::json;

fn fake_grok_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fake_grok_acp.py")
}

struct WrapperDir(TestTempDir);

impl WrapperDir {
    fn new() -> Self {
        Self(TestTempDir::new("grok-conf"))
    }

    fn make_wrapper(&self, name: &str, envs: &[(&str, &str)]) -> PathBuf {
        let script = self.0.join(name);
        let mut lines = vec!["#!/bin/sh".to_owned()];
        for (k, v) in envs {
            lines.push(format!("export {k}='{}'", v.replace('\'', "'\\''")));
        }
        lines.push(format!(
            "exec python3 '{}' \"$@\"",
            fake_grok_bin().display()
        ));
        fs::write(&script, lines.join("\n") + "\n").expect("write wrapper");
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).expect("chmod wrapper");
        script
    }
}

struct GrokConformanceFactory {
    wrappers: WrapperDir,
}

impl GrokConformanceFactory {
    fn new() -> Self {
        Self {
            wrappers: WrapperDir::new(),
        }
    }
}

const GROK_DENIED_ENV_VARS: [&str; 2] = ["XAI_API_KEY", "CURSOR_API_KEY"];
const GROK_PRESERVED_ENV_VARS: [&str; 8] = [
    "OPENAI_API_KEY",
    "ANTHROPIC_API_KEY",
    "CLAUDE_API_KEY",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "NODE_OPTIONS",
    "VERCEL_OIDC_TOKEN",
    "AI_GATEWAY_API_KEY",
];

impl ConformanceDriverFactory for GrokConformanceFactory {
    fn driver_id(&self) -> &'static str {
        DRIVER_ID
    }

    fn fake_binary(&self) -> PathBuf {
        fake_grok_bin()
    }

    fn driver_for_binary(&self, binary: PathBuf) -> Box<dyn AgentDriver> {
        Box::new(GrokAcpDriver::with_binary(binary))
    }

    fn denied_env_vars(&self) -> &[&'static str] {
        &GROK_DENIED_ENV_VARS
    }

    fn preserved_env_vars(&self) -> &[&'static str] {
        &GROK_PRESERVED_ENV_VARS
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
            model: Some("grok-4.7".to_owned()),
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
        let efforts = vec![
            "low".to_owned(),
            "medium".to_owned(),
            "high".to_owned(),
            "xhigh".to_owned(),
        ];
        ConformanceExpectations {
            expected_cli_version: Some("2.0.21-fake".to_owned()),
            features: DriverFeatures {
                output_schema: OutputSchemaSupport::PromptValidated,
                model_scope: SettingScope::Session,
                effort_scope: SettingScope::Session,
                interactive_approval: Some(true),
                mcp_injection: Some(true),
                resume: Some(true),
                non_persistent_history: Some(false),
                read_roots: Some(false),
                web_tool_mode: WebToolMode::Unknown,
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
                        id: "grok-4.7".to_owned(),
                        display_name: "Grok 4.7".to_owned(),
                        efforts: efforts.clone(),
                    },
                    ModelDescriptor {
                        id: "grok-4.20-reasoning".to_owned(),
                        display_name: "Grok 4.20 Reasoning".to_owned(),
                        efforts,
                    },
                ],
                modes: vec!["default".to_owned(), "plan".to_owned(), "ask".to_owned()],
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
            resume_session_id: "grok-resumed-conformance".to_owned(),
        }
    }
}

impl ConstraintConformanceFactory for GrokConformanceFactory {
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
            supports_web_search_urls: true,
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
                    &[("FAKE_GROK_AUTH_MODE", "usage_billed")],
                );
                Some(Box::new(GrokAcpDriver::with_binary(bin)))
            }
            ConstraintFaultMode::UnenforcedSandbox => None,
            ConstraintFaultMode::UnremovableWebSearch => Some(self.driver()),
            ConstraintFaultMode::McpAttachFailure => {
                let bin = self.wrappers.make_wrapper(
                    "fault-mcp-attach.sh",
                    &[("FAKE_GROK_MCP_ATTACH_FAIL", "caller_mcp")],
                );
                Some(Box::new(GrokAcpDriver::with_binary(bin)))
            }
        }
    }
}

#[tokio::test]
async fn grok_passes_full_shared_base_conformance_suite() {
    if !run_seeded_env_subtest(
        "grok_passes_full_shared_base_conformance_suite",
        &GROK_DENIED_ENV_VARS,
        &GROK_PRESERVED_ENV_VARS,
    )
    .expect("seeded env subtest")
    {
        return;
    }

    let factory = GrokConformanceFactory::new();
    let report = run_all_base_scenarios(&factory)
        .await
        .expect("GrokAcpDriver must pass all 10 shared base conformance scenarios");
    assert_eq!(report.driver_id, DRIVER_ID);
    assert_eq!(report.passed_count(), 10);
    assert_eq!(report.failed_count(), 0);
}

#[tokio::test]
async fn grok_passes_full_shared_constraint_conformance_suite() {
    let factory = GrokConformanceFactory::new();
    let report = run_all_constraint_scenarios(&factory)
        .await
        .expect("GrokAcpDriver must pass all 8 shared constraint conformance scenarios");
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

struct SabotagedGrokFactory {
    inner: GrokConformanceFactory,
    fault: FaultInjection,
}

impl SabotagedGrokFactory {
    fn new(fault: FaultInjection) -> Self {
        Self {
            inner: GrokConformanceFactory::new(),
            fault,
        }
    }
}

impl ConformanceDriverFactory for SabotagedGrokFactory {
    fn driver_id(&self) -> &'static str {
        self.inner.driver_id()
    }
    fn fake_binary(&self) -> PathBuf {
        self.inner.fake_binary()
    }
    fn driver_for_binary(&self, binary: PathBuf) -> Box<dyn AgentDriver> {
        Box::new(SabotagedGrokDriver {
            inner: GrokAcpDriver::with_binary(binary),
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

impl ConstraintConformanceFactory for SabotagedGrokFactory {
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

struct SabotagedGrokDriver {
    inner: GrokAcpDriver,
    fault: FaultInjection,
}

#[async_trait]
impl AgentDriver for SabotagedGrokDriver {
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
                let mut saw_denial = false;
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
                                saw_denial = true;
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
async fn deploy_grok_negative_control_violated_invariants_fail_conformance_suite() {
    let eof_err = scenario_05_process_exit_ordering_invariant(&SabotagedGrokFactory::new(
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

    let submit_err = scenario_06_failed_submission_invariant(&SabotagedGrokFactory::new(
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
        &SabotagedGrokFactory::new(FaultInjection::RewriteDenialCompletedToFailed),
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

    let err_code_err = scenario_09_classified_errors_and_native_code(&SabotagedGrokFactory::new(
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
        &SabotagedGrokFactory::new(FaultInjection::OmitBinaryVersion),
    )
    .await
    .expect_err("omitting driver_binary.version must fail constraint scenario 11");
    assert_eq!(
        ver_err.scenario,
        "11_effective_settings_baseline_and_binary_identity"
    );
    assert!(
        ver_err.message.contains("driver_binary.version"),
        "unexpected failure message: {ver_err}"
    );

    let leak_err = scenario_16_caller_mcp_attachment_allow_rule_and_secret_redaction(
        &SabotagedGrokFactory::new(FaultInjection::LeakMcpSecretInEvents),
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

    let ta_err = scenario_17_extended_tool_activity_record(&SabotagedGrokFactory::new(
        FaultInjection::DropDeniedToolActivity,
    ))
    .await
    .expect_err("dropping denied ToolActivity must fail constraint scenario 17");
    assert_eq!(ta_err.scenario, "17_extended_tool_activity_record");
    assert!(
        ta_err.message.contains("denied ToolActivity"),
        "unexpected failure message: {ta_err}"
    );

    let edit_err = scenario_18_unattended_workspace_editing_contract(&SabotagedGrokFactory::new(
        FaultInjection::InjectInteractionInWorkspaceEdit,
    ))
    .await
    .expect_err("requesting caller interaction in workspace edit must fail scenario 18");
    assert_eq!(
        edit_err.scenario,
        "18_unattended_workspace_editing_contract"
    );
    assert!(
        edit_err.message.contains("requested caller interaction"),
        "unexpected failure message: {edit_err}"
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

fn plain_turn(text: &str) -> TurnInput {
    TurnInput {
        text: text.to_owned(),
        effort: None,
        attachments: Vec::new(),
        output_schema_override: None,
    }
}

#[tokio::test]
async fn final_answer_without_streamed_chunks_emits_assistant_message() {
    let dir = WrapperDir::new();
    let driver = GrokAcpDriver::with_binary(fake_grok_bin());
    let factory = GrokConformanceFactory::new();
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
        .send_turn(plain_turn("prompt_content_only"))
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
        .expect("AssistantMessage from prompt content");
    let done1 = evs1
        .iter()
        .position(|e| {
            matches!(
                e,
                NormalizedEvent::TurnCompleted {
                    turn_id,
                    status: TurnTerminalStatus::Completed,
                    error: None
                } if turn_id == &ack1.turn_id
            )
        })
        .expect("TurnCompleted");
    assert!(started1 < msg1 && msg1 < done1, "ordering: {evs1:?}");

    let ack2 = session
        .send_turn(plain_turn("prompt_text_only"))
        .await
        .expect("send_turn prompt_text_only");
    let evs2 = drain_turn(&mut rx).await;
    assert!(
        !evs2
            .iter()
            .any(|e| matches!(e, NormalizedEvent::TextDelta { .. })),
        "expected zero TextDelta events: {evs2:?}"
    );
    assert!(evs2.iter().any(|e| matches!(
        e,
        NormalizedEvent::AssistantMessage { turn_id, text, .. }
            if turn_id == &ack2.turn_id && text == "Direct response text"
    )));

    let ack3 = session
        .send_turn(plain_turn("agent_message_update_only"))
        .await
        .expect("send_turn agent_message_update_only");
    let evs3 = drain_turn(&mut rx).await;
    assert!(
        !evs3
            .iter()
            .any(|e| matches!(e, NormalizedEvent::TextDelta { .. })),
        "expected zero TextDelta events: {evs3:?}"
    );
    assert!(evs3.iter().any(|e| matches!(
        e,
        NormalizedEvent::AssistantMessage { turn_id, text, .. }
            if turn_id == &ack3.turn_id && text == "Update message only"
    )));

    // 4. `_x.ai/*` vendor notifications emitted on `basic_stream` are dropped silently (no Unknown).
    let ack4 = session
        .send_turn(plain_turn("basic_stream"))
        .await
        .expect("send_turn basic_stream");
    let evs4 = drain_turn(&mut rx).await;
    assert!(evs4.iter().any(|e| matches!(
        e,
        NormalizedEvent::TurnCompleted { turn_id, status: TurnTerminalStatus::Completed, .. }
            if turn_id == &ack4.turn_id
    )));
    assert!(
        !evs4.iter().any(|e| matches!(
            e,
            NormalizedEvent::Unknown { event_type, .. } if event_type.contains("_x.ai")
        )),
        "_x.ai/* vendor notifications must be silently ignored: {evs4:?}"
    );

    session.close().await.expect("close");
}
