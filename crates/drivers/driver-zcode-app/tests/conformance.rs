//! Shared conformance suite (base scenarios 01 to 10, constraint scenarios 11 to 18) against
//! `ZcodeAppDriver` and `fake_zcode_app.py`, plus negative controls that prove the suite notices
//! a broken driver.

mod support;

use std::collections::BTreeMap;
use std::path::PathBuf;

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
use dolgorae_spi::{
    AccessMode, AgentDriver, ApprovalPolicy, Constraint, DriverCapabilities, DriverError,
    DriverErrorKind, DriverFeatures, DriverSession, EffectiveSettings, EventReceiver, EventSender,
    ExitProof, InteractionAnswer, InteractionKind, McpAllowEnforcer, ModelDescriptor,
    NormalizedEvent, OutputSchemaSupport, ResumeSpec, SessionCapabilities, SessionConstraints,
    SessionSpec, SettingScope, ToolActivityOutcome, TurnAck, TurnInput, TurnTerminalStatus,
    WebToolMode, event_channel,
};
use driver_zcode_app::{DRIVER_ID, ZcodeAppDriver, ZcodeInstall};
use serde_json::json;
use support::{FakeInstall, MODEL, session_spec, test_file};

/// For the base scenarios, the fake is a `DOLGORAE_ZCODE_BIN` override, so that the suite can
/// wrap it. The constraint scenarios need the characterized version and isolated sessions.
struct ZcodeFactory {
    install: FakeInstall,
    fault: Option<Fault>,
    /// Set for the constraint scenarios: an installation that uses a usage-billed connection.
    usage_billed: Option<FakeInstall>,
}

impl ZcodeFactory {
    fn new(fault: Option<Fault>) -> Self {
        Self {
            install: FakeInstall::new(),
            fault,
            usage_billed: None,
        }
    }

    fn for_constraints(fault: Option<Fault>) -> Self {
        let usage_billed = FakeInstall::new();
        usage_billed.write_settings(&json!({
            "providerFamilyDomain": "zai",
            "providerFamilyConnectionSelections": {"zai": {"kind": "usage_billed"}},
        }));
        let factory = Self {
            usage_billed: Some(usage_billed),
            ..Self::new(fault)
        };
        factory.install.configure(json!({"version": "0.18.4"}));
        factory
    }
}

const ZCODE_DENIED_ENV_VARS: [&str; 8] = [
    "ZCODE_RUNTIME_ENV",
    "ZCODE_BASE_URL",
    "ZAI_OAUTH_ORIGIN",
    "ZAI_PRODUCTION_OAUTH_CLIENT_ID",
    "ZAI_BUSINESS_BASE_URL",
    "ZAI_TEST_BASE_URL",
    "BIGMODEL_API_BASE_URL",
    "BIGMODEL_TEST_API_BASE_URL",
];
const ZCODE_PRESERVED_ENV_VARS: [&str; 16] = [
    "OPENAI_API_KEY",
    "OPENAI_BASE_URL",
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_AUTH_TOKEN",
    "ANTHROPIC_BASE_URL",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "GOOGLE_GENERATIVE_AI_API_KEY",
    "XAI_API_KEY",
    "CURSOR_API_KEY",
    "ZAI_API_KEY",
    "GLM_API_KEY",
    "BIGMODEL_API_KEY",
    "AI_GATEWAY_API_KEY",
    "VERCEL_OIDC_TOKEN",
    "NODE_OPTIONS",
];

impl ConformanceDriverFactory for ZcodeFactory {
    fn driver_id(&self) -> &'static str {
        DRIVER_ID
    }

    fn fake_binary(&self) -> PathBuf {
        test_file("fake_zcode_app.py")
    }

    fn driver_for_binary(&self, binary: PathBuf) -> Box<dyn AgentDriver> {
        let driver = ZcodeAppDriver::with_install(ZcodeInstall {
            bin: self.usage_billed.is_none().then_some(binary),
            ..self.install.install()
        })
        .accept_unsigned_bundle();
        match self.fault {
            None => Box::new(driver),
            Some(fault) => Box::new(FaultyDriver {
                inner: driver,
                fault,
            }),
        }
    }

    fn denied_env_vars(&self) -> &[&'static str] {
        &ZCODE_DENIED_ENV_VARS
    }

    fn preserved_env_vars(&self) -> &[&'static str] {
        &ZCODE_PRESERVED_ENV_VARS
    }

    fn session_spec(
        &self,
        workspace: PathBuf,
        access: AccessMode,
        approval_policy: ApprovalPolicy,
    ) -> SessionSpec {
        // The suite compares tool paths with the workspace as it spelled it, which on macOS goes
        // through the /var symlink. The driver itself starts ZCode in the canonical directory.
        let alias = workspace.to_string_lossy().into_owned();
        let mut constraints = SessionConstraints::default();
        if self.usage_billed.is_some() {
            // Scenario 16 injects MCP servers, and scenario 15 asks for read roots without
            // restricting the tools. Both can only be enforced with these constraints.
            constraints.config_isolation = Some(Constraint::required(true));
            constraints.network_access =
                (access == AccessMode::ReadOnly).then(|| Constraint::required(false));
        }
        SessionSpec {
            role_instructions: Some("Be concise.".to_owned()),
            model: Some(MODEL.to_owned()),
            access,
            approval_policy,
            env: BTreeMap::from([("FAKE_ZCODE_WORKSPACE_ALIAS".to_owned(), alias)]),
            constraints,
            ..session_spec(workspace)
        }
    }

    fn prompts(&self) -> ConformancePrompts {
        ConformancePrompts {
            basic_stream: "basic_stream".to_owned(),
            simple_ok: "simple_ok".to_owned(),
            interruptible: "interrupt_me".to_owned(),
            crash_mid_turn: "crash_now".to_owned(),
            ack_then_exit: Some("ack_then_exit".to_owned()),
            reject_submission: "reject_turn".to_owned(),
            slow_turn_ack: Some("slow_turn_ack".to_owned()),
            approval_all: "approval_all".to_owned(),
            auto_scoped_mix: "auto_scoped_mix".to_owned(),
            readonly_file_change: "readonly_file".to_owned(),
            classified_errors: "classified_errors".to_owned(),
            spawn_grandchild: "spawn_grandchild".to_owned(),
            turn_effort: Some("max".to_owned()),
            grandchild_pid_prefix: "GRANDCHILD_PID=".to_owned(),
        }
    }

    fn expectations(&self) -> ConformanceExpectations {
        let model = |id: &str| ModelDescriptor {
            id: id.to_owned(),
            display_name: id.to_owned(),
            efforts: ["low", "high", "max"].map(str::to_owned).to_vec(),
        };
        let classified = |kind, code: &str, will_retry| ExpectedClassifiedError {
            kind,
            native_code: Some(code.to_owned()),
            will_retry: Some(will_retry),
        };
        ConformanceExpectations {
            expected_cli_version: Some("0.18.4-fake".to_owned()),
            features: DriverFeatures {
                output_schema: OutputSchemaSupport::PromptValidated,
                model_scope: SettingScope::Session,
                effort_scope: SettingScope::Session,
                interactive_approval: Some(true),
                mcp_injection: Some(true),
                resume: Some(true),
                non_persistent_history: Some(false),
                read_roots: Some(true),
                web_tool_mode: WebToolMode::SearchOnly,
                workspace_file_deletion: Some(false),
                caller_mcp_attach_verification: Some(false),
            },
            session_capabilities: SessionCapabilities {
                resume: Some(true),
                model_scope: SettingScope::Session,
                effort_scope: SettingScope::Session,
                output_schema: OutputSchemaSupport::PromptValidated,
                // The usage-billed model of the fake catalog must not be listed.
                models: vec![model("GLM-5.4"), model("GLM-5.3")],
                modes: vec!["build".to_owned()],
                default_effort: Some("max".to_owned()),
            },
            per_turn_effort_applied: Some(true),
            expected_structured_output: None,
            rejected_submission_error: Some((
                DriverErrorKind::ProviderErrorUnknown,
                Some("-32603".to_owned()),
            )),
            classified_errors: vec![
                classified(DriverErrorKind::RateLimit, "rate_limited", true),
                classified(
                    DriverErrorKind::ProviderErrorUnknown,
                    "vendor_future_fault",
                    true,
                ),
                classified(DriverErrorKind::Auth, "auth_failed", false),
            ],
            verifies_grandchild_reap: true,
            expects_process_exit_proof: true,
            os_sandboxed: false,
            resume_session_id: "session-resumed".to_owned(),
        }
    }
}

impl ConstraintConformanceFactory for ZcodeFactory {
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
            supports_write_scope_workspace_only: true,
            supports_network_access_disable: true,
            supports_ephemeral: false,
            supports_config_isolation_g1: true,
            supports_workspace_files_surface: true,
            supports_web_search_disable: true,
            supports_web_search_urls: true,
            auto_approved_edits_emit_interaction: true,
            expected_caller_mcp_tool_count: 0,
            expected_workspace_edit_output: json!({"ok": true}),
            fake_binary_qualified: true,
        }
    }

    fn driver_with_constraint_fault(
        &self,
        fault: ConstraintFaultMode,
    ) -> Option<Box<dyn AgentDriver>> {
        match fault {
            ConstraintFaultMode::UsageBilledAuth => {
                Some(Box::new(self.usage_billed.as_ref()?.driver()))
            }
            // The driver decides before ZCode starts, so ZCode cannot change these results, and
            // it has no report of a failed MCP attachment. `zcode_constraints.rs` covers the
            // sessions in which the driver cannot enforce a constraint.
            ConstraintFaultMode::UnenforcedSandbox
            | ConstraintFaultMode::UnremovableWebSearch
            | ConstraintFaultMode::McpAttachFailure => None,
        }
    }
}

#[tokio::test]
async fn zcode_passes_full_shared_constraint_conformance_suite() {
    let report = run_all_constraint_scenarios(&ZcodeFactory::for_constraints(None))
        .await
        .expect("ZcodeAppDriver must pass all 8 shared constraint scenarios");
    assert_eq!(report.driver_id, DRIVER_ID);
    assert_eq!((report.passed_count(), report.failed_count()), (8, 0));
}

#[tokio::test]
async fn zcode_passes_full_shared_base_conformance_suite() {
    if !run_seeded_env_subtest(
        "zcode_passes_full_shared_base_conformance_suite",
        &ZCODE_DENIED_ENV_VARS,
        &ZCODE_PRESERVED_ENV_VARS,
    )
    .expect("seeded env subtest")
    {
        return;
    }
    let report = run_all_base_scenarios(&ZcodeFactory::new(None))
        .await
        .expect("ZcodeAppDriver must pass all 10 shared base scenarios");
    assert_eq!(report.driver_id, DRIVER_ID);
    assert_eq!((report.passed_count(), report.failed_count()), (10, 0));
}

/// One way in which a driver can break an invariant of the suite.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    DropFailedTurnEnd,
    StartEventForRejectedTurn,
    FailTurnAfterDenial,
    DropUnknownNativeCode,
    OmitBinaryVersion,
    LeakMcpSecret,
    DropDeniedTool,
    AskDuringWorkspaceEdit,
}

struct FaultyDriver {
    inner: ZcodeAppDriver,
    fault: Fault,
}

#[async_trait]
impl AgentDriver for FaultyDriver {
    fn supports_caller_mcp_attach_verification(&self) -> bool {
        self.inner.supports_caller_mcp_attach_verification()
    }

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
        let inner = self.inner.start_session(spec).await?;
        Ok(Box::new(FaultySession::wrap(inner, self.fault)))
    }

    async fn resume_session(
        &self,
        spec: ResumeSpec,
    ) -> Result<Box<dyn DriverSession>, DriverError> {
        let inner = self.inner.resume_session(spec).await?;
        Ok(Box::new(FaultySession::wrap(inner, self.fault)))
    }
}

struct FaultySession {
    inner: Box<dyn DriverSession>,
    fault: Fault,
    tx: EventSender,
    rx: Option<EventReceiver>,
}

impl FaultySession {
    fn wrap(mut inner: Box<dyn DriverSession>, fault: Fault) -> Self {
        let (tx, rx) = event_channel(256);
        let mut source = inner.take_events().expect("event stream");
        let forward = tx.clone();
        tokio::spawn(async move {
            let mut denied = false;
            while let Some(event) = source.recv().await {
                if let Some(event) = distort(fault, event, &mut denied)
                    && forward.send(event).await.is_err()
                {
                    break;
                }
            }
        });
        Self {
            inner,
            fault,
            tx,
            rx: Some(rx),
        }
    }
}

fn distort(fault: Fault, mut event: NormalizedEvent, denied: &mut bool) -> Option<NormalizedEvent> {
    match (fault, &mut event) {
        (Fault::DropFailedTurnEnd, NormalizedEvent::TurnCompleted { status, .. })
            if *status == TurnTerminalStatus::Failed =>
        {
            return None;
        }
        (Fault::FailTurnAfterDenial, NormalizedEvent::InteractionResolved { decision_id, .. }) => {
            *denied |= decision_id.as_deref() == Some("deny_once");
        }
        (Fault::FailTurnAfterDenial, NormalizedEvent::TurnCompleted { status, .. }) if *denied => {
            *status = TurnTerminalStatus::Failed;
        }
        (
            Fault::DropUnknownNativeCode,
            NormalizedEvent::Error {
                error_kind: DriverErrorKind::ProviderErrorUnknown,
                native_code,
                ..
            },
        ) => *native_code = None,
        (Fault::LeakMcpSecret, NormalizedEvent::AssistantMessage { text, .. }) => {
            text.push_str(CONFORMANCE_MCP_SECRET_VAL);
        }
        (Fault::DropDeniedTool, NormalizedEvent::ToolActivity { outcome, .. })
            if *outcome == Some(ToolActivityOutcome::Denied) =>
        {
            return None;
        }
        (Fault::AskDuringWorkspaceEdit, NormalizedEvent::InteractionRequested { request }) => {
            request.kind = InteractionKind::CommandApproval {
                command: vec!["ls".to_owned()],
                cwd: None,
                reason: None,
            };
        }
        _ => {}
    }
    Some(event)
}

#[async_trait]
impl DriverSession for FaultySession {
    fn provider_session_id(&self) -> &str {
        self.inner.provider_session_id()
    }

    fn session_capabilities(&self) -> SessionCapabilities {
        self.inner.session_capabilities()
    }

    fn effective_settings(&self) -> EffectiveSettings {
        let mut settings = self.inner.effective_settings();
        if self.fault == Fault::OmitBinaryVersion
            && let Some(binary) = settings.driver_binary.value.as_mut()
        {
            binary.version = None;
        }
        settings
    }

    fn take_events(&mut self) -> Option<EventReceiver> {
        self.rx.take()
    }

    async fn send_turn(&self, input: TurnInput) -> Result<TurnAck, DriverError> {
        let result = self.inner.send_turn(input).await;
        if result.is_err() && self.fault == Fault::StartEventForRejectedTurn {
            let turn_id = "spurious-turn".to_owned();
            let _ = self.tx.send(NormalizedEvent::TurnStarted { turn_id }).await;
        }
        result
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
async fn deploy_zcode_negative_controls_fail_the_matching_scenario() {
    let faulty = |fault| ZcodeFactory::new(Some(fault));

    let err = scenario_05_process_exit_ordering_invariant(&faulty(Fault::DropFailedTurnEnd))
        .await
        .expect_err("a turn without an end after a crash");
    assert!(
        err.message.contains("did not emit TurnCompleted(Failed)"),
        "{err}"
    );

    let err = scenario_06_failed_submission_invariant(&faulty(Fault::StartEventForRejectedTurn))
        .await
        .expect_err("TurnStarted for a rejected turn");
    assert!(
        err.message
            .contains("failed submission must emit no TurnStarted/TurnCompleted"),
        "{err}"
    );

    let err = scenario_08_approval_policies_and_denial_completed_turn(&faulty(
        Fault::FailTurnAfterDenial,
    ))
    .await
    .expect_err("a failed turn after a denial");
    assert!(
        err.message
            .contains("denial-completed turn must emit TurnCompleted(Completed)"),
        "{err}"
    );

    let err = scenario_09_classified_errors_and_native_code(&faulty(Fault::DropUnknownNativeCode))
        .await
        .expect_err("an unknown error without its code");
    assert!(
        err.message
            .contains("fall back to ProviderErrorUnknown with native_code preserved"),
        "{err}"
    );

    let faulty = |fault| ZcodeFactory::for_constraints(Some(fault));

    let err = scenario_11_effective_settings_baseline_and_binary_identity(&faulty(
        Fault::OmitBinaryVersion,
    ))
    .await
    .expect_err("a binary identity without a version");
    assert!(err.message.contains("driver_binary.version"), "{err}");

    let err = scenario_16_caller_mcp_attachment_allow_rule_and_secret_redaction(&faulty(
        Fault::LeakMcpSecret,
    ))
    .await
    .expect_err("an MCP secret in an event");
    assert!(err.message.contains("secret leaked into event"), "{err}");

    let err = scenario_17_extended_tool_activity_record(&faulty(Fault::DropDeniedTool))
        .await
        .expect_err("no record of a denied tool");
    assert!(err.message.contains("denied ToolActivity"), "{err}");

    let err =
        scenario_18_unattended_workspace_editing_contract(&faulty(Fault::AskDuringWorkspaceEdit))
            .await
            .expect_err("a question during an unattended edit");
    assert!(
        err.message.contains("requested caller interaction"),
        "{err}"
    );
}
