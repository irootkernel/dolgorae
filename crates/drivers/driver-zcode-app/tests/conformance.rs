//! Shared base conformance suite (scenarios 01 to 10) against `ZcodeAppDriver` and
//! `fake_zcode_app.py`, plus negative controls that prove the suite notices a broken driver.
//!
//! The constraint scenarios 11 to 18 arrive with the constraint contract in `TASK-150`.

mod support;

use std::collections::BTreeMap;
use std::path::PathBuf;

use async_trait::async_trait;
use dolgorae_driver_runtime::conformance::{
    ConformanceDriverFactory, ConformanceExpectations, ConformancePrompts, ExpectedClassifiedError,
    run_all_base_scenarios, run_seeded_env_subtest, scenario_05_process_exit_ordering_invariant,
    scenario_06_failed_submission_invariant,
    scenario_08_approval_policies_and_denial_completed_turn,
    scenario_09_classified_errors_and_native_code,
};
use dolgorae_spi::{
    AccessMode, AgentDriver, ApprovalPolicy, DriverCapabilities, DriverError, DriverErrorKind,
    DriverFeatures, DriverSession, EffectiveSettings, EventReceiver, EventSender, ExitProof,
    InteractionAnswer, ModelDescriptor, NormalizedEvent, OutputSchemaSupport, ResumeSpec,
    SessionCapabilities, SessionSpec, SettingScope, TurnAck, TurnInput, TurnTerminalStatus,
    WebToolMode, event_channel,
};
use driver_zcode_app::{DRIVER_ID, ZcodeAppDriver, ZcodeInstall};
use support::{FakeInstall, MODEL, session_spec, test_file};

/// Uses the fake as a `DOLGORAE_ZCODE_BIN` override, so that the suite can wrap it.
struct ZcodeFactory {
    install: FakeInstall,
    fault: Option<Fault>,
}

impl ZcodeFactory {
    fn new(fault: Option<Fault>) -> Self {
        Self {
            install: FakeInstall::new(),
            fault,
        }
    }
}

impl ConformanceDriverFactory for ZcodeFactory {
    fn driver_id(&self) -> &'static str {
        DRIVER_ID
    }

    fn fake_binary(&self) -> PathBuf {
        test_file("fake_zcode_app.py")
    }

    fn driver_for_binary(&self, binary: PathBuf) -> Box<dyn AgentDriver> {
        let driver = ZcodeAppDriver::with_install(ZcodeInstall {
            bin: Some(binary),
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

    fn session_spec(
        &self,
        workspace: PathBuf,
        access: AccessMode,
        approval_policy: ApprovalPolicy,
    ) -> SessionSpec {
        // The suite compares tool paths with the workspace as it spelled it, which on macOS goes
        // through the /var symlink. The driver itself starts ZCode in the canonical directory.
        let alias = workspace.to_string_lossy().into_owned();
        SessionSpec {
            role_instructions: Some("Be concise.".to_owned()),
            model: Some(MODEL.to_owned()),
            access,
            approval_policy,
            env: BTreeMap::from([("FAKE_ZCODE_WORKSPACE_ALIAS".to_owned(), alias)]),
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
                read_roots: Some(false),
                web_tool_mode: WebToolMode::SearchOnly,
                workspace_file_deletion: Some(false),
            },
            session_capabilities: SessionCapabilities {
                resume: Some(true),
                model_scope: SettingScope::Session,
                effort_scope: SettingScope::Session,
                output_schema: OutputSchemaSupport::PromptValidated,
                // The usage-billed model of the fake catalog must not be listed.
                models: vec![model("GLM-5.4"), model("GLM-5.3")],
                modes: vec!["build".to_owned()],
                default_effort: Some("high".to_owned()),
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

#[tokio::test]
async fn zcode_passes_full_shared_base_conformance_suite() {
    if !run_seeded_env_subtest("zcode_passes_full_shared_base_conformance_suite")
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
}

struct FaultyDriver {
    inner: ZcodeAppDriver,
    fault: Fault,
}

#[async_trait]
impl AgentDriver for FaultyDriver {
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
        self.inner.effective_settings()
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
async fn negative_controls_fail_the_matching_scenario() {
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
}
