//! Shared base driver conformance suite executed against `CodexDriver` + `fake_codex.py`,
//! plus Codex-level negative-control tests proving violated invariants make the suite fail.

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
    DriverFeatures, DriverSession, EventReceiver, EventSender, ExitProof, InteractionAnswer,
    NormalizedEvent, OutputSchemaSupport, ResumeSpec, SessionCapabilities, SessionSpec,
    SettingScope, TurnAck, TurnInput, TurnTerminalStatus, WebToolMode, event_channel,
};
use driver_codex_app::{CodexDriver, DRIVER_ID};
use serde_json::json;

fn fake_codex_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fake_codex.py")
}

struct CodexConformanceFactory;

impl ConformanceDriverFactory for CodexConformanceFactory {
    fn driver_id(&self) -> &'static str {
        DRIVER_ID
    }

    fn fake_binary(&self) -> PathBuf {
        fake_codex_bin()
    }

    fn driver_for_binary(&self, binary: PathBuf) -> Box<dyn AgentDriver> {
        Box::new(CodexDriver::with_binary(binary))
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
            model: Some("gpt-5".to_owned()),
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
            expected_cli_version: Some("codex-cli 0.172.0-fake".to_owned()),
            features: DriverFeatures {
                output_schema: OutputSchemaSupport::NativePerTurn,
                model_scope: SettingScope::PerTurn,
                effort_scope: SettingScope::PerTurn,
                interactive_approval: Some(true),
                mcp_injection: Some(true),
                resume: Some(true),
                non_persistent_history: Some(true),
                read_roots: Some(false),
                web_tool_mode: WebToolMode::Unknown,
                workspace_file_deletion: Some(true),
            },
            session_capabilities: SessionCapabilities {
                resume: Some(true),
                model_scope: SettingScope::PerTurn,
                effort_scope: SettingScope::PerTurn,
                output_schema: OutputSchemaSupport::NativePerTurn,
                models: Vec::new(),
                modes: Vec::new(),
                default_effort: Some("medium".to_owned()),
            },
            per_turn_effort_applied: Some(true),
            expected_structured_output: Some(json!({"ok": true})),
            rejected_submission_error: Some((
                DriverErrorKind::Quota,
                Some("usageLimitExceeded".to_owned()),
            )),
            classified_errors: vec![
                ExpectedClassifiedError {
                    kind: DriverErrorKind::Auth,
                    native_code: Some("unauthorized".to_owned()),
                    will_retry: Some(false),
                },
                ExpectedClassifiedError {
                    kind: DriverErrorKind::RateLimit,
                    native_code: Some("rateLimitExceeded".to_owned()),
                    will_retry: Some(true),
                },
                ExpectedClassifiedError {
                    kind: DriverErrorKind::ProviderErrorUnknown,
                    native_code: Some("vendorFutureFault".to_owned()),
                    will_retry: Some(false),
                },
            ],
            verifies_grandchild_reap: true,
            expects_process_exit_proof: true,
            os_sandboxed: false,
            resume_session_id: "thr-resumed-conformance".to_owned(),
        }
    }
}

#[tokio::test]
async fn codex_passes_full_shared_base_conformance_suite() {
    if !run_seeded_env_subtest("codex_passes_full_shared_base_conformance_suite")
        .expect("seeded env subtest")
    {
        return;
    }

    let report = run_all_base_scenarios(&CodexConformanceFactory)
        .await
        .expect("CodexDriver must pass all 10 shared base conformance scenarios");
    assert_eq!(report.driver_id, DRIVER_ID);
    assert_eq!(report.passed_count(), 10);
    assert_eq!(report.failed_count(), 0);
}

#[derive(Debug, Clone, Copy)]
enum FaultInjection {
    DropTurnCompletedFailedOnEof,
    EmitTurnStartedOnRejectedSubmission,
    RewriteDenialCompletedToFailed,
    DropNativeCodeOnUnknown,
}

struct SabotagedCodexFactory {
    fault: FaultInjection,
}

impl ConformanceDriverFactory for SabotagedCodexFactory {
    fn driver_id(&self) -> &'static str {
        CodexConformanceFactory.driver_id()
    }

    fn fake_binary(&self) -> PathBuf {
        CodexConformanceFactory.fake_binary()
    }

    fn driver_for_binary(&self, binary: PathBuf) -> Box<dyn AgentDriver> {
        Box::new(SabotagedCodexDriver {
            inner: CodexDriver::with_binary(binary),
            fault: self.fault,
        })
    }

    fn session_spec(
        &self,
        workspace: PathBuf,
        access: AccessMode,
        approval_policy: ApprovalPolicy,
    ) -> SessionSpec {
        CodexConformanceFactory.session_spec(workspace, access, approval_policy)
    }

    fn prompts(&self) -> ConformancePrompts {
        CodexConformanceFactory.prompts()
    }

    fn expectations(&self) -> ConformanceExpectations {
        CodexConformanceFactory.expectations()
    }
}

struct SabotagedCodexDriver {
    inner: CodexDriver,
    fault: FaultInjection,
}

#[async_trait]
impl AgentDriver for SabotagedCodexDriver {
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
async fn codex_negative_control_violated_invariants_fail_conformance_suite() {
    let eof_err = scenario_05_process_exit_ordering_invariant(&SabotagedCodexFactory {
        fault: FaultInjection::DropTurnCompletedFailedOnEof,
    })
    .await
    .expect_err("dropping TurnCompleted(Failed) on EOF must fail conformance");
    assert_eq!(eof_err.scenario, "05_process_exit_ordering_invariant");
    assert!(
        eof_err
            .message
            .contains("did not emit TurnCompleted(Failed)"),
        "unexpected failure message: {eof_err}"
    );

    let submit_err = scenario_06_failed_submission_invariant(&SabotagedCodexFactory {
        fault: FaultInjection::EmitTurnStartedOnRejectedSubmission,
    })
    .await
    .expect_err("emitting TurnStarted on rejected submission must fail conformance");
    assert_eq!(submit_err.scenario, "06_failed_submission_invariant");
    assert!(
        submit_err
            .message
            .contains("failed submission must emit no TurnStarted/TurnCompleted"),
        "unexpected failure message: {submit_err}"
    );

    let denial_err =
        scenario_08_approval_policies_and_denial_completed_turn(&SabotagedCodexFactory {
            fault: FaultInjection::RewriteDenialCompletedToFailed,
        })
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

    let err_code_err = scenario_09_classified_errors_and_native_code(&SabotagedCodexFactory {
        fault: FaultInjection::DropNativeCodeOnUnknown,
    })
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
}
