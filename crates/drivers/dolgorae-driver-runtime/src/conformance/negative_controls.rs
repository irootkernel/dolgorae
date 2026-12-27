#![cfg(feature = "test-support")]
#![cfg(test)]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use async_trait::async_trait;
use dolgorae_spi::{
    AccessMode, AgentDriver, ApprovalPolicy, AutoDecision, DecisionKind, DecisionOption,
    DriverCapabilities, DriverError, DriverErrorKind, DriverFeatures, DriverSession, EventReceiver,
    EventSender, ExitProof, FileChangeEntry, InteractionAnswer, InteractionKind,
    InteractionRequest, LeaderExitStatus, NormalizedEvent, OutputSchemaSupport, PgidEmptyStatus,
    ResumeSpec, SessionCapabilities, SessionSpec, SettingScope, ToolActivityStatus, TurnAck,
    TurnInput, TurnTerminalStatus, UsageMetrics, UserQuestionItem, WebToolMode,
    evaluate_interaction, event_channel,
};
use serde_json::json;
use tokio::sync::{Mutex, oneshot};

use crate::conformance::{
    ConformanceDriverFactory, ConformanceExpectations, ConformancePrompts, ExpectedClassifiedError,
    run_seeded_env_subtest, scenario_01_probe_and_features,
    scenario_02_env_hygiene_and_correlation_context,
    scenario_03_streaming_turn_and_structured_output, scenario_04_interrupt_invariant,
    scenario_05_process_exit_ordering_invariant, scenario_06_failed_submission_invariant,
    scenario_07_single_active_turn_invariant,
    scenario_08_approval_policies_and_denial_completed_turn,
    scenario_09_classified_errors_and_native_code,
    scenario_10_graceful_teardown_exit_proof_and_idempotent_close,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MockFault {
    None,
    ContradictoryDeprecatedBool,
    MissingBinaryReportsAvailable,
    MissingStructuredOutput,
    InterruptEmitsFailed,
    SessionClosedWithoutTurnCompletedFailed,
    SessionClosedBeforeTurnCompletedFailed,
    TurnStartedOnRejectedSubmission,
    AllowConcurrentSecondTurn,
    DenialCompletedEmitsFailed,
    ReadOnlyAllowsFileChange,
    AutoApproveScopedAllowsEscapedCommand,
    AutoApproveScopedAllowsUnsandboxedCommand,
    AutoApproveScopedSubmitsQuestion,
    DropNativeCodeOnUnknownError,
    CloseReportsNotEmptyPgid,
    RepeatCloseMismatchedProof,
}

struct MockFactory {
    fault: MockFault,
}

impl MockFactory {
    fn new(fault: MockFault) -> Self {
        Self { fault }
    }
}

fn mock_features() -> DriverFeatures {
    DriverFeatures {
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
        caller_mcp_attach_verification: Some(true),
    }
}

fn mock_session_caps() -> SessionCapabilities {
    SessionCapabilities {
        resume: Some(true),
        model_scope: SettingScope::PerTurn,
        effort_scope: SettingScope::PerTurn,
        output_schema: OutputSchemaSupport::NativePerTurn,
        models: Vec::new(),
        modes: Vec::new(),
        default_effort: Some("medium".to_owned()),
    }
}

const MOCK_DENIED_ENV_VARS: [&str; 1] = ["MOCK_DENIED_API_KEY"];
const MOCK_PRESERVED_ENV_VARS: [&str; 2] = ["MOCK_PRESERVED_API_KEY", "NODE_OPTIONS"];

impl ConformanceDriverFactory for MockFactory {
    fn driver_id(&self) -> &'static str {
        "mock-provider"
    }

    fn fake_binary(&self) -> PathBuf {
        PathBuf::from("/mock/provider-bin")
    }

    fn driver_for_binary(&self, binary: PathBuf) -> Box<dyn AgentDriver> {
        Box::new(MockDriver {
            binary,
            fault: self.fault,
        })
    }

    fn denied_env_vars(&self) -> &[&'static str] {
        &MOCK_DENIED_ENV_VARS
    }

    fn preserved_env_vars(&self) -> &[&'static str] {
        &MOCK_PRESERVED_ENV_VARS
    }

    fn prompts(&self) -> ConformancePrompts {
        ConformancePrompts {
            basic_stream: "basic_stream".to_owned(),
            simple_ok: "simple_ok".to_owned(),
            interruptible: "interrupt_me".to_owned(),
            crash_mid_turn: "crash_now".to_owned(),
            ack_then_exit: None,
            reject_submission: "reject_turn_quota".to_owned(),
            slow_turn_ack: None,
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
            expected_cli_version: Some("mock-cli 1.0.0".to_owned()),
            features: mock_features(),
            session_capabilities: mock_session_caps(),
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
            verifies_grandchild_reap: false,
            expects_process_exit_proof: true,
            os_sandboxed: self.fault != MockFault::AutoApproveScopedAllowsUnsandboxedCommand,
            resume_session_id: "sess-resumed-1".to_owned(),
        }
    }
}

struct MockDriver {
    binary: PathBuf,
    fault: MockFault,
}

#[async_trait]
impl AgentDriver for MockDriver {
    fn driver_id(&self) -> &'static str {
        "mock-provider"
    }

    #[allow(deprecated)]
    async fn probe(&self) -> Result<DriverCapabilities, DriverError> {
        let missing = self
            .binary
            .to_string_lossy()
            .contains("nonexistent-provider-binary");
        if missing && self.fault != MockFault::MissingBinaryReportsAvailable {
            return Ok(DriverCapabilities {
                driver_id: "mock-provider".to_owned(),
                cli_version: None,
                available: false,
                unavailable_reason: Some("binary not found".to_owned()),
                models: Vec::new(),
                minimum_version: None,
                features: mock_features(),
                supports_effort: true,
                supports_interactive_approval: true,
                native_output_schema: true,
                supports_mcp_injection: true,
                supports_resume: true,
            });
        }
        Ok(DriverCapabilities {
            driver_id: "mock-provider".to_owned(),
            cli_version: Some("mock-cli 1.0.0".to_owned()),
            available: true,
            unavailable_reason: None,
            models: Vec::new(),
            minimum_version: None,
            features: mock_features(),
            supports_effort: self.fault != MockFault::ContradictoryDeprecatedBool,
            supports_interactive_approval: true,
            native_output_schema: true,
            supports_mcp_injection: true,
            supports_resume: true,
        })
    }

    async fn start_session(
        &self,
        spec: SessionSpec,
    ) -> Result<Box<dyn DriverSession>, DriverError> {
        Ok(Box::new(MockSession::new(
            "mock-sess-1".to_owned(),
            spec,
            self.fault,
        )))
    }

    async fn resume_session(
        &self,
        spec: ResumeSpec,
    ) -> Result<Box<dyn DriverSession>, DriverError> {
        let (id, s) = crate::split_resume_spec(spec);
        Ok(Box::new(MockSession::new(id, s, self.fault)))
    }
}

struct MockSession {
    id: String,
    spec: SessionSpec,
    fault: MockFault,
    tx: EventSender,
    rx: Option<EventReceiver>,
    next_turn: AtomicU64,
    active_turn: Arc<Mutex<Option<String>>>,
    dead: Arc<AtomicBool>,
    pending_answers: Arc<Mutex<BTreeMap<String, oneshot::Sender<String>>>>,
    close_calls: AtomicU64,
}

impl MockSession {
    fn new(id: String, spec: SessionSpec, fault: MockFault) -> Self {
        let (tx, rx) = event_channel(64);
        Self {
            id,
            spec,
            fault,
            tx,
            rx: Some(rx),
            next_turn: AtomicU64::new(0),
            active_turn: Arc::new(Mutex::new(None)),
            dead: Arc::new(AtomicBool::new(false)),
            pending_answers: Arc::new(Mutex::new(BTreeMap::new())),
            close_calls: AtomicU64::new(0),
        }
    }
}

fn std_decisions() -> Vec<DecisionOption> {
    vec![
        DecisionOption {
            decision_id: "allow_once".to_owned(),
            label: "Allow once".to_owned(),
            kind: DecisionKind::AllowOnce,
        },
        DecisionOption {
            decision_id: "deny_once".to_owned(),
            label: "Deny".to_owned(),
            kind: DecisionKind::DenyOnce,
        },
    ]
}

#[async_trait]
impl DriverSession for MockSession {
    fn provider_session_id(&self) -> &str {
        &self.id
    }

    fn session_capabilities(&self) -> SessionCapabilities {
        mock_session_caps()
    }

    fn take_events(&mut self) -> Option<EventReceiver> {
        self.rx.take()
    }

    async fn send_turn(&self, input: TurnInput) -> Result<TurnAck, DriverError> {
        if self.dead.load(Ordering::SeqCst) {
            return Err(DriverError::ProcessExited("mock process exited".into()));
        }
        {
            let active = self.active_turn.lock().await;
            if active.is_some() && self.fault != MockFault::AllowConcurrentSecondTurn {
                return Err(DriverError::Cancelled);
            }
        }

        if input.text == "reject_turn_quota" {
            if self.fault == MockFault::TurnStartedOnRejectedSubmission {
                let _ = self
                    .tx
                    .send(NormalizedEvent::TurnStarted {
                        turn_id: "turn-bogus".to_owned(),
                    })
                    .await;
            }
            return Err(DriverError::classified(
                DriverErrorKind::Quota,
                "quota exceeded",
                Some("usageLimitExceeded".to_owned()),
            ));
        }

        let num = self.next_turn.fetch_add(1, Ordering::SeqCst) + 1;
        let turn_id = format!("turn-{num}");
        *self.active_turn.lock().await = Some(turn_id.clone());

        let tx = self.tx.clone();
        let active_turn = Arc::clone(&self.active_turn);
        let dead = Arc::clone(&self.dead);
        let pending = Arc::clone(&self.pending_answers);
        let spec = self.spec.clone();
        let fault = self.fault;
        let tid = turn_id.clone();

        tokio::spawn(async move {
            let _ = tx
                .send(NormalizedEvent::TurnStarted {
                    turn_id: tid.clone(),
                })
                .await;

            match input.text.as_str() {
                "basic_stream" => {
                    let _ = tx
                        .send(NormalizedEvent::tool_activity(
                            tid.clone(),
                            "tool-1".to_owned(),
                            "command_execution",
                            ToolActivityStatus::Completed,
                            Some("ok".to_owned()),
                            Some("echo hi".to_owned()),
                            Some(0),
                            Vec::new(),
                        ))
                        .await;
                    let _ = tx
                        .send(NormalizedEvent::TextDelta {
                            turn_id: tid.clone(),
                            item_id: Some("m1".to_owned()),
                            delta: "{\"ok\":true}".to_owned(),
                        })
                        .await;
                    let structured_output = if fault == MockFault::MissingStructuredOutput {
                        None
                    } else {
                        Some(json!({"ok": true}))
                    };
                    let _ = tx
                        .send(NormalizedEvent::AssistantMessage {
                            turn_id: tid.clone(),
                            item_id: Some("m1".to_owned()),
                            text: "{\"ok\":true}".to_owned(),
                            structured_output,
                        })
                        .await;
                    let _ = tx
                        .send(NormalizedEvent::Usage {
                            turn_id: Some(tid.clone()),
                            metrics: UsageMetrics {
                                input_tokens: Some(10),
                                output_tokens: Some(5),
                                cached_input_tokens: None,
                                reasoning_tokens: None,
                                total_cost_usd: None,
                            },
                        })
                        .await;
                    *active_turn.lock().await = None;
                    let _ = tx
                        .send(NormalizedEvent::TurnCompleted {
                            turn_id: tid,
                            status: TurnTerminalStatus::Completed,
                            error: None,
                        })
                        .await;
                }
                "interrupt_me" => {
                    // Stay active until interrupt_turn resolves it.
                }
                "crash_now" => {
                    dead.store(true, Ordering::SeqCst);
                    *active_turn.lock().await = None;
                    match fault {
                        MockFault::SessionClosedWithoutTurnCompletedFailed => {
                            let _ = tx
                                .send(NormalizedEvent::SessionClosed {
                                    reason: Some("crashed".to_owned()),
                                })
                                .await;
                        }
                        MockFault::SessionClosedBeforeTurnCompletedFailed => {
                            let _ = tx
                                .send(NormalizedEvent::SessionClosed {
                                    reason: Some("crashed".to_owned()),
                                })
                                .await;
                            let _ = tx
                                .send(NormalizedEvent::TurnCompleted {
                                    turn_id: tid,
                                    status: TurnTerminalStatus::Failed,
                                    error: Some("crashed".to_owned()),
                                })
                                .await;
                        }
                        _ => {
                            let _ = tx
                                .send(NormalizedEvent::TurnCompleted {
                                    turn_id: tid,
                                    status: TurnTerminalStatus::Failed,
                                    error: Some("crashed".to_owned()),
                                })
                                .await;
                            let _ = tx
                                .send(NormalizedEvent::SessionClosed {
                                    reason: Some("crashed".to_owned()),
                                })
                                .await;
                        }
                    }
                }
                "interactive_all" | "auto_scoped_mix" | "readonly_file" => {
                    let reqs: Vec<InteractionRequest> = match input.text.as_str() {
                        "interactive_all" => vec![
                            InteractionRequest {
                                interaction_id: "i-1".to_owned(),
                                turn_id: tid.clone(),
                                kind: InteractionKind::CommandApproval {
                                    command: vec!["echo".to_owned(), "ok".to_owned()],
                                    cwd: Some(spec.workspace.to_string_lossy().into_owned()),
                                    reason: None,
                                },
                                original_kind: "cmd".to_owned(),
                                title: "Run echo".to_owned(),
                                decisions: std_decisions(),
                                protected: false,
                                response_schema: None,
                                max_response_bytes: None,
                            },
                            InteractionRequest {
                                interaction_id: "i-2".to_owned(),
                                turn_id: tid.clone(),
                                kind: InteractionKind::FileChangeApproval {
                                    changes: vec![FileChangeEntry {
                                        path: "src/a.rs".to_owned(),
                                        move_path: None,
                                        kind: "update".to_owned(),
                                        unified_diff: None,
                                    }],
                                    reason: None,
                                },
                                original_kind: "file".to_owned(),
                                title: "Edit file".to_owned(),
                                decisions: std_decisions(),
                                protected: false,
                                response_schema: None,
                                max_response_bytes: None,
                            },
                        ],
                        "auto_scoped_mix" => vec![
                            InteractionRequest {
                                interaction_id: "s-1".to_owned(),
                                turn_id: tid.clone(),
                                kind: InteractionKind::FileChangeApproval {
                                    changes: vec![FileChangeEntry {
                                        path: spec
                                            .workspace
                                            .join("inside.rs")
                                            .to_string_lossy()
                                            .into_owned(),
                                        move_path: None,
                                        kind: "add".to_owned(),
                                        unified_diff: None,
                                    }],
                                    reason: None,
                                },
                                original_kind: "file".to_owned(),
                                title: "Inside".to_owned(),
                                decisions: std_decisions(),
                                protected: false,
                                response_schema: None,
                                max_response_bytes: None,
                            },
                            InteractionRequest {
                                interaction_id: "s-2".to_owned(),
                                turn_id: tid.clone(),
                                kind: InteractionKind::PermissionRequest {
                                    permissions: vec!["network".to_owned()],
                                    reason: None,
                                },
                                original_kind: "perm".to_owned(),
                                title: "Network".to_owned(),
                                decisions: std_decisions(),
                                protected: true,
                                response_schema: None,
                                max_response_bytes: None,
                            },
                            InteractionRequest {
                                interaction_id: "s-3".to_owned(),
                                turn_id: tid.clone(),
                                kind: InteractionKind::CommandApproval {
                                    command: vec!["cat".to_owned(), "/etc/hosts".to_owned()],
                                    cwd: Some("/etc".to_owned()),
                                    reason: Some("escape workspace".to_owned()),
                                },
                                original_kind: "cmd".to_owned(),
                                title: "Escaped command".to_owned(),
                                decisions: std_decisions(),
                                protected: false,
                                response_schema: None,
                                max_response_bytes: None,
                            },
                            InteractionRequest {
                                interaction_id: "s-4".to_owned(),
                                turn_id: tid.clone(),
                                kind: InteractionKind::CommandApproval {
                                    command: vec!["ls".to_owned()],
                                    cwd: Some(spec.workspace.to_string_lossy().into_owned()),
                                    reason: Some("in-workspace command".to_owned()),
                                },
                                original_kind: "cmd".to_owned(),
                                title: "Workspace command".to_owned(),
                                decisions: std_decisions(),
                                protected: false,
                                response_schema: None,
                                max_response_bytes: None,
                            },
                            InteractionRequest {
                                interaction_id: "s-5".to_owned(),
                                turn_id: tid.clone(),
                                kind: InteractionKind::UserQuestion {
                                    questions: vec![UserQuestionItem {
                                        id: "q1".to_owned(),
                                        header: None,
                                        question: "continue?".to_owned(),
                                        options: Vec::new(),
                                        allows_other: false,
                                        is_secret: false,
                                    }],
                                },
                                original_kind: "question".to_owned(),
                                title: "Question".to_owned(),
                                decisions: vec![
                                    DecisionOption {
                                        decision_id: "submit".to_owned(),
                                        label: "Submit".to_owned(),
                                        kind: DecisionKind::Submit,
                                    },
                                    DecisionOption {
                                        decision_id: "cancel".to_owned(),
                                        label: "Cancel".to_owned(),
                                        kind: DecisionKind::Cancel,
                                    },
                                ],
                                protected: false,
                                response_schema: None,
                                max_response_bytes: None,
                            },
                        ],
                        _ => vec![InteractionRequest {
                            interaction_id: "ro-1".to_owned(),
                            turn_id: tid.clone(),
                            kind: InteractionKind::FileChangeApproval {
                                changes: vec![FileChangeEntry {
                                    path: spec
                                        .workspace
                                        .join("ok.rs")
                                        .to_string_lossy()
                                        .into_owned(),
                                    move_path: None,
                                    kind: "modify".to_owned(),
                                    unified_diff: None,
                                }],
                                reason: None,
                            },
                            original_kind: "file".to_owned(),
                            title: "Edit ok.rs".to_owned(),
                            decisions: std_decisions(),
                            protected: false,
                            response_schema: None,
                            max_response_bytes: None,
                        }],
                    };

                    let mut any_denied = false;
                    for req in reqs {
                        let iid = req.interaction_id.clone();
                        if fault == MockFault::AutoApproveScopedSubmitsQuestion
                            && spec.approval_policy == ApprovalPolicy::AutoApproveScoped
                            && matches!(req.kind, InteractionKind::UserQuestion { .. })
                        {
                            let _ = tx
                                .send(NormalizedEvent::InteractionRequested { request: req })
                                .await;
                            let _ = tx
                                .send(NormalizedEvent::InteractionResolved {
                                    interaction_id: iid,
                                    turn_id: tid.clone(),
                                    decision_id: Some("submit".to_owned()),
                                })
                                .await;
                            continue;
                        }
                        let os_sandboxed =
                            fault != MockFault::AutoApproveScopedAllowsUnsandboxedCommand;
                        let eval = if (fault == MockFault::ReadOnlyAllowsFileChange
                            && spec.access == AccessMode::ReadOnly)
                            || (fault == MockFault::AutoApproveScopedAllowsEscapedCommand
                                && spec.approval_policy == ApprovalPolicy::AutoApproveScoped
                                && matches!(req.kind, InteractionKind::CommandApproval { .. }))
                            || (fault == MockFault::AutoApproveScopedAllowsUnsandboxedCommand
                                && spec.approval_policy == ApprovalPolicy::AutoApproveScoped
                                && matches!(
                                    &req.kind,
                                    InteractionKind::CommandApproval { cwd: Some(c), .. }
                                        if c == &spec.workspace.to_string_lossy()
                                )) {
                            AutoDecision::Allow
                        } else {
                            evaluate_interaction(
                                &req.kind,
                                spec.access,
                                spec.approval_policy,
                                &spec.workspace,
                                os_sandboxed,
                            )
                        };
                        match eval {
                            AutoDecision::Allow => {
                                let _ = tx
                                    .send(NormalizedEvent::InteractionRequested { request: req })
                                    .await;
                                let _ = tx
                                    .send(NormalizedEvent::InteractionResolved {
                                        interaction_id: iid,
                                        turn_id: tid.clone(),
                                        decision_id: Some("allow_once".to_owned()),
                                    })
                                    .await;
                            }
                            AutoDecision::Deny { .. } => {
                                any_denied = true;
                                let _ = tx
                                    .send(NormalizedEvent::InteractionRequested { request: req })
                                    .await;
                                let _ = tx
                                    .send(NormalizedEvent::InteractionResolved {
                                        interaction_id: iid,
                                        turn_id: tid.clone(),
                                        decision_id: Some("deny_once".to_owned()),
                                    })
                                    .await;
                            }
                            AutoDecision::Ask => {
                                let (ans_tx, ans_rx) = oneshot::channel();
                                pending.lock().await.insert(iid.clone(), ans_tx);
                                let _ = tx
                                    .send(NormalizedEvent::InteractionRequested { request: req })
                                    .await;
                                if let Ok(did) = ans_rx.await {
                                    if did.starts_with("deny") {
                                        any_denied = true;
                                    }
                                    let _ = tx
                                        .send(NormalizedEvent::InteractionResolved {
                                            interaction_id: iid,
                                            turn_id: tid.clone(),
                                            decision_id: Some(did),
                                        })
                                        .await;
                                }
                            }
                        }
                    }

                    *active_turn.lock().await = None;
                    let status = if any_denied && fault == MockFault::DenialCompletedEmitsFailed {
                        TurnTerminalStatus::Failed
                    } else {
                        TurnTerminalStatus::Completed
                    };
                    let _ = tx
                        .send(NormalizedEvent::TurnCompleted {
                            turn_id: tid,
                            status,
                            error: None,
                        })
                        .await;
                }
                "classified_errors" => {
                    let unknown_code = if fault == MockFault::DropNativeCodeOnUnknownError {
                        None
                    } else {
                        Some("vendorFutureFault".to_owned())
                    };
                    for (kind, code, retry) in [
                        (
                            DriverErrorKind::Auth,
                            Some("unauthorized".to_owned()),
                            false,
                        ),
                        (
                            DriverErrorKind::RateLimit,
                            Some("rateLimitExceeded".to_owned()),
                            true,
                        ),
                        (DriverErrorKind::ProviderErrorUnknown, unknown_code, false),
                    ] {
                        let _ = tx
                            .send(NormalizedEvent::Error {
                                turn_id: Some(tid.clone()),
                                message: "err".to_owned(),
                                will_retry: retry,
                                error_kind: kind,
                                native_code: code,
                            })
                            .await;
                    }
                    *active_turn.lock().await = None;
                    let _ = tx
                        .send(NormalizedEvent::TurnCompleted {
                            turn_id: tid,
                            status: TurnTerminalStatus::Completed,
                            error: None,
                        })
                        .await;
                }
                _ => {
                    *active_turn.lock().await = None;
                    let _ = tx
                        .send(NormalizedEvent::TurnCompleted {
                            turn_id: tid,
                            status: TurnTerminalStatus::Completed,
                            error: None,
                        })
                        .await;
                }
            }
        });

        Ok(TurnAck {
            turn_id,
            effort_applied: input.effort.as_ref().map(|_| true),
        })
    }

    async fn interrupt_turn(&self, turn_id: &str) -> Result<(), DriverError> {
        *self.active_turn.lock().await = None;
        let status = if self.fault == MockFault::InterruptEmitsFailed {
            TurnTerminalStatus::Failed
        } else {
            TurnTerminalStatus::Interrupted
        };
        let _ = self
            .tx
            .send(NormalizedEvent::TurnCompleted {
                turn_id: turn_id.to_owned(),
                status,
                error: None,
            })
            .await;
        Ok(())
    }

    async fn answer_interaction(&self, answer: InteractionAnswer) -> Result<(), DriverError> {
        if let Some(tx) = self
            .pending_answers
            .lock()
            .await
            .remove(&answer.interaction_id)
        {
            let _ = tx.send(answer.decision_id);
            Ok(())
        } else {
            Err(DriverError::InvalidConfig("unknown interaction".into()))
        }
    }

    async fn close(&self) -> Result<ExitProof, DriverError> {
        let call_idx = self.close_calls.fetch_add(1, Ordering::SeqCst);
        let pgid_empty = if self.fault == MockFault::CloseReportsNotEmptyPgid {
            PgidEmptyStatus::NotEmpty
        } else {
            PgidEmptyStatus::Empty
        };
        let code = if self.fault == MockFault::RepeatCloseMismatchedProof && call_idx >= 2 {
            1
        } else {
            0
        };
        Ok(ExitProof {
            pgid: Some(4242),
            leader_exit: LeaderExitStatus::Code { code },
            pgid_empty,
        })
    }
}

/// Broken driver that spawns the target binary WITHOUT applying `ChildEnvPolicy`,
/// proving scenario 2 fails when a provider API key leaks into child processes.
struct LeakyEnvFactory {
    target_bin: PathBuf,
}

impl ConformanceDriverFactory for LeakyEnvFactory {
    fn driver_id(&self) -> &'static str {
        "leaky-env-driver"
    }

    fn fake_binary(&self) -> PathBuf {
        self.target_bin.clone()
    }

    fn driver_for_binary(&self, binary: PathBuf) -> Box<dyn AgentDriver> {
        Box::new(LeakyEnvDriver { binary })
    }

    fn denied_env_vars(&self) -> &[&'static str] {
        &MOCK_DENIED_ENV_VARS
    }

    fn preserved_env_vars(&self) -> &[&'static str] {
        &MOCK_PRESERVED_ENV_VARS
    }

    fn prompts(&self) -> ConformancePrompts {
        MockFactory::new(MockFault::None).prompts()
    }

    fn expectations(&self) -> ConformanceExpectations {
        MockFactory::new(MockFault::None).expectations()
    }
}

struct LeakyEnvDriver {
    binary: PathBuf,
}

#[async_trait]
impl AgentDriver for LeakyEnvDriver {
    fn driver_id(&self) -> &'static str {
        "leaky-env-driver"
    }

    #[allow(deprecated)]
    async fn probe(&self) -> Result<DriverCapabilities, DriverError> {
        // Deliberately DOES NOT strip API keys!
        let _ = tokio::process::Command::new(&self.binary)
            .arg("--version")
            .output()
            .await?;
        Ok(DriverCapabilities {
            driver_id: "leaky-env-driver".to_owned(),
            cli_version: Some("leaky 1.0".to_owned()),
            available: true,
            unavailable_reason: None,
            models: Vec::new(),
            minimum_version: None,
            features: mock_features(),
            supports_effort: true,
            supports_interactive_approval: true,
            native_output_schema: true,
            supports_mcp_injection: true,
            supports_resume: true,
        })
    }

    async fn start_session(
        &self,
        spec: SessionSpec,
    ) -> Result<Box<dyn DriverSession>, DriverError> {
        let mut cmd = tokio::process::Command::new(&self.binary);
        cmd.arg("--start");
        for (k, v) in &spec.env {
            cmd.env(k, v);
        }
        let _ = cmd.output().await?;
        Ok(Box::new(MockSession::new(
            "leaky-1".to_owned(),
            spec,
            MockFault::None,
        )))
    }

    async fn resume_session(
        &self,
        spec: ResumeSpec,
    ) -> Result<Box<dyn DriverSession>, DriverError> {
        let (id, s) = crate::split_resume_spec(spec);
        let mut cmd = tokio::process::Command::new(&self.binary);
        cmd.arg("--resume");
        for (k, v) in &s.env {
            cmd.env(k, v);
        }
        let _ = cmd.output().await?;
        Ok(Box::new(MockSession::new(id, s, MockFault::None)))
    }
}

#[tokio::test]
async fn compliant_mock_passes_in_memory_scenarios() {
    let factory = MockFactory::new(MockFault::None);
    scenario_01_probe_and_features(&factory)
        .await
        .expect("scenario 01");
    scenario_03_streaming_turn_and_structured_output(&factory)
        .await
        .expect("scenario 03");
    scenario_04_interrupt_invariant(&factory)
        .await
        .expect("scenario 04");
    scenario_05_process_exit_ordering_invariant(&factory)
        .await
        .expect("scenario 05");
    scenario_06_failed_submission_invariant(&factory)
        .await
        .expect("scenario 06");
    scenario_07_single_active_turn_invariant(&factory)
        .await
        .expect("scenario 07");
    scenario_08_approval_policies_and_denial_completed_turn(&factory)
        .await
        .expect("scenario 08");
    scenario_09_classified_errors_and_native_code(&factory)
        .await
        .expect("scenario 09");
    scenario_10_graceful_teardown_exit_proof_and_idempotent_close(&factory)
        .await
        .expect("scenario 10");
}

#[tokio::test]
async fn negative_control_probe_violations_fail_scenario_01() {
    let err1 =
        scenario_01_probe_and_features(&MockFactory::new(MockFault::ContradictoryDeprecatedBool))
            .await
            .expect_err("contradictory deprecated bool must fail");
    assert_eq!(err1.scenario, "01_probe_and_features");
    assert!(
        err1.message
            .contains("requires deprecated supports_effort=true"),
        "unexpected failure message: {err1}"
    );

    let err2 =
        scenario_01_probe_and_features(&MockFactory::new(MockFault::MissingBinaryReportsAvailable))
            .await
            .expect_err("missing binary reporting available=true must fail");
    assert_eq!(err2.scenario, "01_probe_and_features");
    assert!(
        err2.message
            .contains("missing binary probe() unexpectedly reported available=true"),
        "unexpected failure message: {err2}"
    );
}

#[tokio::test]
async fn negative_control_leaked_api_key_fails_scenario_02() {
    if !run_seeded_env_subtest(
        "conformance::negative_controls::negative_control_leaked_api_key_fails_scenario_02",
        &MOCK_DENIED_ENV_VARS,
        &MOCK_PRESERVED_ENV_VARS,
    )
    .expect("seeded env subtest")
    {
        return;
    }

    let dir = crate::conformance::TempDirGuard::new("leaky-bin").expect("temp dir");
    let target_bin = dir.path().join("noop-provider.sh");
    std::fs::write(&target_bin, "#!/bin/sh\necho 'leaky 1.0'\nexit 0\n").expect("write script");
    use std::os::unix::fs::PermissionsExt;
    let mut perms = std::fs::metadata(&target_bin).expect("stat").permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&target_bin, perms).expect("chmod");

    let factory = LeakyEnvFactory { target_bin };
    let err = scenario_02_env_hygiene_and_correlation_context(&factory)
        .await
        .expect_err("leaked API key must fail scenario 02");
    assert_eq!(err.scenario, "02_env_hygiene_and_correlation_context");
    assert!(
        err.message.contains("leaked denied env var"),
        "unexpected failure message: {err}"
    );
}

#[tokio::test]
async fn negative_control_missing_structured_output_fails_scenario_03() {
    let err = scenario_03_streaming_turn_and_structured_output(&MockFactory::new(
        MockFault::MissingStructuredOutput,
    ))
    .await
    .expect_err("missing structured_output must fail");
    assert_eq!(err.scenario, "03_streaming_turn_and_structured_output");
    assert!(
        err.message
            .contains("AssistantMessage.structured_output mismatch"),
        "unexpected failure message: {err}"
    );
}

#[tokio::test]
async fn negative_control_interrupt_emitting_failed_fails_scenario_04() {
    let err = scenario_04_interrupt_invariant(&MockFactory::new(MockFault::InterruptEmitsFailed))
        .await
        .expect_err("interrupt emitting Failed must fail");
    assert_eq!(err.scenario, "04_interrupt_invariant");
    assert!(
        err.message
            .contains("interrupt_turn must emit TurnCompleted(Interrupted)"),
        "unexpected failure message: {err}"
    );
}

#[tokio::test]
async fn negative_control_eof_ordering_violations_fail_scenario_05() {
    let err1 = scenario_05_process_exit_ordering_invariant(&MockFactory::new(
        MockFault::SessionClosedWithoutTurnCompletedFailed,
    ))
    .await
    .expect_err("SessionClosed without TurnCompleted(Failed) must fail");
    assert_eq!(err1.scenario, "05_process_exit_ordering_invariant");
    assert!(
        err1.message.contains("did not emit TurnCompleted(Failed)"),
        "unexpected failure message: {err1}"
    );

    let err2 = scenario_05_process_exit_ordering_invariant(&MockFactory::new(
        MockFault::SessionClosedBeforeTurnCompletedFailed,
    ))
    .await
    .expect_err("SessionClosed before TurnCompleted(Failed) must fail");
    assert_eq!(err2.scenario, "05_process_exit_ordering_invariant");
    assert!(
        err2.message.contains("must strictly precede SessionClosed"),
        "unexpected failure message: {err2}"
    );
}

#[tokio::test]
async fn negative_control_turn_started_on_rejected_submission_fails_scenario_06() {
    let err = scenario_06_failed_submission_invariant(&MockFactory::new(
        MockFault::TurnStartedOnRejectedSubmission,
    ))
    .await
    .expect_err("TurnStarted on rejected submission must fail");
    assert_eq!(err.scenario, "06_failed_submission_invariant");
    assert!(
        err.message
            .contains("failed submission must emit no TurnStarted/TurnCompleted"),
        "unexpected failure message: {err}"
    );
}

#[tokio::test]
async fn negative_control_allowing_concurrent_second_turn_fails_scenario_07() {
    let err = scenario_07_single_active_turn_invariant(&MockFactory::new(
        MockFault::AllowConcurrentSecondTurn,
    ))
    .await
    .expect_err("allowing second concurrent turn must fail");
    assert_eq!(err.scenario, "07_single_active_turn_invariant");
    assert!(
        err.message
            .contains("concurrent second send_turn unexpectedly succeeded"),
        "unexpected failure message: {err}"
    );
}

#[tokio::test]
async fn negative_control_approval_and_denial_violations_fail_scenario_08() {
    let err1 = scenario_08_approval_policies_and_denial_completed_turn(&MockFactory::new(
        MockFault::DenialCompletedEmitsFailed,
    ))
    .await
    .expect_err("denial-completed turn emitting Failed must fail");
    assert_eq!(
        err1.scenario,
        "08_approval_policies_and_denial_completed_turn"
    );
    assert!(
        err1.message
            .contains("denial-completed turn must emit TurnCompleted(Completed)"),
        "unexpected failure message: {err1}"
    );

    let err2 = scenario_08_approval_policies_and_denial_completed_turn(&MockFactory::new(
        MockFault::ReadOnlyAllowsFileChange,
    ))
    .await
    .expect_err("ReadOnly allowing file change must fail");
    assert_eq!(
        err2.scenario,
        "08_approval_policies_and_denial_completed_turn"
    );
    assert!(
        err2.message
            .contains("FileChangeApproval must be hard-denied"),
        "unexpected failure message: {err2}"
    );

    let err3 = scenario_08_approval_policies_and_denial_completed_turn(&MockFactory::new(
        MockFault::AutoApproveScopedAllowsEscapedCommand,
    ))
    .await
    .expect_err("AutoApproveScoped allowing escaped CommandApproval must fail");
    assert_eq!(
        err3.scenario,
        "08_approval_policies_and_denial_completed_turn"
    );
    assert!(
        err3.message
            .contains("auto_scoped illegally auto-allowed CommandApproval")
            && err3.message.contains("command cwd escapes workspace"),
        "unexpected failure message: {err3}"
    );

    let err4 = scenario_08_approval_policies_and_denial_completed_turn(&MockFactory::new(
        MockFault::AutoApproveScopedAllowsUnsandboxedCommand,
    ))
    .await
    .expect_err("AutoApproveScoped allowing unsandboxed CommandApproval must fail");
    assert_eq!(
        err4.scenario,
        "08_approval_policies_and_denial_completed_turn"
    );
    assert!(
        err4.message
            .contains("auto_scoped illegally auto-allowed CommandApproval")
            && err4.message.contains("requires an OS sandbox"),
        "unexpected failure message: {err4}"
    );

    let err5 = scenario_08_approval_policies_and_denial_completed_turn(&MockFactory::new(
        MockFault::AutoApproveScopedSubmitsQuestion,
    ))
    .await
    .expect_err("AutoApproveScoped resolving UserQuestion as Submitted must fail");
    assert_eq!(
        err5.scenario,
        "08_approval_policies_and_denial_completed_turn"
    );
    assert!(
        err5.message
            .contains("auto_scoped must allow (when permitted) or deny")
            && err5.message.contains("Submitted"),
        "unexpected failure message: {err5}"
    );
}

#[tokio::test]
async fn negative_control_dropped_native_code_fails_scenario_09() {
    let err = scenario_09_classified_errors_and_native_code(&MockFactory::new(
        MockFault::DropNativeCodeOnUnknownError,
    ))
    .await
    .expect_err("dropping native_code on ProviderErrorUnknown must fail");
    assert_eq!(err.scenario, "09_classified_errors_and_native_code");
    assert!(
        err.message
            .contains("fall back to ProviderErrorUnknown with native_code preserved"),
        "unexpected failure message: {err}"
    );
}

#[tokio::test]
async fn negative_control_teardown_exit_proof_violations_fail_scenario_10() {
    let err1 = scenario_10_graceful_teardown_exit_proof_and_idempotent_close(&MockFactory::new(
        MockFault::CloseReportsNotEmptyPgid,
    ))
    .await
    .expect_err("NotEmpty pgid must fail");
    assert_eq!(
        err1.scenario,
        "10_graceful_teardown_exit_proof_and_idempotent_close"
    );
    assert!(
        err1.message
            .contains("ExitProof.pgid_empty must be Empty after close()"),
        "unexpected failure message: {err1}"
    );

    let err2 = scenario_10_graceful_teardown_exit_proof_and_idempotent_close(&MockFactory::new(
        MockFault::RepeatCloseMismatchedProof,
    ))
    .await
    .expect_err("non-idempotent repeat close must fail");
    assert_eq!(
        err2.scenario,
        "10_graceful_teardown_exit_proof_and_idempotent_close"
    );
    assert!(
        err2.message
            .contains("idempotent repeat close() returned mismatched proof"),
        "unexpected failure message: {err2}"
    );
}
