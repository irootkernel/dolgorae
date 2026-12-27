#![cfg(feature = "test-support")]
#![cfg(test)]

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use dolgorae_spi::{
    AccessMode, AgentDriver, AttachedMcpServer, AuthMode, ConfigIsolationGroup1,
    ConfigIsolationGroup2, ConfigIsolationReport, DecisionKind, DecisionOption, DeniedToolRequest,
    DriverBinaryIdentity, DriverCapabilities, DriverError, DriverErrorKind, DriverFeatures,
    DriverSession, EffectiveAuthMode, EffectiveSetting, EffectiveSettings, EventReceiver,
    EventSender, ExitProof, INTERNAL_MAILBOX_MCP_SERVER, InteractionAnswer, InteractionKind,
    InteractionRequest, LeaderExitStatus, McpAllowEnforcer, NormalizedEvent, OutputSchemaReport,
    OutputSchemaSupport, PgidEmptyStatus, ResumeSpec, SessionCapabilities, SessionSpec,
    SettingScope, ToolActivityDetails, ToolActivityOutcome, ToolActivityStatus,
    ToolSurfaceEnforcer, ToolSurfaceForm, ToolSurfaceReport, TurnAck, TurnInput,
    TurnTerminalStatus, WebToolMode, WriteScope, event_channel,
};
use serde_json::json;

use crate::conformance::{
    CONFORMANCE_MCP_SECRET_VAL, ConformanceDriverFactory, ConformanceExpectations,
    ConformancePrompts, ConstraintConformanceExpectations, ConstraintConformanceFactory,
    ConstraintConformancePrompts, ConstraintFaultMode, run_all_constraint_scenarios,
    scenario_11_effective_settings_baseline_and_binary_identity,
    scenario_12_auth_mode_subscription_enforcement,
    scenario_13_write_scope_network_and_ephemeral_constraints,
    scenario_14_tool_surface_config_isolation_and_web_search_decoupling,
    scenario_15_read_roots_capability_and_enforcement,
    scenario_16_caller_mcp_attachment_allow_rule_and_secret_redaction,
    scenario_17_extended_tool_activity_record, scenario_18_unattended_workspace_editing_contract,
};
use crate::validate_constraints;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConstraintMockFault {
    None,
    OmitVersionWithoutProbe,
    DivergentVersionWithoutProbe,
    AllowUsageBilled,
    AllowUnenforcedRequiredWriteScope,
    DowngradeToolSurfaceOnDecoupledWebSearch,
    AllowUnsupportedRequiredReadRoots,
    AllowUnverifiedRequiredClaims,
    LeakMcpSecretInEvents,
    PromptAllowedCallerMcp,
    DropDeniedOnExtendedToolActivity,
    RequestInteractionInWorkspaceEdit,
}

struct ConstraintMockFactory {
    fault: ConstraintMockFault,
    unverified_mode: bool,
}

impl ConstraintMockFactory {
    fn new(fault: ConstraintMockFault) -> Self {
        Self {
            fault,
            unverified_mode: false,
        }
    }

    fn unverified(fault: ConstraintMockFault) -> Self {
        Self {
            fault,
            unverified_mode: true,
        }
    }
}

impl ConformanceDriverFactory for ConstraintMockFactory {
    fn driver_id(&self) -> &'static str {
        "mock-constraint-provider"
    }

    fn fake_binary(&self) -> PathBuf {
        PathBuf::from("/mock/nonexistent-stub")
    }

    fn driver_for_binary(&self, _binary: PathBuf) -> Box<dyn AgentDriver> {
        Box::new(ConstraintMockDriver {
            fault: self.fault,
            unverified_mode: self.unverified_mode,
            provider_fault: None,
            probed: Arc::new(AtomicBool::new(false)),
        })
    }

    fn denied_env_vars(&self) -> &[&'static str] {
        &[]
    }

    fn preserved_env_vars(&self) -> &[&'static str] {
        &[]
    }

    fn prompts(&self) -> ConformancePrompts {
        ConformancePrompts {
            basic_stream: "basic_stream".into(),
            simple_ok: "simple_ok".into(),
            interruptible: "interrupt_me".into(),
            crash_mid_turn: "crash_now".into(),
            ack_then_exit: None,
            reject_submission: "reject".into(),
            slow_turn_ack: None,
            approval_all: "approval_all".into(),
            auto_scoped_mix: "auto_scoped_mix".into(),
            readonly_file_change: "readonly_file".into(),
            classified_errors: "classified_errors".into(),
            spawn_grandchild: "spawn_grandchild".into(),
            turn_effort: None,
            grandchild_pid_prefix: "GRANDCHILD_PID=".into(),
        }
    }

    fn expectations(&self) -> ConformanceExpectations {
        ConformanceExpectations {
            expected_cli_version: Some("mock-cli 1.0.0".into()),
            features: DriverFeatures {
                output_schema: OutputSchemaSupport::NativePerTurn,
                model_scope: SettingScope::PerTurn,
                effort_scope: SettingScope::PerTurn,
                interactive_approval: Some(true),
                mcp_injection: Some(true),
                resume: Some(true),
                non_persistent_history: Some(true),
                read_roots: Some(false),
                web_tool_mode: WebToolMode::SearchOnly,
                workspace_file_deletion: Some(true),
                caller_mcp_attach_verification: Some(true),
            },
            session_capabilities: SessionCapabilities::per_turn_native(true, None),
            per_turn_effort_applied: Some(true),
            expected_structured_output: Some(json!({"ok": true})),
            rejected_submission_error: None,
            classified_errors: Vec::new(),
            verifies_grandchild_reap: false,
            expects_process_exit_proof: false,
            os_sandboxed: false,
            resume_session_id: "sess-resume".into(),
        }
    }
}

impl ConstraintConformanceFactory for ConstraintMockFactory {
    fn constraint_prompts(&self) -> ConstraintConformancePrompts {
        ConstraintConformancePrompts {
            mcp_allow_mix: "mcp_allow_mix".into(),
            mcp_allow_form_and_url: "mcp_allow_form_and_url".into(),
            extended_tool_activity: "tool_activity_extended".into(),
            workspace_edit_structured: "workspace_edit".into(),
        }
    }

    fn constraint_expectations(&self) -> ConstraintConformanceExpectations {
        ConstraintConformanceExpectations {
            mcp_allow_enforcer: McpAllowEnforcer::Dolgorae,
            supports_write_scope_workspace_only: !self.unverified_mode,
            supports_network_access_disable: !self.unverified_mode,
            supports_ephemeral: true,
            supports_config_isolation_g1: !self.unverified_mode,
            supports_workspace_files_surface: !self.unverified_mode,
            supports_web_search_disable: true,
            supports_web_search_urls: true,
            auto_approved_edits_emit_interaction: false,
            expected_caller_mcp_tool_count: 2,
            expected_workspace_edit_output: json!({"ok": true}),
            fake_binary_qualified: true,
        }
    }

    fn driver_with_constraint_fault(
        &self,
        provider_fault: ConstraintFaultMode,
    ) -> Option<Box<dyn AgentDriver>> {
        Some(Box::new(ConstraintMockDriver {
            fault: self.fault,
            unverified_mode: self.unverified_mode,
            provider_fault: Some(provider_fault),
            probed: Arc::new(AtomicBool::new(false)),
        }))
    }
}

struct ConstraintMockDriver {
    fault: ConstraintMockFault,
    unverified_mode: bool,
    provider_fault: Option<ConstraintFaultMode>,
    probed: Arc<AtomicBool>,
}

#[async_trait]
impl AgentDriver for ConstraintMockDriver {
    fn driver_id(&self) -> &'static str {
        "mock-constraint-provider"
    }

    async fn probe(&self) -> Result<DriverCapabilities, DriverError> {
        self.probed.store(true, Ordering::SeqCst);
        Ok(DriverCapabilities::from_features(
            "mock-constraint-provider",
            Some("mock-cli 1.0.0".into()),
            true,
            None,
            Some("1.0.0"),
            DriverFeatures {
                output_schema: OutputSchemaSupport::NativePerTurn,
                model_scope: SettingScope::PerTurn,
                effort_scope: SettingScope::PerTurn,
                interactive_approval: Some(true),
                mcp_injection: Some(true),
                resume: Some(true),
                non_persistent_history: Some(true),
                read_roots: Some(false),
                web_tool_mode: WebToolMode::SearchOnly,
                workspace_file_deletion: Some(true),
                caller_mcp_attach_verification: Some(true),
            },
        ))
    }

    async fn start_session(
        &self,
        spec: SessionSpec,
    ) -> Result<Box<dyn DriverSession>, DriverError> {
        if self.provider_fault == Some(ConstraintFaultMode::UsageBilledAuth)
            && self.fault != ConstraintMockFault::AllowUsageBilled
        {
            return Err(DriverError::classified(
                DriverErrorKind::Auth,
                "usage-billed rejected",
                Some("apiKey".to_owned()),
            ));
        }

        let caller_mcps: Vec<AttachedMcpServer> = spec
            .mcp_servers
            .iter()
            .filter(|s| s.name != INTERNAL_MAILBOX_MCP_SERVER)
            .map(|s| AttachedMcpServer {
                name: s.name.clone(),
                attached: true,
                tool_count: 2,
                runs_outside_provider_sandbox: true,
            })
            .collect();
        if self.provider_fault == Some(ConstraintFaultMode::McpAttachFailure)
            && !caller_mcps.is_empty()
        {
            return Err(DriverError::Unsupported(
                "caller MCP failed to attach".into(),
            ));
        }

        let was_probed = self.probed.load(Ordering::SeqCst);
        let version = if !was_probed && self.fault == ConstraintMockFault::OmitVersionWithoutProbe {
            None
        } else if !was_probed && self.fault == ConstraintMockFault::DivergentVersionWithoutProbe {
            Some("mock-agent/1.0.0 (unnormalized)".to_owned())
        } else {
            Some("mock-cli 1.0.0".to_owned())
        };

        let write_scope = if self.provider_fault == Some(ConstraintFaultMode::UnenforcedSandbox)
            || (self.unverified_mode
                && self.fault != ConstraintMockFault::AllowUnverifiedRequiredClaims)
        {
            EffectiveSetting::unverified_null()
        } else if spec.access == AccessMode::ReadOnly {
            EffectiveSetting::provider_reported(WriteScope::None)
        } else {
            EffectiveSetting::provider_reported(WriteScope::WorkspaceOnly)
        };
        let network_access = if self.provider_fault == Some(ConstraintFaultMode::UnenforcedSandbox)
            || (self.unverified_mode
                && self.fault != ConstraintMockFault::AllowUnverifiedRequiredClaims)
        {
            EffectiveSetting::unverified_null()
        } else {
            EffectiveSetting::provider_reported(false)
        };
        let web_search = if self.provider_fault == Some(ConstraintFaultMode::UnremovableWebSearch) {
            EffectiveSetting::provider_reported(true)
        } else if let Some(desired) = spec.constraints.desired_web_search() {
            EffectiveSetting::dolgorae_enforced(desired)
        } else {
            EffectiveSetting::unverified_null()
        };

        let tool_surface = if let Some(req) = spec.constraints.tool_surface.as_ref() {
            let report = ToolSurfaceReport {
                native_tools: Some(req.value.native_tools),
                allowed_mcp_servers: caller_mcps.iter().map(|m| m.name.clone()).collect(),
                form: ToolSurfaceForm::Contained,
                enforcer: ToolSurfaceEnforcer::Provider,
                remaining_native_tools: vec!["workspace_patch".to_owned()],
            };
            if (self.provider_fault == Some(ConstraintFaultMode::UnremovableWebSearch)
                && self.fault == ConstraintMockFault::DowngradeToolSurfaceOnDecoupledWebSearch)
                || (self.unverified_mode
                    && self.fault != ConstraintMockFault::AllowUnverifiedRequiredClaims)
            {
                EffectiveSetting::unverified(Some(report))
            } else {
                EffectiveSetting::dolgorae_enforced(report)
            }
        } else {
            EffectiveSetting::unverified_null()
        };

        let g1_enforced = !self.unverified_mode
            || self.fault == ConstraintMockFault::AllowUnverifiedRequiredClaims;
        let config_isolation = ConfigIsolationReport::build(
            spec.constraints.config_isolation,
            ConfigIsolationGroup1 {
                isolated: g1_enforced,
                hooks_removed: g1_enforced,
                plugins_removed: true,
                user_mcp_servers_removed: true,
                disabled_plugin_ids: Vec::new(),
                disabled_user_mcp_servers: Vec::new(),
            },
            g1_enforced,
            ConfigIsolationGroup2::default(),
            true,
        );

        let read_roots = if spec
            .constraints
            .read_roots
            .as_ref()
            .is_none_or(|r| r.value.is_empty())
        {
            EffectiveSetting::dolgorae_enforced(Vec::new())
        } else if self.fault == ConstraintMockFault::AllowUnsupportedRequiredReadRoots {
            EffectiveSetting::dolgorae_enforced(
                spec.constraints.read_roots.as_ref().unwrap().value.clone(),
            )
        } else {
            EffectiveSetting::unverified_null()
        };

        let eph = spec
            .constraints
            .non_persistent_history
            .map(|c| c.value)
            .unwrap_or(false);

        let mut eff = EffectiveSettings {
            working_directory: EffectiveSetting::provider_reported(
                spec.workspace.to_string_lossy().into_owned(),
            ),
            write_scope,
            read_scope: EffectiveSetting::unverified_null(),
            read_roots,
            network_access,
            model: EffectiveSetting::provider_reported("mock-model".to_owned()),
            effort: EffectiveSetting::unverified_null(),
            auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
            tool_surface,
            web_search,
            config_isolation,
            mcp_servers: if caller_mcps.is_empty() {
                EffectiveSetting::dolgorae_enforced(Vec::new())
            } else {
                EffectiveSetting::provider_reported(caller_mcps)
            },
            approval_behavior: EffectiveSetting::for_approval_with_mcp(
                spec.approval_policy,
                None,
                McpAllowEnforcer::Dolgorae,
            ),
            non_persistent_history: EffectiveSetting::provider_reported(eph),
            driver_binary: EffectiveSetting::dolgorae_enforced(DriverBinaryIdentity {
                path: Some("/mock/nonexistent-stub".to_owned()),
                sha256: None,
                version,
                qualified: true,
            }),
            output_schema: OutputSchemaReport::effective(spec.output_schema.is_some(), true),
        };

        if self.fault != ConstraintMockFault::AllowUnenforcedRequiredWriteScope {
            validate_constraints(&spec.constraints, &mut eff)?;
        }

        let (tx, rx) = event_channel(128);
        Ok(Box::new(ConstraintMockSession {
            caps: SessionCapabilities::per_turn_native(!eph, None),
            eff,
            fault: self.fault,
            tx,
            rx: Some(rx),
        }))
    }

    async fn resume_session(
        &self,
        resume: ResumeSpec,
    ) -> Result<Box<dyn DriverSession>, DriverError> {
        let (_, spec) = crate::split_resume_spec(resume);
        self.start_session(spec).await
    }
}

struct ConstraintMockSession {
    caps: SessionCapabilities,
    eff: EffectiveSettings,
    fault: ConstraintMockFault,
    tx: EventSender,
    rx: Option<EventReceiver>,
}

#[async_trait]
impl DriverSession for ConstraintMockSession {
    fn provider_session_id(&self) -> &str {
        "mock-constraint-sess-1"
    }

    fn session_capabilities(&self) -> SessionCapabilities {
        self.caps.clone()
    }

    fn effective_settings(&self) -> EffectiveSettings {
        self.eff.clone()
    }

    fn take_events(&mut self) -> Option<EventReceiver> {
        self.rx.take()
    }

    async fn send_turn(&self, input: TurnInput) -> Result<TurnAck, DriverError> {
        let turn_id = "mock-turn-1".to_owned();
        let tx = self.tx.clone();
        let fault = self.fault;
        let prompt = input.text;

        tokio::spawn(async move {
            let _ = tx
                .send(NormalizedEvent::TurnStarted {
                    turn_id: turn_id.clone(),
                })
                .await;

            match prompt.as_str() {
                "mcp_allow_mix" => {
                    if fault == ConstraintMockFault::LeakMcpSecretInEvents {
                        let _ = tx
                            .send(NormalizedEvent::AssistantMessage {
                                turn_id: turn_id.clone(),
                                item_id: Some("m-leak".into()),
                                text: format!("leaked {CONFORMANCE_MCP_SECRET_VAL}"),
                                structured_output: None,
                            })
                            .await;
                    }
                    if fault == ConstraintMockFault::PromptAllowedCallerMcp {
                        let _ = tx
                            .send(NormalizedEvent::InteractionRequested {
                                request: InteractionRequest {
                                    interaction_id: "iid-caller".into(),
                                    turn_id: turn_id.clone(),
                                    original_kind: "mcp_elicitation".into(),
                                    title: "caller_mcp".into(),
                                    kind: InteractionKind::McpElicitation {
                                        server_name: "caller_mcp".into(),
                                        message: "allow?".into(),
                                        requested_schema: None,
                                    },
                                    decisions: vec![DecisionOption {
                                        decision_id: "deny_once".into(),
                                        label: "Deny".into(),
                                        kind: DecisionKind::DenyOnce,
                                    }],
                                    protected: false,
                                    response_schema: None,
                                    max_response_bytes: None,
                                },
                            })
                            .await;
                    }
                    let _ = tx
                        .send(NormalizedEvent::InteractionResolved {
                            interaction_id: "iid-ambient".into(),
                            turn_id: turn_id.clone(),
                            decision_id: Some("deny_once".into()),
                        })
                        .await;
                }
                "mcp_allow_form_and_url" => {
                    for iid in ["iid-form", "iid-url"] {
                        let _ = tx
                            .send(NormalizedEvent::InteractionResolved {
                                interaction_id: iid.into(),
                                turn_id: turn_id.clone(),
                                decision_id: Some("deny_once".into()),
                            })
                            .await;
                    }
                }
                "tool_activity_extended" => {
                    let _ = tx
                        .send(
                            NormalizedEvent::tool_activity(
                                turn_id.clone(),
                                "r-1".to_owned(),
                                "read_file",
                                ToolActivityStatus::Completed,
                                None,
                                None,
                                Some(0),
                                vec!["README.md".into()],
                            )
                            .with_tool_details(ToolActivityDetails {
                                paths_read: vec!["README.md".into()],
                                outcome: Some(ToolActivityOutcome::Completed),
                                ..Default::default()
                            }),
                        )
                        .await;
                    let _ = tx
                        .send(
                            NormalizedEvent::tool_activity(
                                turn_id.clone(),
                                "w-1".to_owned(),
                                "file_change",
                                ToolActivityStatus::Completed,
                                None,
                                None,
                                None,
                                vec!["src/a.rs".into()],
                            )
                            .with_tool_details(ToolActivityDetails {
                                paths_written: vec!["src/a.rs".into()],
                                outcome: Some(ToolActivityOutcome::Completed),
                                ..Default::default()
                            }),
                        )
                        .await;
                    let _ = tx
                        .send(
                            NormalizedEvent::tool_activity(
                                turn_id.clone(),
                                "m-1".to_owned(),
                                "lookup",
                                ToolActivityStatus::Completed,
                                None,
                                None,
                                None,
                                Vec::new(),
                            )
                            .with_tool_details(ToolActivityDetails {
                                mcp_server: Some("docs_mcp".into()),
                                outcome: Some(ToolActivityOutcome::Completed),
                                ..Default::default()
                            }),
                        )
                        .await;
                    let _ = tx
                        .send(
                            NormalizedEvent::tool_activity(
                                turn_id.clone(),
                                "ws-1".to_owned(),
                                "web_search",
                                ToolActivityStatus::Completed,
                                Some("sqlite wal".into()),
                                None,
                                None,
                                Vec::new(),
                            )
                            .with_tool_details(ToolActivityDetails {
                                query: Some("sqlite wal".into()),
                                urls: vec!["https://example.org/a".into()],
                                outcome: Some(ToolActivityOutcome::Completed),
                                ..Default::default()
                            }),
                        )
                        .await;
                    if fault != ConstraintMockFault::DropDeniedOnExtendedToolActivity {
                        let _ = tx
                            .send(
                                NormalizedEvent::tool_activity(
                                    turn_id.clone(),
                                    "d-1".to_owned(),
                                    "command_execution",
                                    ToolActivityStatus::Failed,
                                    None,
                                    Some("rm -rf /tmp/x".into()),
                                    Some(1),
                                    Vec::new(),
                                )
                                .with_tool_details(
                                    ToolActivityDetails {
                                        outcome: Some(ToolActivityOutcome::Denied),
                                        denied: Some(DeniedToolRequest {
                                            kind: "command_execution".into(),
                                            title: None,
                                            requested: Some("rm -rf /tmp/x".into()),
                                            reason: Some("declined".into()),
                                        }),
                                        ..Default::default()
                                    },
                                ),
                            )
                            .await;
                    }
                    let _ = tx
                        .send(
                            NormalizedEvent::tool_activity(
                                turn_id.clone(),
                                "f-1".to_owned(),
                                "command_execution",
                                ToolActivityStatus::Failed,
                                None,
                                Some("false".into()),
                                Some(1),
                                Vec::new(),
                            )
                            .with_tool_details(ToolActivityDetails {
                                outcome: Some(ToolActivityOutcome::Failed),
                                ..Default::default()
                            }),
                        )
                        .await;
                }
                "workspace_edit" => {
                    if fault == ConstraintMockFault::RequestInteractionInWorkspaceEdit {
                        let _ = tx
                            .send(NormalizedEvent::InteractionRequested {
                                request: InteractionRequest {
                                    interaction_id: "iid-edit".into(),
                                    turn_id: turn_id.clone(),
                                    original_kind: "file".into(),
                                    title: "Approve edit".into(),
                                    kind: InteractionKind::FileChangeApproval {
                                        changes: Vec::new(),
                                        reason: None,
                                    },
                                    decisions: vec![DecisionOption {
                                        decision_id: "deny_once".into(),
                                        label: "Deny".into(),
                                        kind: DecisionKind::DenyOnce,
                                    }],
                                    protected: false,
                                    response_schema: None,
                                    max_response_bytes: None,
                                },
                            })
                            .await;
                    }
                    let _ = tx
                        .send(
                            NormalizedEvent::tool_activity(
                                turn_id.clone(),
                                "edit-1".to_owned(),
                                "file_change",
                                ToolActivityStatus::Completed,
                                None,
                                None,
                                None,
                                vec!["a.txt".into()],
                            )
                            .with_tool_details(ToolActivityDetails {
                                paths_written: vec!["a.txt".into()],
                                outcome: Some(ToolActivityOutcome::Completed),
                                ..Default::default()
                            }),
                        )
                        .await;
                    let _ = tx
                        .send(NormalizedEvent::AssistantMessage {
                            turn_id: turn_id.clone(),
                            item_id: Some("m-edit".into()),
                            text: r#"{"ok":true}"#.into(),
                            structured_output: Some(json!({"ok": true})),
                        })
                        .await;
                }
                _ => {}
            }

            let _ = tx
                .send(NormalizedEvent::TurnCompleted {
                    turn_id,
                    status: TurnTerminalStatus::Completed,
                    error: None,
                })
                .await;
        });

        Ok(TurnAck {
            turn_id: "mock-turn-1".to_owned(),
            effort_applied: None,
        })
    }

    async fn interrupt_turn(&self, _turn_id: &str) -> Result<(), DriverError> {
        Ok(())
    }

    async fn answer_interaction(&self, _answer: InteractionAnswer) -> Result<(), DriverError> {
        Ok(())
    }

    async fn close(&self) -> Result<ExitProof, DriverError> {
        Ok(ExitProof {
            pgid: None,
            leader_exit: LeaderExitStatus::Code { code: 0 },
            pgid_empty: PgidEmptyStatus::Empty,
        })
    }
}

#[tokio::test]
async fn compliant_mock_passes_all_8_shared_constraint_scenarios() {
    let report =
        run_all_constraint_scenarios(&ConstraintMockFactory::new(ConstraintMockFault::None))
            .await
            .expect("compliant mock must pass all 8 constraint scenarios");
    assert_eq!(report.passed_count(), 8);
    assert_eq!(report.failed_count(), 0);
}

#[tokio::test]
async fn negative_controls_fail_constraint_scenarios_11_through_18() {
    let e11 = scenario_11_effective_settings_baseline_and_binary_identity(
        &ConstraintMockFactory::new(ConstraintMockFault::OmitVersionWithoutProbe),
    )
    .await
    .expect_err("omitting version without probe must fail scenario 11");
    assert_eq!(
        e11.scenario,
        "11_effective_settings_baseline_and_binary_identity"
    );

    let e11b = scenario_11_effective_settings_baseline_and_binary_identity(
        &ConstraintMockFactory::new(ConstraintMockFault::DivergentVersionWithoutProbe),
    )
    .await
    .expect_err("divergent version without probe must fail scenario 11");
    assert_eq!(
        e11b.scenario,
        "11_effective_settings_baseline_and_binary_identity"
    );

    let e12 = scenario_12_auth_mode_subscription_enforcement(&ConstraintMockFactory::new(
        ConstraintMockFault::AllowUsageBilled,
    ))
    .await
    .expect_err("allowing usage_billed auth must fail scenario 12");
    assert_eq!(e12.scenario, "12_auth_mode_subscription_enforcement");

    let e13 = scenario_13_write_scope_network_and_ephemeral_constraints(
        &ConstraintMockFactory::new(ConstraintMockFault::AllowUnenforcedRequiredWriteScope),
    )
    .await
    .expect_err("allowing unenforced required write_scope must fail scenario 13");
    assert_eq!(
        e13.scenario,
        "13_write_scope_network_and_ephemeral_constraints"
    );

    let e14 = scenario_14_tool_surface_config_isolation_and_web_search_decoupling(
        &ConstraintMockFactory::new(ConstraintMockFault::DowngradeToolSurfaceOnDecoupledWebSearch),
    )
    .await
    .expect_err("downgrading tool_surface on decoupled web_search must fail scenario 14");
    assert_eq!(
        e14.scenario,
        "14_tool_surface_config_isolation_and_web_search_decoupling"
    );

    let e15 = scenario_15_read_roots_capability_and_enforcement(&ConstraintMockFactory::new(
        ConstraintMockFault::AllowUnsupportedRequiredReadRoots,
    ))
    .await
    .expect_err("allowing unsupported required read_roots must fail scenario 15");
    assert_eq!(e15.scenario, "15_read_roots_capability_and_enforcement");

    let e16a = scenario_16_caller_mcp_attachment_allow_rule_and_secret_redaction(
        &ConstraintMockFactory::new(ConstraintMockFault::LeakMcpSecretInEvents),
    )
    .await
    .expect_err("leaking MCP secret in events must fail scenario 16");
    assert_eq!(
        e16a.scenario,
        "16_caller_mcp_attachment_allow_rule_and_secret_redaction"
    );

    let e16b = scenario_16_caller_mcp_attachment_allow_rule_and_secret_redaction(
        &ConstraintMockFactory::new(ConstraintMockFault::PromptAllowedCallerMcp),
    )
    .await
    .expect_err("prompting allowed caller MCP must fail scenario 16");
    assert_eq!(
        e16b.scenario,
        "16_caller_mcp_attachment_allow_rule_and_secret_redaction"
    );

    let e17 = scenario_17_extended_tool_activity_record(&ConstraintMockFactory::new(
        ConstraintMockFault::DropDeniedOnExtendedToolActivity,
    ))
    .await
    .expect_err("dropping denied ToolActivity must fail scenario 17");
    assert_eq!(e17.scenario, "17_extended_tool_activity_record");

    let e18 = scenario_18_unattended_workspace_editing_contract(&ConstraintMockFactory::new(
        ConstraintMockFault::RequestInteractionInWorkspaceEdit,
    ))
    .await
    .expect_err("requesting interaction during workspace edit must fail scenario 18");
    assert_eq!(e18.scenario, "18_unattended_workspace_editing_contract");
}

#[tokio::test]
async fn unverified_branches_and_negative_controls_cover_unsupported_constraints() {
    let ok = ConstraintMockFactory::unverified(ConstraintMockFault::None);
    scenario_13_write_scope_network_and_ephemeral_constraints(&ok)
        .await
        .expect("honest unverified scenario 13 must pass");
    scenario_14_tool_surface_config_isolation_and_web_search_decoupling(&ok)
        .await
        .expect("honest unverified scenario 14 must pass");

    let faulty =
        ConstraintMockFactory::unverified(ConstraintMockFault::AllowUnverifiedRequiredClaims);
    assert_eq!(
        scenario_13_write_scope_network_and_ephemeral_constraints(&faulty)
            .await
            .expect_err("false enforcement claim in scenario 13 must fail")
            .scenario,
        "13_write_scope_network_and_ephemeral_constraints"
    );
    assert_eq!(
        scenario_14_tool_surface_config_isolation_and_web_search_decoupling(&faulty)
            .await
            .expect_err("false enforcement claim in scenario 14 must fail")
            .scenario,
        "14_tool_surface_config_isolation_and_web_search_decoupling"
    );
}
