#![cfg(feature = "test-support")]

//! Shared provider-neutral session constraint conformance scenarios (`TASK-127`,
//! spec §11.1, §13.1–§13.7).
//!
//! Covers effective settings baseline, binary identity, subscription-only auth,
//! write/network/ephemeral constraints (`required: true` vs `false`), tool surface
//! & two-group configuration isolation + 3-way web-search decoupling, `read_roots`,
//! caller-supplied MCP attachment + silent `allow` + secret redaction, extended
//! `ToolActivity` records, and the unattended workspace-editing contract.

use std::collections::BTreeMap;
use std::future::Future;
use std::path::PathBuf;
use std::time::Duration;

use dolgorae_spi::{
    AccessMode, AgentDriver, ApprovalPolicy, AuthMode, Constraint, DriverError, DriverErrorKind,
    EventReceiver, INTERNAL_MAILBOX_MCP_SERVER, InteractionAnswer, InteractionKind,
    McpAllowEnforcer, McpServerInjection, NativeToolGroup, NormalizedEvent, OutputSchemaSupport,
    SettingEvidence, ToolActivityOutcome, ToolActivityStatus, ToolSurfaceConstraint,
    ToolSurfaceForm, TurnInput, TurnTerminalStatus, WriteScope,
};
use serde_json::{Value, json};

use crate::conformance::{
    ConformanceDriverFactory, ConformanceFailure, ConformanceReport, ScenarioOutcome, TempDirGuard,
};
use crate::sha256_file;

const OP_TIMEOUT: Duration = Duration::from_secs(15);
const DRAIN_TIMEOUT: Duration = Duration::from_secs(15);

/// Secret sentinel placed in caller MCP `env` for redaction verification.
pub const CONFORMANCE_MCP_SECRET_KEY: &str = "DG_CONFORMANCE_MCP_SECRET";
pub const CONFORMANCE_MCP_SECRET_VAL: &str = "dg-secret-mcp-token-never-leak-127";

/// Provider-neutral fault modes supplied by a driver's offline fake to exercise
/// constraint rejection, optional degradation, and decoupling paths.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConstraintFaultMode {
    /// Provider reports `AuthMode::UsageBilled` before session creation returns.
    UsageBilledAuth,
    /// Provider ignores requested write-scope/network confinement so settings stay unverified.
    UnenforcedSandbox,
    /// Provider leaves web search enabled (`true`) even when `web_search: false` is requested.
    UnremovableWebSearch,
    /// Provider fails to attach a caller-declared MCP server before the first turn.
    McpAttachFailure,
}

/// Deterministic prompt triggers for shared constraint conformance scenarios.
#[derive(Debug, Clone)]
pub struct ConstraintConformancePrompts {
    /// Emits approval-only MCP requests for declared caller server `"caller_mcp"` and
    /// `"dolgorae"` plus an undeclared ambient server `"ambient_mcp"`, completing normally.
    pub mcp_allow_mix: String,
    /// Emits an approval-only request, a form-input elicitation, and a URL elicitation
    /// for `"caller_mcp"`, completing normally.
    pub mcp_allow_form_and_url: String,
    /// Emits extended `ToolActivity` records covering reads, writes, MCP call, web search
    /// (with duplicate URLs), declined item with non-zero exit, and failed item.
    pub extended_tool_activity: String,
    /// Executes an unattended in-workspace edit with zero caller round trips and returns
    /// schema-conformant JSON output.
    pub workspace_edit_structured: String,
}

/// Driver-specific expectations for shared constraint conformance scenarios.
#[derive(Debug, Clone)]
pub struct ConstraintConformanceExpectations {
    /// Expected `effective_settings.approval_behavior.value.mcp_allow_enforcer`.
    pub mcp_allow_enforcer: McpAllowEnforcer,
    /// Whether the driver enforces `write_scope: { value: workspace_only, required: true }`.
    pub supports_write_scope_workspace_only: bool,
    /// Whether the driver enforces `network_access: { value: false, required: true }`.
    pub supports_network_access_disable: bool,
    /// Whether the driver supports `non_persistent_history: true`.
    pub supports_ephemeral: bool,
    /// Whether `config_isolation: { value: true, required: true }` succeeds on Group 1.
    pub supports_config_isolation_g1: bool,
    /// Whether `tool_surface: { native_tools: WorkspaceFiles }` reports enforced evidence.
    pub supports_workspace_files_surface: bool,
    /// Whether `web_search: { value: false, required: true }` succeeds normally.
    pub supports_web_search_disable: bool,
    /// Whether web-search tool activity exposes returned URLs alongside `query`.
    pub supports_web_search_urls: bool,
    /// Whether driver-auto-approved in-workspace edits emit `InteractionRequested` + `InteractionResolved`
    /// without a caller round trip (versus silent provider-side approval).
    pub auto_approved_edits_emit_interaction: bool,
    /// Expected `tool_count` reported for `"caller_mcp"` on the offline fake.
    pub expected_caller_mcp_tool_count: usize,
    /// Expected `structured_output` returned in the unattended workspace-editing scenario.
    pub expected_workspace_edit_output: Value,
    /// Whether the offline fake binary version is expected to match `qualified_versions`.
    pub fake_binary_qualified: bool,
}

/// Extension trait implemented by Tier-1 drivers that support the `EPIC-034`
/// session constraint and effective settings contract.
pub trait ConstraintConformanceFactory: ConformanceDriverFactory {
    fn constraint_prompts(&self) -> ConstraintConformancePrompts;

    fn constraint_expectations(&self) -> ConstraintConformanceExpectations;

    /// Returns a driver configured to simulate the requested provider fault mode,
    /// or `None` if the fault mode does not apply to this driver's offline fake.
    fn driver_with_constraint_fault(
        &self,
        fault: ConstraintFaultMode,
    ) -> Option<Box<dyn AgentDriver>>;

    /// Builds a caller-declared stdio MCP server entry for conformance scenario 16.
    fn caller_mcp_server(&self, name: &str) -> McpServerInjection {
        let mut env = BTreeMap::new();
        env.insert(
            CONFORMANCE_MCP_SECRET_KEY.to_owned(),
            CONFORMANCE_MCP_SECRET_VAL.to_owned(),
        );
        McpServerInjection {
            name: name.to_owned(),
            command: self.fake_binary(),
            args: vec!["--mcp-stub".to_owned()],
            env,
        }
    }
}

fn fail(scenario: &'static str, msg: impl Into<String>) -> ConformanceFailure {
    ConformanceFailure::new(scenario, msg)
}

fn ensure(
    scenario: &'static str,
    condition: bool,
    msg: impl FnOnce() -> String,
) -> Result<(), ConformanceFailure> {
    if condition {
        Ok(())
    } else {
        Err(fail(scenario, msg()))
    }
}

async fn timed_op<T, F: Future<Output = T>>(
    scenario: &'static str,
    label: &str,
    fut: F,
) -> Result<T, ConformanceFailure> {
    tokio::time::timeout(OP_TIMEOUT, fut)
        .await
        .map_err(|_| fail(scenario, format!("{label} timed out after {OP_TIMEOUT:?}")))
}

async fn drain_turn(
    scenario: &'static str,
    rx: &mut EventReceiver,
) -> Result<Vec<NormalizedEvent>, ConformanceFailure> {
    let mut events = Vec::new();
    let deadline = tokio::time::Instant::now() + DRAIN_TIMEOUT;
    loop {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(fail(
                scenario,
                format!("timed out waiting for TurnCompleted; events={events:?}"),
            ));
        }
        let ev = tokio::time::timeout(deadline - now, rx.recv())
            .await
            .map_err(|_| fail(scenario, "timed out receiving event"))?
            .ok_or_else(|| fail(scenario, "event channel closed before TurnCompleted"))?;
        let done = matches!(
            ev,
            NormalizedEvent::TurnCompleted { .. } | NormalizedEvent::SessionClosed { .. }
        );
        events.push(ev);
        if done {
            break;
        }
    }
    Ok(events)
}

/// Scenario 11: Effective settings baseline, binary identity, and probe/no-probe version parity.
pub async fn scenario_11_effective_settings_baseline_and_binary_identity(
    factory: &dyn ConstraintConformanceFactory,
) -> Result<(), ConformanceFailure> {
    const NAME: &str = "11_effective_settings_baseline_and_binary_identity";
    let ws = TempDirGuard::new("c11")?;
    let c_exp = factory.constraint_expectations();

    // Start WITHOUT calling probe() first to verify fallback version / qualified parity.
    let driver_no_probe = factory.driver();
    let spec = factory.session_spec(
        ws.path().to_path_buf(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoApproveScoped,
    );
    let s1 = timed_op(
        NAME,
        "start_session(no_probe)",
        driver_no_probe.start_session(spec.clone()),
    )
    .await?
    .map_err(|e| fail(NAME, format!("start_session without probe failed: {e}")))?;
    let eff1 = s1.effective_settings();
    let _ = timed_op(NAME, "close(s1)", s1.close()).await?;

    // Now probe() first, then start_session().
    let driver_with_probe = factory.driver();
    let caps = timed_op(NAME, "probe", driver_with_probe.probe())
        .await?
        .map_err(|e| fail(NAME, format!("probe failed: {e}")))?;
    let s2 = timed_op(
        NAME,
        "start_session(with_probe)",
        driver_with_probe.start_session(spec),
    )
    .await?
    .map_err(|e| fail(NAME, format!("start_session after probe failed: {e}")))?;
    let eff2 = s2.effective_settings();
    let _ = timed_op(NAME, "close(s2)", s2.close()).await?;

    ensure(NAME, eff2.auth_mode.value == AuthMode::Subscription, || {
        format!("expected subscription auth_mode, got {:?}", eff2.auth_mode)
    })?;
    ensure(
        NAME,
        eff2.auth_mode.evidence == SettingEvidence::ProviderReported,
        || {
            format!(
                "expected provider_reported auth_mode, got {:?}",
                eff2.auth_mode
            )
        },
    )?;
    ensure(
        NAME,
        eff2.working_directory.value.as_deref() == Some(&*ws.path().to_string_lossy()),
        || format!("unexpected working_directory: {:?}", eff2.working_directory),
    )?;
    ensure(
        NAME,
        eff2.approval_behavior
            .value
            .as_ref()
            .and_then(|a| a.mcp_allow_enforcer)
            == Some(c_exp.mcp_allow_enforcer),
        || {
            format!(
                "expected mcp_allow_enforcer {:?}, got {:?}",
                c_exp.mcp_allow_enforcer, eff2.approval_behavior
            )
        },
    )?;
    ensure(
        NAME,
        eff2.output_schema
            .value
            .as_ref()
            .is_some_and(|o| !o.configured && !o.native_enforcement),
        || {
            format!(
                "expected unconfigured output_schema, got {:?}",
                eff2.output_schema
            )
        },
    )?;

    let bin1 = eff1
        .driver_binary
        .value
        .as_ref()
        .ok_or_else(|| fail(NAME, "driver_binary missing without prior probe"))?;
    let bin2 = eff2
        .driver_binary
        .value
        .as_ref()
        .ok_or_else(|| fail(NAME, "driver_binary missing after probe"))?;
    ensure(NAME, bin1.version.is_some(), || {
        "driver_binary.version must be populated even without prior probe()".to_owned()
    })?;
    ensure(NAME, bin2.version.is_some(), || {
        "driver_binary.version must be populated after probe()".to_owned()
    })?;
    ensure(NAME, bin1.version == bin2.version, || {
        format!(
            "driver_binary.version diverged without vs with probe(): {:?} vs {:?}",
            bin1.version, bin2.version
        )
    })?;
    ensure(NAME, bin1.qualified == bin2.qualified, || {
        format!(
            "driver_binary.qualified diverged without vs with probe(): {:?} vs {:?}",
            bin1, bin2
        )
    })?;
    ensure(NAME, bin2.qualified == c_exp.fake_binary_qualified, || {
        format!(
            "driver_binary.qualified={}, expected {} (qualified_versions={:?})",
            bin2.qualified, c_exp.fake_binary_qualified, caps.qualified_versions
        )
    })?;
    let bin_path = PathBuf::from(
        bin2.path
            .as_deref()
            .ok_or_else(|| fail(NAME, "driver_binary.path missing"))?,
    );
    if bin_path.is_file() {
        let expected_hash =
            sha256_file(&bin_path).map_err(|e| fail(NAME, format!("sha256_file failed: {e}")))?;
        ensure(
            NAME,
            bin2.sha256.as_deref() == Some(expected_hash.as_str()),
            || {
                format!(
                    "driver_binary.sha256 mismatch: got {:?}, expected {}",
                    bin2.sha256, expected_hash
                )
            },
        )?;
    }
    Ok(())
}

/// Scenario 12: Subscription-only authentication rejects `usage_billed` pre-creation.
pub async fn scenario_12_auth_mode_subscription_enforcement(
    factory: &dyn ConstraintConformanceFactory,
) -> Result<(), ConformanceFailure> {
    const NAME: &str = "12_auth_mode_subscription_enforcement";
    let Some(fault_driver) =
        factory.driver_with_constraint_fault(ConstraintFaultMode::UsageBilledAuth)
    else {
        return Ok(());
    };
    let ws = TempDirGuard::new("c12")?;
    let spec = factory.session_spec(
        ws.path().to_path_buf(),
        AccessMode::ReadOnly,
        ApprovalPolicy::AutoDeny,
    );
    let err = timed_op(
        NAME,
        "start_session(usage_billed)",
        fault_driver.start_session(spec),
    )
    .await?
    .err()
    .ok_or_else(|| {
        fail(
            NAME,
            "usage_billed auth must fail session creation pre-turn",
        )
    })?;
    ensure(
        NAME,
        matches!(
            err,
            DriverError::Classified {
                kind: DriverErrorKind::Auth,
                ..
            }
        ),
        || format!("expected DriverError::Classified(Auth) for usage_billed, got {err:?}"),
    )?;
    Ok(())
}

/// Scenario 13: Write scope, network access, ephemeral history, and `required: true` vs `false`.
pub async fn scenario_13_write_scope_network_and_ephemeral_constraints(
    factory: &dyn ConstraintConformanceFactory,
) -> Result<(), ConformanceFailure> {
    const NAME: &str = "13_write_scope_network_and_ephemeral_constraints";
    let ws = TempDirGuard::new("c13")?;
    let c_exp = factory.constraint_expectations();
    let driver = factory.driver();

    // 13a. Enforced or truthfully unverified write_scope + network_access + ephemeral.
    let mut spec = factory.session_spec(
        ws.path().to_path_buf(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoApproveScoped,
    );
    spec.constraints.write_scope = Some(Constraint {
        value: WriteScope::WorkspaceOnly,
        required: c_exp.supports_write_scope_workspace_only,
    });
    spec.constraints.network_access = Some(Constraint {
        value: false,
        required: c_exp.supports_network_access_disable,
    });
    spec.constraints.non_persistent_history = Some(Constraint {
        value: true,
        required: c_exp.supports_ephemeral,
    });
    let session = timed_op(
        NAME,
        "start_session(constrained)",
        driver.start_session(spec),
    )
    .await?
    .map_err(|e| fail(NAME, format!("constrained start_session failed: {e}")))?;
    let eff = session.effective_settings();
    let scaps = session.session_capabilities();
    let _ = timed_op(NAME, "close(constrained)", session.close()).await?;

    if c_exp.supports_write_scope_workspace_only {
        ensure(
            NAME,
            eff.write_scope.value == Some(WriteScope::WorkspaceOnly)
                && eff.write_scope.evidence != SettingEvidence::Unverified,
            || {
                format!(
                    "expected enforced write_scope=workspace_only, got {:?}",
                    eff.write_scope
                )
            },
        )?;
    } else {
        ensure(
            NAME,
            eff.write_scope.evidence == SettingEvidence::Unverified,
            || {
                format!(
                    "expected unverified write_scope when unsupported, got {:?}",
                    eff.write_scope
                )
            },
        )?;
        let mut req_ws = factory.session_spec(
            ws.path().to_path_buf(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::AutoApproveScoped,
        );
        req_ws.constraints.write_scope = Some(Constraint::required(WriteScope::WorkspaceOnly));
        let err = timed_op(
            NAME,
            "start_session(req_ws_unsupported)",
            driver.start_session(req_ws),
        )
        .await?
        .err()
        .ok_or_else(|| fail(NAME, "unenforced required write_scope must fail"))?;
        ensure(NAME, matches!(err, DriverError::Unsupported(_)), || {
            format!("expected Unsupported for unenforced write_scope, got {err:?}")
        })?;
    }

    if c_exp.supports_network_access_disable {
        ensure(
            NAME,
            eff.network_access.value == Some(false)
                && eff.network_access.evidence != SettingEvidence::Unverified,
            || {
                format!(
                    "expected enforced network_access=false, got {:?}",
                    eff.network_access
                )
            },
        )?;
    } else {
        ensure(
            NAME,
            eff.network_access.evidence == SettingEvidence::Unverified,
            || {
                format!(
                    "expected unverified network_access when unsupported, got {:?}",
                    eff.network_access
                )
            },
        )?;
        let mut req_net = factory.session_spec(
            ws.path().to_path_buf(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::AutoApproveScoped,
        );
        req_net.constraints.network_access = Some(Constraint::required(false));
        let err = timed_op(
            NAME,
            "start_session(req_net_unsupported)",
            driver.start_session(req_net),
        )
        .await?
        .err()
        .ok_or_else(|| fail(NAME, "unenforced required network_access must fail"))?;
        ensure(NAME, matches!(err, DriverError::Unsupported(_)), || {
            format!("expected Unsupported for unenforced network_access, got {err:?}")
        })?;
    }

    if c_exp.supports_ephemeral {
        ensure(
            NAME,
            eff.non_persistent_history.value == Some(true)
                && eff.non_persistent_history.evidence != SettingEvidence::Unverified,
            || {
                format!(
                    "expected enforced non_persistent_history=true, got {:?}",
                    eff.non_persistent_history
                )
            },
        )?;
        ensure(NAME, scaps.resume == Some(false), || {
            format!("ephemeral session must report resume=Some(false), got {scaps:?}")
        })?;
    } else {
        ensure(
            NAME,
            eff.non_persistent_history.evidence == SettingEvidence::Unverified,
            || {
                format!(
                    "expected unverified non_persistent_history when unsupported, got {:?}",
                    eff.non_persistent_history
                )
            },
        )?;
        let mut req_eph = factory.session_spec(
            ws.path().to_path_buf(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::AutoApproveScoped,
        );
        req_eph.constraints.non_persistent_history = Some(Constraint::required(true));
        let err = timed_op(
            NAME,
            "start_session(req_eph_unsupported)",
            driver.start_session(req_eph),
        )
        .await?
        .err()
        .ok_or_else(|| {
            fail(
                NAME,
                "unsupported required non_persistent_history must fail",
            )
        })?;
        ensure(NAME, matches!(err, DriverError::Unsupported(_)), || {
            format!("expected Unsupported for unsupported non_persistent_history, got {err:?}")
        })?;
    }

    // 13b. Unenforced sandbox fault: required: true -> Unsupported, required: false -> Unverified.
    if let Some(fault_driver) =
        factory.driver_with_constraint_fault(ConstraintFaultMode::UnenforcedSandbox)
    {
        let mut req_spec = factory.session_spec(
            ws.path().to_path_buf(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::AutoApproveScoped,
        );
        req_spec.constraints.write_scope = Some(Constraint::required(WriteScope::WorkspaceOnly));
        let err = timed_op(
            NAME,
            "start_session(req_fail)",
            fault_driver.start_session(req_spec),
        )
        .await?
        .err()
        .ok_or_else(|| fail(NAME, "unenforced required write_scope must fail"))?;
        ensure(NAME, matches!(err, DriverError::Unsupported(_)), || {
            format!(
                "expected DriverError::Unsupported for unenforced required constraint, got {err:?}"
            )
        })?;

        let mut opt_spec = factory.session_spec(
            ws.path().to_path_buf(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::AutoApproveScoped,
        );
        opt_spec.constraints.write_scope = Some(Constraint::optional(WriteScope::WorkspaceOnly));
        let opt_s = timed_op(
            NAME,
            "start_session(opt_ok)",
            fault_driver.start_session(opt_spec),
        )
        .await?
        .map_err(|e| {
            fail(
                NAME,
                format!("optional unenforced write_scope must succeed: {e}"),
            )
        })?;
        let opt_eff = opt_s.effective_settings();
        let _ = timed_op(NAME, "close(opt)", opt_s.close()).await?;
        ensure(
            NAME,
            opt_eff.write_scope.evidence == SettingEvidence::Unverified,
            || {
                format!(
                    "optional unenforced write_scope must report unverified, got {:?}",
                    opt_eff.write_scope
                )
            },
        )?;
    }
    Ok(())
}

/// Scenario 14: Tool surface, two-group config isolation, internal mailbox exclusion,
/// and three-way `web_search` decoupling.
pub async fn scenario_14_tool_surface_config_isolation_and_web_search_decoupling(
    factory: &dyn ConstraintConformanceFactory,
) -> Result<(), ConformanceFailure> {
    const NAME: &str = "14_tool_surface_config_isolation_and_web_search_decoupling";
    let ws = TempDirGuard::new("c14")?;
    let c_exp = factory.constraint_expectations();
    let driver = factory.driver();

    // 14a. Restricted tool_surface + config_isolation + internal mailbox server exclusion.
    let mut spec = factory.session_spec(
        ws.path().to_path_buf(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoApproveScoped,
    );
    spec.mcp_servers
        .push(factory.caller_mcp_server(INTERNAL_MAILBOX_MCP_SERVER));
    if c_exp.supports_write_scope_workspace_only {
        spec.constraints.write_scope = Some(Constraint::required(WriteScope::WorkspaceOnly));
    }
    if c_exp.supports_network_access_disable {
        spec.constraints.network_access = Some(Constraint::required(false));
    }
    spec.constraints.tool_surface = Some(Constraint {
        value: ToolSurfaceConstraint {
            native_tools: NativeToolGroup::WorkspaceFiles,
            allowed_mcp_servers: Vec::new(),
        },
        required: c_exp.supports_workspace_files_surface,
    });
    if c_exp.supports_config_isolation_g1 {
        spec.constraints.config_isolation = Some(Constraint::required(true));
    }
    if c_exp.supports_web_search_disable {
        spec.constraints.web_search = Some(Constraint::required(false));
    }
    let session = timed_op(NAME, "start_session(surface)", driver.start_session(spec))
        .await?
        .map_err(|e| fail(NAME, format!("restricted surface start failed: {e}")))?;
    let eff = session.effective_settings();
    let _ = timed_op(NAME, "close(surface)", session.close()).await?;

    if c_exp.supports_workspace_files_surface {
        ensure(
            NAME,
            eff.tool_surface.evidence != SettingEvidence::Unverified,
            || format!("expected enforced tool_surface, got {:?}", eff.tool_surface),
        )?;
        let ts = eff
            .tool_surface
            .value
            .as_ref()
            .ok_or_else(|| fail(NAME, "tool_surface value missing"))?;
        ensure(
            NAME,
            ts.form == ToolSurfaceForm::Contained
                && !ts
                    .allowed_mcp_servers
                    .iter()
                    .any(|s| s == INTERNAL_MAILBOX_MCP_SERVER),
            || {
                format!(
                    "expected contained tool_surface excluding internal mailbox server, got {ts:?}"
                )
            },
        )?;
    } else {
        ensure(
            NAME,
            eff.tool_surface.evidence == SettingEvidence::Unverified,
            || {
                format!(
                    "expected unverified tool_surface when unsupported, got {:?}",
                    eff.tool_surface
                )
            },
        )?;
        let mut req_ts = factory.session_spec(
            ws.path().to_path_buf(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::AutoApproveScoped,
        );
        req_ts.constraints.tool_surface = Some(Constraint::required(ToolSurfaceConstraint {
            native_tools: NativeToolGroup::WorkspaceFiles,
            allowed_mcp_servers: Vec::new(),
        }));
        let err = timed_op(
            NAME,
            "start_session(req_ts_unsupported)",
            driver.start_session(req_ts),
        )
        .await?
        .err()
        .ok_or_else(|| fail(NAME, "unenforced required tool_surface must fail"))?;
        ensure(NAME, matches!(err, DriverError::Unsupported(_)), || {
            format!("expected Unsupported for unenforced tool_surface, got {err:?}")
        })?;
    }
    if c_exp.supports_config_isolation_g1 {
        ensure(
            NAME,
            eff.config_isolation.group_1.evidence != SettingEvidence::Unverified
                && eff
                    .config_isolation
                    .group_1
                    .value
                    .as_ref()
                    .is_some_and(|g1| {
                        g1.isolated && g1.hooks_removed && g1.user_mcp_servers_removed
                    }),
            || {
                format!(
                    "expected enforced config_isolation group_1, got {:?}",
                    eff.config_isolation
                )
            },
        )?;
    } else {
        let mut opt_iso = factory.session_spec(
            ws.path().to_path_buf(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::AutoApproveScoped,
        );
        opt_iso.constraints.config_isolation = Some(Constraint::optional(true));
        let s_opt_iso = timed_op(
            NAME,
            "start_session(opt_config_iso)",
            driver.start_session(opt_iso),
        )
        .await?
        .map_err(|e| fail(NAME, format!("optional config_isolation failed: {e}")))?;
        let eff_opt_iso = s_opt_iso.effective_settings();
        let _ = timed_op(NAME, "close(opt_config_iso)", s_opt_iso.close()).await?;
        ensure(
            NAME,
            eff_opt_iso.config_isolation.group_1.evidence == SettingEvidence::Unverified,
            || {
                format!(
                    "expected unverified config_isolation group_1 when unsupported, got {:?}",
                    eff_opt_iso.config_isolation
                )
            },
        )?;

        let mut req_iso = factory.session_spec(
            ws.path().to_path_buf(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::AutoApproveScoped,
        );
        req_iso.constraints.config_isolation = Some(Constraint::required(true));
        let err = timed_op(
            NAME,
            "start_session(req_iso_unsupported)",
            driver.start_session(req_iso),
        )
        .await?
        .err()
        .ok_or_else(|| fail(NAME, "unenforced required config_isolation must fail"))?;
        ensure(NAME, matches!(err, DriverError::Unsupported(_)), || {
            format!("expected Unsupported for unenforced config_isolation, got {err:?}")
        })?;
    }
    if c_exp.supports_web_search_disable {
        ensure(
            NAME,
            eff.web_search.value == Some(false)
                && eff.web_search.evidence != SettingEvidence::Unverified,
            || {
                format!(
                    "expected enforced web_search=false, got {:?}",
                    eff.web_search
                )
            },
        )?;
    }

    // 14b. Three-way web_search decoupling when provider leaves web_search unremovable.
    if let Some(fault_driver) =
        factory.driver_with_constraint_fault(ConstraintFaultMode::UnremovableWebSearch)
    {
        let mut req_ws = factory.session_spec(
            ws.path().to_path_buf(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::AutoApproveScoped,
        );
        req_ws.constraints.web_search = Some(Constraint::required(false));
        let err = timed_op(
            NAME,
            "start_session(unremovable_ws_req)",
            fault_driver.start_session(req_ws),
        )
        .await?
        .err()
        .ok_or_else(|| fail(NAME, "unremovable web_search with required: true must fail"))?;
        ensure(NAME, matches!(err, DriverError::Unsupported(_)), || {
            format!(
                "expected DriverError::Unsupported for unremovable required web_search, got {err:?}"
            )
        })?;

        let mut opt_ws = factory.session_spec(
            ws.path().to_path_buf(),
            AccessMode::WorkspaceWrite,
            ApprovalPolicy::AutoApproveScoped,
        );
        if c_exp.supports_write_scope_workspace_only {
            opt_ws.constraints.write_scope = Some(Constraint::required(WriteScope::WorkspaceOnly));
        }
        if c_exp.supports_network_access_disable {
            opt_ws.constraints.network_access = Some(Constraint::required(false));
        }
        if c_exp.supports_workspace_files_surface {
            opt_ws.constraints.tool_surface = Some(Constraint::required(ToolSurfaceConstraint {
                native_tools: NativeToolGroup::WorkspaceFiles,
                allowed_mcp_servers: Vec::new(),
            }));
        }
        if c_exp.supports_config_isolation_g1 {
            opt_ws.constraints.config_isolation = Some(Constraint::required(true));
        }
        opt_ws.constraints.web_search = Some(Constraint::optional(false));
        let dec = timed_op(
            NAME,
            "start_session(unremovable_ws_opt)",
            fault_driver.start_session(opt_ws),
        )
        .await?
        .map_err(|e| {
            fail(
                NAME,
                format!("optional unremovable web_search must succeed: {e}"),
            )
        })?;
        let dec_eff = dec.effective_settings();
        let _ = timed_op(NAME, "close(decoupled)", dec.close()).await?;
        ensure(
            NAME,
            dec_eff.web_search.evidence == SettingEvidence::Unverified
                && dec_eff.web_search.value == Some(true),
            || {
                format!(
                    "expected unverified web_search=true on unremovable provider, got {:?}",
                    dec_eff.web_search
                )
            },
        )?;
        if c_exp.supports_network_access_disable {
            ensure(
                NAME,
                dec_eff.network_access.evidence != SettingEvidence::Unverified,
                || {
                    format!(
                        "unremovable optional web_search must not downgrade network_access: {:?}",
                        dec_eff.network_access
                    )
                },
            )?;
        }
        if c_exp.supports_workspace_files_surface {
            ensure(
                NAME,
                dec_eff.tool_surface.evidence != SettingEvidence::Unverified,
                || {
                    format!(
                        "unremovable optional web_search must not downgrade tool_surface: {:?}",
                        dec_eff.tool_surface
                    )
                },
            )?;
        }
        if c_exp.supports_config_isolation_g1 {
            ensure(
                NAME,
                dec_eff.config_isolation.group_1.evidence != SettingEvidence::Unverified,
                || {
                    format!(
                        "unremovable optional web_search must not downgrade config_isolation: {:?}",
                        dec_eff.config_isolation
                    )
                },
            )?;
        }
    }
    Ok(())
}

/// Scenario 15: `read_roots` capability declaration and `required: true` vs `false` enforcement.
pub async fn scenario_15_read_roots_capability_and_enforcement(
    factory: &dyn ConstraintConformanceFactory,
) -> Result<(), ConformanceFailure> {
    const NAME: &str = "15_read_roots_capability_and_enforcement";
    let ws = TempDirGuard::new("c15-ws")?;
    let ro = TempDirGuard::new("c15-ro")?;
    let driver = factory.driver();
    let exp = factory.expectations();

    // 15a. Omitted/empty read_roots -> dolgorae_enforced([]).
    let base = factory.session_spec(
        ws.path().to_path_buf(),
        AccessMode::ReadOnly,
        ApprovalPolicy::AutoDeny,
    );
    let s0 = timed_op(
        NAME,
        "start_session(empty_roots)",
        driver.start_session(base),
    )
    .await?
    .map_err(|e| fail(NAME, format!("empty read_roots start failed: {e}")))?;
    let eff0 = s0.effective_settings();
    let _ = timed_op(NAME, "close(empty_roots)", s0.close()).await?;
    ensure(
        NAME,
        eff0.read_roots.value == Some(Vec::new())
            && eff0.read_roots.evidence == SettingEvidence::DolgoraeEnforced,
        || {
            format!(
                "expected dolgorae_enforced([]) for omitted read_roots, got {:?}",
                eff0.read_roots
            )
        },
    )?;

    let root_list = vec![ro.path().to_string_lossy().into_owned()];
    let mut req_spec = factory.session_spec(
        ws.path().to_path_buf(),
        AccessMode::ReadOnly,
        ApprovalPolicy::AutoDeny,
    );
    req_spec.constraints.read_roots = Some(Constraint::required(root_list.clone()));

    if exp.features.read_roots == Some(false) {
        let err = timed_op(
            NAME,
            "start_session(req_roots)",
            driver.start_session(req_spec),
        )
        .await?
        .err()
        .ok_or_else(|| fail(NAME, "unsupported read_roots with required: true must fail"))?;
        ensure(NAME, matches!(err, DriverError::Unsupported(_)), || {
            format!("expected DriverError::Unsupported for unsupported read_roots, got {err:?}")
        })?;

        let mut opt_spec = factory.session_spec(
            ws.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        );
        opt_spec.constraints.read_roots = Some(Constraint::optional(root_list));
        let s_opt = timed_op(
            NAME,
            "start_session(opt_roots)",
            driver.start_session(opt_spec),
        )
        .await?
        .map_err(|e| {
            fail(
                NAME,
                format!("optional unsupported read_roots must succeed: {e}"),
            )
        })?;
        let eff_opt = s_opt.effective_settings();
        let _ = timed_op(NAME, "close(opt_roots)", s_opt.close()).await?;
        ensure(
            NAME,
            eff_opt.read_roots.evidence == SettingEvidence::Unverified
                && eff_opt.read_scope.evidence == SettingEvidence::Unverified,
            || {
                format!(
                    "expected unverified read_roots and read_scope, got {:?} / {:?}",
                    eff_opt.read_roots, eff_opt.read_scope
                )
            },
        )?;
    } else if exp.features.read_roots == Some(true) {
        let s_req = timed_op(
            NAME,
            "start_session(req_roots)",
            driver.start_session(req_spec),
        )
        .await?
        .map_err(|e| fail(NAME, format!("supported required read_roots failed: {e}")))?;
        let eff_req = s_req.effective_settings();
        let _ = timed_op(NAME, "close(req_roots)", s_req.close()).await?;
        ensure(
            NAME,
            eff_req.read_roots.evidence != SettingEvidence::Unverified
                && eff_req.read_roots.value.as_ref() == Some(&root_list),
            || format!("expected enforced read_roots, got {:?}", eff_req.read_roots),
        )?;
    }
    Ok(())
}

/// Scenario 16: Caller-supplied MCP attachment, silent `allow` rule, attach failure,
/// and MCP `env` secret redaction.
pub async fn scenario_16_caller_mcp_attachment_allow_rule_and_secret_redaction(
    factory: &dyn ConstraintConformanceFactory,
) -> Result<(), ConformanceFailure> {
    const NAME: &str = "16_caller_mcp_attachment_allow_rule_and_secret_redaction";
    let ws = TempDirGuard::new("c16")?;
    let c_exp = factory.constraint_expectations();
    let c_prompts = factory.constraint_prompts();
    let driver = factory.driver();

    // 16a. Attach caller_mcp + internal mailbox under AutoDeny & restricted surface.
    let mut spec = factory.session_spec(
        ws.path().to_path_buf(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoDeny,
    );
    spec.mcp_servers = vec![
        factory.caller_mcp_server("caller_mcp"),
        factory.caller_mcp_server(INTERNAL_MAILBOX_MCP_SERVER),
    ];
    if c_exp.supports_write_scope_workspace_only {
        spec.constraints.write_scope = Some(Constraint::required(WriteScope::WorkspaceOnly));
    }
    if c_exp.supports_network_access_disable {
        spec.constraints.network_access = Some(Constraint::required(false));
    }
    if c_exp.supports_workspace_files_surface {
        spec.constraints.tool_surface = Some(Constraint::required(ToolSurfaceConstraint {
            native_tools: NativeToolGroup::WorkspaceFiles,
            allowed_mcp_servers: vec!["caller_mcp".to_owned()],
        }));
    }

    let mut session = timed_op(
        NAME,
        "start_session(caller_mcp)",
        driver.start_session(spec),
    )
    .await?
    .map_err(|e| fail(NAME, format!("caller MCP session start failed: {e}")))?;
    let eff = session.effective_settings();

    // Secret redaction check on EffectiveSettings JSON & Debug.
    let eff_json = serde_json::to_string(&eff)
        .map_err(|e| fail(NAME, format!("serialize EffectiveSettings failed: {e}")))?;
    ensure(
        NAME,
        !eff_json.contains(CONFORMANCE_MCP_SECRET_VAL)
            && !format!("{eff:?}").contains(CONFORMANCE_MCP_SECRET_VAL),
        || "caller MCP env secret leaked into EffectiveSettings".to_owned(),
    )?;

    // Attached MCP metadata & non-downgrade check.
    let mcps = eff
        .mcp_servers
        .value
        .as_ref()
        .ok_or_else(|| fail(NAME, "effective_settings.mcp_servers value missing"))?;
    ensure(
        NAME,
        mcps.len() == 1
            && mcps[0].name == "caller_mcp"
            && mcps[0].attached
            && mcps[0].tool_count == c_exp.expected_caller_mcp_tool_count
            && mcps[0].runs_outside_provider_sandbox,
        || format!("unexpected attached mcp_servers report: {mcps:?}"),
    )?;
    if driver.supports_caller_mcp_attach_verification() {
        ensure(
            NAME,
            eff.mcp_servers.evidence != SettingEvidence::Unverified,
            || {
                "driver advertising caller MCP attach verification must not report Unverified"
                    .to_owned()
            },
        )?;
    }
    if c_exp.supports_write_scope_workspace_only {
        ensure(
            NAME,
            eff.write_scope.evidence != SettingEvidence::Unverified,
            || "attaching caller MCP server must not downgrade write_scope".to_owned(),
        )?;
    }
    if c_exp.supports_network_access_disable {
        ensure(
            NAME,
            eff.network_access.evidence != SettingEvidence::Unverified,
            || "attaching caller MCP server must not downgrade network_access".to_owned(),
        )?;
    }
    if c_exp.supports_workspace_files_surface {
        ensure(
            NAME,
            eff.tool_surface.evidence != SettingEvidence::Unverified,
            || {
                format!(
                    "attaching declared caller MCP must not downgrade tool_surface: {:?}",
                    eff.tool_surface
                )
            },
        )?;
    }

    // Run mcp_allow_mix under AutoDeny: caller_mcp and "dolgorae" execute silently,
    // while undeclared "ambient_mcp" is denied and emits InteractionResolved.
    let mut rx = session
        .take_events()
        .ok_or_else(|| fail(NAME, "take_events returned None"))?;
    timed_op(
        NAME,
        "send_turn(mcp_allow_mix)",
        session.send_turn(TurnInput {
            text: c_prompts.mcp_allow_mix,
            effort: None,
            attachments: Vec::new(),
            output_schema_override: None,
        }),
    )
    .await?
    .map_err(|e| fail(NAME, format!("send_turn(mcp_allow_mix) failed: {e}")))?;
    let mix_events = drain_turn(NAME, &mut rx).await?;

    for ev in &mix_events {
        ensure(
            NAME,
            !format!("{ev:?}").contains(CONFORMANCE_MCP_SECRET_VAL),
            || format!("caller MCP env secret leaked into event: {ev:?}"),
        )?;
    }
    let resolved_count = mix_events
        .iter()
        .filter(|e| {
            matches!(
                e,
                NormalizedEvent::InteractionResolved {
                    decision_id: Some(d),
                    ..
                } if d == "deny_once"
            )
        })
        .count();
    let allowed_server_prompted = mix_events.iter().any(|e| {
        matches!(
            e,
            NormalizedEvent::InteractionRequested { request }
                if matches!(
                    &request.kind,
                    InteractionKind::McpElicitation { server_name, .. }
                        if server_name == "caller_mcp" || server_name == INTERNAL_MAILBOX_MCP_SERVER
                )
        )
    });
    ensure(
        NAME,
        !allowed_server_prompted && resolved_count == 1,
        || {
            format!(
                "expected silent allow for caller_mcp/internal mailbox and 1 auto-denied InteractionResolved (ambient_mcp only), got allowed_server_prompted={allowed_server_prompted} resolved={resolved_count}; events={mix_events:?}"
            )
        },
    )?;

    // Run mcp_allow_form_and_url under AutoDeny: approval-only caller_mcp is silent,
    // while form-input and URL elicitations are NOT bypassed (2 denials).
    timed_op(
        NAME,
        "send_turn(mcp_allow_form_and_url)",
        session.send_turn(TurnInput {
            text: c_prompts.mcp_allow_form_and_url,
            effort: None,
            attachments: Vec::new(),
            output_schema_override: None,
        }),
    )
    .await?
    .map_err(|e| {
        fail(
            NAME,
            format!("send_turn(mcp_allow_form_and_url) failed: {e}"),
        )
    })?;
    let form_events = drain_turn(NAME, &mut rx).await?;
    let form_resolved = form_events
        .iter()
        .filter(|e| {
            matches!(
                e,
                NormalizedEvent::InteractionResolved {
                    decision_id: Some(d),
                    ..
                } if d == "deny_once"
            )
        })
        .count();
    ensure(NAME, form_resolved == 2, || {
        format!(
            "expected form and URL elicitations to be denied (2), got {form_resolved}; events={form_events:?}"
        )
    })?;
    let _ = timed_op(NAME, "close(caller_mcp)", session.close()).await?;

    // 16b. Failed MCP attach fails session creation pre-turn with DriverError::Unsupported.
    if let Some(fault_driver) =
        factory.driver_with_constraint_fault(ConstraintFaultMode::McpAttachFailure)
    {
        let mut fail_spec = factory.session_spec(
            ws.path().to_path_buf(),
            AccessMode::ReadOnly,
            ApprovalPolicy::AutoDeny,
        );
        fail_spec.mcp_servers = vec![factory.caller_mcp_server("caller_mcp")];
        let err = timed_op(
            NAME,
            "start_session(attach_fail)",
            fault_driver.start_session(fail_spec),
        )
        .await?
        .err()
        .ok_or_else(|| fail(NAME, "failed MCP attach must reject session creation"))?;
        ensure(NAME, matches!(err, DriverError::Unsupported(_)), || {
            format!("expected DriverError::Unsupported on MCP attach failure, got {err:?}")
        })?;
    }
    Ok(())
}

/// Scenario 17: Extended `ToolActivity` record (`paths_read`, `paths_written`, `mcp_server`,
/// `query`, deduplicated `urls`, `outcome`, and `denied` with `declined` precedence).
pub async fn scenario_17_extended_tool_activity_record(
    factory: &dyn ConstraintConformanceFactory,
) -> Result<(), ConformanceFailure> {
    const NAME: &str = "17_extended_tool_activity_record";
    let ws = TempDirGuard::new("c17")?;
    let c_exp = factory.constraint_expectations();
    let c_prompts = factory.constraint_prompts();
    let driver = factory.driver();

    let spec = factory.session_spec(
        ws.path().to_path_buf(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoApproveScoped,
    );
    let mut session = timed_op(NAME, "start_session(ta)", driver.start_session(spec))
        .await?
        .map_err(|e| fail(NAME, format!("start_session failed: {e}")))?;
    let mut rx = session
        .take_events()
        .ok_or_else(|| fail(NAME, "take_events returned None"))?;
    timed_op(
        NAME,
        "send_turn(extended_tool_activity)",
        session.send_turn(TurnInput {
            text: c_prompts.extended_tool_activity,
            effort: None,
            attachments: Vec::new(),
            output_schema_override: None,
        }),
    )
    .await?
    .map_err(|e| fail(NAME, format!("send_turn failed: {e}")))?;
    let events = drain_turn(NAME, &mut rx).await?;
    let _ = timed_op(NAME, "close(ta)", session.close()).await?;

    let mut saw_read = false;
    let mut saw_written = false;
    let mut saw_mcp = false;
    let mut saw_web = false;
    let mut saw_denied = false;
    let mut saw_failed_without_denied = false;

    for ev in &events {
        if let NormalizedEvent::ToolActivity {
            status,
            mcp_server,
            paths_read,
            paths_written,
            query,
            urls,
            outcome,
            denied,
            ..
        } = ev
        {
            if !paths_read.is_empty() && *status == ToolActivityStatus::Completed {
                saw_read = true;
            }
            if !paths_written.is_empty() && *status == ToolActivityStatus::Completed {
                saw_written = true;
            }
            if mcp_server.is_some() && *outcome == Some(ToolActivityOutcome::Completed) {
                saw_mcp = true;
            }
            if query.is_some() && (!c_exp.supports_web_search_urls || !urls.is_empty()) {
                // URLs must be deduplicated when present.
                let unique: std::collections::BTreeSet<&str> =
                    urls.iter().map(String::as_str).collect();
                ensure(NAME, unique.len() == urls.len(), || {
                    format!("web search urls must be deduplicated, got {urls:?}")
                })?;
                saw_web = true;
            }
            if *outcome == Some(ToolActivityOutcome::Denied) && denied.is_some() {
                saw_denied = true;
            }
            if *status == ToolActivityStatus::Failed
                && *outcome == Some(ToolActivityOutcome::Failed)
                && denied.is_none()
            {
                saw_failed_without_denied = true;
            }
        }
    }

    ensure(NAME, saw_read, || {
        "missing completed ToolActivity with paths_read".to_owned()
    })?;
    ensure(NAME, saw_written, || {
        "missing completed ToolActivity with paths_written".to_owned()
    })?;
    ensure(NAME, saw_mcp, || {
        "missing completed ToolActivity with mcp_server".to_owned()
    })?;
    ensure(NAME, saw_web, || {
        "missing web ToolActivity with query and deduplicated urls".to_owned()
    })?;
    ensure(NAME, saw_denied, || {
        "missing denied ToolActivity with outcome=Denied and denied summary".to_owned()
    })?;
    ensure(NAME, saw_failed_without_denied, || {
        "missing failed ToolActivity with outcome=Failed and denied=None".to_owned()
    })?;
    Ok(())
}

/// Scenario 18: Unattended workspace-editing contract (spec §13.4) with zero caller
/// interaction round trips and structured final output.
pub async fn scenario_18_unattended_workspace_editing_contract(
    factory: &dyn ConstraintConformanceFactory,
) -> Result<(), ConformanceFailure> {
    const NAME: &str = "18_unattended_workspace_editing_contract";
    let ws = TempDirGuard::new("c18")?;
    let c_exp = factory.constraint_expectations();
    let exp = factory.expectations();
    let c_prompts = factory.constraint_prompts();
    let driver = factory.driver();

    let mut spec = factory.session_spec(
        ws.path().to_path_buf(),
        AccessMode::WorkspaceWrite,
        ApprovalPolicy::AutoApproveScoped,
    );
    spec.output_schema = Some(json!({
        "type": "object",
        "properties": { "ok": { "type": "boolean" } },
        "required": ["ok"],
        "additionalProperties": false
    }));
    spec.constraints.write_scope = Some(Constraint {
        value: WriteScope::WorkspaceOnly,
        required: c_exp.supports_write_scope_workspace_only,
    });
    spec.constraints.network_access = Some(Constraint {
        value: false,
        required: c_exp.supports_network_access_disable,
    });
    if c_exp.supports_workspace_files_surface {
        spec.constraints.tool_surface = Some(Constraint::required(ToolSurfaceConstraint {
            native_tools: NativeToolGroup::WorkspaceFiles,
            allowed_mcp_servers: Vec::new(),
        }));
    }
    if c_exp.supports_config_isolation_g1 {
        spec.constraints.config_isolation = Some(Constraint::required(true));
    }
    if c_exp.supports_web_search_disable {
        spec.constraints.web_search = Some(Constraint::required(false));
    }
    if c_exp.supports_ephemeral {
        spec.constraints.non_persistent_history = Some(Constraint::required(true));
    }

    let mut session = timed_op(NAME, "start_session(edit)", driver.start_session(spec))
        .await?
        .map_err(|e| fail(NAME, format!("workspace-editing start failed: {e}")))?;
    let eff = session.effective_settings();

    // Every supported constraint in the workspace-editing set must report enforced evidence.
    ensure(
        NAME,
        eff.output_schema.evidence != SettingEvidence::Unverified,
        || format!("output_schema unverified in workspace-editing session: {eff:?}"),
    )?;
    if c_exp.supports_write_scope_workspace_only {
        ensure(
            NAME,
            eff.write_scope.evidence != SettingEvidence::Unverified,
            || format!("write_scope unverified in workspace-editing session: {eff:?}"),
        )?;
    }
    if c_exp.supports_network_access_disable {
        ensure(
            NAME,
            eff.network_access.evidence != SettingEvidence::Unverified,
            || format!("network_access unverified in workspace-editing session: {eff:?}"),
        )?;
    }
    if c_exp.supports_workspace_files_surface {
        ensure(
            NAME,
            eff.tool_surface.evidence != SettingEvidence::Unverified,
            || {
                format!(
                    "tool_surface unverified in workspace-editing session: {:?}",
                    eff.tool_surface
                )
            },
        )?;
    }
    if c_exp.supports_config_isolation_g1 {
        ensure(
            NAME,
            eff.config_isolation.group_1.evidence != SettingEvidence::Unverified,
            || {
                format!(
                    "config_isolation.group_1 unverified in workspace-editing session: {:?}",
                    eff.config_isolation
                )
            },
        )?;
    }

    let mut rx = session
        .take_events()
        .ok_or_else(|| fail(NAME, "take_events returned None"))?;
    timed_op(
        NAME,
        "send_turn(workspace_edit)",
        session.send_turn(TurnInput {
            text: c_prompts.workspace_edit_structured,
            effort: None,
            attachments: Vec::new(),
            output_schema_override: None,
        }),
    )
    .await?
    .map_err(|e| fail(NAME, format!("send_turn failed: {e}")))?;

    // Drain events without ever calling `answer_interaction`: fail on any caller round trip.
    let mut events = Vec::new();
    let mut pending_auto_ids = std::collections::BTreeSet::new();
    let deadline = tokio::time::Instant::now() + DRAIN_TIMEOUT;
    loop {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(fail(NAME, "timed out waiting for workspace-editing turn"));
        }
        let ev = tokio::time::timeout(deadline - now, rx.recv())
            .await
            .map_err(|_| fail(NAME, "timed out receiving event"))?
            .ok_or_else(|| fail(NAME, "event channel closed early"))?;
        if let NormalizedEvent::InteractionRequested { ref request } = ev {
            if !c_exp.auto_approved_edits_emit_interaction
                || !matches!(request.kind, InteractionKind::FileChangeApproval { .. })
            {
                // Answer defensively so the session doesn't hang before we return failure.
                let _ = session
                    .answer_interaction(InteractionAnswer {
                        interaction_id: request.interaction_id.clone(),
                        decision_id: match request.kind {
                            InteractionKind::UserQuestion { .. } => "cancel".to_owned(),
                            _ => "deny_once".to_owned(),
                        },
                        answers: BTreeMap::new(),
                        payload: None,
                    })
                    .await;
                let _ = timed_op(NAME, "close(edit_err)", session.close()).await;
                return Err(fail(
                    NAME,
                    format!(
                        "unattended workspace-editing session requested caller interaction: {:?}",
                        request.kind
                    ),
                ));
            }
            pending_auto_ids.insert(request.interaction_id.clone());
        } else if let NormalizedEvent::InteractionResolved {
            ref interaction_id,
            ref decision_id,
            ..
        } = ev
            && pending_auto_ids.remove(interaction_id)
            && decision_id.as_deref() != Some("allow_once")
        {
            let _ = timed_op(NAME, "close(edit_err)", session.close()).await;
            return Err(fail(
                NAME,
                format!(
                    "expected driver auto-allow for workspace edit interaction '{interaction_id}', got {decision_id:?}"
                ),
            ));
        }
        let done = matches!(
            ev,
            NormalizedEvent::TurnCompleted { .. } | NormalizedEvent::SessionClosed { .. }
        );
        events.push(ev);
        if done {
            break;
        }
    }
    let _ = timed_op(NAME, "close(edit)", session.close()).await?;
    ensure(NAME, pending_auto_ids.is_empty(), || {
        format!(
            "unattended workspace-editing session left unresolved caller interaction(s): {pending_auto_ids:?}"
        )
    })?;

    let completed = events.iter().any(|e| {
        matches!(
            e,
            NormalizedEvent::TurnCompleted {
                status: TurnTerminalStatus::Completed,
                ..
            }
        )
    });
    ensure(NAME, completed, || {
        format!("workspace-editing turn did not complete cleanly: {events:?}")
    })?;

    let saw_written = events.iter().any(|e| {
        matches!(
            e,
            NormalizedEvent::ToolActivity {
                status: ToolActivityStatus::Completed,
                paths_written,
                ..
            } if !paths_written.is_empty()
        )
    });
    ensure(NAME, saw_written, || {
        format!(
            "workspace-editing turn must record completed ToolActivity with paths_written: {events:?}"
        )
    })?;

    if matches!(
        exp.features.output_schema,
        OutputSchemaSupport::NativePerTurn | OutputSchemaSupport::NativeSessionOnly
    ) {
        let structured = events.iter().find_map(|e| match e {
            NormalizedEvent::AssistantMessage {
                structured_output: Some(v),
                ..
            } => Some(v),
            _ => None,
        });
        ensure(
            NAME,
            structured == Some(&c_exp.expected_workspace_edit_output),
            || {
                format!(
                    "expected structured_output {:?}, got {:?}",
                    c_exp.expected_workspace_edit_output, structured
                )
            },
        )?;
    } else {
        let parsed = events.iter().find_map(|e| match e {
            NormalizedEvent::AssistantMessage {
                text,
                structured_output: None,
                ..
            } => serde_json::from_str::<Value>(text).ok(),
            _ => None,
        });
        ensure(
            NAME,
            parsed.as_ref() == Some(&c_exp.expected_workspace_edit_output),
            || {
                format!(
                    "expected JSON text {:?} (structured_output=None), got {:?}",
                    c_exp.expected_workspace_edit_output, parsed
                )
            },
        )?;
    }
    Ok(())
}

/// Runs all 8 shared constraint conformance scenarios (`11`–`18`) and returns a report.
pub async fn run_all_constraint_scenarios_report(
    factory: &dyn ConstraintConformanceFactory,
) -> ConformanceReport {
    let mut outcomes = Vec::with_capacity(8);
    let mut record = |name: &'static str, res: Result<(), ConformanceFailure>| match res {
        Ok(()) => outcomes.push(ScenarioOutcome {
            scenario: name,
            passed: true,
            detail: None,
        }),
        Err(err) => outcomes.push(ScenarioOutcome {
            scenario: name,
            passed: false,
            detail: Some(err.to_string()),
        }),
    };

    record(
        "11_effective_settings_baseline_and_binary_identity",
        scenario_11_effective_settings_baseline_and_binary_identity(factory).await,
    );
    record(
        "12_auth_mode_subscription_enforcement",
        scenario_12_auth_mode_subscription_enforcement(factory).await,
    );
    record(
        "13_write_scope_network_and_ephemeral_constraints",
        scenario_13_write_scope_network_and_ephemeral_constraints(factory).await,
    );
    record(
        "14_tool_surface_config_isolation_and_web_search_decoupling",
        scenario_14_tool_surface_config_isolation_and_web_search_decoupling(factory).await,
    );
    record(
        "15_read_roots_capability_and_enforcement",
        scenario_15_read_roots_capability_and_enforcement(factory).await,
    );
    record(
        "16_caller_mcp_attachment_allow_rule_and_secret_redaction",
        scenario_16_caller_mcp_attachment_allow_rule_and_secret_redaction(factory).await,
    );
    record(
        "17_extended_tool_activity_record",
        scenario_17_extended_tool_activity_record(factory).await,
    );
    record(
        "18_unattended_workspace_editing_contract",
        scenario_18_unattended_workspace_editing_contract(factory).await,
    );

    ConformanceReport {
        driver_id: factory.driver_id().to_owned(),
        outcomes,
    }
}

/// Runs all 8 shared constraint conformance scenarios and returns `Err` on the first failure.
pub async fn run_all_constraint_scenarios(
    factory: &dyn ConstraintConformanceFactory,
) -> Result<ConformanceReport, ConformanceFailure> {
    let report = run_all_constraint_scenarios_report(factory).await;
    if let Some(failed) = report.outcomes.iter().find(|o| !o.passed) {
        return Err(ConformanceFailure::new(
            failed.scenario,
            failed
                .detail
                .clone()
                .unwrap_or_else(|| "scenario failed".to_owned()),
        ));
    }
    Ok(report)
}
