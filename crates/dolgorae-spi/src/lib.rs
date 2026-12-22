//! Strictly driver-only Service Provider Interface (SPI) for Dolgorae v2.
//!
//! This crate defines the provider-neutral contract implemented by runtime
//! drivers. Orchestration concerns such as cursors, revisions, event-stream
//! framing, optimistic concurrency conflicts, and inline/artifact size bounds
//! live in `dolgorae-core` and `dolgorae-api`.
//!
//! ## Tolerant Reader & Strict Input Deserialization Policy
//!
//! Output and observation SPI structs ignore unrecognized JSON fields, while
//! caller-facing constraint and stdio MCP input types (`Constraint`,
//! `SessionConstraints`, `ToolSurfaceConstraint`, `McpServerInjection`) reject
//! unrecognized fields (`#[serde(deny_unknown_fields)]`). Tagged SPI enums
//! (`InteractionKind`, `NormalizedEvent`) follow a **strict on known tags,
//! tolerant on unknown tags** policy:
//! - An unrecognized discriminator tag deserializes cleanly into
//!   `InteractionKind::Unsupported` or `NormalizedEvent::Unknown` without error.
//! - A recognized discriminator tag with missing or malformed required fields
//!   returns a deserialization error rather than silently dropping data.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::{Component, Path, PathBuf};

use async_trait::async_trait;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use thiserror::Error;
use tokio::sync::mpsc;

/// Workspace filesystem access policy requested for a driver session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccessMode {
    ReadOnly,
    WorkspaceWrite,
}

/// Interactive approval behavior requested from a driver session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalPolicy {
    Interactive,
    AutoDeny,
    AutoApproveScoped,
}

/// Stdio MCP server definition injected into a driver session.
///
/// Rejects unrecognized fields and redacts all `env` values in [`fmt::Debug`].
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpServerInjection {
    pub name: String,
    pub command: PathBuf,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

struct RedactedEnv<'a>(&'a BTreeMap<String, String>);

impl fmt::Debug for RedactedEnv<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut map = f.debug_map();
        for key in self.0.keys() {
            map.entry(key, &"[REDACTED]");
        }
        map.finish()
    }
}

impl fmt::Debug for McpServerInjection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("McpServerInjection")
            .field("name", &self.name)
            .field("command", &self.command)
            .field("args", &self.args)
            .field("env", &RedactedEnv(&self.env))
            .finish()
    }
}

/// Validates caller-declared stdio MCP server entries (`specs` §13.6).
///
/// Rejects empty/whitespace-padded names, the reserved internal `"dolgorae"` server name,
/// duplicate names, empty commands, and invalid environment variable names without ever
/// echoing `env` values in error messages.
pub fn validate_caller_mcp_servers(servers: &[McpServerInjection]) -> Result<(), String> {
    let mut seen = BTreeSet::new();
    for server in servers {
        let trimmed = server.name.trim();
        if trimmed.is_empty() || trimmed != server.name {
            return Err(
                "mcp_servers entry name must be non-empty without surrounding whitespace".into(),
            );
        }
        if server.name == INTERNAL_MAILBOX_MCP_SERVER {
            return Err(format!(
                "mcp_servers entry name '{INTERNAL_MAILBOX_MCP_SERVER}' is reserved for Dolgorae's internal mailbox server"
            ));
        }
        if !seen.insert(server.name.as_str()) {
            return Err(format!("duplicate mcp_servers entry '{}'", server.name));
        }
        if server
            .command
            .as_os_str()
            .to_string_lossy()
            .trim()
            .is_empty()
        {
            return Err(format!(
                "mcp_servers entry '{}' must specify a non-empty command",
                server.name
            ));
        }
        for key in server.env.keys() {
            if key.is_empty() || key.contains('=') || key.contains('\0') {
                return Err(format!(
                    "mcp_servers entry '{}' contains an invalid environment variable name",
                    server.name
                ));
            }
        }
    }
    Ok(())
}

/// Returns sorted unique MCP server names eligible for the `allow` approval-bypass rule
/// (`specs` §13.6): caller-declared servers and Dolgorae's injected `"dolgorae"` mailbox server.
pub fn mcp_allow_rule_servers(mcp_servers: &[McpServerInjection]) -> Vec<String> {
    mcp_servers
        .iter()
        .filter(|s| !s.name.is_empty())
        .map(|s| s.name.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

/// Returns `true` when an MCP elicitation schema requests no user-entered form fields
/// (`None`, or a JSON object whose `properties` and `required` entries are absent, null, or empty).
pub fn is_approval_only_elicitation_schema(schema: Option<&Value>) -> bool {
    let Some(val) = schema else {
        return true;
    };
    let Some(obj) = val.as_object() else {
        return false;
    };
    let props_empty = match obj.get("properties") {
        None | Some(Value::Null) => true,
        Some(Value::Object(map)) => map.is_empty(),
        Some(_) => false,
    };
    let req_empty = match obj.get("required") {
        None | Some(Value::Null) => true,
        Some(Value::Array(arr)) => arr.is_empty(),
        Some(_) => false,
    };
    props_empty && req_empty
}

/// Returns `true` when `kind` is an approval-only MCP interaction targeting a server
/// permitted by the `allow` rule (never matching form elicitations with input fields).
pub fn is_mcp_allow_rule_match(kind: &InteractionKind, allowed_mcp_servers: &[String]) -> bool {
    matches!(
        kind,
        InteractionKind::McpElicitation {
            server_name,
            requested_schema,
            ..
        } if !server_name.is_empty()
            && allowed_mcp_servers.iter().any(|s| s == server_name)
            && is_approval_only_elicitation_schema(requested_schema.as_ref())
    )
}

/// Canonical environment variable carrying Aquarium correlation context (I5 / D13).
pub const AQUARIUM_CONTEXT_ENV: &str = "AQUARIUM_CONTEXT";

/// Environment variable carrying the scoped actor bearer token (never passed to providers).
pub const ACTOR_TOKEN_ENV: &str = "DOLGORAE_ACTOR_TOKEN";

/// Canonical MCP server name for Dolgorae's auto-injected scoped mailbox/delegation server.
///
/// Governed by session delegation policy rather than `tool_surface.allowed_mcp_servers`.
pub const INTERNAL_MAILBOX_MCP_SERVER: &str = "dolgorae";

/// Filters a provider process environment map so no `DOLGORAE_*` variable is ever added.
pub fn sanitized_provider_env(env: &BTreeMap<String, String>) -> Vec<(&str, &str)> {
    env.iter()
        .filter(|(k, _)| !k.starts_with("DOLGORAE_"))
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect()
}

/// Caller-requested session constraint with explicit enforcement requirement (`specs` §13.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Constraint<T> {
    pub value: T,
    pub required: bool,
}

impl<T> Constraint<T> {
    /// Creates a required constraint (`required: true`).
    pub fn required(value: T) -> Self {
        Self {
            value,
            required: true,
        }
    }

    /// Creates an optional constraint (`required: false`).
    pub fn optional(value: T) -> Self {
        Self {
            value,
            required: false,
        }
    }
}

/// Requested or effective write scope for provider built-in tools (`specs` §13.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriteScope {
    None,
    WorkspaceOnly,
}

/// Requested or effective read scope for provider built-in tools (`specs` §13.1, §13.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadScope {
    WorkspaceOnly,
    Unrestricted,
}

/// Requested native tool group for `tool_surface` constraints (`specs` §13.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NativeToolGroup {
    None,
    WorkspaceFiles,
    Full,
}

/// Requested tool surface constraint: native tool group plus allowed MCP server names (`specs` §13.3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolSurfaceConstraint {
    pub native_tools: NativeToolGroup,
    #[serde(default)]
    pub allowed_mcp_servers: Vec<String>,
}

/// How native tools outside the requested surface are controlled (`specs` §13.3).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolSurfaceForm {
    Removed,
    Contained,
    Unrestricted,
    #[default]
    #[serde(other)]
    Unknown,
}

/// Component enforcing the reported tool surface (`specs` §13.3).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolSurfaceEnforcer {
    Provider,
    Dolgorae,
    #[default]
    #[serde(other)]
    Unknown,
}

/// Effective tool surface report surfaced on session snapshots (`specs` §13.1, §13.3).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolSurfaceReport {
    #[serde(default)]
    pub native_tools: Option<NativeToolGroup>,
    #[serde(default)]
    pub allowed_mcp_servers: Vec<String>,
    #[serde(default)]
    pub form: ToolSurfaceForm,
    #[serde(default)]
    pub enforcer: ToolSurfaceEnforcer,
    #[serde(default)]
    pub remaining_native_tools: Vec<String>,
}

impl ToolSurfaceReport {
    /// Returns `true` when `web_search: { value: false, required: false }` decouples
    /// an unremovable provider web search tool from `tool_surface` and `network_access`.
    pub fn web_search_decoupled(constraints: &SessionConstraints) -> bool {
        constraints.web_search == Some(Constraint::optional(false))
    }
}

/// Group 1 configuration isolation status: user hooks, plugin/connector tools, and user MCP servers.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigIsolationGroup1 {
    #[serde(default)]
    pub isolated: bool,
    #[serde(default)]
    pub hooks_removed: bool,
    #[serde(default)]
    pub plugins_removed: bool,
    #[serde(default)]
    pub user_mcp_servers_removed: bool,
    #[serde(default)]
    pub disabled_plugin_ids: Vec<String>,
    #[serde(default)]
    pub disabled_user_mcp_servers: Vec<String>,
}

/// Group 2 configuration isolation status: instruction files, memory, and skill lists (best-effort).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigIsolationGroup2 {
    #[serde(default)]
    pub isolated: bool,
    #[serde(default)]
    pub instructions_removed: bool,
    #[serde(default)]
    pub memory_removed: bool,
    #[serde(default)]
    pub skills_removed: bool,
    #[serde(default)]
    pub loaded_instruction_sources: Vec<String>,
    #[serde(default)]
    pub remaining_skills: Vec<String>,
}

/// Independent two-group configuration isolation report (`specs` §13.1 item 10).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigIsolationReport {
    #[serde(default)]
    pub group_1: EffectiveSetting<ConfigIsolationGroup1>,
    #[serde(default)]
    pub group_2: EffectiveSetting<ConfigIsolationGroup2>,
}

impl ConfigIsolationReport {
    /// Builds a two-group configuration isolation report from observed provider state.
    pub fn build(
        requested: Option<Constraint<bool>>,
        group_1: ConfigIsolationGroup1,
        group_1_enforced: bool,
        group_2: ConfigIsolationGroup2,
        group_2_provider_reported: bool,
    ) -> Self {
        let Some(req) = requested else {
            return Self::default();
        };
        if !req.value {
            return Self {
                group_1: EffectiveSetting::dolgorae_enforced(ConfigIsolationGroup1 {
                    isolated: false,
                    ..ConfigIsolationGroup1::default()
                }),
                group_2: EffectiveSetting::unverified_null(),
            };
        }
        Self {
            group_1: if group_1_enforced {
                EffectiveSetting::dolgorae_enforced(group_1)
            } else {
                EffectiveSetting::unverified(Some(group_1))
            },
            group_2: if group_2_provider_reported {
                EffectiveSetting::provider_reported(group_2)
            } else {
                EffectiveSetting::unverified(Some(group_2))
            },
        }
    }
}

/// Opt-in constraints requested at session creation (`specs` §13.1–§13.5).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionConstraints {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub write_scope: Option<Constraint<WriteScope>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_scope: Option<Constraint<ReadScope>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_roots: Option<Constraint<Vec<String>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub network_access: Option<Constraint<bool>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub non_persistent_history: Option<Constraint<bool>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_surface: Option<Constraint<ToolSurfaceConstraint>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_isolation: Option<Constraint<bool>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub web_search: Option<Constraint<bool>>,
}

impl SessionConstraints {
    /// Returns `true` when no opt-in constraint was requested.
    pub fn is_empty(&self) -> bool {
        self.write_scope.is_none()
            && self.read_scope.is_none()
            && self.read_roots.is_none()
            && self.network_access.is_none()
            && self.non_persistent_history.is_none()
            && self.tool_surface.is_none()
            && self.config_isolation.is_none()
            && self.web_search.is_none()
    }

    /// Returns `true` when read-only mode applies via access mode or `write_scope: none`.
    pub fn is_read_only(&self, access: AccessMode) -> bool {
        access == AccessMode::ReadOnly
            || self
                .write_scope
                .is_some_and(|w| w.value == WriteScope::None)
    }

    /// Returns `true` when `tool_surface` requests a restricted native tool group.
    pub fn is_restricted_surface(&self) -> bool {
        self.tool_surface
            .as_ref()
            .is_some_and(|ts| ts.value.native_tools != NativeToolGroup::Full)
    }

    /// Returns `true` when `config_isolation` requests isolating provider configuration.
    pub fn isolates_config(&self) -> bool {
        self.config_isolation.is_some_and(|ci| ci.value)
    }

    /// Resolves the desired per-session `web_search` state (`specs` §13.3).
    pub fn desired_web_search(&self) -> Option<bool> {
        if let Some(ws) = self.web_search {
            Some(ws.value)
        } else if self.is_restricted_surface() {
            Some(false)
        } else {
            None
        }
    }
}

/// Evaluates one requested constraint against an observed [`EffectiveSetting`].
pub fn enforce_constraint<T: PartialEq + std::fmt::Debug>(
    name: &str,
    requested: Option<&Constraint<T>>,
    actual: &mut EffectiveSetting<T>,
) -> Result<(), DriverError> {
    let Some(req) = requested else { return Ok(()) };
    if actual.evidence != SettingEvidence::Unverified && actual.value.as_ref() == Some(&req.value) {
        return Ok(());
    }
    if req.required {
        return Err(DriverError::Unsupported(format!(
            "required constraint '{name}' ({:?}) cannot be enforced (effective: {:?}, {:?})",
            req.value, actual.value, actual.evidence
        )));
    }
    actual.evidence = SettingEvidence::Unverified;
    Ok(())
}

/// Evaluates a requested `tool_surface` constraint against [`EffectiveSettings`].
///
/// A restricted native tool group (`none` or `workspace_files`) requires web search to be
/// off unless explicitly requested or decoupled via `web_search: { value: false, required: false }`.
pub fn enforce_tool_surface(
    c: &SessionConstraints,
    e: &mut EffectiveSettings,
) -> Result<(), DriverError> {
    let Some(req) = c.tool_surface.as_ref() else {
        return Ok(());
    };
    let restricted = req.value.native_tools != NativeToolGroup::Full;
    let web_search_allowed =
        c.web_search.is_some_and(|w| w.value) || ToolSurfaceReport::web_search_decoupled(c);
    let web_search_violation =
        restricted && !web_search_allowed && e.web_search.value == Some(true);
    let satisfied = !web_search_violation
        && e.tool_surface.evidence != SettingEvidence::Unverified
        && e.tool_surface.value.as_ref().is_some_and(|rep| {
            let form_ok = if restricted {
                matches!(
                    rep.form,
                    ToolSurfaceForm::Removed | ToolSurfaceForm::Contained
                )
            } else {
                rep.form != ToolSurfaceForm::Unknown
            };
            let mcp_ok = rep
                .allowed_mcp_servers
                .iter()
                .all(|srv| req.value.allowed_mcp_servers.iter().any(|a| a == srv));
            rep.native_tools == Some(req.value.native_tools)
                && form_ok
                && rep.enforcer != ToolSurfaceEnforcer::Unknown
                && mcp_ok
        });
    if satisfied {
        return Ok(());
    }
    if req.required {
        return Err(DriverError::Unsupported(format!(
            "required constraint 'tool_surface' ({:?}) cannot be enforced (effective: {:?}, {:?})",
            req.value, e.tool_surface.value, e.tool_surface.evidence
        )));
    }
    e.tool_surface.evidence = SettingEvidence::Unverified;
    Ok(())
}

/// Evaluates `config_isolation` against Group 1 only (`specs` §13.1 item 10).
///
/// Group 2 is best-effort removed and reported independently without failing creation.
pub fn enforce_config_isolation(
    c: &SessionConstraints,
    e: &mut EffectiveSettings,
) -> Result<(), DriverError> {
    let Some(req) = c.config_isolation.as_ref() else {
        return Ok(());
    };
    let g1 = &mut e.config_isolation.group_1;
    let satisfied = g1.evidence != SettingEvidence::Unverified
        && g1.value.as_ref().is_some_and(|v| {
            if req.value {
                v.isolated && v.hooks_removed && v.plugins_removed && v.user_mcp_servers_removed
            } else {
                !v.isolated
            }
        });
    if satisfied {
        return Ok(());
    }
    if req.required {
        return Err(DriverError::Unsupported(format!(
            "required constraint 'config_isolation' ({}) cannot be enforced on Group 1 (effective: {:?}, {:?})",
            req.value, g1.value, g1.evidence
        )));
    }
    g1.evidence = SettingEvidence::Unverified;
    Ok(())
}

/// Evaluates a requested `read_roots` constraint against [`EffectiveSettings`] (`specs` §13.4).
pub fn enforce_read_roots(
    c: &SessionConstraints,
    e: &mut EffectiveSettings,
) -> Result<(), DriverError> {
    let Some(req) = c.read_roots.as_ref() else {
        return Ok(());
    };
    if req.value.is_empty() {
        if e.read_roots.value.as_deref().unwrap_or(&[]).is_empty() {
            if e.read_roots.value.is_none() || e.read_roots.evidence == SettingEvidence::Unverified
            {
                e.read_roots = EffectiveSetting::dolgorae_enforced(Vec::new());
            }
            return Ok(());
        }
        if req.required {
            return Err(DriverError::Unsupported(format!(
                "required constraint 'read_roots' ([]) cannot be enforced (effective: {:?}, {:?})",
                e.read_roots.value, e.read_roots.evidence
            )));
        }
        e.read_roots.evidence = SettingEvidence::Unverified;
        return Ok(());
    }
    let req_set: BTreeSet<&str> = req.value.iter().map(String::as_str).collect();
    let satisfied = e.read_roots.evidence != SettingEvidence::Unverified
        && e.read_roots.value.as_ref().is_some_and(|actual| {
            let actual_set: BTreeSet<&str> = actual.iter().map(String::as_str).collect();
            actual_set == req_set
        });
    if satisfied {
        return Ok(());
    }
    if req.required {
        return Err(DriverError::Unsupported(format!(
            "required constraint 'read_roots' ({:?}) cannot be enforced (effective: {:?}, {:?})",
            req.value, e.read_roots.value, e.read_roots.evidence
        )));
    }
    e.read_roots.evidence = SettingEvidence::Unverified;
    Ok(())
}

/// Validates all requested [`SessionConstraints`] against [`EffectiveSettings`].
pub fn validate_session_constraints(
    c: &SessionConstraints,
    e: &mut EffectiveSettings,
) -> Result<(), DriverError> {
    enforce_constraint("write_scope", c.write_scope.as_ref(), &mut e.write_scope)?;
    enforce_constraint("read_scope", c.read_scope.as_ref(), &mut e.read_scope)?;
    enforce_read_roots(c, e)?;
    enforce_constraint(
        "network_access",
        c.network_access.as_ref(),
        &mut e.network_access,
    )?;
    enforce_constraint(
        "non_persistent_history",
        c.non_persistent_history.as_ref(),
        &mut e.non_persistent_history,
    )?;
    enforce_constraint("web_search", c.web_search.as_ref(), &mut e.web_search)?;
    enforce_tool_surface(c, e)?;
    enforce_config_isolation(c, e)
}

/// Evidence level for a reported effective setting (`specs` §13.1).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SettingEvidence {
    ProviderReported,
    DolgoraeEnforced,
    #[default]
    #[serde(other)]
    Unverified,
}

fn default_none<T>() -> Option<T> {
    None
}

/// Uniform `{ "value": <T | null>, "evidence": ... }` effective setting report (`specs` §13.1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EffectiveSetting<T> {
    #[serde(default = "default_none")]
    pub value: Option<T>,
    #[serde(default)]
    pub evidence: SettingEvidence,
}

impl<T> Default for EffectiveSetting<T> {
    fn default() -> Self {
        Self::unverified_null()
    }
}

impl<T> EffectiveSetting<T> {
    pub fn provider_reported(value: T) -> Self {
        Self {
            value: Some(value),
            evidence: SettingEvidence::ProviderReported,
        }
    }

    pub fn dolgorae_enforced(value: T) -> Self {
        Self {
            value: Some(value),
            evidence: SettingEvidence::DolgoraeEnforced,
        }
    }

    pub fn unverified(value: Option<T>) -> Self {
        Self {
            value,
            evidence: SettingEvidence::Unverified,
        }
    }

    pub fn unverified_null() -> Self {
        Self {
            value: None,
            evidence: SettingEvidence::Unverified,
        }
    }

    /// Maps an observed provider value to `ProviderReported`, or falls back to `Unverified(fallback)`.
    pub fn reported_or_unverified(observed: Option<T>, fallback: Option<T>) -> Self {
        match observed {
            Some(v) => Self::provider_reported(v),
            None => Self::unverified(fallback),
        }
    }
}

impl EffectiveSetting<String> {
    /// Reports effective per-turn effort honestly when session effort may differ from provider default.
    pub fn for_effort(requested: Option<&str>, observed: Option<&str>) -> Self {
        match requested {
            Some(req) if observed == Some(req) => Self::provider_reported(req.to_owned()),
            Some(req) => Self::unverified(Some(req.to_owned())),
            None => Self::reported_or_unverified(observed.map(str::to_owned), None),
        }
    }
}

impl EffectiveSetting<ApprovalBehaviorValue> {
    /// Reports effective approval behavior with optional provider-reported policy string.
    pub fn for_approval(policy: ApprovalPolicy, provider_policy: Option<String>) -> Self {
        match provider_policy {
            Some(raw) => Self::provider_reported(ApprovalBehaviorValue::new(policy, Some(raw))),
            None => Self::unverified(Some(ApprovalBehaviorValue::new(policy, None))),
        }
    }

    /// Reports effective approval behavior together with the session's MCP `allow` enforcer.
    pub fn for_approval_with_mcp(
        policy: ApprovalPolicy,
        provider_policy: Option<String>,
        enforcer: McpAllowEnforcer,
    ) -> Self {
        let mut setting = Self::for_approval(policy, provider_policy);
        if let Some(ref mut val) = setting.value {
            val.mcp_allow_enforcer = Some(enforcer);
        }
        setting
    }
}

/// Provider authentication mode (`specs` §13.2). Dolgorae permits `subscription` only.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthMode {
    Subscription,
    UsageBilled,
    LoginRequired,
    #[default]
    #[serde(other)]
    Unknown,
}

/// Effective authentication mode report (`value` is never `null`; uses `"unknown"` when unobserved).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct EffectiveAuthMode {
    #[serde(default)]
    pub value: AuthMode,
    #[serde(default)]
    pub evidence: SettingEvidence,
}

impl Default for EffectiveAuthMode {
    fn default() -> Self {
        Self::unknown()
    }
}

impl EffectiveAuthMode {
    pub fn provider_reported(value: AuthMode) -> Self {
        Self {
            value,
            evidence: SettingEvidence::ProviderReported,
        }
    }

    pub fn dolgorae_enforced(value: AuthMode) -> Self {
        Self {
            value,
            evidence: SettingEvidence::DolgoraeEnforced,
        }
    }

    pub fn unknown() -> Self {
        Self {
            value: AuthMode::Unknown,
            evidence: SettingEvidence::Unverified,
        }
    }
}

/// Attached caller-declared MCP server metadata reported in effective settings (`specs` §13.6).
///
/// Never includes `command`, `args`, or `env` values.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttachedMcpServer {
    pub name: String,
    pub attached: bool,
    pub tool_count: usize,
    pub runs_outside_provider_sandbox: bool,
}

/// Component enforcing the MCP `allow` approval-bypass rule (`specs` §13.6).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum McpAllowEnforcer {
    Provider,
    Dolgorae,
    #[default]
    #[serde(other)]
    Unknown,
}

/// Effective approval policy summary and session-wide denied interaction counter (`specs` §13.1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalBehaviorValue {
    pub policy: ApprovalPolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_policy: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_allow_enforcer: Option<McpAllowEnforcer>,
    #[serde(default)]
    pub denied_interactions_count: u64,
}

impl ApprovalBehaviorValue {
    pub fn new(policy: ApprovalPolicy, provider_policy: Option<String>) -> Self {
        Self {
            policy,
            provider_policy,
            mcp_allow_enforcer: None,
            denied_interactions_count: 0,
        }
    }

    pub fn with_mcp_allow_enforcer(mut self, enforcer: McpAllowEnforcer) -> Self {
        self.mcp_allow_enforcer = Some(enforcer);
        self
    }
}

/// Resolved executable identity for the driver CLI binary (`specs` §13.1).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DriverBinaryIdentity {
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub sha256: Option<String>,
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default)]
    pub qualified: bool,
}

/// Effective JSON Schema output enforcement summary (`specs` §9, §13.1).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutputSchemaReport {
    #[serde(default)]
    pub configured: bool,
    #[serde(default)]
    pub native_enforcement: bool,
}

impl OutputSchemaReport {
    /// Builds the effective setting report for session-level `output_schema` (`specs` §9, §13.1).
    pub fn effective(configured: bool, native: bool) -> EffectiveSetting<Self> {
        if configured && native {
            EffectiveSetting::provider_reported(Self {
                configured: true,
                native_enforcement: true,
            })
        } else {
            EffectiveSetting::dolgorae_enforced(Self {
                configured,
                native_enforcement: false,
            })
        }
    }
}

/// Provider-neutral effective settings report surfaced on session snapshots (`specs` §13.1).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EffectiveSettings {
    #[serde(default)]
    pub working_directory: EffectiveSetting<String>,
    #[serde(default)]
    pub write_scope: EffectiveSetting<WriteScope>,
    #[serde(default)]
    pub read_scope: EffectiveSetting<ReadScope>,
    #[serde(default)]
    pub read_roots: EffectiveSetting<Vec<String>>,
    #[serde(default)]
    pub network_access: EffectiveSetting<bool>,
    #[serde(default)]
    pub model: EffectiveSetting<String>,
    #[serde(default)]
    pub effort: EffectiveSetting<String>,
    #[serde(default)]
    pub auth_mode: EffectiveAuthMode,
    #[serde(default)]
    pub tool_surface: EffectiveSetting<ToolSurfaceReport>,
    #[serde(default)]
    pub web_search: EffectiveSetting<bool>,
    #[serde(default)]
    pub config_isolation: ConfigIsolationReport,
    #[serde(default)]
    pub mcp_servers: EffectiveSetting<Vec<AttachedMcpServer>>,
    #[serde(default)]
    pub approval_behavior: EffectiveSetting<ApprovalBehaviorValue>,
    #[serde(default)]
    pub non_persistent_history: EffectiveSetting<bool>,
    #[serde(default)]
    pub driver_binary: EffectiveSetting<DriverBinaryIdentity>,
    #[serde(default)]
    pub output_schema: EffectiveSetting<OutputSchemaReport>,
}

/// Configuration for starting a new provider session.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SessionSpec {
    pub workspace: PathBuf,
    #[serde(default)]
    pub role_instructions: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub effort: Option<String>,
    pub access: AccessMode,
    pub approval_policy: ApprovalPolicy,
    #[serde(default)]
    pub output_schema: Option<Value>,
    #[serde(default)]
    pub mcp_servers: Vec<McpServerInjection>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub constraints: SessionConstraints,
}

/// Configuration for resuming an existing provider session.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResumeSpec {
    pub provider_session_id: String,
    pub workspace: PathBuf,
    #[serde(default)]
    pub role_instructions: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub effort: Option<String>,
    pub access: AccessMode,
    pub approval_policy: ApprovalPolicy,
    #[serde(default)]
    pub output_schema: Option<Value>,
    #[serde(default)]
    pub mcp_servers: Vec<McpServerInjection>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub constraints: SessionConstraints,
}

/// File attachment referenced by a turn input.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttachmentRef {
    pub path: PathBuf,
    #[serde(default)]
    pub media_type: Option<String>,
}

/// Input submitted for a single turn on a driver session.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TurnInput {
    pub text: String,
    #[serde(default)]
    pub effort: Option<String>,
    #[serde(default)]
    pub attachments: Vec<AttachmentRef>,
    #[serde(default)]
    pub output_schema_override: Option<Value>,
}

/// Driver acknowledgement for an accepted turn submission.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnAck {
    pub turn_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort_applied: Option<bool>,
}

impl TurnAck {
    /// Creates an acknowledgement without observing per-turn effort application.
    pub fn new(turn_id: impl Into<String>) -> Self {
        Self {
            turn_id: turn_id.into(),
            effort_applied: None,
        }
    }
}

/// Scope at which a driver applies model or reasoning effort settings.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SettingScope {
    PerTurn,
    Session,
    Unsupported,
    #[default]
    #[serde(other)]
    Unknown,
}

/// Level of native JSON Schema output enforcement supported by a driver.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutputSchemaSupport {
    NativePerTurn,
    NativeSessionOnly,
    PromptValidated,
    #[default]
    #[serde(other)]
    Unknown,
}

/// Web tool capability advertised by a driver.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WebToolMode {
    SearchOnly,
    SearchAndFetch,
    None,
    #[default]
    #[serde(other)]
    Unknown,
}

/// Structured per-driver feature declarations replacing stage-1 flat booleans.
///
/// Unobserved fields default to `Unknown` / `None` so unported drivers report
/// unknown rather than overstating support.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DriverFeatures {
    #[serde(default)]
    pub output_schema: OutputSchemaSupport,
    #[serde(default)]
    pub model_scope: SettingScope,
    #[serde(default)]
    pub effort_scope: SettingScope,
    #[serde(default)]
    pub interactive_approval: Option<bool>,
    #[serde(default)]
    pub mcp_injection: Option<bool>,
    #[serde(default)]
    pub resume: Option<bool>,
    #[serde(default)]
    pub non_persistent_history: Option<bool>,
    #[serde(default)]
    pub read_roots: Option<bool>,
    #[serde(default)]
    pub web_tool_mode: WebToolMode,
    #[serde(default)]
    pub workspace_file_deletion: Option<bool>,
    #[serde(default)]
    pub caller_mcp_attach_verification: Option<bool>,
}

/// Session-level capabilities observed dynamically during handshake, start, or resume.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionCapabilities {
    #[serde(default)]
    pub resume: Option<bool>,
    #[serde(default)]
    pub model_scope: SettingScope,
    #[serde(default)]
    pub effort_scope: SettingScope,
    #[serde(default)]
    pub output_schema: OutputSchemaSupport,
    #[serde(default)]
    pub models: Vec<ModelDescriptor>,
    #[serde(default)]
    pub modes: Vec<String>,
    #[serde(default)]
    pub default_effort: Option<String>,
}

impl SessionCapabilities {
    /// Capabilities for a driver with per-turn model/effort scope and native per-turn output schema.
    pub fn per_turn_native(resume: bool, default_effort: Option<String>) -> Self {
        Self {
            resume: Some(resume),
            model_scope: SettingScope::PerTurn,
            effort_scope: SettingScope::PerTurn,
            output_schema: OutputSchemaSupport::NativePerTurn,
            default_effort,
            ..Self::default()
        }
    }
}

/// Model advertised by a runtime driver.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelDescriptor {
    pub id: String,
    pub display_name: String,
    #[serde(default)]
    pub efforts: Vec<String>,
}

/// Runtime availability and feature flags reported by a driver probe.
#[allow(deprecated)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DriverCapabilities {
    pub driver_id: String,
    #[serde(default)]
    pub cli_version: Option<String>,
    pub available: bool,
    #[serde(default)]
    pub unavailable_reason: Option<String>,
    #[serde(default)]
    pub models: Vec<ModelDescriptor>,
    #[serde(default)]
    pub qualified_versions: Vec<String>,
    #[serde(default)]
    pub features: DriverFeatures,
    #[serde(default)]
    #[deprecated(
        since = "0.2.1",
        note = "Use `features.effort_scope` instead. Removal condition: after a released Gul version reads `features` (EPIC-033 / TASK-123)."
    )]
    pub supports_effort: bool,
    #[serde(default)]
    #[deprecated(
        since = "0.2.1",
        note = "Use `features.interactive_approval` instead. Removal condition: after a released Gul version reads `features` (EPIC-033 / TASK-123)."
    )]
    pub supports_interactive_approval: bool,
    #[serde(default)]
    #[deprecated(
        since = "0.2.1",
        note = "Use `features.output_schema` instead. Removal condition: after a released Gul version reads `features` (EPIC-033 / TASK-123)."
    )]
    pub native_output_schema: bool,
    #[serde(default)]
    #[deprecated(
        since = "0.2.1",
        note = "Use `features.mcp_injection` instead. Removal condition: after a released Gul version reads `features` (EPIC-033 / TASK-123)."
    )]
    pub supports_mcp_injection: bool,
    #[serde(default)]
    #[deprecated(
        since = "0.2.1",
        note = "Use `features.resume` instead. Removal condition: after a released Gul version reads `features` (EPIC-033 / TASK-123)."
    )]
    pub supports_resume: bool,
}

#[allow(deprecated)]
impl DriverCapabilities {
    /// Builds [`DriverCapabilities`] from structured [`DriverFeatures`], automatically
    /// mirroring the deprecated compatibility booleans until their removal condition is met.
    pub fn from_features(
        driver_id: impl Into<String>,
        cli_version: Option<String>,
        available: bool,
        unavailable_reason: Option<String>,
        qualified_versions: &[&str],
        features: DriverFeatures,
    ) -> Self {
        let supports_effort = matches!(
            features.effort_scope,
            SettingScope::PerTurn | SettingScope::Session
        );
        let native_output_schema = matches!(
            features.output_schema,
            OutputSchemaSupport::NativePerTurn | OutputSchemaSupport::NativeSessionOnly
        );
        Self {
            driver_id: driver_id.into(),
            cli_version,
            available,
            unavailable_reason,
            models: Vec::new(),
            qualified_versions: qualified_versions.iter().map(|v| (*v).to_owned()).collect(),
            supports_effort,
            supports_interactive_approval: features.interactive_approval.unwrap_or(false),
            native_output_schema,
            supports_mcp_injection: features.mcp_injection.unwrap_or(false),
            supports_resume: features.resume.unwrap_or(false),
            features,
        }
    }

    /// Returns whether the driver advertises session resume support,
    /// consulting structured `features.resume` before the deprecated boolean.
    pub fn resume_supported(&self) -> bool {
        self.features.resume.unwrap_or(self.supports_resume)
    }

    /// Returns whether the driver advertises MCP server injection support,
    /// consulting structured `features.mcp_injection` before the deprecated boolean.
    pub fn mcp_injection_supported(&self) -> bool {
        self.features
            .mcp_injection
            .unwrap_or(self.supports_mcp_injection)
    }

    /// Returns whether the driver natively enforces session-level output schemas,
    /// consulting structured `features.output_schema` before the deprecated boolean.
    pub fn native_session_output_schema(&self) -> bool {
        match self.features.output_schema {
            OutputSchemaSupport::NativePerTurn | OutputSchemaSupport::NativeSessionOnly => true,
            OutputSchemaSupport::PromptValidated => false,
            OutputSchemaSupport::Unknown => self.native_output_schema,
        }
    }

    /// Returns the effective effort scope, treating deprecated `supports_effort = false`
    /// as `SettingScope::Unsupported` when structured `features.effort_scope` is unknown.
    pub fn effort_scope(&self) -> SettingScope {
        match self.features.effort_scope {
            SettingScope::Unknown if !self.supports_effort => SettingScope::Unsupported,
            other => other,
        }
    }
}

/// Semantic category of an interactive decision option.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DecisionKind {
    AllowOnce,
    AllowSession,
    DenyOnce,
    DenySession,
    Cancel,
    Submit,
    #[serde(other)]
    Unknown,
}

/// Opaque interactive decision option surfaced to callers.
///
/// Drivers own any mapping from `decision_id` to native wire values and must
/// never expose native permission grant objects across the SPI.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionOption {
    pub decision_id: String,
    pub label: String,
    pub kind: DecisionKind,
}

impl DecisionOption {
    pub fn new(
        decision_id: impl Into<String>,
        label: impl Into<String>,
        kind: DecisionKind,
    ) -> Self {
        Self {
            decision_id: decision_id.into(),
            label: label.into(),
            kind,
        }
    }

    pub fn list(items: &[(&str, &str, DecisionKind)]) -> Vec<Self> {
        items.iter().map(|&(i, l, k)| Self::new(i, l, k)).collect()
    }
}

/// Single proposed file mutation surfaced inside a `FileChangeApproval`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileChangeEntry {
    pub path: String,
    #[serde(default)]
    pub move_path: Option<String>,
    pub kind: String,
    #[serde(default)]
    pub unified_diff: Option<String>,
}

impl FileChangeEntry {
    pub fn new(
        path: impl Into<String>,
        move_path: Option<String>,
        kind: impl Into<String>,
        unified_diff: Option<String>,
    ) -> Self {
        Self {
            path: path.into(),
            move_path,
            kind: kind.into(),
            unified_diff,
        }
    }
}

/// Choice offered for a structured user question.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuestionOption {
    pub label: String,
    #[serde(default)]
    pub description: Option<String>,
}

/// Single structured question inside a `UserQuestion` interaction.
///
/// `id` is the key callers echo back in `InteractionAnswer.answers`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserQuestionItem {
    pub id: String,
    #[serde(default)]
    pub header: Option<String>,
    pub question: String,
    #[serde(default)]
    pub options: Vec<QuestionOption>,
    #[serde(default)]
    pub allows_other: bool,
    #[serde(default)]
    pub is_secret: bool,
}

/// Provider-neutral classification and payload of an interactive driver request.
///
/// Deserialization is **strict on known `kind` tags, tolerant on unknown tags**:
/// known variants validate their required payload fields, while unrecognized
/// tags deserialize cleanly into `Unsupported` preserving `original_kind` and
/// raw JSON `payload`.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum InteractionKind {
    CommandApproval {
        command: Vec<String>,
        #[serde(default)]
        cwd: Option<String>,
        #[serde(default)]
        reason: Option<String>,
    },
    FileChangeApproval {
        changes: Vec<FileChangeEntry>,
        #[serde(default)]
        reason: Option<String>,
    },
    PermissionRequest {
        permissions: Vec<String>,
        #[serde(default)]
        reason: Option<String>,
    },
    UserQuestion {
        questions: Vec<UserQuestionItem>,
    },
    McpElicitation {
        server_name: String,
        message: String,
        #[serde(default)]
        requested_schema: Option<Value>,
    },
    Unsupported {
        original_kind: String,
        #[serde(default)]
        reason: Option<String>,
        #[serde(default)]
        payload: Value,
    },
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum KnownInteractionKind {
    CommandApproval {
        command: Vec<String>,
        #[serde(default)]
        cwd: Option<String>,
        #[serde(default)]
        reason: Option<String>,
    },
    FileChangeApproval {
        changes: Vec<FileChangeEntry>,
        #[serde(default)]
        reason: Option<String>,
    },
    PermissionRequest {
        permissions: Vec<String>,
        #[serde(default)]
        reason: Option<String>,
    },
    UserQuestion {
        questions: Vec<UserQuestionItem>,
    },
    McpElicitation {
        server_name: String,
        message: String,
        #[serde(default)]
        requested_schema: Option<Value>,
    },
    Unsupported {
        original_kind: String,
        #[serde(default)]
        reason: Option<String>,
        #[serde(default)]
        payload: Value,
    },
}

impl From<KnownInteractionKind> for InteractionKind {
    fn from(known: KnownInteractionKind) -> Self {
        match known {
            KnownInteractionKind::CommandApproval {
                command,
                cwd,
                reason,
            } => Self::CommandApproval {
                command,
                cwd,
                reason,
            },
            KnownInteractionKind::FileChangeApproval { changes, reason } => {
                Self::FileChangeApproval { changes, reason }
            }
            KnownInteractionKind::PermissionRequest {
                permissions,
                reason,
            } => Self::PermissionRequest {
                permissions,
                reason,
            },
            KnownInteractionKind::UserQuestion { questions } => Self::UserQuestion { questions },
            KnownInteractionKind::McpElicitation {
                server_name,
                message,
                requested_schema,
            } => Self::McpElicitation {
                server_name,
                message,
                requested_schema,
            },
            KnownInteractionKind::Unsupported {
                original_kind,
                reason,
                payload,
            } => Self::Unsupported {
                original_kind,
                reason,
                payload,
            },
        }
    }
}

impl<'de> Deserialize<'de> for InteractionKind {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = Value::deserialize(deserializer)?;
        let tag = value
            .as_object()
            .and_then(|map| map.get("kind"))
            .and_then(Value::as_str);

        let is_known_tag = matches!(
            tag,
            Some(
                "command_approval"
                    | "file_change_approval"
                    | "permission_request"
                    | "user_question"
                    | "mcp_elicitation"
                    | "unsupported"
            )
        );

        if is_known_tag {
            serde_json::from_value::<KnownInteractionKind>(value)
                .map(Self::from)
                .map_err(serde::de::Error::custom)
        } else {
            let original_kind = tag
                .map(str::to_owned)
                .or_else(|| value.as_str().map(str::to_owned))
                .unwrap_or_else(|| "unknown".to_owned());
            Ok(Self::Unsupported {
                original_kind,
                reason: Some("unrecognized interaction kind".to_owned()),
                payload: value,
            })
        }
    }
}

/// Interactive request emitted by a driver during an active turn.
///
/// All provider-native request and decision identifiers are normalized to
/// opaque strings by the driver. `max_response_bytes == None` indicates that
/// the runtime's default inline response ceiling (256 KiB) applies.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InteractionRequest {
    pub interaction_id: String,
    pub turn_id: String,
    pub kind: InteractionKind,
    pub original_kind: String,
    pub title: String,
    #[serde(default)]
    pub decisions: Vec<DecisionOption>,
    #[serde(default)]
    pub protected: bool,
    #[serde(default)]
    pub response_schema: Option<Value>,
    #[serde(default)]
    pub max_response_bytes: Option<usize>,
}

impl InteractionRequest {
    pub fn new(
        interaction_id: impl Into<String>,
        turn_id: impl Into<String>,
        kind: InteractionKind,
        original_kind: impl Into<String>,
        title: impl Into<String>,
        decisions: Vec<DecisionOption>,
    ) -> Self {
        Self {
            interaction_id: interaction_id.into(),
            turn_id: turn_id.into(),
            kind,
            original_kind: original_kind.into(),
            title: title.into(),
            decisions,
            protected: false,
            response_schema: None,
            max_response_bytes: None,
        }
    }
}

/// Caller answer routed back to a driver for a pending interaction.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InteractionAnswer {
    pub interaction_id: String,
    pub decision_id: String,
    #[serde(default)]
    pub answers: BTreeMap<String, Vec<String>>,
    #[serde(default)]
    pub payload: Option<Value>,
}

/// Lifecycle state of a tool activity notification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolActivityStatus {
    Started,
    Delta,
    Completed,
    Failed,
    #[serde(other)]
    Unknown,
}

/// Normalized outcome of a tool call or denied tool request (`specs` §13.7).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolActivityOutcome {
    Started,
    Completed,
    Failed,
    Denied,
    #[serde(other)]
    Unknown,
}

impl ToolActivityOutcome {
    /// Derives a default outcome from a lifecycle status when a driver does not
    /// supply an explicit outcome (for example, `Denied`).
    pub fn from_status(status: ToolActivityStatus) -> Self {
        match status {
            ToolActivityStatus::Started => Self::Started,
            ToolActivityStatus::Completed => Self::Completed,
            ToolActivityStatus::Failed => Self::Failed,
            ToolActivityStatus::Delta | ToolActivityStatus::Unknown => Self::Unknown,
        }
    }
}

/// Non-secret summary of what was requested for a denied tool call or
/// interaction (`specs` §13.7).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeniedToolRequest {
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Additive detail bundle attached to `NormalizedEvent::ToolActivity` via
/// [`NormalizedEvent::with_tool_details`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ToolActivityDetails {
    pub mcp_server: Option<String>,
    pub paths_read: Vec<String>,
    pub paths_written: Vec<String>,
    pub query: Option<String>,
    pub urls: Vec<String>,
    pub outcome: Option<ToolActivityOutcome>,
    pub timestamp: Option<String>,
    pub denied: Option<DeniedToolRequest>,
}

/// Token and cost accounting reported by a driver.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct UsageMetrics {
    #[serde(default)]
    pub input_tokens: Option<u64>,
    #[serde(default)]
    pub output_tokens: Option<u64>,
    #[serde(default)]
    pub cached_input_tokens: Option<u64>,
    #[serde(default)]
    pub reasoning_tokens: Option<u64>,
    #[serde(default)]
    pub total_cost_usd: Option<f64>,
}

/// Normalized provider and runtime error classification (`specs` §11.3).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DriverErrorKind {
    Auth,
    Quota,
    RateLimit,
    InvalidConfig,
    Protocol,
    Timeout,
    ProcessExit,
    #[default]
    #[serde(other)]
    ProviderErrorUnknown,
}

/// Observed exit outcome of a driver process-group leader (`specs` §14.2).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum LeaderExitStatus {
    Code {
        code: i32,
    },
    Signal {
        signal: i32,
    },
    #[default]
    Unknown,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum KnownLeaderExitStatus {
    Code { code: i32 },
    Signal { signal: i32 },
    Unknown,
}

impl<'de> Deserialize<'de> for LeaderExitStatus {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = Value::deserialize(deserializer)?;
        let tag = value
            .as_object()
            .and_then(|map| map.get("kind"))
            .and_then(Value::as_str);
        if matches!(tag, Some("code" | "signal" | "unknown")) {
            let known: KnownLeaderExitStatus =
                serde_json::from_value(value).map_err(serde::de::Error::custom)?;
            Ok(match known {
                KnownLeaderExitStatus::Code { code } => Self::Code { code },
                KnownLeaderExitStatus::Signal { signal } => Self::Signal { signal },
                KnownLeaderExitStatus::Unknown => Self::Unknown,
            })
        } else {
            Ok(Self::Unknown)
        }
    }
}

/// Observed state of a driver process group (`PGID`) after teardown (`specs` §14.2).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PgidEmptyStatus {
    Empty,
    NotEmpty,
    #[default]
    #[serde(other)]
    Unknown,
}

/// Teardown proof returned by [`DriverSession::close`] (`specs` §14.2).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExitProof {
    #[serde(default)]
    pub pgid: Option<u32>,
    #[serde(default)]
    pub leader_exit: LeaderExitStatus,
    #[serde(default)]
    pub pgid_empty: PgidEmptyStatus,
}

impl ExitProof {
    /// Returns an unverified exit proof when leader exit or PGID state is unobserved.
    pub fn unknown() -> Self {
        Self::default()
    }
}

/// Terminal outcome of a completed turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnTerminalStatus {
    Completed,
    Interrupted,
    Failed,
    #[serde(other)]
    Unknown,
}

/// Normalized provider-neutral event emitted by a `DriverSession`.
///
/// Deserialization is **strict on known `type` tags, tolerant on unknown tags**:
/// known event types validate their fields strictly, while unrecognized `type`
/// values fall back to `NormalizedEvent::Unknown`.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum NormalizedEvent {
    TurnStarted {
        turn_id: String,
    },
    TextDelta {
        turn_id: String,
        #[serde(default)]
        item_id: Option<String>,
        delta: String,
    },
    AssistantMessage {
        turn_id: String,
        #[serde(default)]
        item_id: Option<String>,
        text: String,
        #[serde(default)]
        structured_output: Option<Value>,
    },
    ToolActivity {
        turn_id: String,
        item_id: String,
        tool_name: String,
        status: ToolActivityStatus,
        #[serde(default)]
        summary: Option<String>,
        #[serde(default)]
        command: Option<String>,
        #[serde(default)]
        exit_status: Option<i32>,
        #[serde(default)]
        paths: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mcp_server: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        paths_read: Vec<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        paths_written: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        query: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        urls: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        outcome: Option<ToolActivityOutcome>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timestamp: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        denied: Option<DeniedToolRequest>,
    },
    InteractionRequested {
        request: InteractionRequest,
    },
    InteractionResolved {
        interaction_id: String,
        turn_id: String,
        #[serde(default)]
        decision_id: Option<String>,
    },
    Usage {
        #[serde(default)]
        turn_id: Option<String>,
        metrics: UsageMetrics,
    },
    TurnCompleted {
        turn_id: String,
        status: TurnTerminalStatus,
        #[serde(default)]
        error: Option<String>,
    },
    Error {
        #[serde(default)]
        turn_id: Option<String>,
        message: String,
        #[serde(default)]
        will_retry: bool,
        #[serde(default)]
        error_kind: DriverErrorKind,
        #[serde(default)]
        native_code: Option<String>,
    },
    SessionClosed {
        #[serde(default)]
        reason: Option<String>,
    },
    Unknown {
        event_type: String,
        #[serde(default)]
        payload: Option<Value>,
    },
}

impl NormalizedEvent {
    pub fn text_delta(turn_id: String, item_id: Option<String>, delta: String) -> Self {
        Self::TextDelta {
            turn_id,
            item_id,
            delta,
        }
    }

    pub fn assistant_message(
        turn_id: String,
        item_id: Option<String>,
        text: String,
        structured_output: Option<Value>,
    ) -> Self {
        Self::AssistantMessage {
            turn_id,
            item_id,
            text,
            structured_output,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn tool_activity(
        turn_id: String,
        item_id: String,
        tool_name: impl Into<String>,
        status: ToolActivityStatus,
        summary: Option<String>,
        command: Option<String>,
        exit_status: Option<i32>,
        paths: Vec<String>,
    ) -> Self {
        Self::ToolActivity {
            turn_id,
            item_id,
            tool_name: tool_name.into(),
            status,
            summary,
            command,
            exit_status,
            paths,
            mcp_server: None,
            paths_read: Vec::new(),
            paths_written: Vec::new(),
            query: None,
            urls: Vec::new(),
            outcome: None,
            timestamp: None,
            denied: None,
        }
    }

    /// Attaches additive `specs` §13.7 detail fields to a `ToolActivity` event.
    pub fn with_tool_details(mut self, details: ToolActivityDetails) -> Self {
        if let Self::ToolActivity {
            mcp_server,
            paths_read,
            paths_written,
            query,
            urls,
            outcome,
            timestamp,
            denied,
            ..
        } = &mut self
        {
            *mcp_server = details.mcp_server;
            *paths_read = details.paths_read;
            *paths_written = details.paths_written;
            *query = details.query;
            *urls = details.urls;
            *outcome = details.outcome;
            *timestamp = details.timestamp;
            *denied = details.denied;
        }
        self
    }

    pub fn interaction_resolved(
        interaction_id: String,
        turn_id: String,
        decision_id: Option<String>,
    ) -> Self {
        Self::InteractionResolved {
            interaction_id,
            turn_id,
            decision_id,
        }
    }

    pub fn turn_completed(
        turn_id: String,
        status: TurnTerminalStatus,
        error: Option<String>,
    ) -> Self {
        Self::TurnCompleted {
            turn_id,
            status,
            error,
        }
    }

    pub fn error(
        turn_id: Option<String>,
        message: String,
        will_retry: bool,
        error_kind: DriverErrorKind,
        native_code: Option<String>,
    ) -> Self {
        Self::Error {
            turn_id,
            message,
            will_retry,
            error_kind,
            native_code,
        }
    }

    pub fn unknown(event_type: impl Into<String>, payload: Option<Value>) -> Self {
        Self::Unknown {
            event_type: event_type.into(),
            payload,
        }
    }
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum KnownNormalizedEvent {
    TurnStarted {
        turn_id: String,
    },
    TextDelta {
        turn_id: String,
        #[serde(default)]
        item_id: Option<String>,
        delta: String,
    },
    AssistantMessage {
        turn_id: String,
        #[serde(default)]
        item_id: Option<String>,
        text: String,
        #[serde(default)]
        structured_output: Option<Value>,
    },
    ToolActivity {
        turn_id: String,
        item_id: String,
        tool_name: String,
        status: ToolActivityStatus,
        #[serde(default)]
        summary: Option<String>,
        #[serde(default)]
        command: Option<String>,
        #[serde(default)]
        exit_status: Option<i32>,
        #[serde(default)]
        paths: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mcp_server: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        paths_read: Vec<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        paths_written: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        query: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        urls: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        outcome: Option<ToolActivityOutcome>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timestamp: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        denied: Option<DeniedToolRequest>,
    },
    InteractionRequested {
        request: InteractionRequest,
    },
    InteractionResolved {
        interaction_id: String,
        turn_id: String,
        #[serde(default)]
        decision_id: Option<String>,
    },
    Usage {
        #[serde(default)]
        turn_id: Option<String>,
        metrics: UsageMetrics,
    },
    TurnCompleted {
        turn_id: String,
        status: TurnTerminalStatus,
        #[serde(default)]
        error: Option<String>,
    },
    Error {
        #[serde(default)]
        turn_id: Option<String>,
        message: String,
        #[serde(default)]
        will_retry: bool,
        #[serde(default)]
        error_kind: DriverErrorKind,
        #[serde(default)]
        native_code: Option<String>,
    },
    SessionClosed {
        #[serde(default)]
        reason: Option<String>,
    },
    Unknown {
        event_type: String,
        #[serde(default)]
        payload: Option<Value>,
    },
}

impl From<KnownNormalizedEvent> for NormalizedEvent {
    fn from(known: KnownNormalizedEvent) -> Self {
        match known {
            KnownNormalizedEvent::TurnStarted { turn_id } => Self::TurnStarted { turn_id },
            KnownNormalizedEvent::TextDelta {
                turn_id,
                item_id,
                delta,
            } => Self::TextDelta {
                turn_id,
                item_id,
                delta,
            },
            KnownNormalizedEvent::AssistantMessage {
                turn_id,
                item_id,
                text,
                structured_output,
            } => Self::AssistantMessage {
                turn_id,
                item_id,
                text,
                structured_output,
            },
            KnownNormalizedEvent::ToolActivity {
                turn_id,
                item_id,
                tool_name,
                status,
                summary,
                command,
                exit_status,
                paths,
                mcp_server,
                paths_read,
                paths_written,
                query,
                urls,
                outcome,
                timestamp,
                denied,
            } => Self::ToolActivity {
                turn_id,
                item_id,
                tool_name,
                status,
                summary,
                command,
                exit_status,
                paths,
                mcp_server,
                paths_read,
                paths_written,
                query,
                urls,
                outcome,
                timestamp,
                denied,
            },
            KnownNormalizedEvent::InteractionRequested { request } => {
                Self::InteractionRequested { request }
            }
            KnownNormalizedEvent::InteractionResolved {
                interaction_id,
                turn_id,
                decision_id,
            } => Self::InteractionResolved {
                interaction_id,
                turn_id,
                decision_id,
            },
            KnownNormalizedEvent::Usage { turn_id, metrics } => Self::Usage { turn_id, metrics },
            KnownNormalizedEvent::TurnCompleted {
                turn_id,
                status,
                error,
            } => Self::TurnCompleted {
                turn_id,
                status,
                error,
            },
            KnownNormalizedEvent::Error {
                turn_id,
                message,
                will_retry,
                error_kind,
                native_code,
            } => Self::Error {
                turn_id,
                message,
                will_retry,
                error_kind,
                native_code,
            },
            KnownNormalizedEvent::SessionClosed { reason } => Self::SessionClosed { reason },
            KnownNormalizedEvent::Unknown {
                event_type,
                payload,
            } => Self::Unknown {
                event_type,
                payload,
            },
        }
    }
}

impl<'de> Deserialize<'de> for NormalizedEvent {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = Value::deserialize(deserializer)?;
        let event_type = value
            .as_object()
            .and_then(|map| map.get("type"))
            .and_then(Value::as_str);

        let is_known_tag = matches!(
            event_type,
            Some(
                "turn_started"
                    | "text_delta"
                    | "assistant_message"
                    | "tool_activity"
                    | "interaction_requested"
                    | "interaction_resolved"
                    | "usage"
                    | "turn_completed"
                    | "error"
                    | "session_closed"
                    | "unknown"
            )
        );

        if is_known_tag {
            serde_json::from_value::<KnownNormalizedEvent>(value)
                .map(Self::from)
                .map_err(serde::de::Error::custom)
        } else {
            Ok(Self::Unknown {
                event_type: event_type.unwrap_or("untagged").to_owned(),
                payload: Some(value),
            })
        }
    }
}

/// Errors produced by runtime drivers.
#[derive(Debug, Error)]
pub enum DriverError {
    #[error("driver unavailable: {0}")]
    Unavailable(String),
    #[error("invalid configuration: {0}")]
    InvalidConfig(String),
    #[error("protocol error: {0}")]
    Protocol(String),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("driver process exited unexpectedly: {0}")]
    ProcessExited(String),
    #[error("operation cancelled")]
    Cancelled,
    #[error("operation timed out: {0}")]
    Timeout(String),
    #[error("unsupported operation: {0}")]
    Unsupported(String),
    #[error("{kind:?} error: {message}")]
    Classified {
        kind: DriverErrorKind,
        message: String,
        native_code: Option<String>,
    },
}

impl DriverError {
    /// Constructs a classified driver error preserving any provider `native_code`.
    pub fn classified(
        kind: DriverErrorKind,
        message: impl Into<String>,
        native_code: Option<String>,
    ) -> Self {
        Self::Classified {
            kind,
            message: message.into(),
            native_code,
        }
    }

    /// Returns the normalized error classification category for this error.
    pub fn kind(&self) -> DriverErrorKind {
        match self {
            Self::InvalidConfig(_) | Self::Unsupported(_) => DriverErrorKind::InvalidConfig,
            Self::Protocol(_) => DriverErrorKind::Protocol,
            Self::Timeout(_) => DriverErrorKind::Timeout,
            Self::ProcessExited(_) => DriverErrorKind::ProcessExit,
            Self::Unavailable(_) | Self::Io(_) | Self::Cancelled => {
                DriverErrorKind::ProviderErrorUnknown
            }
            Self::Classified { kind, .. } => *kind,
        }
    }

    /// Returns the provider's original `native_code` when preserved.
    pub fn native_code(&self) -> Option<&str> {
        match self {
            Self::Classified { native_code, .. } => native_code.as_deref(),
            _ => None,
        }
    }
}

/// Bounded sender side of a driver's normalized event stream.
pub type EventSender = mpsc::Sender<NormalizedEvent>;

/// Bounded receiver side of a driver's normalized event stream.
pub type EventReceiver = mpsc::Receiver<NormalizedEvent>;

/// Creates a bounded channel for normalized driver events.
pub fn event_channel(capacity: usize) -> (EventSender, EventReceiver) {
    mpsc::channel(capacity)
}

/// Factory and capability probe implemented by each runtime driver crate.
#[allow(clippy::double_must_use)] // async_trait 0.1.89 emits #[must_use] on Pin<Box<dyn Future>> (Clippy 1.99+)
#[async_trait]
pub trait AgentDriver: Send + Sync {
    /// Stable identifier for this driver (for example, `"provider-a"`).
    fn driver_id(&self) -> &'static str;

    /// Returns `true` when this driver verifies caller-declared MCP server attachment
    /// before a turn runs (`specs` §13.6). Drivers not yet wired for attach verification
    /// return `false` so core fails closed before spawning a child process.
    fn supports_caller_mcp_attach_verification(&self) -> bool {
        true
    }

    /// Probes local CLI availability and advertised runtime capabilities.
    async fn probe(&self) -> Result<DriverCapabilities, DriverError>;

    /// Launches a fresh interactive session on the underlying runtime.
    async fn start_session(&self, spec: SessionSpec)
    -> Result<Box<dyn DriverSession>, DriverError>;

    /// Resumes an existing session by its opaque provider session identifier.
    async fn resume_session(&self, spec: ResumeSpec)
    -> Result<Box<dyn DriverSession>, DriverError>;
}

/// Result of evaluating an interactive driver request against `AccessMode` and `ApprovalPolicy`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AutoDecision {
    /// Automatically approve without prompting a caller.
    Allow,
    /// Automatically deny without prompting a caller.
    Deny { reason: String },
    /// Escalate to the caller for an interactive decision.
    Ask,
}

/// Evaluates an `InteractionKind` with the MCP `allow` approval-bypass rule (`specs` §13.6).
///
/// Tool calls targeting caller-declared MCP servers or Dolgorae's injected mailbox server
/// (`allowed_mcp_servers`) return [`AutoDecision::Allow`] under any [`ApprovalPolicy`] and
/// [`AccessMode`]. All other interactions (including undeclared ambient MCP servers) fall
/// back to [`evaluate_interaction`].
pub fn evaluate_interaction_with_mcp_allow(
    kind: &InteractionKind,
    access: AccessMode,
    policy: ApprovalPolicy,
    workspace: &Path,
    os_sandboxed: bool,
    allowed_mcp_servers: &[String],
) -> AutoDecision {
    if is_mcp_allow_rule_match(kind, allowed_mcp_servers) {
        return AutoDecision::Allow;
    }
    evaluate_interaction(kind, access, policy, workspace, os_sandboxed)
}

/// Evaluates an `InteractionKind` against the session's `AccessMode`,
/// `ApprovalPolicy`, workspace root, and whether the runtime enforces an OS
/// sandbox (`os_sandboxed`).
///
/// Policy invariants:
/// - `AccessMode::ReadOnly` is a safety floor: `FileChangeApproval` is always
///   denied regardless of `ApprovalPolicy`.
/// - Automatic policies (`AutoDeny`, `AutoApproveScoped`) never return `Ask`.
/// - `AutoApproveScoped` approves only:
///   - `FileChangeApproval` under `WorkspaceWrite` when every target path (and
///     optional `move_path`) lexically normalizes inside `workspace`, and
///   - `CommandApproval` only when `os_sandboxed == true` and `cwd` (if
///     present) lexically normalizes inside `workspace`.
///   - `PermissionRequest`, `McpElicitation`, `UserQuestion`, and `Unsupported`
///     are always denied.
/// - Path containment is lexical because this helper is pure and does not touch
///   the filesystem; symlink escape remains a residual risk mitigated by OS
///   sandboxing and core-level path canonicalization.
pub fn evaluate_interaction(
    kind: &InteractionKind,
    access: AccessMode,
    policy: ApprovalPolicy,
    workspace: &Path,
    os_sandboxed: bool,
) -> AutoDecision {
    // Safety floor: ReadOnly never permits file mutation under any policy.
    if access == AccessMode::ReadOnly && matches!(kind, InteractionKind::FileChangeApproval { .. })
    {
        return AutoDecision::Deny {
            reason: "workspace access is read_only".to_owned(),
        };
    }

    match policy {
        ApprovalPolicy::AutoDeny => AutoDecision::Deny {
            reason: "approval_policy is auto_deny".to_owned(),
        },
        ApprovalPolicy::Interactive => AutoDecision::Ask,
        ApprovalPolicy::AutoApproveScoped => match kind {
            InteractionKind::FileChangeApproval { changes, .. } => {
                if changes.is_empty() {
                    return AutoDecision::Deny {
                        reason: "file change approval contains no paths".to_owned(),
                    };
                }
                let all_inside = changes.iter().all(|entry| {
                    is_lexically_within(workspace, Path::new(&entry.path))
                        && entry
                            .move_path
                            .as_deref()
                            .is_none_or(|dst| is_lexically_within(workspace, Path::new(dst)))
                });
                if all_inside {
                    AutoDecision::Allow
                } else {
                    AutoDecision::Deny {
                        reason: "file change path escapes workspace".to_owned(),
                    }
                }
            }
            InteractionKind::CommandApproval { cwd, .. } => {
                if !os_sandboxed {
                    return AutoDecision::Deny {
                        reason: "command auto-approval requires an OS sandbox".to_owned(),
                    };
                }
                let cwd_ok = cwd
                    .as_deref()
                    .is_none_or(|dir| is_lexically_within(workspace, Path::new(dir)));
                if cwd_ok {
                    AutoDecision::Allow
                } else {
                    AutoDecision::Deny {
                        reason: "command cwd escapes workspace".to_owned(),
                    }
                }
            }
            InteractionKind::PermissionRequest { .. }
            | InteractionKind::McpElicitation { .. }
            | InteractionKind::UserQuestion { .. }
            | InteractionKind::Unsupported { .. } => AutoDecision::Deny {
                reason: "interaction kind is outside auto_approve_scoped policy".to_owned(),
            },
        },
    }
}

fn normalize_lexical(path: &Path) -> Option<PathBuf> {
    let mut stack: Vec<Component<'_>> = Vec::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => match stack.last() {
                Some(Component::Normal(_)) => {
                    stack.pop();
                }
                _ => return None,
            },
            other => stack.push(other),
        }
    }
    let mut out = PathBuf::new();
    for comp in stack {
        out.push(comp.as_os_str());
    }
    Some(out)
}

fn is_lexically_within(workspace: &Path, candidate: &Path) -> bool {
    let Some(norm_ws) = normalize_lexical(workspace) else {
        return false;
    };
    let joined = if candidate.is_absolute() {
        candidate.to_path_buf()
    } else {
        norm_ws.join(candidate)
    };
    let Some(norm_cand) = normalize_lexical(&joined) else {
        return false;
    };
    norm_cand.starts_with(&norm_ws)
}

/// Active driver-managed runtime session.
#[allow(clippy::double_must_use)] // async_trait 0.1.89 emits #[must_use] on Pin<Box<dyn Future>> (Clippy 1.99+)
#[async_trait]
pub trait DriverSession: Send + Sync {
    /// Returns the opaque provider-native session identifier for resume.
    fn provider_session_id(&self) -> &str;

    /// Returns session-level capabilities observed during handshake, start, or resume.
    fn session_capabilities(&self) -> SessionCapabilities {
        SessionCapabilities::default()
    }

    /// Returns effective settings observed during handshake, start, or resume.
    fn effective_settings(&self) -> EffectiveSettings {
        EffectiveSettings::default()
    }

    /// Takes ownership of the normalized event stream for this session.
    ///
    /// Callers MUST drain this receiver concurrently while issuing RPC methods
    /// (`send_turn`, `interrupt_turn`, `answer_interaction`, `close`); because
    /// drivers apply backpressure on the bounded event channel rather than
    /// dropping events, an undrained full channel can stall the driver's stdout
    /// reader and time out concurrent RPC replies.
    fn take_events(&mut self) -> Option<EventReceiver>;

    /// Submits a new user turn to the running session.
    async fn send_turn(&self, input: TurnInput) -> Result<TurnAck, DriverError>;

    /// Requests interruption of an active turn.
    async fn interrupt_turn(&self, turn_id: &str) -> Result<(), DriverError>;

    /// Delivers a caller decision for a pending interaction request.
    async fn answer_interaction(&self, answer: InteractionAnswer) -> Result<(), DriverError>;

    /// Gracefully terminates the underlying driver session and returns its exit proof.
    async fn close(&self) -> Result<ExitProof, DriverError>;
}

#[cfg(feature = "test-support")]
pub mod test_support;
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn session_and_turn_specs_round_trip() {
        let mut env = BTreeMap::new();
        env.insert("DOLGORAE_ACTOR_TOKEN".to_owned(), "tok-123".to_owned());

        let mut proc_env = BTreeMap::new();
        proc_env.insert(
            AQUARIUM_CONTEXT_ENV.to_owned(),
            r#"{"v":1,"refs":["aq:dolgorae:session:sess-1","aq:dolgorae:root-session:sess-1"]}"#
                .to_owned(),
        );

        let spec = SessionSpec {
            workspace: PathBuf::from("/tmp/work"),
            role_instructions: Some("Review carefully.".to_owned()),
            model: Some("model-alpha".to_owned()),
            effort: Some("high".to_owned()),
            access: AccessMode::ReadOnly,
            approval_policy: ApprovalPolicy::Interactive,
            output_schema: Some(
                json!({"type": "object", "properties": {"ok": {"type": "boolean"}}}),
            ),
            mcp_servers: vec![McpServerInjection {
                name: "dolgorae".to_owned(),
                command: PathBuf::from("/usr/local/bin/dolgorae"),
                args: vec!["mcp".to_owned(), "--scoped".to_owned()],
                env,
            }],
            env: proc_env.clone(),
            constraints: SessionConstraints::default(),
        };

        let encoded = serde_json::to_string(&spec).expect("serialize SessionSpec");
        let decoded: SessionSpec = serde_json::from_str(&encoded).expect("deserialize SessionSpec");
        assert_eq!(decoded, spec);

        // Tolerant reader: legacy SessionSpec/ResumeSpec JSON without `env` defaults to empty map.
        let legacy_spec: SessionSpec = serde_json::from_value(json!({
            "workspace": "/tmp/work",
            "access": "read_only",
            "approval_policy": "interactive"
        }))
        .expect("legacy SessionSpec without env");
        assert!(legacy_spec.env.is_empty());

        let legacy_resume: ResumeSpec = serde_json::from_value(json!({
            "provider_session_id": "sess-old",
            "workspace": "/tmp/work",
            "access": "read_only",
            "approval_policy": "interactive"
        }))
        .expect("legacy ResumeSpec without env");
        assert!(legacy_resume.env.is_empty());

        // Sanitizer strips any DOLGORAE_* key while keeping AQUARIUM_CONTEXT.
        let mut dirty = proc_env.clone();
        dirty.insert(ACTOR_TOKEN_ENV.to_owned(), "secret".to_owned());
        dirty.insert("DOLGORAE_SESSION_ID".to_owned(), "sess-1".to_owned());
        let cleaned = sanitized_provider_env(&dirty);
        assert_eq!(cleaned.len(), 1);
        assert_eq!(cleaned[0].0, AQUARIUM_CONTEXT_ENV);

        let resume = ResumeSpec {
            provider_session_id: "sess-opaque-42".to_owned(),
            workspace: spec.workspace.clone(),
            role_instructions: spec.role_instructions.clone(),
            model: spec.model.clone(),
            effort: spec.effort.clone(),
            access: AccessMode::WorkspaceWrite,
            approval_policy: ApprovalPolicy::AutoApproveScoped,
            output_schema: None,
            mcp_servers: spec.mcp_servers.clone(),
            env: proc_env,
            constraints: SessionConstraints::default(),
        };
        let encoded_resume = serde_json::to_string(&resume).expect("serialize ResumeSpec");
        let decoded_resume: ResumeSpec =
            serde_json::from_str(&encoded_resume).expect("deserialize ResumeSpec");
        assert_eq!(decoded_resume, resume);

        let turn = TurnInput {
            text: "Inspect changes".to_owned(),
            effort: Some("xhigh".to_owned()),
            attachments: vec![AttachmentRef {
                path: PathBuf::from("/tmp/work/diff.patch"),
                media_type: Some("text/x-diff".to_owned()),
            }],
            output_schema_override: Some(json!({"type": "object"})),
        };
        let encoded_turn = serde_json::to_string(&turn).expect("serialize TurnInput");
        let decoded_turn: TurnInput =
            serde_json::from_str(&encoded_turn).expect("deserialize TurnInput");
        assert_eq!(decoded_turn, turn);
    }

    #[test]
    fn all_interaction_kinds_and_request_round_trip() {
        let kinds = vec![
            InteractionKind::CommandApproval {
                command: vec![
                    "cargo".to_owned(),
                    "test".to_owned(),
                    "--workspace".to_owned(),
                ],
                cwd: Some("/tmp/work".to_owned()),
                reason: Some("Run workspace tests".to_owned()),
            },
            InteractionKind::FileChangeApproval {
                changes: vec![FileChangeEntry {
                    path: "src/lib.rs".to_owned(),
                    move_path: Some("src/core.rs".to_owned()),
                    kind: "rename_modify".to_owned(),
                    unified_diff: Some("--- a/src/lib.rs\n+++ b/src/core.rs\n".to_owned()),
                }],
                reason: Some("Refactor module".to_owned()),
            },
            InteractionKind::PermissionRequest {
                permissions: vec!["filesystem:read:/tmp/work".to_owned()],
                reason: Some("Inspect sibling directory".to_owned()),
            },
            InteractionKind::UserQuestion {
                questions: vec![UserQuestionItem {
                    id: "q-deploy-target".to_owned(),
                    header: Some("Target".to_owned()),
                    question: "Which environment?".to_owned(),
                    options: vec![
                        QuestionOption {
                            label: "staging".to_owned(),
                            description: Some("Pre-production cluster".to_owned()),
                        },
                        QuestionOption {
                            label: "prod".to_owned(),
                            description: None,
                        },
                    ],
                    allows_other: true,
                    is_secret: false,
                }],
            },
            InteractionKind::McpElicitation {
                server_name: "vault".to_owned(),
                message: "Confirm token scope".to_owned(),
                requested_schema: Some(
                    json!({"type": "object", "properties": {"scope": {"type": "string"}}}),
                ),
            },
            InteractionKind::Unsupported {
                original_kind: "vendor/customPrompt".to_owned(),
                reason: Some("unmapped vendor prompt".to_owned()),
                payload: json!({"raw": 123}),
            },
        ];

        for (idx, kind) in kinds.into_iter().enumerate() {
            let req = InteractionRequest {
                interaction_id: format!("req-{idx}"),
                turn_id: "turn-7".to_owned(),
                kind: kind.clone(),
                original_kind: format!("native/kind/{idx}"),
                title: format!("Interaction {idx}"),
                decisions: vec![
                    DecisionOption {
                        decision_id: "opt-allow-once".to_owned(),
                        label: "Allow once".to_owned(),
                        kind: DecisionKind::AllowOnce,
                    },
                    DecisionOption {
                        decision_id: "opt-deny".to_owned(),
                        label: "Deny".to_owned(),
                        kind: DecisionKind::DenyOnce,
                    },
                ],
                protected: idx == 3,
                response_schema: if idx == 4 {
                    Some(json!({"type": "object"}))
                } else {
                    None
                },
                max_response_bytes: if idx == 0 { None } else { Some(4096) },
            };

            let encoded = serde_json::to_string(&req).expect("serialize InteractionRequest");
            let decoded: InteractionRequest =
                serde_json::from_str(&encoded).expect("deserialize InteractionRequest");
            assert_eq!(decoded, req);
            assert_eq!(decoded.kind, kind);
        }

        let mut answers = BTreeMap::new();
        answers.insert("q-deploy-target".to_owned(), vec!["staging".to_owned()]);
        let answer = InteractionAnswer {
            interaction_id: "req-3".to_owned(),
            decision_id: "opt-submit".to_owned(),
            answers,
            payload: Some(json!({"note": "approved"})),
        };
        let ans_json = serde_json::to_string(&answer).expect("serialize InteractionAnswer");
        let ans_back: InteractionAnswer =
            serde_json::from_str(&ans_json).expect("deserialize InteractionAnswer");
        assert_eq!(ans_back, answer);
    }

    #[test]
    #[allow(deprecated)]
    fn capabilities_and_normalized_events_round_trip() {
        let caps = DriverCapabilities {
            driver_id: "driver-mock".to_owned(),
            cli_version: Some("1.2.3".to_owned()),
            available: true,
            unavailable_reason: None,
            models: vec![ModelDescriptor {
                id: "m-1".to_owned(),
                display_name: "Model One".to_owned(),
                efforts: vec!["low".to_owned(), "high".to_owned()],
            }],
            qualified_versions: Vec::new(),
            features: DriverFeatures {
                output_schema: OutputSchemaSupport::PromptValidated,
                model_scope: SettingScope::Session,
                effort_scope: SettingScope::PerTurn,
                interactive_approval: Some(true),
                mcp_injection: Some(true),
                resume: Some(true),
                non_persistent_history: Some(false),
                read_roots: Some(true),
                web_tool_mode: WebToolMode::SearchOnly,
                workspace_file_deletion: Some(false),
                caller_mcp_attach_verification: Some(true),
            },
            supports_effort: true,
            supports_interactive_approval: true,
            native_output_schema: false,
            supports_mcp_injection: true,
            supports_resume: true,
        };
        let caps_json = serde_json::to_string(&caps).expect("serialize DriverCapabilities");
        let caps_back: DriverCapabilities =
            serde_json::from_str(&caps_json).expect("deserialize DriverCapabilities");
        assert_eq!(caps_back, caps);

        let events = vec![
            NormalizedEvent::TurnStarted {
                turn_id: "t1".to_owned(),
            },
            NormalizedEvent::TextDelta {
                turn_id: "t1".to_owned(),
                item_id: Some("i1".to_owned()),
                delta: "hello".to_owned(),
            },
            NormalizedEvent::AssistantMessage {
                turn_id: "t1".to_owned(),
                item_id: Some("i1".to_owned()),
                text: "hello world".to_owned(),
                structured_output: Some(json!({"verdict": "ok"})),
            },
            NormalizedEvent::tool_activity(
                "t1".to_owned(),
                "tool-1".to_owned(),
                "shell",
                ToolActivityStatus::Completed,
                Some("tests passed".to_owned()),
                Some("cargo test".to_owned()),
                Some(0),
                vec!["src/lib.rs".to_owned()],
            ),
            NormalizedEvent::InteractionResolved {
                interaction_id: "req-1".to_owned(),
                turn_id: "t1".to_owned(),
                decision_id: Some("allow_once".to_owned()),
            },
            NormalizedEvent::Usage {
                turn_id: Some("t1".to_owned()),
                metrics: UsageMetrics {
                    input_tokens: Some(100),
                    output_tokens: Some(50),
                    cached_input_tokens: Some(20),
                    reasoning_tokens: Some(10),
                    total_cost_usd: Some(0.0125),
                },
            },
            NormalizedEvent::TurnCompleted {
                turn_id: "t1".to_owned(),
                status: TurnTerminalStatus::Completed,
                error: None,
            },
            NormalizedEvent::Error {
                turn_id: Some("t1".to_owned()),
                message: "transient upstream timeout".to_owned(),
                will_retry: true,
                error_kind: DriverErrorKind::Timeout,
                native_code: Some("UPSTREAM_TIMEOUT".to_owned()),
            },
            NormalizedEvent::SessionClosed {
                reason: Some("process exited cleanly".to_owned()),
            },
            NormalizedEvent::Unknown {
                event_type: "vendor_extension".to_owned(),
                payload: Some(json!({"extra": true})),
            },
        ];

        for event in events {
            let encoded = serde_json::to_string(&event).expect("serialize NormalizedEvent");
            let decoded: NormalizedEvent =
                serde_json::from_str(&encoded).expect("deserialize NormalizedEvent");
            assert_eq!(decoded, event);
        }
    }

    #[test]
    fn tolerant_reader_ignores_unknown_fields() {
        let raw_caps = json!({
            "driver_id": "mock",
            "cli_version": "2.0.0",
            "available": true,
            "unavailable_reason": null,
            "models": [
                {
                    "id": "m-next",
                    "display_name": "Next",
                    "efforts": ["high"],
                    "future_model_field": 999
                }
            ],
            "supports_effort": true,
            "supports_interactive_approval": true,
            "native_output_schema": true,
            "supports_mcp_injection": true,
            "supports_resume": true,
            "unrecognized_top_level_field": {"nested": [1, 2, 3]}
        });
        let parsed: DriverCapabilities =
            serde_json::from_value(raw_caps).expect("ignore unknown fields in DriverCapabilities");
        assert_eq!(parsed.driver_id, "mock");
        assert_eq!(parsed.models.len(), 1);

        let raw_event = json!({
            "type": "text_delta",
            "turn_id": "t-9",
            "delta": "chunk",
            "future_metadata": "ignored"
        });
        let event: NormalizedEvent =
            serde_json::from_value(raw_event).expect("ignore unknown fields in NormalizedEvent");
        assert_eq!(
            event,
            NormalizedEvent::TextDelta {
                turn_id: "t-9".to_owned(),
                item_id: None,
                delta: "chunk".to_owned(),
            }
        );
    }

    #[test]
    fn tolerant_reader_maps_unknown_enum_variants_and_rejects_malformed_known_tags() {
        let unknown_decision: DecisionKind =
            serde_json::from_value(json!("biometric_approve_forever"))
                .expect("unknown DecisionKind must deserialize to Unknown");
        assert_eq!(unknown_decision, DecisionKind::Unknown);

        let unknown_status: TurnTerminalStatus =
            serde_json::from_value(json!("rate_limited_paused"))
                .expect("unknown TurnTerminalStatus must deserialize to Unknown");
        assert_eq!(unknown_status, TurnTerminalStatus::Unknown);

        let unknown_tool_status: ToolActivityStatus =
            serde_json::from_value(json!("retrying_upstream"))
                .expect("unknown ToolActivityStatus must deserialize to Unknown");
        assert_eq!(unknown_tool_status, ToolActivityStatus::Unknown);

        let unknown_kind_obj: InteractionKind = serde_json::from_value(json!({
            "kind": "future_sandbox_upgrade",
            "detail": "kernel-cap"
        }))
        .expect("unknown InteractionKind object must deserialize to Unsupported");
        assert!(matches!(
            unknown_kind_obj,
            InteractionKind::Unsupported {
                ref original_kind,
                payload: Value::Object(_),
                ..
            } if original_kind == "future_sandbox_upgrade"
        ));

        let unknown_event: NormalizedEvent = serde_json::from_value(json!({
            "type": "future_provider_heartbeat",
            "turn_id": "t-3",
            "extra": 42
        }))
        .expect("unknown NormalizedEvent must deserialize to Unknown");
        assert!(matches!(
            unknown_event,
            NormalizedEvent::Unknown {
                ref event_type,
                payload: Some(_),
            } if event_type == "future_provider_heartbeat"
        ));

        // Strict on known tags: missing required field `command` on `command_approval` must fail.
        let malformed_known_kind = serde_json::from_value::<InteractionKind>(json!({
            "kind": "command_approval"
        }));
        assert!(
            malformed_known_kind.is_err(),
            "known InteractionKind tag missing required fields must fail"
        );

        let malformed_known_event = serde_json::from_value::<NormalizedEvent>(json!({
            "type": "error",
            "will_retry": false
        }));
        assert!(
            malformed_known_event.is_err(),
            "known NormalizedEvent tag missing required fields must fail"
        );
    }

    #[test]
    #[allow(deprecated)]
    fn revised_contract_types_tolerant_reader_and_defaults() {
        // Legacy DriverCapabilities JSON without `features` defaults cleanly and falls back to legacy booleans.
        let legacy_caps: DriverCapabilities = serde_json::from_value(json!({
            "driver_id": "legacy-driver",
            "available": true,
            "supports_effort": false,
            "supports_interactive_approval": true,
            "native_output_schema": true,
            "supports_mcp_injection": true,
            "supports_resume": false
        }))
        .expect("legacy DriverCapabilities without features");
        assert_eq!(legacy_caps.features, DriverFeatures::default());
        assert!(!legacy_caps.resume_supported());
        assert!(legacy_caps.mcp_injection_supported());
        assert!(legacy_caps.native_session_output_schema());
        assert_eq!(legacy_caps.effort_scope(), SettingScope::Unsupported);

        // Forward-compatible DriverCapabilities JSON carrying only `features` (omitting deprecated booleans).
        let modern_caps: DriverCapabilities = serde_json::from_value(json!({
            "driver_id": "modern-driver",
            "available": true,
            "features": {
                "output_schema": "native_per_turn",
                "effort_scope": "per_turn",
                "mcp_injection": true,
                "resume": true,
                "workspace_file_deletion": true
            }
        }))
        .expect("DriverCapabilities without deprecated booleans");
        assert!(modern_caps.resume_supported());
        assert!(modern_caps.mcp_injection_supported());
        assert!(modern_caps.native_session_output_schema());
        assert_eq!(modern_caps.effort_scope(), SettingScope::PerTurn);
        assert!(!modern_caps.supports_resume);

        // Structured features take precedence over deprecated booleans when populated.
        let features: DriverFeatures = serde_json::from_value(json!({
            "output_schema": "future_schema_mode",
            "model_scope": "future_scope",
            "effort_scope": "session",
            "web_tool_mode": "future_web_mode",
            "workspace_file_deletion": true,
            "unknown_extra": 123
        }))
        .expect("tolerant DriverFeatures");
        assert_eq!(features.output_schema, OutputSchemaSupport::Unknown);
        assert_eq!(features.model_scope, SettingScope::Unknown);
        assert_eq!(features.effort_scope, SettingScope::Session);
        assert_eq!(features.web_tool_mode, WebToolMode::Unknown);
        assert_eq!(features.workspace_file_deletion, Some(true));
        assert_eq!(features.resume, None);

        // SessionCapabilities round-trip and tolerant unknown fields/variants.
        let sess_caps: SessionCapabilities = serde_json::from_value(json!({
            "resume": false,
            "model_scope": "per_turn",
            "effort_scope": "unsupported",
            "output_schema": "native_per_turn",
            "modes": ["default"],
            "default_effort": "medium",
            "extra_session_field": true
        }))
        .expect("tolerant SessionCapabilities");
        assert_eq!(sess_caps.resume, Some(false));
        assert_eq!(sess_caps.effort_scope, SettingScope::Unsupported);
        assert_eq!(sess_caps.default_effort.as_deref(), Some("medium"));
        let sess_back: SessionCapabilities =
            serde_json::from_str(&serde_json::to_string(&sess_caps).unwrap()).unwrap();
        assert_eq!(sess_back, sess_caps);

        // DriverErrorKind tolerant reader and DriverError::classified metadata preservation.
        let unknown_kind: DriverErrorKind =
            serde_json::from_value(json!("unobserved_vendor_category"))
                .expect("unknown DriverErrorKind");
        assert_eq!(unknown_kind, DriverErrorKind::ProviderErrorUnknown);
        let err = DriverError::classified(
            DriverErrorKind::RateLimit,
            "rate limit hit",
            Some("rateLimitExceeded".to_owned()),
        );
        assert_eq!(err.kind(), DriverErrorKind::RateLimit);
        assert_eq!(err.native_code(), Some("rateLimitExceeded"));

        // Legacy NormalizedEvent::Error without error_kind/native_code defaults to ProviderErrorUnknown / None.
        let legacy_err_ev: NormalizedEvent = serde_json::from_value(json!({
            "type": "error",
            "message": "legacy fault"
        }))
        .expect("legacy error event");
        assert_eq!(
            legacy_err_ev,
            NormalizedEvent::Error {
                turn_id: None,
                message: "legacy fault".to_owned(),
                will_retry: false,
                error_kind: DriverErrorKind::ProviderErrorUnknown,
                native_code: None,
            }
        );

        // ExitProof round-trip, default unknown, strict known tags, and tolerant unknown tags.
        assert_eq!(
            ExitProof::unknown(),
            ExitProof {
                pgid: None,
                leader_exit: LeaderExitStatus::Unknown,
                pgid_empty: PgidEmptyStatus::Unknown,
            }
        );
        let proof = ExitProof {
            pgid: Some(4242),
            leader_exit: LeaderExitStatus::Signal { signal: 9 },
            pgid_empty: PgidEmptyStatus::Empty,
        };
        let proof_back: ExitProof =
            serde_json::from_str(&serde_json::to_string(&proof).unwrap()).unwrap();
        assert_eq!(proof_back, proof);
        let tolerant_proof: ExitProof = serde_json::from_value(json!({
            "pgid": 77,
            "leader_exit": {"kind": "future_exit", "detail": 1},
            "pgid_empty": "future_pgid_state",
            "extra": "ignored"
        }))
        .expect("tolerant ExitProof");
        assert_eq!(tolerant_proof.leader_exit, LeaderExitStatus::Unknown);
        assert_eq!(tolerant_proof.pgid_empty, PgidEmptyStatus::Unknown);
        assert!(
            serde_json::from_value::<LeaderExitStatus>(json!({"kind": "code"})).is_err(),
            "known LeaderExitStatus::Code missing `code` must fail"
        );

        // TurnAck tolerant reader and effort_applied.
        let legacy_ack: TurnAck = serde_json::from_value(json!({"turn_id": "t-1"})).unwrap();
        assert_eq!(legacy_ack, TurnAck::new("t-1"));
        let ack_applied = TurnAck {
            turn_id: "t-2".to_owned(),
            effort_applied: Some(false),
        };
        let ack_back: TurnAck =
            serde_json::from_str(&serde_json::to_string(&ack_applied).unwrap()).unwrap();
        assert_eq!(ack_back, ack_applied);
    }

    #[test]
    fn constraints_and_effective_settings_wire_shapes_and_tolerant_reader() {
        let constraints = SessionConstraints {
            write_scope: Some(Constraint::required(WriteScope::WorkspaceOnly)),
            read_scope: Some(Constraint::optional(ReadScope::WorkspaceOnly)),
            read_roots: Some(Constraint::optional(vec!["/extra/ro".to_owned()])),
            network_access: Some(Constraint::required(false)),
            non_persistent_history: Some(Constraint::optional(true)),
            tool_surface: Some(Constraint::required(ToolSurfaceConstraint {
                native_tools: NativeToolGroup::WorkspaceFiles,
                allowed_mcp_servers: vec!["dolgorae".to_owned()],
            })),
            config_isolation: Some(Constraint::required(true)),
            web_search: Some(Constraint::optional(false)),
        };
        assert!(!constraints.is_empty());
        assert!(SessionConstraints::default().is_empty());
        let c_val = serde_json::to_value(&constraints).expect("serialize SessionConstraints");
        assert_eq!(
            c_val["write_scope"],
            json!({ "value": "workspace_only", "required": true })
        );
        assert_eq!(
            c_val["read_scope"],
            json!({ "value": "workspace_only", "required": false })
        );
        assert_eq!(
            c_val["read_roots"],
            json!({ "value": ["/extra/ro"], "required": false })
        );
        assert_eq!(
            c_val["network_access"],
            json!({ "value": false, "required": true })
        );
        assert_eq!(
            c_val["non_persistent_history"],
            json!({ "value": true, "required": false })
        );
        assert_eq!(
            c_val["tool_surface"],
            json!({
                "value": {
                    "native_tools": "workspace_files",
                    "allowed_mcp_servers": ["dolgorae"]
                },
                "required": true
            })
        );
        assert_eq!(
            c_val["config_isolation"],
            json!({ "value": true, "required": true })
        );
        assert_eq!(
            c_val["web_search"],
            json!({ "value": false, "required": false })
        );
        let c_back: SessionConstraints = serde_json::from_value(c_val).expect("round-trip");
        assert_eq!(c_back, constraints);

        // Unknown constraint keys or unknown Constraint<T> fields MUST fail closed.
        assert!(
            serde_json::from_value::<SessionConstraints>(json!({
                "unknown_constraint": { "value": false, "required": true }
            }))
            .is_err()
        );
        assert!(
            serde_json::from_value::<SessionConstraints>(json!({
                "network": { "value": false, "required": true }
            }))
            .is_err()
        );
        assert!(
            serde_json::from_value::<SessionConstraints>(json!({
                "tool_surface": {
                    "value": { "native_tools": "workspace_files", "extra": 1 },
                    "required": true
                }
            }))
            .is_err()
        );
        assert!(
            serde_json::from_value::<Constraint<bool>>(json!({
                "value": false,
                "required": true,
                "extra": 1
            }))
            .is_err()
        );

        // Default EffectiveSettings serializes explicit `"value": null` for unobserved fields
        // and `"value": "unknown"` (never null) for `auth_mode`.
        let default_eff = EffectiveSettings::default();
        let eff_val = serde_json::to_value(&default_eff).expect("serialize EffectiveSettings");
        assert_eq!(
            eff_val["write_scope"],
            json!({ "value": null, "evidence": "unverified" })
        );
        assert_eq!(
            eff_val["read_scope"],
            json!({ "value": null, "evidence": "unverified" })
        );
        assert_eq!(
            eff_val["auth_mode"],
            json!({ "value": "unknown", "evidence": "unverified" })
        );
        assert!(
            !eff_val["auth_mode"]["value"].is_null(),
            "auth_mode value must never be null"
        );

        // Tolerant reader maps unknown evidence/auth_mode variants cleanly and ignores extra fields.
        let tolerant: EffectiveSettings = serde_json::from_value(json!({
            "working_directory": { "value": "/work", "evidence": "future_evidence" },
            "auth_mode": { "value": "future_billing_mode", "evidence": "provider_reported" },
            "approval_behavior": {
                "value": {
                    "policy": "auto_deny",
                    "provider_policy": "untrusted",
                    "denied_interactions_count": 3,
                    "future_field": true
                },
                "evidence": "provider_reported"
            },
            "driver_binary": {
                "value": {
                    "path": "/usr/local/bin/sample",
                    "sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "version": "1.0.0",
                    "qualified": false
                },
                "evidence": "dolgorae_enforced"
            },
            "output_schema": {
                "value": { "configured": true, "native_enforcement": false },
                "evidence": "dolgorae_enforced"
            },
            "future_setting": { "value": 1, "evidence": "unverified" }
        }))
        .expect("tolerant EffectiveSettings");
        assert_eq!(
            tolerant.working_directory,
            EffectiveSetting::unverified(Some("/work".to_owned()))
        );
        assert_eq!(
            tolerant.auth_mode,
            EffectiveAuthMode::provider_reported(AuthMode::Unknown)
        );
        assert_eq!(
            tolerant
                .approval_behavior
                .value
                .as_ref()
                .map(|v| v.denied_interactions_count),
            Some(3)
        );
        assert_eq!(
            tolerant.output_schema,
            EffectiveSetting::dolgorae_enforced(OutputSchemaReport {
                configured: true,
                native_enforcement: false,
            })
        );
        assert_eq!(
            tolerant.driver_binary.value.as_ref().map(|b| b.qualified),
            Some(false)
        );

        // Legacy DriverCapabilities without `qualified_versions` defaults to empty vec.
        let legacy_caps: DriverCapabilities = serde_json::from_value(json!({
            "driver_id": "sample",
            "available": true
        }))
        .expect("legacy DriverCapabilities");
        assert!(legacy_caps.qualified_versions.is_empty());
    }

    #[test]
    fn tool_surface_web_search_three_way_decoupling_and_config_isolation_groups() {
        // Group 1 enforced on required: true while partial Group 2 does not fail creation.
        let eff = EffectiveSettings {
            network_access: EffectiveSetting::provider_reported(false),
            tool_surface: EffectiveSetting::dolgorae_enforced(ToolSurfaceReport {
                native_tools: Some(NativeToolGroup::WorkspaceFiles),
                allowed_mcp_servers: vec!["srv_b".to_owned(), "srv_a".to_owned()],
                form: ToolSurfaceForm::Contained,
                enforcer: ToolSurfaceEnforcer::Provider,
                remaining_native_tools: vec!["apply_patch".to_owned(), "search_web".to_owned()],
            }),
            web_search: EffectiveSetting::provider_reported(true),
            config_isolation: ConfigIsolationReport {
                group_1: EffectiveSetting::dolgorae_enforced(ConfigIsolationGroup1 {
                    isolated: true,
                    hooks_removed: true,
                    plugins_removed: true,
                    user_mcp_servers_removed: true,
                    disabled_plugin_ids: vec![],
                    disabled_user_mcp_servers: vec!["ambient".to_owned()],
                }),
                group_2: EffectiveSetting::provider_reported(ConfigIsolationGroup2 {
                    isolated: false,
                    instructions_removed: false,
                    memory_removed: true,
                    skills_removed: false,
                    loaded_instruction_sources: vec!["/home/user/.config/AGENTS.md".to_owned()],
                    remaining_skills: vec!["skill-a".to_owned()],
                }),
            },
            ..EffectiveSettings::default()
        };

        // Path (b): web_search: { value: false, required: false } decouples unremovable web_search
        // from tool_surface and network_access; order/duplicate-insensitive allowed_mcp_servers passes.
        let decoupled_req = SessionConstraints {
            network_access: Some(Constraint::required(false)),
            tool_surface: Some(Constraint::required(ToolSurfaceConstraint {
                native_tools: NativeToolGroup::WorkspaceFiles,
                allowed_mcp_servers: vec![
                    "srv_a".to_owned(),
                    "srv_b".to_owned(),
                    "srv_a".to_owned(),
                ],
            })),
            config_isolation: Some(Constraint::required(true)),
            web_search: Some(Constraint::optional(false)),
            ..SessionConstraints::default()
        };
        assert!(ToolSurfaceReport::web_search_decoupled(&decoupled_req));
        let mut eff_b = eff.clone();
        validate_session_constraints(&decoupled_req, &mut eff_b)
            .expect("decoupled web_search keeps tool_surface, network_access, and Group 1 valid");
        assert_eq!(eff_b.web_search, EffectiveSetting::unverified(Some(true)));
        assert_eq!(
            eff_b.tool_surface.evidence,
            SettingEvidence::DolgoraeEnforced
        );
        assert_eq!(
            eff_b.network_access.evidence,
            SettingEvidence::ProviderReported
        );
        assert_eq!(
            eff_b.config_isolation.group_1.evidence,
            SettingEvidence::DolgoraeEnforced
        );
        assert_eq!(
            eff_b.config_isolation.group_2.evidence,
            SettingEvidence::ProviderReported
        );
        assert!(
            !eff_b
                .config_isolation
                .group_2
                .value
                .as_ref()
                .expect("group_2")
                .isolated
        );

        // Path (c): web_search: { value: false, required: true } fails with Unsupported.
        let req_ws_off = SessionConstraints {
            web_search: Some(Constraint::required(false)),
            ..decoupled_req.clone()
        };
        assert!(!ToolSurfaceReport::web_search_decoupled(&req_ws_off));
        assert!(matches!(
            validate_session_constraints(&req_ws_off, &mut eff.clone()),
            Err(DriverError::Unsupported(_))
        ));

        // Path (a): restricted tool_surface + web_search: None + effective web_search == Some(true)
        // violates tool_surface (required -> Unsupported, optional -> tool_surface unverified).
        let req_implicit_ws_off = SessionConstraints {
            tool_surface: Some(Constraint::required(ToolSurfaceConstraint {
                native_tools: NativeToolGroup::WorkspaceFiles,
                allowed_mcp_servers: vec!["srv_a".to_owned(), "srv_b".to_owned()],
            })),
            web_search: None,
            ..SessionConstraints::default()
        };
        assert!(matches!(
            validate_session_constraints(&req_implicit_ws_off, &mut eff.clone()),
            Err(DriverError::Unsupported(_))
        ));
        let opt_implicit_ws_off = SessionConstraints {
            tool_surface: Some(Constraint::optional(ToolSurfaceConstraint {
                native_tools: NativeToolGroup::WorkspaceFiles,
                allowed_mcp_servers: vec!["srv_a".to_owned(), "srv_b".to_owned()],
            })),
            web_search: None,
            ..SessionConstraints::default()
        };
        let mut eff_a_opt = eff.clone();
        validate_session_constraints(&opt_implicit_ws_off, &mut eff_a_opt)
            .expect("optional tool_surface mismatch proceeds");
        assert_eq!(eff_a_opt.tool_surface.evidence, SettingEvidence::Unverified);

        // Unallowed MCP server in effective tool_surface fails required tool_surface.
        let strict_mcp = SessionConstraints {
            tool_surface: Some(Constraint::required(ToolSurfaceConstraint {
                native_tools: NativeToolGroup::WorkspaceFiles,
                allowed_mcp_servers: vec!["srv_a".to_owned()],
            })),
            web_search: Some(Constraint::optional(false)),
            ..SessionConstraints::default()
        };
        assert!(matches!(
            validate_session_constraints(&strict_mcp, &mut eff.clone()),
            Err(DriverError::Unsupported(_))
        ));

        // Full tool_surface accepts ToolSurfaceForm::Unrestricted.
        let mut eff_full = EffectiveSettings {
            tool_surface: EffectiveSetting::dolgorae_enforced(ToolSurfaceReport {
                native_tools: Some(NativeToolGroup::Full),
                allowed_mcp_servers: vec![],
                form: ToolSurfaceForm::Unrestricted,
                enforcer: ToolSurfaceEnforcer::Provider,
                remaining_native_tools: vec!["shell".to_owned()],
            }),
            ..EffectiveSettings::default()
        };
        let req_full = SessionConstraints {
            tool_surface: Some(Constraint::required(ToolSurfaceConstraint {
                native_tools: NativeToolGroup::Full,
                allowed_mcp_servers: vec![],
            })),
            ..SessionConstraints::default()
        };
        validate_session_constraints(&req_full, &mut eff_full)
            .expect("full tool_surface accepts Unrestricted form");

        // config_isolation: { value: false, required: true } succeeds when Group 1 is verified non-isolated
        // and fails when Group 1 is isolated or unverified.
        let req_no_iso = SessionConstraints {
            config_isolation: Some(Constraint::required(false)),
            ..SessionConstraints::default()
        };
        assert!(matches!(
            validate_session_constraints(&req_no_iso, &mut eff.clone()),
            Err(DriverError::Unsupported(_))
        ));
        let mut eff_not_iso = EffectiveSettings {
            config_isolation: ConfigIsolationReport {
                group_1: EffectiveSetting::dolgorae_enforced(ConfigIsolationGroup1 {
                    isolated: false,
                    ..ConfigIsolationGroup1::default()
                }),
                group_2: EffectiveSetting::unverified_null(),
            },
            ..EffectiveSettings::default()
        };
        validate_session_constraints(&req_no_iso, &mut eff_not_iso)
            .expect("config_isolation=false succeeds when Group 1 verified non-isolated");

        // Incomplete Group 1 (user_mcp_servers_removed=false) fails config_isolation=true required.
        let mut eff_partial_g1 = eff;
        eff_partial_g1
            .config_isolation
            .group_1
            .value
            .as_mut()
            .expect("g1")
            .user_mcp_servers_removed = false;
        let req_iso = SessionConstraints {
            config_isolation: Some(Constraint::required(true)),
            ..SessionConstraints::default()
        };
        assert!(matches!(
            validate_session_constraints(&req_iso, &mut eff_partial_g1),
            Err(DriverError::Unsupported(_))
        ));
    }

    #[test]
    fn evaluate_interaction_full_policy_matrix() {
        let ws = Path::new("/work/repo");
        let cmd_in = InteractionKind::CommandApproval {
            command: vec!["cargo".to_owned(), "test".to_owned()],
            cwd: Some("/work/repo/crates".to_owned()),
            reason: None,
        };
        let cmd_out = InteractionKind::CommandApproval {
            command: vec!["ls".to_owned()],
            cwd: Some("/etc".to_owned()),
            reason: None,
        };
        let file_in = InteractionKind::FileChangeApproval {
            changes: vec![FileChangeEntry {
                path: "src/lib.rs".to_owned(),
                move_path: Some("src/core.rs".to_owned()),
                kind: "modify".to_owned(),
                unified_diff: None,
            }],
            reason: None,
        };
        let file_escape = InteractionKind::FileChangeApproval {
            changes: vec![FileChangeEntry {
                path: "../outside.txt".to_owned(),
                move_path: None,
                kind: "modify".to_owned(),
                unified_diff: None,
            }],
            reason: None,
        };
        let file_abs_outside = InteractionKind::FileChangeApproval {
            changes: vec![FileChangeEntry {
                path: "/tmp/evil.sh".to_owned(),
                move_path: None,
                kind: "create".to_owned(),
                unified_diff: None,
            }],
            reason: None,
        };
        let perm = InteractionKind::PermissionRequest {
            permissions: vec!["network:egress".to_owned()],
            reason: None,
        };
        let question = InteractionKind::UserQuestion {
            questions: vec![UserQuestionItem {
                id: "q1".to_owned(),
                header: None,
                question: "Token?".to_owned(),
                options: vec![],
                allows_other: true,
                is_secret: true,
            }],
        };
        let elicit = InteractionKind::McpElicitation {
            server_name: "vault".to_owned(),
            message: "Approve".to_owned(),
            requested_schema: None,
        };
        let unsupported = InteractionKind::Unsupported {
            original_kind: "vendor/x".to_owned(),
            reason: None,
            payload: json!({}),
        };

        let all_kinds = [
            ("cmd_in", &cmd_in),
            ("cmd_out", &cmd_out),
            ("file_in", &file_in),
            ("file_escape", &file_escape),
            ("file_abs_outside", &file_abs_outside),
            ("perm", &perm),
            ("question", &question),
            ("elicit", &elicit),
            ("unsupported", &unsupported),
        ];
        let accesses = [AccessMode::ReadOnly, AccessMode::WorkspaceWrite];
        let policies = [
            ApprovalPolicy::Interactive,
            ApprovalPolicy::AutoDeny,
            ApprovalPolicy::AutoApproveScoped,
        ];
        let sandboxes = [false, true];

        for (label, kind) in all_kinds {
            for access in accesses {
                for policy in policies {
                    for os_sandboxed in sandboxes {
                        let got = evaluate_interaction(kind, access, policy, ws, os_sandboxed);

                        // Invariant: auto policies NEVER return Ask.
                        if matches!(
                            policy,
                            ApprovalPolicy::AutoDeny | ApprovalPolicy::AutoApproveScoped
                        ) {
                            assert!(
                                !matches!(got, AutoDecision::Ask),
                                "auto policy returned Ask for ({label}, {access:?}, {policy:?}, {os_sandboxed})"
                            );
                        }

                        // Invariant: ReadOnly ALWAYS denies FileChangeApproval.
                        if access == AccessMode::ReadOnly
                            && matches!(kind, InteractionKind::FileChangeApproval { .. })
                        {
                            assert!(
                                matches!(got, AutoDecision::Deny { .. }),
                                "ReadOnly must deny FileChangeApproval for ({label}, {policy:?}, {os_sandboxed})"
                            );
                            continue;
                        }

                        match policy {
                            ApprovalPolicy::AutoDeny => {
                                assert!(matches!(got, AutoDecision::Deny { .. }));
                            }
                            ApprovalPolicy::Interactive => {
                                assert_eq!(got, AutoDecision::Ask);
                            }
                            ApprovalPolicy::AutoApproveScoped => {
                                let expect_allow = match label {
                                    "file_in" => access == AccessMode::WorkspaceWrite,
                                    "cmd_in" => os_sandboxed,
                                    _ => false,
                                };
                                if expect_allow {
                                    assert_eq!(
                                        got,
                                        AutoDecision::Allow,
                                        "expected Allow for ({label}, {access:?}, {policy:?}, {os_sandboxed})"
                                    );
                                } else {
                                    assert!(
                                        matches!(got, AutoDecision::Deny { .. }),
                                        "expected Deny for ({label}, {access:?}, {policy:?}, {os_sandboxed})"
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn mcp_server_injection_redacts_env_in_debug_and_rejects_unknown_fields() {
        let secret = "SUPER_SECRET_MCP_VALUE_999";
        let server = McpServerInjection {
            name: "docs".to_owned(),
            command: PathBuf::from("/usr/bin/mcp-docs"),
            args: vec!["--stdio".to_owned()],
            env: BTreeMap::from([("API_SECRET".to_owned(), secret.to_owned())]),
        };
        let dbg = format!("{server:?}");
        assert!(!dbg.contains(secret), "Debug leaked env secret: {dbg}");
        assert!(
            dbg.contains("API_SECRET"),
            "Debug should retain env key: {dbg}"
        );
        assert!(
            dbg.contains("[REDACTED]"),
            "Debug should mark redacted value: {dbg}"
        );

        let unknown = serde_json::from_str::<McpServerInjection>(
            r#"{"name":"docs","command":"/bin/echo","transport":"sse"}"#,
        );
        assert!(unknown.is_err(), "unknown field must fail deserialization");
    }

    #[test]
    fn validate_caller_mcp_servers_rejects_invalid_and_accepts_valid() {
        let valid = vec![McpServerInjection {
            name: "docs".to_owned(),
            command: PathBuf::from("/usr/bin/mcp-docs"),
            args: vec![],
            env: BTreeMap::from([("TOKEN".to_owned(), "secret-val".to_owned())]),
        }];
        assert!(validate_caller_mcp_servers(&valid).is_ok());

        for bad_name in ["", "   ", " docs", "docs ", INTERNAL_MAILBOX_MCP_SERVER] {
            let mut bad = valid.clone();
            bad[0].name = bad_name.to_owned();
            assert!(
                validate_caller_mcp_servers(&bad).is_err(),
                "expected rejection for name {bad_name:?}"
            );
        }

        let dup = vec![valid[0].clone(), valid[0].clone()];
        assert!(validate_caller_mcp_servers(&dup).is_err());

        let mut empty_cmd = valid.clone();
        empty_cmd[0].command = PathBuf::from("   ");
        assert!(validate_caller_mcp_servers(&empty_cmd).is_err());

        let mut bad_env = valid.clone();
        bad_env[0]
            .env
            .insert("BAD=KEY".to_owned(), "SECRET_NEVER_ECHOED".to_owned());
        let err = validate_caller_mcp_servers(&bad_env).expect_err("bad env key");
        assert!(!err.contains("SECRET_NEVER_ECHOED"));
    }

    #[test]
    fn evaluate_interaction_with_mcp_allow_matrix() {
        let ws = Path::new("/work/repo");
        let injected = vec![
            McpServerInjection {
                name: INTERNAL_MAILBOX_MCP_SERVER.to_owned(),
                command: PathBuf::from("dolgorae"),
                args: vec![],
                env: BTreeMap::new(),
            },
            McpServerInjection {
                name: "docs".to_owned(),
                command: PathBuf::from("mcp-docs"),
                args: vec![],
                env: BTreeMap::new(),
            },
        ];
        let allowed = mcp_allow_rule_servers(&injected);
        assert_eq!(allowed, vec!["docs".to_owned(), "dolgorae".to_owned()]);

        let caller_elicit = InteractionKind::McpElicitation {
            server_name: "docs".to_owned(),
            message: "Read doc".to_owned(),
            requested_schema: None,
        };
        let mailbox_elicit = InteractionKind::McpElicitation {
            server_name: INTERNAL_MAILBOX_MCP_SERVER.to_owned(),
            message: "Send mailbox".to_owned(),
            requested_schema: None,
        };
        let ambient_elicit = InteractionKind::McpElicitation {
            server_name: "ambient_user_srv".to_owned(),
            message: "Ambient call".to_owned(),
            requested_schema: None,
        };
        let caller_empty_obj = InteractionKind::McpElicitation {
            server_name: "docs".to_owned(),
            message: "Confirm empty object schema".to_owned(),
            requested_schema: Some(json!({ "type": "object" })),
        };
        let caller_form_props = InteractionKind::McpElicitation {
            server_name: "docs".to_owned(),
            message: "Enter token".to_owned(),
            requested_schema: Some(json!({
                "type": "object",
                "properties": { "token": { "type": "string" } },
                "required": ["token"]
            })),
        };
        let caller_form_req_only = InteractionKind::McpElicitation {
            server_name: "docs".to_owned(),
            message: "Enter field".to_owned(),
            requested_schema: Some(json!({ "type": "object", "required": ["field"] })),
        };
        let caller_non_obj_schema = InteractionKind::McpElicitation {
            server_name: "docs".to_owned(),
            message: "Non-object schema".to_owned(),
            requested_schema: Some(json!("string")),
        };
        let empty_server_elicit = InteractionKind::McpElicitation {
            server_name: String::new(),
            message: "Missing serverName".to_owned(),
            requested_schema: None,
        };

        assert!(is_approval_only_elicitation_schema(None));
        assert!(is_approval_only_elicitation_schema(Some(&json!({
            "type": "object"
        }))));
        assert!(is_approval_only_elicitation_schema(Some(&json!({
            "type": "object",
            "properties": {},
            "required": []
        }))));
        assert!(is_approval_only_elicitation_schema(Some(&json!({
            "type": "object",
            "properties": null,
            "required": null
        }))));
        assert!(!is_approval_only_elicitation_schema(Some(&json!({
            "type": "object",
            "properties": { "x": { "type": "string" } }
        }))));
        assert!(!is_approval_only_elicitation_schema(Some(&json!({
            "type": "object",
            "required": ["x"]
        }))));
        assert!(!is_approval_only_elicitation_schema(Some(&json!([]))));

        for access in [AccessMode::ReadOnly, AccessMode::WorkspaceWrite] {
            for policy in [
                ApprovalPolicy::Interactive,
                ApprovalPolicy::AutoDeny,
                ApprovalPolicy::AutoApproveScoped,
            ] {
                for allowed_kind in [&caller_elicit, &caller_empty_obj, &mailbox_elicit] {
                    assert_eq!(
                        evaluate_interaction_with_mcp_allow(
                            allowed_kind,
                            access,
                            policy,
                            ws,
                            false,
                            &allowed,
                        ),
                        AutoDecision::Allow
                    );
                }
                for non_bypass in [
                    &ambient_elicit,
                    &empty_server_elicit,
                    &caller_form_props,
                    &caller_form_req_only,
                    &caller_non_obj_schema,
                ] {
                    let got = evaluate_interaction_with_mcp_allow(
                        non_bypass, access, policy, ws, false, &allowed,
                    );
                    match policy {
                        ApprovalPolicy::Interactive => assert_eq!(got, AutoDecision::Ask),
                        ApprovalPolicy::AutoDeny | ApprovalPolicy::AutoApproveScoped => {
                            assert!(matches!(got, AutoDecision::Deny { .. }));
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn enforce_read_roots_matrix() {
        let only_roots = SessionConstraints {
            read_roots: Some(Constraint::optional(vec!["/a".into()])),
            ..SessionConstraints::default()
        };
        assert!(!only_roots.is_empty());

        // Legacy JSON missing `read_roots` deserializes safely to defaults.
        let legacy_eff: EffectiveSettings = serde_json::from_str("{}").expect("legacy eff");
        assert_eq!(legacy_eff.read_roots, EffectiveSetting::unverified_null());
        let legacy_c: SessionConstraints = serde_json::from_str("{}").expect("legacy constraints");
        assert!(legacy_c.read_roots.is_none());

        // Unknown field inside `read_roots` constraint object fails deserialization.
        assert!(
            serde_json::from_str::<SessionConstraints>(
                r#"{"read_roots":{"value":["/a"],"required":false,"extra":1}}"#
            )
            .is_err()
        );

        // Empty `read_roots: []` preserves ProviderReported([]) and upgrades None/Unverified to dolgorae_enforced([]).
        let req_empty = SessionConstraints {
            read_roots: Some(Constraint::required(Vec::new())),
            ..SessionConstraints::default()
        };
        let mut eff_prov_empty = EffectiveSettings {
            read_roots: EffectiveSetting::provider_reported(Vec::new()),
            ..EffectiveSettings::default()
        };
        validate_session_constraints(&req_empty, &mut eff_prov_empty).expect("prov empty ok");
        assert_eq!(
            eff_prov_empty.read_roots,
            EffectiveSetting::provider_reported(Vec::new())
        );

        let mut eff_default = EffectiveSettings::default();
        validate_session_constraints(&req_empty, &mut eff_default).expect("default empty ok");
        assert_eq!(
            eff_default.read_roots,
            EffectiveSetting::dolgorae_enforced(Vec::new())
        );

        // Empty requested vs non-empty actual fails required: true and downgrades required: false.
        let mut eff_unexpected = EffectiveSettings {
            read_roots: EffectiveSetting::provider_reported(vec!["/unexpected".into()]),
            ..EffectiveSettings::default()
        };
        assert!(matches!(
            validate_session_constraints(&req_empty, &mut eff_unexpected),
            Err(DriverError::Unsupported(_))
        ));
        let opt_empty = SessionConstraints {
            read_roots: Some(Constraint::optional(Vec::new())),
            ..SessionConstraints::default()
        };
        validate_session_constraints(&opt_empty, &mut eff_unexpected).expect("opt empty");
        assert_eq!(
            eff_unexpected.read_roots.evidence,
            SettingEvidence::Unverified
        );

        // Non-empty requested matches regardless of order when evidence != Unverified.
        let req_two = SessionConstraints {
            read_roots: Some(Constraint::required(vec!["/a".into(), "/b".into()])),
            ..SessionConstraints::default()
        };
        let mut eff_two = EffectiveSettings {
            read_roots: EffectiveSetting::dolgorae_enforced(vec!["/b".into(), "/a".into()]),
            ..EffectiveSettings::default()
        };
        validate_session_constraints(&req_two, &mut eff_two).expect("set match succeeds");
        assert_eq!(
            eff_two.read_roots.evidence,
            SettingEvidence::DolgoraeEnforced
        );

        // Non-empty requested fails required: true when missing/unverified/partial, downgrades required: false.
        for bad_eff in [
            EffectiveSetting::unverified_null(),
            EffectiveSetting::unverified(Some(vec!["/a".into(), "/b".into()])),
            EffectiveSetting::dolgorae_enforced(vec!["/a".into()]),
        ] {
            let mut e_req = EffectiveSettings {
                read_roots: bad_eff.clone(),
                ..EffectiveSettings::default()
            };
            assert!(matches!(
                validate_session_constraints(&req_two, &mut e_req),
                Err(DriverError::Unsupported(_))
            ));
            let opt_two = SessionConstraints {
                read_roots: Some(Constraint::optional(vec!["/a".into(), "/b".into()])),
                ..SessionConstraints::default()
            };
            let mut e_opt = EffectiveSettings {
                read_roots: bad_eff,
                ..EffectiveSettings::default()
            };
            validate_session_constraints(&opt_two, &mut e_opt).expect("opt proceeds");
            assert_eq!(e_opt.read_roots.evidence, SettingEvidence::Unverified);
        }
    }

    #[test]
    fn task136_tool_activity_extended_round_trip_and_tolerant_reader() {
        // 1. Legacy 8-field JSON deserializes cleanly with default additive fields.
        let legacy: NormalizedEvent = serde_json::from_value(json!({
            "type": "tool_activity",
            "turn_id": "t-legacy",
            "item_id": "i-legacy",
            "tool_name": "command_execution",
            "status": "completed",
            "summary": "ok",
            "command": "echo hi",
            "exit_status": 0,
            "paths": ["src/lib.rs"]
        }))
        .expect("legacy tool_activity must deserialize");
        assert_eq!(
            legacy,
            NormalizedEvent::tool_activity(
                "t-legacy".into(),
                "i-legacy".into(),
                "command_execution",
                ToolActivityStatus::Completed,
                Some("ok".into()),
                Some("echo hi".into()),
                Some(0),
                vec!["src/lib.rs".into()],
            )
        );

        // Minimal tool_activity omits empty/None additive fields on serialization.
        let legacy_val = serde_json::to_value(&legacy).expect("serialize legacy");
        assert!(legacy_val.get("mcp_server").is_none());
        assert!(legacy_val.get("paths_read").is_none());
        assert!(legacy_val.get("paths_written").is_none());
        assert!(legacy_val.get("query").is_none());
        assert!(legacy_val.get("urls").is_none());
        assert!(legacy_val.get("outcome").is_none());
        assert!(legacy_val.get("timestamp").is_none());
        assert!(legacy_val.get("denied").is_none());

        // 2. Extended event with all TASK-136 fields round-trips losslessly.
        let extended = NormalizedEvent::tool_activity(
            "t-ext".into(),
            "i-ext".into(),
            "web_search",
            ToolActivityStatus::Failed,
            Some("blocked".into()),
            None,
            None,
            vec!["src/a.rs".into()],
        )
        .with_tool_details(ToolActivityDetails {
            mcp_server: Some("docs_mcp".into()),
            paths_read: vec!["README.md".into()],
            paths_written: vec!["src/a.rs".into(), "src/b.rs".into()],
            query: Some("sqlite wal".into()),
            urls: vec!["https://sqlite.org/wal.html".into()],
            outcome: Some(ToolActivityOutcome::Denied),
            timestamp: Some("2026-12-04T12:00:00Z".into()),
            denied: Some(DeniedToolRequest {
                kind: "web_search".into(),
                title: Some("Web search blocked".into()),
                requested: Some("sqlite wal".into()),
                reason: Some("declined".into()),
            }),
        });
        let encoded = serde_json::to_string(&extended).expect("serialize extended");
        let decoded: NormalizedEvent =
            serde_json::from_str(&encoded).expect("deserialize extended");
        assert_eq!(decoded, extended);

        // 3. Tolerant reader: unknown outcome -> Unknown, extra fields ignored.
        let future: NormalizedEvent = serde_json::from_value(json!({
            "type": "tool_activity",
            "turn_id": "t-fut",
            "item_id": "i-fut",
            "tool_name": "lookup",
            "status": "completed",
            "outcome": "throttled_future_variant",
            "mcp_server": "srv",
            "denied": {
                "kind": "command_approval",
                "requested": "rm -rf /",
                "future_denied_key": 123
            },
            "future_top_level_key": ["ignored"]
        }))
        .expect("future tolerant tool_activity must deserialize");
        match future {
            NormalizedEvent::ToolActivity {
                mcp_server,
                outcome,
                denied,
                ..
            } => {
                assert_eq!(mcp_server.as_deref(), Some("srv"));
                assert_eq!(outcome, Some(ToolActivityOutcome::Unknown));
                let d = denied.expect("denied present");
                assert_eq!(d.kind, "command_approval");
                assert_eq!(d.requested.as_deref(), Some("rm -rf /"));
            }
            other => panic!("unexpected event: {other:?}"),
        }

        // 4. Default outcome derivation covers every ToolActivityStatus variant.
        assert_eq!(
            ToolActivityOutcome::from_status(ToolActivityStatus::Started),
            ToolActivityOutcome::Started
        );
        assert_eq!(
            ToolActivityOutcome::from_status(ToolActivityStatus::Completed),
            ToolActivityOutcome::Completed
        );
        assert_eq!(
            ToolActivityOutcome::from_status(ToolActivityStatus::Failed),
            ToolActivityOutcome::Failed
        );
        assert_eq!(
            ToolActivityOutcome::from_status(ToolActivityStatus::Delta),
            ToolActivityOutcome::Unknown
        );
        assert_eq!(
            ToolActivityOutcome::from_status(ToolActivityStatus::Unknown),
            ToolActivityOutcome::Unknown
        );
    }
}
