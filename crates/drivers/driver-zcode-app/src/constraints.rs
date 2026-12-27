//! Decides which session constraints hold and what ZCode is started with (`ADR-005` Decision 9).
//!
//! [`SessionPlan::new`] only computes. `launch` applies its result, and the tests below check it as
//! a table. A constraint that the plan does not enforce is never reported as enforced: it fails
//! with `Unsupported` when it is required and is reported as `unverified` when it is optional.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use dolgorae_driver_runtime::{
    canonicalize_longest_ancestor, validate_constraints, verify_attached_mcps_from_value,
};
use dolgorae_spi::{
    ConfigIsolationGroup1, ConfigIsolationReport, DriverError, EffectiveSetting, EffectiveSettings,
    FileChangeEntry, INTERNAL_MAILBOX_MCP_SERVER, NativeToolGroup, SessionConstraints, SessionSpec,
    ToolSurfaceEnforcer, ToolSurfaceForm, ToolSurfaceReport, WriteScope,
};

/// Strict 3-part SemVer check for `0.18.x` patches `>= 0.18.4` (`ADR-006` Decision 2).
/// Built-in tool-catalog stability across `0.18.x` patches is a bounded residual risk: `toolCount`
/// arrives only after the first turn starts, cannot detect same-count 1-for-1 replacement, and
/// cannot alone prove enforcement. Separate from `MINIMUM_VERSION`.
fn is_characterized_0_18_patch(version: &str) -> bool {
    let mut parts = version.split('.');
    let parse = |part: Option<&str>| {
        let p = part?;
        (!p.is_empty()
            && !(p.len() > 1 && p.starts_with('0'))
            && p.bytes().all(|b| b.is_ascii_digit()))
        .then(|| p.parse::<u64>().ok())?
    };
    let (Some(major), Some(minor), Some(patch), None) = (
        parse(parts.next()),
        parse(parts.next()),
        parse(parts.next()),
        parts.next(),
    ) else {
        return false;
    };
    major == 0 && minor == 18 && patch >= 4
}

/// Built-in tools of the characterized version.
const BUILT_IN_TOOLS: [&str; 23] = [
    "Agent",
    "AskUserQuestion",
    "Bash",
    "CronCreate",
    "CronDelete",
    "CronList",
    "CronUpdate",
    "Edit",
    "EnterPlanMode",
    "ExitPlanMode",
    "Glob",
    "Grep",
    "Read",
    "ReadTopicResource",
    "SendMessage",
    "Skill",
    "TaskStop",
    "TodoRead",
    "TodoWrite",
    "WaitForMcpServers",
    "WebFetch",
    "WebSearch",
    "Write",
];
const WORKSPACE_FILE_TOOLS: [&str; 5] = ["Edit", "Glob", "Grep", "Read", "Write"];
/// ZCode offers these only when `Bash` is removed.
const SHELL_REPLACEMENTS: [&str; 2] = ["Glob", "Grep"];

/// Tools that ZCode runs without asking the host. It also never asks for a tool that an allowlist
/// names, so an allowlist may name only these. Otherwise `Write` would skip every approval.
const PROMPT_FREE_TOOLS: [&str; 4] = ["Glob", "Grep", "Read", "WebSearch"];

/// Removed from every read-only session. Their prompts would all be denied, but ZCode asks for
/// none when the file is under `.zcode/workflow-drafts` in the workspace.
const WRITE_TOOLS: [&str; 2] = ["Edit", "Write"];

/// Exact tool names for `session/create` and `session/resume`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ToolList {
    /// Only these tools exist. This also removes plugin tools and tools of MCP servers.
    Allow(Vec<&'static str>),
    Deny(Vec<&'static str>),
}

/// Everything that the requested constraints change about a session.
#[derive(Debug)]
pub(crate) struct SessionPlan {
    /// Start ZCode with a private `HOME`. The session cannot be resumed afterwards.
    pub(crate) isolated: bool,
    pub(crate) tools: Option<ToolList>,
    pub(crate) writes: WriteLimits,
    /// Secondary upper bound on reported `toolCount` for allowlists and isolated empty-MCP
    /// denylists.
    tool_limit: Option<usize>,
    /// What is known before ZCode starts; `launch` adds what ZCode itself reports.
    pub(crate) settings: EffectiveSettings,
}

impl SessionPlan {
    /// Fails with `Unsupported` when a required constraint cannot be enforced. `read_roots` are
    /// the requested directories in canonical form.
    pub(crate) fn new(
        spec: &SessionSpec,
        read_roots: Vec<PathBuf>,
        zcode_version: &str,
    ) -> Result<Self, DriverError> {
        let constraints = &spec.constraints;
        let is_read_only = constraints.is_read_only(spec.access);
        let isolated = constraints.isolates_config();
        let has_list = constraints.tool_surface.is_some()
            || is_network_off(constraints)
            || constraints.desired_web_search() == Some(false);
        // An allowlist would also hide the tools of an injected server, whose names are unknown.
        let uses_denylist = !spec.mcp_servers.is_empty()
            || BUILT_IN_TOOLS
                .iter()
                .any(|tool| !is_excluded(spec, tool) && !PROMPT_FREE_TOOLS.contains(tool));
        // A subagent offered an unexplained MCP tool under a denylist, so `Agent` goes as well.
        let is_removed = |tool: &str| {
            has_list && (is_excluded(spec, tool) || (uses_denylist && tool == "Agent"))
        };
        let is_enforced = has_list
            && (!uses_denylist || (isolated && is_characterized_0_18_patch(zcode_version)));
        let remaining: Vec<&'static str> = BUILT_IN_TOOLS
            .into_iter()
            .filter(|tool| !is_removed(tool))
            .filter(|tool| is_removed("Bash") || !SHELL_REPLACEMENTS.contains(tool))
            .collect();
        let tools = if !has_list {
            // This list supports no claim: a shell command or a user hook can still write.
            is_read_only.then(|| ToolList::Deny(WRITE_TOOLS.to_vec()))
        } else if uses_denylist {
            let removed = BUILT_IN_TOOLS.into_iter().filter(|tool| is_removed(tool));
            Some(ToolList::Deny(removed.collect()))
        } else {
            Some(ToolList::Allow(remaining.clone()))
        };

        // Outside an isolated session a hook or saved grant can approve a write, a shell command
        // can write anywhere, and write prompts of a subagent were not observed.
        let controls_writes = isolated && is_enforced && is_removed("Bash") && is_removed("Agent");
        let web_search = if constraints.web_search.is_some_and(|c| c.value) {
            EffectiveSetting::dolgorae_enforced(true)
        } else if !is_removed("WebSearch") {
            EffectiveSetting::unverified(Some(true))
        } else {
            enforced_or_null(is_enforced, false)
        };
        let mut settings = EffectiveSettings {
            write_scope: match constraints.write_scope {
                Some(scope) => enforced_or_null(controls_writes, scope.value),
                None => EffectiveSetting::unverified_null(),
            },
            read_roots: enforced_or_null(
                read_roots.is_empty() || controls_writes,
                constraints
                    .read_roots
                    .as_ref()
                    .map_or_else(Vec::new, |roots| roots.value.clone()),
            ),
            network_access: enforced_or_null(is_network_off(constraints) && is_enforced, false),
            web_search,
            tool_surface: tool_surface(spec, &remaining, is_enforced),
            config_isolation: ConfigIsolationReport::build(
                constraints.config_isolation,
                ConfigIsolationGroup1 {
                    isolated,
                    hooks_removed: isolated,
                    plugins_removed: isolated,
                    user_mcp_servers_removed: isolated,
                    ..Default::default()
                },
                isolated,
                Default::default(),
                false,
            ),
            mcp_servers: verify_attached_mcps_from_value(None, &spec.mcp_servers)?,
            ..EffectiveSettings::default()
        };
        validate_constraints(constraints, &mut settings)?;
        let tool_limit = match &tools {
            Some(ToolList::Allow(allowed)) => Some(allowed.len()),
            Some(ToolList::Deny(_)) if is_enforced && spec.mcp_servers.is_empty() => {
                Some(remaining.len())
            }
            _ => None,
        };
        Ok(Self {
            isolated,
            tools,
            writes: WriteLimits {
                workspace_only: constraints
                    .write_scope
                    .is_some_and(|scope| scope.value == WriteScope::WorkspaceOnly),
                read_roots,
            },
            tool_limit,
            settings,
        })
    }

    /// Most tools that ZCode may report: exact for allowlists, and a secondary count check for
    /// enforced isolated denylist sessions with no injected MCP servers.
    pub(crate) fn tool_limit(&self) -> Option<usize> {
        self.tool_limit
    }
}

fn enforced_or_null<T>(is_enforced: bool, value: T) -> EffectiveSetting<T> {
    if is_enforced {
        EffectiveSetting::dolgorae_enforced(value)
    } else {
        EffectiveSetting::unverified_null()
    }
}

fn is_network_off(constraints: &SessionConstraints) -> bool {
    constraints.network_access.is_some_and(|c| !c.value)
}

/// Whether the built-in tool is missing from the tool list of a session that has one.
fn is_excluded(spec: &SessionSpec, tool: &str) -> bool {
    let constraints = &spec.constraints;
    let native_tools = constraints
        .tool_surface
        .as_ref()
        .map(|c| c.value.native_tools);
    match tool {
        // ZCode connects servers in the background. Without this tool, the model cannot wait for
        // their tools, so they are missing in the first turn.
        "WaitForMcpServers" if !spec.mcp_servers.is_empty() => false,
        // Its own option decides. Without one, a restricted session has no web search.
        "WebSearch" => !constraints
            .desired_web_search()
            .unwrap_or(!is_network_off(constraints)),
        "Agent" | "Bash" | "WebFetch" if is_network_off(constraints) => true,
        _ if WRITE_TOOLS.contains(&tool) && constraints.is_read_only(spec.access) => true,
        _ => match native_tools {
            None | Some(NativeToolGroup::Full) => false,
            Some(NativeToolGroup::None) => true,
            Some(NativeToolGroup::WorkspaceFiles) => !WORKSPACE_FILE_TOOLS.contains(&tool),
        },
    }
}

fn tool_surface(
    spec: &SessionSpec,
    remaining: &[&str],
    is_enforced: bool,
) -> EffectiveSetting<ToolSurfaceReport> {
    let Some(requested) = &spec.constraints.tool_surface else {
        return EffectiveSetting::unverified_null();
    };
    let servers: BTreeSet<&str> = spec
        .mcp_servers
        .iter()
        .map(|server| server.name.as_str())
        .filter(|name| *name != INTERNAL_MAILBOX_MCP_SERVER)
        .collect();
    let report = ToolSurfaceReport {
        native_tools: Some(requested.value.native_tools),
        allowed_mcp_servers: servers.into_iter().map(str::to_owned).collect(),
        form: match requested.value.native_tools {
            NativeToolGroup::None => ToolSurfaceForm::Removed,
            NativeToolGroup::WorkspaceFiles => ToolSurfaceForm::Contained,
            NativeToolGroup::Full => ToolSurfaceForm::Unrestricted,
        },
        enforcer: ToolSurfaceEnforcer::Provider,
        remaining_native_tools: remaining.iter().map(|tool| (*tool).to_owned()).collect(),
    };
    if is_enforced {
        EffectiveSetting::dolgorae_enforced(report)
    } else {
        EffectiveSetting::unverified(Some(report))
    }
}

/// Where `Write` and `Edit` are refused under every approval policy.
#[derive(Debug, Clone, Default)]
pub(crate) struct WriteLimits {
    pub(crate) workspace_only: bool,
    /// Canonical paths.
    pub(crate) read_roots: Vec<PathBuf>,
}

impl WriteLimits {
    /// Why a change must be refused. `workspace` is canonical. A new file has no canonical path,
    /// so its nearest existing parent decides.
    pub(crate) fn refusal(
        &self,
        workspace: &Path,
        changes: &[FileChangeEntry],
    ) -> Option<&'static str> {
        if !self.workspace_only && self.read_roots.is_empty() {
            return None;
        }
        if changes.is_empty() || changes.iter().any(|c| !Path::new(&c.path).is_absolute()) {
            return Some("the request names no absolute path");
        }
        changes.iter().find_map(|change| {
            let target = canonicalize_longest_ancestor(Path::new(&change.path));
            if self.read_roots.iter().any(|root| target.starts_with(root)) {
                Some("the path is in a read-only directory")
            } else if self.workspace_only && !target.starts_with(workspace) {
                Some("the path is outside the workspace")
            } else {
                None
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dolgorae_spi::{AccessMode, ApprovalPolicy, McpServerInjection};
    use serde_json::{Value, json};

    const ENFORCED: &str = "dolgorae_enforced";
    const UNVERIFIED: &str = "unverified";

    fn spec(constraints: SessionConstraints, with_mailbox: bool) -> SessionSpec {
        let mailbox = McpServerInjection {
            name: INTERNAL_MAILBOX_MCP_SERVER.into(),
            command: "/bin/dolgorae".into(),
            args: Vec::new(),
            env: Default::default(),
        };
        SessionSpec {
            workspace: "/w".into(),
            role_instructions: None,
            model: None,
            effort: None,
            access: AccessMode::WorkspaceWrite,
            approval_policy: ApprovalPolicy::AutoDeny,
            output_schema: None,
            mcp_servers: with_mailbox.then_some(mailbox).into_iter().collect(),
            env: Default::default(),
            constraints,
        }
    }

    /// Every constraint except isolation, as `name -> { value, required }`.
    fn constraints(values: Value, isolated: bool, required: bool) -> SessionConstraints {
        let mut all = serde_json::Map::new();
        for (name, value) in values.as_object().unwrap() {
            all.insert(name.clone(), json!({"value": value, "required": required}));
        }
        if isolated {
            all.insert(
                "config_isolation".into(),
                json!({"value": true, "required": true}),
            );
        }
        serde_json::from_value(all.into()).expect("constraints")
    }

    fn plan(spec: &SessionSpec, version: &str) -> Result<SessionPlan, DriverError> {
        let requested = spec.constraints.read_roots.iter().flat_map(|c| &c.value);
        SessionPlan::new(spec, requested.map(PathBuf::from).collect(), version)
    }

    /// Who may claim what: every constraint with and without isolation, with and without the
    /// mailbox server, and on the characterized and another version.
    #[test]
    fn only_the_documented_combinations_are_enforced() {
        let files = json!({"native_tools": "workspace_files"});
        #[derive(Clone, Copy)]
        enum Holds {
            /// Every remaining tool is prompt-free, so an allowlist works without the mailbox.
            WithAllowlist,
            /// The same, and the session is isolated.
            IsolatedWithAllowlist,
            /// Only in an isolated session of the characterized version.
            WithDenylist,
            Never,
        }
        let cases = [
            (
                "tool_surface",
                json!({"tool_surface": files}),
                Holds::WithDenylist,
            ),
            (
                "tool_surface",
                json!({"tool_surface": {"native_tools": "none"}}),
                Holds::WithAllowlist,
            ),
            (
                "network_access",
                json!({"network_access": false}),
                Holds::WithDenylist,
            ),
            (
                "web_search",
                json!({"web_search": false}),
                Holds::WithDenylist,
            ),
            (
                "write_scope",
                json!({"write_scope": "workspace_only", "network_access": false}),
                Holds::WithDenylist,
            ),
            (
                "write_scope",
                json!({"write_scope": "none", "tool_surface": files}),
                Holds::IsolatedWithAllowlist,
            ),
            (
                "read_roots",
                json!({"read_roots": ["/r"], "network_access": false}),
                Holds::WithDenylist,
            ),
            // `Bash` and `Agent` are still there.
            (
                "write_scope",
                json!({"write_scope": "workspace_only"}),
                Holds::Never,
            ),
            (
                "read_roots",
                json!({"read_roots": ["/r"], "web_search": false}),
                Holds::Never,
            ),
            (
                "network_access",
                json!({"network_access": true}),
                Holds::Never,
            ),
            (
                "read_scope",
                json!({"read_scope": "workspace_only", "tool_surface": files}),
                Holds::Never,
            ),
            (
                "non_persistent_history",
                json!({"non_persistent_history": true, "tool_surface": files}),
                Holds::Never,
            ),
        ];
        for (name, values, holds) in cases {
            for isolated in [false, true] {
                for with_mailbox in [false, true] {
                    for version in [
                        "0.18.3",
                        "0.18.4",
                        "0.18.5",
                        "0.19.0",
                        "0.18.4-fake",
                        "0.18.5-beta.1",
                    ] {
                        let setup =
                            format!("{values} isolated={isolated} {with_mailbox} {version}");
                        let denylist_holds = isolated && is_characterized_0_18_patch(version);
                        let expected = match holds {
                            Holds::WithAllowlist => !with_mailbox || denylist_holds,
                            Holds::IsolatedWithAllowlist => {
                                isolated && (!with_mailbox || denylist_holds)
                            }
                            Holds::WithDenylist => denylist_holds,
                            Holds::Never => false,
                        };
                        let of = |required| {
                            let constraints = constraints(values.clone(), isolated, required);
                            plan(&spec(constraints, with_mailbox), version)
                        };
                        let settings = of(false).expect(&setup).settings;
                        let settings = serde_json::to_value(settings).unwrap();
                        let evidence = if expected { ENFORCED } else { UNVERIFIED };
                        assert_eq!(settings[name]["evidence"], evidence, "{setup}");
                        match of(true) {
                            Ok(_) => assert!(expected, "{setup}"),
                            Err(DriverError::Unsupported(_)) => assert!(!expected, "{setup}"),
                            Err(other) => panic!("{setup}: {other:?}"),
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn lists_name_exactly_the_tools_that_the_constraints_leave() {
        let list = |values: Value, with_mailbox| {
            let constraints = constraints(values, true, false);
            plan(&spec(constraints, with_mailbox), "0.18.4")
                .expect("plan")
                .tools
        };
        let allow = |values| match list(values, false) {
            Some(ToolList::Allow(tools)) => tools,
            other => panic!("no allowlist: {other:?}"),
        };
        let deny = |values, with_mailbox| match list(values, with_mailbox) {
            Some(ToolList::Deny(tools)) => tools,
            other => panic!("no denylist: {other:?}"),
        };
        let surface = |group| json!({"tool_surface": {"native_tools": group}});

        assert_eq!(list(json!({}), false), None);
        assert_eq!(list(json!({"write_scope": "workspace_only"}), true), None);
        assert_eq!(allow(surface("none")), Vec::<&str>::new());
        let mut searching = surface("none");
        searching["web_search"] = json!(true);
        assert_eq!(allow(searching), ["WebSearch"]);
        let read_only = json!({
            "tool_surface": {"native_tools": "workspace_files"}, "write_scope": "none"
        });
        assert_eq!(allow(read_only), ["Glob", "Grep", "Read"]);

        let denied = deny(surface("none"), true);
        assert_eq!(denied.len(), BUILT_IN_TOOLS.len() - 1);
        assert!(!denied.contains(&"WaitForMcpServers"));
        // These leave tools that need an approval, so they never become an allowlist.
        for with_mailbox in [false, true] {
            let deny = |values| deny(values, with_mailbox);
            assert_eq!(deny(surface("full")), ["Agent"]);
            assert_eq!(deny(json!({"web_search": false})), ["Agent", "WebSearch"]);
            let offline = deny(json!({"network_access": false}));
            assert_eq!(offline, ["Agent", "Bash", "WebFetch", "WebSearch"]);
            let searching = deny(json!({"network_access": false, "web_search": true}));
            assert_eq!(searching, ["Agent", "Bash", "WebFetch"]);
            let denied = deny(surface("workspace_files"));
            assert_eq!(denied.len(), if with_mailbox { 17 } else { 18 });
            assert!(WORKSPACE_FILE_TOOLS.iter().all(|t| !denied.contains(t)));
        }
    }

    #[test]
    fn read_only_session_without_other_constraints_loses_only_the_write_tools() {
        let mut spec = spec(SessionConstraints::default(), true);
        spec.access = AccessMode::ReadOnly;
        let plan = plan(&spec, "0.18.4").expect("plan");
        assert_eq!(plan.tools, Some(ToolList::Deny(vec!["Edit", "Write"])));
        let settings = serde_json::to_value(plan.settings).unwrap();
        for name in ["write_scope", "tool_surface", "network_access"] {
            assert_eq!(settings[name]["evidence"], UNVERIFIED, "{name}");
        }
    }

    #[test]
    fn unconstrained_session_changes_nothing() {
        let plan = plan(&spec(SessionConstraints::default(), true), "0.18.4").expect("plan");
        assert!(!plan.isolated);
        assert_eq!((plan.tool_limit(), &plan.tools), (None, &None));
        let outside = [FileChangeEntry::new("relative", None, "write", None)];
        assert_eq!(plan.writes.refusal(Path::new("/w"), &outside), None);
    }
}
