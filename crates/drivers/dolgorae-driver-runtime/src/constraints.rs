//! Provider-neutral session constraint enforcement and authentication checks (`specs` §13).

use std::collections::BTreeSet;
use std::path::Path;

use dolgorae_spi::{
    AuthMode, DriverError, DriverErrorKind, EffectiveAuthMode, EffectiveSettings,
    McpServerInjection, SessionConstraints, validate_session_constraints,
};
pub use dolgorae_spi::{enforce_config_isolation, enforce_constraint, enforce_tool_surface};
use serde_json::Value;

/// Rejects usage-billed authentication before session creation returns (`specs` §13.2).
pub fn enforce_required_auth(
    auth: &EffectiveAuthMode,
    code: Option<&str>,
) -> Result<(), DriverError> {
    if auth.value == AuthMode::UsageBilled {
        let msg = "usage-billed authentication is not permitted; subscription login required";
        return Err(DriverError::classified(
            DriverErrorKind::Auth,
            msg,
            Some(code.unwrap_or("usage_billed").into()),
        ));
    }
    Ok(())
}

/// Validates all requested [`SessionConstraints`] against [`EffectiveSettings`].
pub fn validate_constraints(
    c: &SessionConstraints,
    e: &mut EffectiveSettings,
) -> Result<(), DriverError> {
    validate_session_constraints(c, e)
}

/// Checks whether every reported writable root resolves to `cwd` (or the root list is empty).
pub fn writable_roots_within_cwd(roots: Option<&[Value]>, cwd: Option<&str>) -> bool {
    let Some(arr) = roots else { return false };
    if arr.is_empty() {
        return true;
    }
    let Some(cwd_str) = cwd else { return false };
    let cwd_canon =
        std::fs::canonicalize(cwd_str).unwrap_or_else(|_| Path::new(cwd_str).to_path_buf());
    arr.iter().all(|v| {
        v.as_str().is_some_and(|root| {
            root == cwd_str
                || std::fs::canonicalize(root).unwrap_or_else(|_| Path::new(root).to_path_buf())
                    == cwd_canon
        })
    })
}

/// Partitions discovered ambient user MCP server names into `(disabled, remaining)` sets.
///
/// Caller-injected servers in `caller_mcps` are preserved; when `config_isolation` is `true`,
/// Group 1 disables all ambient user servers regardless of `allowed_mcp_servers`.
pub fn partition_ambient_mcps(
    constraints: &SessionConstraints,
    discovered: impl IntoIterator<Item = String>,
    caller_mcps: &[McpServerInjection],
) -> (Vec<String>, Vec<String>) {
    let caller_set: BTreeSet<&str> = caller_mcps.iter().map(|s| s.name.as_str()).collect();
    let allowed: BTreeSet<&str> = constraints
        .tool_surface
        .as_ref()
        .map(|ts| {
            ts.value
                .allowed_mcp_servers
                .iter()
                .map(String::as_str)
                .collect()
        })
        .unwrap_or_default();
    let isolate = constraints.isolates_config();
    let (mut disabled, mut remaining) = (Vec::new(), Vec::new());
    for name in discovered.into_iter().collect::<BTreeSet<_>>() {
        if caller_set.contains(name.as_str()) {
            continue;
        }
        if isolate || !allowed.contains(name.as_str()) {
            disabled.push(name);
        } else {
            remaining.push(name);
        }
    }
    (disabled, remaining)
}

#[cfg(test)]
mod tests {
    use super::*;
    use dolgorae_spi::{Constraint, EffectiveSetting, ReadScope, SettingEvidence, WriteScope};

    #[test]
    fn enforce_required_auth_rejects_usage_billed_only() {
        assert!(
            enforce_required_auth(
                &EffectiveAuthMode::provider_reported(AuthMode::Subscription),
                None
            )
            .is_ok()
        );
        assert!(enforce_required_auth(&EffectiveAuthMode::unknown(), None).is_ok());
        assert!(
            enforce_required_auth(
                &EffectiveAuthMode::provider_reported(AuthMode::LoginRequired),
                None,
            )
            .is_ok()
        );
        let err = enforce_required_auth(
            &EffectiveAuthMode::provider_reported(AuthMode::UsageBilled),
            Some("apiKey"),
        )
        .expect_err("usage_billed must fail");
        assert_eq!(err.kind(), DriverErrorKind::Auth);
        assert_eq!(err.native_code(), Some("apiKey"));
    }

    #[test]
    fn validate_constraints_fails_required_and_preserves_observed_value_on_optional_mismatch() {
        let mut eff = EffectiveSettings {
            write_scope: EffectiveSetting::provider_reported(WriteScope::WorkspaceOnly),
            network_access: EffectiveSetting::provider_reported(true),
            read_scope: EffectiveSetting::unverified_null(),
            ..EffectiveSettings::default()
        };
        let optional = SessionConstraints {
            write_scope: Some(Constraint::required(WriteScope::WorkspaceOnly)),
            read_scope: Some(Constraint::optional(ReadScope::WorkspaceOnly)),
            network_access: Some(Constraint::optional(false)),
            ..SessionConstraints::default()
        };
        validate_constraints(&optional, &mut eff).expect("optional mismatches proceed");
        assert_eq!(eff.write_scope.evidence, SettingEvidence::ProviderReported);
        assert_eq!(eff.read_scope, EffectiveSetting::unverified_null());
        assert_eq!(eff.network_access, EffectiveSetting::unverified(Some(true)));

        let req_fail = SessionConstraints {
            read_scope: Some(Constraint::required(ReadScope::WorkspaceOnly)),
            ..SessionConstraints::default()
        };
        let err = validate_constraints(&req_fail, &mut eff).expect_err("required unverified fails");
        assert!(matches!(err, DriverError::Unsupported(_)));
    }

    #[test]
    fn partition_ambient_mcps_respects_isolation_allowed_and_caller_servers() {
        use dolgorae_spi::{NativeToolGroup, ToolSurfaceConstraint};
        use std::collections::BTreeMap;
        use std::path::PathBuf;

        let caller = vec![McpServerInjection {
            name: "caller_srv".into(),
            command: PathBuf::from("srv"),
            args: vec![],
            env: BTreeMap::new(),
        }];
        let discovered = vec![
            "ambient_b".to_owned(),
            "ambient_a".to_owned(),
            "caller_srv".to_owned(),
            "ambient_a".to_owned(),
        ];

        // Without config_isolation: keep allowed ambient servers, disable unallowed, preserve caller.
        let ts_only = SessionConstraints {
            tool_surface: Some(Constraint::required(ToolSurfaceConstraint {
                native_tools: NativeToolGroup::Full,
                allowed_mcp_servers: vec!["ambient_a".into(), "caller_srv".into()],
            })),
            ..SessionConstraints::default()
        };
        let (disabled, remaining) = partition_ambient_mcps(&ts_only, discovered.clone(), &caller);
        assert_eq!(disabled, vec!["ambient_b".to_owned()]);
        assert_eq!(remaining, vec!["ambient_a".to_owned()]);

        // With config_isolation: true, Group 1 disables ALL ambient user servers even if allowed.
        let isolated = SessionConstraints {
            config_isolation: Some(Constraint::required(true)),
            ..ts_only
        };
        let (disabled_iso, remaining_iso) = partition_ambient_mcps(&isolated, discovered, &caller);
        assert_eq!(
            disabled_iso,
            vec!["ambient_a".to_owned(), "ambient_b".to_owned()]
        );
        assert!(remaining_iso.is_empty());
    }

    #[test]
    fn writable_roots_within_cwd_validates_empty_exact_and_outside_roots() {
        let dir = std::env::temp_dir();
        let cwd = dir.to_string_lossy().into_owned();
        assert!(writable_roots_within_cwd(Some(&[]), Some(&cwd)));
        assert!(!writable_roots_within_cwd(None, Some(&cwd)));
        assert!(writable_roots_within_cwd(
            Some(&[serde_json::json!(cwd)]),
            Some(&cwd)
        ));
        assert!(!writable_roots_within_cwd(
            Some(&[serde_json::json!("/nonexistent-outside-root")]),
            Some(&cwd)
        ));
    }
}
