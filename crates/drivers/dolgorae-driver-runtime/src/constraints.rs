//! Provider-neutral session constraint enforcement and authentication checks (`specs` §13).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ffi::OsString;
use std::os::unix::fs::DirBuilderExt;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use dolgorae_spi::{
    AttachedMcpServer, AuthMode, DriverError, DriverErrorKind, EffectiveAuthMode, EffectiveSetting,
    EffectiveSettings, FileChangeEntry, INTERNAL_MAILBOX_MCP_SERVER, McpServerInjection,
    SessionConstraints, validate_session_constraints,
};
pub use dolgorae_spi::{enforce_config_isolation, enforce_constraint, enforce_tool_surface};
use serde_json::Value;

use crate::{json_opt_bool, json_str, json_u64};

static PRIV_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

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

/// Canonicalizes `path`, or its longest existing ancestor with the remaining tail appended.
///
/// Walks components left-to-right so `ParentDir` (`..`) and symlinks (including dangling
/// symlinks up to a hop limit) resolve before checking root containment.
pub fn canonicalize_longest_ancestor(path: &Path) -> PathBuf {
    const MAX_SYMLINK_HOPS: usize = 40;
    enum Step {
        Prefix(OsString),
        RootDir,
        ParentDir,
        Normal(OsString),
    }
    let push_path = |src: &Path, q: &mut VecDeque<Step>, front: bool| {
        let mut tmp = Vec::new();
        for c in src.components() {
            match c {
                Component::Prefix(p) => tmp.push(Step::Prefix(p.as_os_str().to_os_string())),
                Component::RootDir => tmp.push(Step::RootDir),
                Component::CurDir => {}
                Component::ParentDir => tmp.push(Step::ParentDir),
                Component::Normal(s) => tmp.push(Step::Normal(s.to_os_string())),
            }
        }
        if front {
            for s in tmp.into_iter().rev() {
                q.push_front(s);
            }
        } else {
            q.extend(tmp);
        }
    };

    if let Ok(canon) = std::fs::canonicalize(path) {
        return canon;
    }
    let mut queue = VecDeque::new();
    push_path(path, &mut queue, false);
    let mut resolved = PathBuf::new();
    let mut hops = 0usize;

    while let Some(step) = queue.pop_front() {
        match step {
            Step::Prefix(p) => resolved.push(p),
            Step::RootDir => resolved.push(Component::RootDir.as_os_str()),
            Step::ParentDir => {
                if !matches!(
                    resolved.components().next_back(),
                    Some(Component::RootDir | Component::Prefix(_)) | None
                ) {
                    resolved.pop();
                }
                if !resolved.as_os_str().is_empty()
                    && let Ok(canon) = std::fs::canonicalize(&resolved)
                {
                    resolved = canon;
                }
            }
            Step::Normal(seg) => {
                let next = resolved.join(&seg);
                if let Ok(canon) = std::fs::canonicalize(&next) {
                    resolved = canon;
                } else if hops < MAX_SYMLINK_HOPS
                    && std::fs::symlink_metadata(&next).is_ok_and(|m| m.file_type().is_symlink())
                    && let Ok(target) = std::fs::read_link(&next)
                {
                    hops += 1;
                    if target.is_absolute() {
                        resolved = PathBuf::new();
                    }
                    push_path(&target, &mut queue, true);
                } else {
                    resolved = next;
                }
            }
        }
    }
    if !resolved.as_os_str().is_empty()
        && let Ok(canon) = std::fs::canonicalize(&resolved)
    {
        return canon;
    }
    resolved
}

/// Validates and deduplicates requested `read_roots`, returning `(display_roots, canonical_roots)`.
pub fn validate_read_roots(roots: &[String]) -> Result<(Vec<String>, Vec<PathBuf>), DriverError> {
    let mut display = Vec::new();
    let mut canon = Vec::new();
    let mut seen = BTreeSet::new();
    for raw in roots {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(DriverError::InvalidConfig(
                "read_roots entries must not be empty or whitespace".into(),
            ));
        }
        let path = Path::new(trimmed);
        if !path.is_dir() {
            return Err(DriverError::InvalidConfig(format!(
                "read_roots entry '{trimmed}' does not exist or is not a directory"
            )));
        }
        let resolved = std::fs::canonicalize(path).map_err(|e| {
            DriverError::InvalidConfig(format!("read_roots entry '{trimmed}' canonicalize: {e}"))
        })?;
        if seen.insert(resolved.clone()) {
            display.push(trimmed.to_owned());
            canon.push(resolved);
        }
    }
    Ok((display, canon))
}

/// Returns `true` when `candidate` (resolved against `workspace` if relative) falls within any root.
pub fn path_within_any_root(workspace: &Path, candidate: &Path, canon_roots: &[PathBuf]) -> bool {
    if canon_roots.is_empty() {
        return false;
    }
    let joined = if candidate.is_absolute() {
        candidate.to_path_buf()
    } else {
        workspace.join(candidate)
    };
    let resolved = canonicalize_longest_ancestor(&joined);
    canon_roots.iter().any(|root| resolved.starts_with(root))
}

/// Returns `true` when any [`FileChangeEntry`] path or `move_path` falls within `canon_roots`.
pub fn changes_touch_any_root(
    workspace: &Path,
    changes: &[FileChangeEntry],
    canon_roots: &[PathBuf],
) -> bool {
    !canon_roots.is_empty()
        && changes.iter().any(|c| {
            path_within_any_root(workspace, Path::new(&c.path), canon_roots)
                || c.move_path
                    .as_deref()
                    .is_some_and(|m| path_within_any_root(workspace, Path::new(m), canon_roots))
        })
}

/// Appends a non-empty trimmed string to `out` if not already present.
pub fn push_unique_str(out: &mut Vec<String>, val: Option<&str>) {
    if let Some(s) = val.map(str::trim).filter(|s| !s.is_empty())
        && !out.iter().any(|e| e == s)
    {
        out.push(s.to_owned());
    }
}

/// Parses `mcp__<server>__<tool>` or `mcp_<server>_<tool>` (with optional `"Run "` prefix),
/// matching longest-first against `known_mcps` so underscored server names split accurately.
pub fn parse_mcp_prefixed_name(text: &str, known_mcps: &[String]) -> Option<(String, String)> {
    let t = text.trim();
    let s = t
        .strip_prefix("Run ")
        .or_else(|| t.strip_prefix("run "))
        .unwrap_or(t);
    if let Some(rest) = s.strip_prefix("mcp__") {
        let (srv, tool) = rest.split_once("__")?;
        return (!srv.is_empty() && !tool.is_empty()).then(|| (srv.to_owned(), tool.to_owned()));
    }
    let rest = s.strip_prefix("mcp_")?;
    let mut by_len: Vec<&str> = known_mcps.iter().map(String::as_str).collect();
    by_len.sort_by_key(|n| std::cmp::Reverse(n.len()));
    for srv in by_len {
        if let Some(tool) = rest.strip_prefix(srv).and_then(|r| r.strip_prefix('_'))
            && !tool.is_empty()
        {
            return Some((srv.to_owned(), tool.to_owned()));
        }
    }
    let (srv, tool) = rest.split_once('_')?;
    (!srv.is_empty() && !tool.is_empty()).then(|| (srv.to_owned(), tool.to_owned()))
}

/// Creates a private (`0700`) temporary directory under `std::env::temp_dir()`.
pub fn create_private_temp_dir(prefix: &str) -> Result<PathBuf, DriverError> {
    let seq = PRIV_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let dir = std::env::temp_dir().join(format!("{prefix}-{}-{nanos}-{seq}", std::process::id()));
    std::fs::DirBuilder::new().mode(0o700).create(&dir)?;
    Ok(dir)
}

/// Validates caller-declared MCP server attachment against an optional JSON status array/object.
///
/// When `status_node` is `None`, returns `Unverified` attachment metadata with `tool_count = 0`;
/// when present, every caller server (excluding the internal mailbox server) must be attached
/// without error or `DriverError::Unsupported` is returned.
pub fn verify_attached_mcps_from_value(
    status_node: Option<&Value>,
    servers: &[McpServerInjection],
) -> Result<EffectiveSetting<Vec<AttachedMcpServer>>, DriverError> {
    let caller: Vec<&str> = servers
        .iter()
        .filter(|s| s.name != INTERNAL_MAILBOX_MCP_SERVER)
        .map(|s| s.name.as_str())
        .collect();
    if caller.is_empty() {
        return Ok(EffectiveSetting::dolgorae_enforced(Vec::new()));
    }
    let Some(node) = status_node else {
        let list = caller
            .into_iter()
            .map(|n| AttachedMcpServer {
                name: n.into(),
                attached: true,
                tool_count: 0,
                runs_outside_provider_sandbox: true,
            })
            .collect();
        return Ok(EffectiveSetting::unverified(Some(list)));
    };
    let mut obs: BTreeMap<String, &Value> = BTreeMap::new();
    if let Some(arr) = node.as_array() {
        for item in arr {
            if let Some(n) = json_str(item, &["name", "serverName"]) {
                obs.insert(n.to_owned(), item);
            }
        }
    } else if let Some(map) = node.as_object() {
        obs.extend(map.iter().map(|(k, v)| (k.clone(), v)));
    }
    let mut attached = Vec::with_capacity(caller.len());
    for name in caller {
        let e = obs.get(name).ok_or_else(|| {
            DriverError::Unsupported(format!("caller MCP '{name}' failed to attach"))
        })?;
        if let Some(err) = e
            .get("error")
            .or_else(|| e.get("toolsError"))
            .filter(|v| !v.is_null())
        {
            return Err(DriverError::Unsupported(format!(
                "caller MCP '{name}' error: {err}"
            )));
        }
        let ok = json_opt_bool(e, &["attached", "connected"]).unwrap_or(true);
        let st_ok = json_str(e, &["status", "runtimeStatus"])
            .is_none_or(|s| matches!(s, "connected" | "ready" | "attached"));
        if !ok || !st_ok {
            return Err(DriverError::Unsupported(format!(
                "caller MCP '{name}' not connected"
            )));
        }
        let tool_count = e
            .get("tools")
            .and_then(|t| {
                t.as_array()
                    .map(Vec::len)
                    .or_else(|| t.as_object().map(serde_json::Map::len))
            })
            .or_else(|| json_u64(e, &["toolCount", "tool_count"]).map(|n| n as usize))
            .unwrap_or(0);
        attached.push(AttachedMcpServer {
            name: name.into(),
            attached: true,
            tool_count,
            runs_outside_provider_sandbox: true,
        });
    }
    Ok(EffectiveSetting::provider_reported(attached))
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

    #[test]
    fn validate_read_roots_and_path_within_any_root_handle_symlinks_and_new_files() {
        let base =
            std::env::temp_dir().join(format!("dolgorae-rt-read-roots-{}", std::process::id()));
        let ws = base.join("ws");
        let ro = base.join("ro");
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&ws).unwrap();
        std::fs::create_dir_all(&ro).unwrap();

        let ro_str = ro.to_string_lossy().into_owned();
        let (disp, canon) = validate_read_roots(&[ro_str.clone(), ro_str.clone()]).unwrap();
        assert_eq!(disp, vec![ro_str]);
        assert_eq!(canon.len(), 1);
        assert!(path_within_any_root(
            &ws,
            &ro.join("new_dir/file.txt"),
            &canon
        ));
        assert!(path_within_any_root(
            &ws,
            Path::new("../ro/new.txt"),
            &canon
        ));
        assert!(!path_within_any_root(&ws, &ws.join("ok.txt"), &canon));
        #[cfg(unix)]
        {
            let ro_sub = ro.join("sub");
            std::fs::create_dir_all(&ro_sub).unwrap();
            let sublink = ws.join("sublink");
            std::os::unix::fs::symlink(&ro_sub, &sublink).unwrap();
            assert!(
                path_within_any_root(&ws, Path::new("sublink/../new_via_symlink.txt"), &canon),
                "symlink + .. traversal into read_root for a non-existent file must be caught"
            );
            let dlink = ws.join("dlink");
            std::os::unix::fs::symlink(ro.join("dangling_new.txt"), &dlink).unwrap();
            assert!(
                path_within_any_root(&ws, Path::new("dlink"), &canon),
                "dangling absolute symlink into read_root must be caught"
            );
            let rel_dlink = ws.join("rel_dlink");
            std::os::unix::fs::symlink("../ro/sub/dangling_rel.txt", &rel_dlink).unwrap();
            assert!(
                path_within_any_root(&ws, Path::new("rel_dlink"), &canon),
                "dangling relative symlink into read_root must be caught"
            );
            let chain_b = ws.join("chain_b");
            let chain_a = ws.join("chain_a");
            std::os::unix::fs::symlink(ro.join("chained.txt"), &chain_b).unwrap();
            std::os::unix::fs::symlink(&chain_b, &chain_a).unwrap();
            assert!(
                path_within_any_root(&ws, Path::new("chain_a"), &canon),
                "chained dangling symlink into read_root must be caught"
            );
            let cyc_a = ws.join("cyc_a");
            let cyc_b = ws.join("cyc_b");
            std::os::unix::fs::symlink(&cyc_b, &cyc_a).unwrap();
            std::os::unix::fs::symlink(&cyc_a, &cyc_b).unwrap();
            assert!(
                !path_within_any_root(&ws, Path::new("cyc_a"), &canon),
                "cyclic symlink must terminate without panic or false root match"
            );
        }
        assert!(validate_read_roots(&["   ".into()]).is_err());
        assert!(validate_read_roots(&["/definitely-missing-dg-root-133".into()]).is_err());
        let _ = std::fs::remove_dir_all(&base);
    }
}
