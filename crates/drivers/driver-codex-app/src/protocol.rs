//! Codex `app-server --stdio` wire builders and pending-interaction state.

use std::collections::BTreeMap;

use dolgorae_driver_runtime::{json_insert, json_put_opt};
use dolgorae_spi::{
    ApprovalPolicy, INTERNAL_MAILBOX_MCP_SERVER, McpServerInjection, SessionSpec, TurnInput,
    WriteScope,
};
use serde_json::{Map, Value, json};

#[derive(Debug, Clone)]
pub(crate) enum NativePendingKind {
    CommandApproval,
    FileChangeApproval,
    Permissions(Value),
    UserInput,
    McpElicitation,
}

#[derive(Debug, Clone)]
pub(crate) struct PendingState {
    pub(crate) raw_id: Value,
    pub(crate) native_kind: NativePendingKind,
}

/// Strictest native approval policy mapping (never `"never"`).
pub(crate) fn approval_policy_wire_value(policy: ApprovalPolicy) -> &'static str {
    match policy {
        ApprovalPolicy::Interactive | ApprovalPolicy::AutoDeny => "untrusted",
        ApprovalPolicy::AutoApproveScoped => "on-request",
    }
}

pub(crate) fn build_initialize_params() -> Value {
    json!({
        "clientInfo": { "name": "dolgorae", "version": env!("CARGO_PKG_VERSION") },
        "capabilities": { "experimentalApi": true },
    })
}

fn codex_mcp_entry(server: &McpServerInjection) -> Value {
    let mut entry = Map::new();
    if server.name != INTERNAL_MAILBOX_MCP_SERVER {
        json_insert(&mut entry, "enabled", true);
    }
    json_insert(
        &mut entry,
        "command",
        server.command.to_string_lossy().into_owned(),
    );
    json_put_opt(
        &mut entry,
        "args",
        (!server.args.is_empty()).then(|| json!(server.args)),
    );
    json_put_opt(
        &mut entry,
        "env",
        (!server.env.is_empty()).then(|| json!(server.env)),
    );
    Value::Object(entry)
}

fn build_thread_config(
    spec: &SessionSpec,
    read_only: bool,
    disabled_mcps: &[String],
) -> Map<String, Value> {
    let constraints = &spec.constraints;
    let mut config = Map::new();
    let mut mcp_map = Map::new();
    for name in disabled_mcps {
        mcp_map.insert(name.clone(), json!({ "enabled": false }));
    }
    for server in &spec.mcp_servers {
        mcp_map.insert(server.name.clone(), codex_mcp_entry(server));
    }
    if !mcp_map.is_empty() {
        json_insert(&mut config, "mcp_servers", Value::Object(mcp_map));
    }
    if !read_only {
        let mut sw = Map::new();
        if constraints
            .write_scope
            .is_some_and(|w| w.value == WriteScope::WorkspaceOnly)
        {
            json_insert(&mut sw, "writable_roots", json!([]));
            json_insert(&mut sw, "exclude_slash_tmp", true);
            json_insert(&mut sw, "exclude_tmpdir_env_var", true);
        }
        if let Some(net) = constraints.network_access {
            json_insert(&mut sw, "network_access", net.value);
        }
        if !sw.is_empty() {
            json_insert(&mut config, "sandbox_workspace_write", Value::Object(sw));
        }
    }
    let mut features = Map::new();
    if constraints.is_restricted_surface() {
        for flag in ["shell_tool", "unified_exec", "shell_snapshot"] {
            json_insert(&mut features, flag, false);
        }
        json_insert(&mut config, "agents", json!({ "enabled": false }));
    }
    if constraints.isolates_config() {
        for flag in ["hooks", "memories"] {
            json_insert(&mut features, flag, false);
        }
    }
    if constraints.isolates_config() || constraints.tool_surface.is_some() {
        for flag in ["plugins", "apps"] {
            json_insert(&mut features, flag, false);
        }
        json_insert(
            &mut config,
            "apps",
            json!({ "_default": { "enabled": false } }),
        );
    }
    if !features.is_empty() {
        json_insert(&mut config, "features", Value::Object(features));
    }
    if let Some(enabled) = constraints.desired_web_search() {
        json_insert(
            &mut config,
            "web_search",
            if enabled { "live" } else { "disabled" },
        );
    }
    config
}

pub(crate) fn build_thread_params(
    thread_id: Option<&str>,
    spec: &SessionSpec,
    disabled_user_mcps: &[String],
) -> Value {
    let read_only = spec.constraints.is_read_only(spec.access);
    let mut params = Map::new();
    json_put_opt(&mut params, "threadId", thread_id.map(Into::into));
    json_insert(
        &mut params,
        "cwd",
        spec.workspace.to_string_lossy().into_owned(),
    );
    json_insert(
        &mut params,
        "sandbox",
        if read_only {
            "read-only"
        } else {
            "workspace-write"
        },
    );
    json_insert(
        &mut params,
        "approvalPolicy",
        approval_policy_wire_value(spec.approval_policy),
    );
    json_put_opt(&mut params, "model", spec.model.as_deref().map(Into::into));
    json_put_opt(
        &mut params,
        "developerInstructions",
        spec.role_instructions.as_deref().map(Into::into),
    );
    if thread_id.is_none()
        && spec
            .constraints
            .non_persistent_history
            .is_some_and(|n| n.value)
    {
        json_insert(&mut params, "ephemeral", true);
    }
    let config = build_thread_config(spec, read_only, disabled_user_mcps);
    if !config.is_empty() {
        json_insert(&mut params, "config", Value::Object(config));
    }
    Value::Object(params)
}

pub(crate) fn build_turn_start_params(
    thread_id: &str,
    input: &TurnInput,
    effort: Option<&str>,
    schema: Option<&Value>,
) -> Value {
    let mut items = vec![json!({ "type": "text", "text": input.text })];
    for att in &input.attachments {
        let path = att.path.to_string_lossy().into_owned();
        let is_img = att
            .media_type
            .as_deref()
            .is_some_and(|mime| mime.starts_with("image/"));
        items.push(if is_img {
            json!({ "type": "localImage", "path": path })
        } else {
            json!({ "type": "text", "text": format!("[attachment: {path}]") })
        });
    }
    let mut params = Map::new();
    json_insert(&mut params, "threadId", thread_id);
    json_insert(&mut params, "input", Value::Array(items));
    json_put_opt(&mut params, "effort", effort.map(Into::into));
    json_put_opt(&mut params, "outputSchema", schema.cloned());
    Value::Object(params)
}

pub(crate) fn build_reply(
    pending: &PendingState,
    decision_id: &str,
    answers: &BTreeMap<String, Vec<String>>,
    payload: Option<&Value>,
) -> Value {
    let result = match &pending.native_kind {
        NativePendingKind::CommandApproval | NativePendingKind::FileChangeApproval => {
            let decision = match decision_id {
                "allow_once" => "accept",
                "allow_session" => "acceptForSession",
                "cancel" => "cancel",
                _ => "decline",
            };
            json!({ "decision": decision })
        }
        NativePendingKind::Permissions(native) => match decision_id {
            "allow_once" => json!({ "permissions": native, "scope": "turn" }),
            "allow_session" => json!({ "permissions": native, "scope": "session" }),
            _ => json!({ "permissions": {}, "scope": "turn" }),
        },
        NativePendingKind::UserInput => {
            let mut mapped = Map::new();
            if matches!(decision_id, "submit" | "allow_once") {
                for (qid, values) in answers {
                    mapped.insert(qid.clone(), json!({ "answers": values }));
                }
            }
            json!({ "answers": Value::Object(mapped) })
        }
        NativePendingKind::McpElicitation => {
            let action = match decision_id {
                "allow_once" | "submit" => "accept",
                "cancel" => "cancel",
                _ => "decline",
            };
            let mut res = Map::new();
            json_insert(&mut res, "action", action);
            json_put_opt(
                &mut res,
                "content",
                (action == "accept").then_some(payload).flatten().cloned(),
            );
            Value::Object(res)
        }
    };
    json!({ "id": pending.raw_id, "result": result })
}

#[cfg(test)]
mod tests {
    use super::*;
    use dolgorae_driver_runtime::{JsonRpcFrame, parse_jsonrpc_line};

    #[test]
    fn parses_frames_without_jsonrpc_field() {
        let resp = parse_jsonrpc_line(r#"{"id":1,"result":{"userAgent":"codex/0.172"}}"#)
            .expect("parse resp");
        assert!(matches!(resp, JsonRpcFrame::Response { ref id, result: Ok(_) } if id == "1"));
        let notif = parse_jsonrpc_line(
            r#"{"method":"item/agentMessage/delta","params":{"turnId":"t1","delta":"hi"}}"#,
        )
        .expect("parse notif");
        assert!(
            matches!(notif, JsonRpcFrame::Notification { ref method, .. } if method == "item/agentMessage/delta")
        );
    }

    #[test]
    fn approval_policy_never_maps_to_never() {
        assert_eq!(
            approval_policy_wire_value(ApprovalPolicy::Interactive),
            "untrusted"
        );
        assert_eq!(
            approval_policy_wire_value(ApprovalPolicy::AutoDeny),
            "untrusted"
        );
        assert_eq!(
            approval_policy_wire_value(ApprovalPolicy::AutoApproveScoped),
            "on-request"
        );
    }
}
