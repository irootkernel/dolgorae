//! Codex `app-server --stdio` wire builders and pending-interaction state.

use std::collections::BTreeMap;

use dolgorae_spi::{AccessMode, ApprovalPolicy, SessionSpec, TurnInput, WriteScope};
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
pub(crate) struct PendingInteraction {
    pub(crate) raw_id: Value,
    pub(crate) key: String,
    pub(crate) turn_id: String,
    pub(crate) native_kind: NativePendingKind,
    pub(crate) allowed: Vec<String>,
}

/// Strictest native approval policy mapping (never `"never"`).
pub(crate) fn approval_policy_wire_value(p: ApprovalPolicy) -> &'static str {
    match p {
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

fn ins(m: &mut Map<String, Value>, k: &str, v: impl Into<Value>) {
    m.insert(k.into(), v.into());
}

fn put(m: &mut Map<String, Value>, k: &str, v: Option<Value>) {
    if let Some(val) = v {
        m.insert(k.into(), val);
    }
}

pub(crate) fn build_thread_params(thread_id: Option<&str>, spec: &SessionSpec) -> Value {
    let (mut m, c) = (Map::new(), &spec.constraints);
    let ro = spec.access == AccessMode::ReadOnly
        || c.write_scope.is_some_and(|w| w.value == WriteScope::None);
    let sb = if ro { "read-only" } else { "workspace-write" };
    let ap = approval_policy_wire_value(spec.approval_policy);
    put(&mut m, "threadId", thread_id.map(Into::into));
    ins(&mut m, "cwd", spec.workspace.to_string_lossy().into_owned());
    ins(&mut m, "sandbox", sb);
    ins(&mut m, "approvalPolicy", ap);
    put(&mut m, "model", spec.model.as_deref().map(Into::into));
    let di = spec.role_instructions.as_deref().map(Into::into);
    put(&mut m, "developerInstructions", di);
    if thread_id.is_none() && c.non_persistent_history.is_some_and(|n| n.value) {
        ins(&mut m, "ephemeral", true);
    }
    let mut cfg = Map::new();
    if !spec.mcp_servers.is_empty() {
        let mut mcp = Map::new();
        for s in &spec.mcp_servers {
            let mut e = Map::new();
            ins(&mut e, "command", s.command.to_string_lossy().into_owned());
            put(&mut e, "args", (!s.args.is_empty()).then(|| json!(s.args)));
            put(&mut e, "env", (!s.env.is_empty()).then(|| json!(s.env)));
            mcp.insert(s.name.clone(), Value::Object(e));
        }
        ins(&mut cfg, "mcp_servers", Value::Object(mcp));
    }
    if !ro {
        let mut sw = Map::new();
        let ws_only = c
            .write_scope
            .is_some_and(|w| w.value == WriteScope::WorkspaceOnly);
        if ws_only {
            ins(&mut sw, "writable_roots", json!([]));
            ins(&mut sw, "exclude_slash_tmp", true);
            ins(&mut sw, "exclude_tmpdir_env_var", true);
        }
        if let Some(net) = c.network_access {
            ins(&mut sw, "network_access", net.value);
        }
        if !sw.is_empty() {
            ins(&mut cfg, "sandbox_workspace_write", Value::Object(sw));
        }
    }
    if !cfg.is_empty() {
        ins(&mut m, "config", Value::Object(cfg));
    }
    Value::Object(m)
}

pub(crate) fn build_turn_start_params(
    thread_id: &str,
    input: &TurnInput,
    effort: Option<&str>,
    schema: Option<&Value>,
) -> Value {
    let mut items = vec![json!({ "type": "text", "text": input.text })];
    for att in &input.attachments {
        let p = att.path.to_string_lossy().into_owned();
        let img = att
            .media_type
            .as_deref()
            .is_some_and(|t| t.starts_with("image/"));
        items.push(if img {
            json!({ "type": "localImage", "path": p })
        } else {
            json!({ "type": "text", "text": format!("[attachment: {p}]") })
        });
    }
    let mut m = Map::new();
    ins(&mut m, "threadId", thread_id);
    ins(&mut m, "input", Value::Array(items));
    put(&mut m, "effort", effort.map(Into::into));
    put(&mut m, "outputSchema", schema.cloned());
    Value::Object(m)
}

pub(crate) fn build_reply(
    p: &PendingInteraction,
    decision_id: &str,
    answers: &BTreeMap<String, Vec<String>>,
    payload: Option<&Value>,
) -> Value {
    let result = match &p.native_kind {
        NativePendingKind::CommandApproval | NativePendingKind::FileChangeApproval => {
            let d = match decision_id {
                "allow_once" => "accept",
                "allow_session" => "acceptForSession",
                "cancel" => "cancel",
                _ => "decline",
            };
            json!({ "decision": d })
        }
        NativePendingKind::Permissions(nat) => match decision_id {
            "allow_once" => json!({ "permissions": nat, "scope": "turn" }),
            "allow_session" => json!({ "permissions": nat, "scope": "session" }),
            _ => json!({ "permissions": {}, "scope": "turn" }),
        },
        NativePendingKind::UserInput => {
            let mut mapped = Map::new();
            if matches!(decision_id, "submit" | "allow_once") {
                for (q, v) in answers {
                    mapped.insert(q.clone(), json!({ "answers": v }));
                }
            }
            json!({ "answers": Value::Object(mapped) })
        }
        NativePendingKind::McpElicitation => {
            let act = match decision_id {
                "allow_once" | "submit" => "accept",
                "cancel" => "cancel",
                _ => "decline",
            };
            let mut res = Map::new();
            ins(&mut res, "action", act);
            let content = (act == "accept").then_some(payload).flatten().cloned();
            put(&mut res, "content", content);
            Value::Object(res)
        }
    };
    json!({ "id": p.raw_id, "result": result })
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
