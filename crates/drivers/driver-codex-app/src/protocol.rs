//! Codex `app-server --stdio` wire builders and pending-interaction state.

use std::collections::BTreeMap;

use dolgorae_spi::{AccessMode, ApprovalPolicy, SessionSpec, TurnInput};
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

fn put(m: &mut Map<String, Value>, k: &str, v: Option<Value>) {
    if let Some(val) = v {
        m.insert(k.into(), val);
    }
}

pub(crate) fn build_thread_params(thread_id: Option<&str>, spec: &SessionSpec) -> Value {
    let sb = if spec.access == AccessMode::ReadOnly {
        "read-only"
    } else {
        "workspace-write"
    };
    let mut m = Map::new();
    put(&mut m, "threadId", thread_id.map(Into::into));
    m.insert(
        "cwd".into(),
        spec.workspace.to_string_lossy().into_owned().into(),
    );
    m.insert("sandbox".into(), sb.into());
    m.insert(
        "approvalPolicy".into(),
        approval_policy_wire_value(spec.approval_policy).into(),
    );
    put(&mut m, "model", spec.model.as_deref().map(Into::into));
    put(
        &mut m,
        "developerInstructions",
        spec.role_instructions.as_deref().map(Into::into),
    );
    if !spec.mcp_servers.is_empty() {
        let mut mcp = Map::new();
        for srv in &spec.mcp_servers {
            let mut e = Map::new();
            e.insert(
                "command".into(),
                srv.command.to_string_lossy().into_owned().into(),
            );
            put(
                &mut e,
                "args",
                (!srv.args.is_empty()).then(|| json!(srv.args)),
            );
            put(&mut e, "env", (!srv.env.is_empty()).then(|| json!(srv.env)));
            mcp.insert(srv.name.clone(), Value::Object(e));
        }
        m.insert("config".into(), json!({ "mcp_servers": mcp }));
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
        if att
            .media_type
            .as_deref()
            .is_some_and(|mt| mt.starts_with("image/"))
        {
            items.push(json!({ "type": "localImage", "path": p }));
        } else {
            items.push(json!({ "type": "text", "text": format!("[attachment: {p}]") }));
        }
    }
    let mut m = Map::new();
    m.insert("threadId".into(), thread_id.into());
    m.insert("input".into(), Value::Array(items));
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
        NativePendingKind::Permissions(native) => match decision_id {
            "allow_once" => json!({ "permissions": native, "scope": "turn" }),
            "allow_session" => json!({ "permissions": native, "scope": "session" }),
            _ => json!({ "permissions": {}, "scope": "turn" }),
        },
        NativePendingKind::UserInput => {
            let mut mapped = Map::new();
            if matches!(decision_id, "submit" | "allow_once") {
                for (q_id, vals) in answers {
                    mapped.insert(q_id.clone(), json!({ "answers": vals }));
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
            res.insert("action".into(), action.into());
            put(
                &mut res,
                "content",
                (action == "accept").then_some(payload).flatten().cloned(),
            );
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
