//! ACP v1 JSON-RPC 2.0 wire builders, capability parsing, and mode selection.

use std::collections::HashMap;
use std::path::Path;

use dolgorae_driver_runtime::{json_i64, json_str};
use dolgorae_spi::{McpServerInjection, SessionSpec, TurnInput};
use serde_json::{Value, json};

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct AgentSessionCaps {
    pub(crate) supports_resume: bool,
    pub(crate) supports_close: bool,
}

pub(crate) struct PendingPerm {
    pub(crate) interaction_id: String,
    pub(crate) turn_id: String,
    pub(crate) native_rpc_id: Value,
    pub(crate) option_by_decision: HashMap<String, String>,
}

pub(crate) fn build_initialize_params() -> Value {
    json!({
        "protocolVersion": 1,
        "clientCapabilities": {},
        "clientInfo": {"name": "dolgorae", "version": env!("CARGO_PKG_VERSION")},
    })
}

pub(crate) fn build_session_params(spec: &SessionSpec, resume_id: Option<&str>) -> Value {
    let mut params = json!({
        "cwd": resolve_abs_cwd(&spec.workspace),
        "mcpServers": build_mcp_servers(&spec.mcp_servers),
    });
    if let (Some(obj), Some(meta)) = (
        params.as_object_mut(),
        build_session_meta(
            spec.role_instructions.as_deref(),
            spec.output_schema.as_ref(),
        ),
    ) {
        obj.insert("_meta".to_owned(), meta);
    }
    if let Some(rid) = resume_id {
        params["sessionId"] = Value::String(rid.to_owned());
    }
    params
}

pub(crate) fn parse_session_caps(init: &Value) -> AgentSessionCaps {
    let sc = init
        .get("agentCapabilities")
        .and_then(|c| c.get("sessionCapabilities"));
    let has = |k| {
        sc.and_then(|o| o.get(k))
            .is_some_and(|v| !v.is_null() && *v != Value::Bool(false))
    };
    AgentSessionCaps {
        supports_resume: has("resume"),
        supports_close: has("close"),
    }
}

/// Selects the safest advertised read-only/ask mode ID from `session/new` or
/// `session/resume`, returning `None` if none is advertised. Never selects
/// `plan`, `auto`, or `accept-edits`.
pub(crate) fn select_readonly_mode(res: &Value) -> Option<String> {
    let modes = res.get("modes");
    let entries = modes
        .and_then(|m| m.get("availableModes").or(Some(m)))
        .or_else(|| res.get("availableModes"))
        .and_then(Value::as_array)?;
    let advertised: Vec<(&str, Option<&str>)> = entries
        .iter()
        .filter_map(|e| {
            let id = e.as_str().or_else(|| json_str(e, &["id", "modeId"]))?;
            Some((id, json_str(e, &["description"])))
        })
        .collect();
    ["read-only", "read_only", "ask", "default"]
        .iter()
        .find_map(|pref| {
            advertised
                .iter()
                .find(|(id, desc)| {
                    id.eq_ignore_ascii_case(pref)
                        && (*pref != "default" || default_desc_asks(*desc))
                })
                .map(|(id, _)| (*id).to_owned())
        })
}

fn default_desc_asks(desc: Option<&str>) -> bool {
    desc.is_none_or(|d| {
        let low = d.to_ascii_lowercase();
        low.contains("ask") || low.contains("read-only") || low.contains("read only")
    })
}

/// Serializes MCP servers with ACP's required `env: [{"name", "value"}]` array.
pub(crate) fn build_mcp_servers(servers: &[McpServerInjection]) -> Value {
    Value::Array(
        servers
            .iter()
            .map(|s| {
                let env: Vec<Value> = s
                    .env
                    .iter()
                    .map(|(k, v)| json!({"name": k, "value": v}))
                    .collect();
                json!({
                    "name": s.name,
                    "command": s.command.to_string_lossy(),
                    "args": s.args,
                    "env": env,
                })
            })
            .collect(),
    )
}

pub(crate) fn build_session_meta(role: Option<&str>, schema: Option<&Value>) -> Option<Value> {
    let mut parts = Vec::new();
    if let Some(r) = role.map(str::trim).filter(|s| !s.is_empty()) {
        parts.push(r.to_owned());
    }
    if let Some(s) = schema {
        parts.push(format_schema_guidance(s));
    }
    (!parts.is_empty())
        .then(|| json!({"antigravity": {"systemPrompt": {"append": parts.join("\n\n")}}}))
}

pub(crate) fn build_turn_prompt_text(input: &TurnInput) -> String {
    let mut parts = Vec::new();
    if let Some(s) = input.output_schema_override.as_ref() {
        parts.push(format_schema_guidance(s));
    }
    parts.push(input.text.clone());
    if !input.attachments.is_empty() {
        let mut lines = vec!["Attached files:".to_owned()];
        for att in &input.attachments {
            let suffix = att
                .media_type
                .as_deref()
                .map_or(String::new(), |mt| format!(" ({mt})"));
            lines.push(format!("- {}{suffix}", att.path.display()));
        }
        parts.push(lines.join("\n"));
    }
    parts.join("\n\n")
}

fn format_schema_guidance(schema: &Value) -> String {
    let rendered = serde_json::to_string_pretty(schema).unwrap_or_else(|_| schema.to_string());
    format!(
        "Output format requirement: Respond with valid JSON strictly conforming to the following JSON Schema (no markdown fences or extra prose):\n{rendered}"
    )
}

pub(crate) fn resolve_abs_cwd(workspace: &Path) -> String {
    let path = if workspace.is_absolute() {
        workspace.to_path_buf()
    } else {
        std::env::current_dir().map_or_else(|_| workspace.to_path_buf(), |c| c.join(workspace))
    };
    path.to_string_lossy().into_owned()
}

pub(crate) fn perm_outcome(opt_id: Option<&str>) -> Value {
    match opt_id {
        Some(id) => json!({"outcome": {"outcome": "selected", "optionId": id}}),
        None => json!({"outcome": {"outcome": "cancelled"}}),
    }
}

pub(crate) fn format_rpc_error(err: &Value) -> String {
    let msg = json_str(err, &["message"]).unwrap_or("unknown JSON-RPC error");
    match json_i64(err, &["code"]) {
        Some(c) => format!("JSON-RPC error {c}: {msg}"),
        None => msg.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn select_readonly_mode_rejects_unsafe_modes() {
        assert_eq!(
            select_readonly_mode(&json!({"modes": ["plan", "auto", "accept-edits"]})),
            None
        );
        assert_eq!(
            select_readonly_mode(&json!({
                "modes": {
                    "availableModes": [
                        {"id": "default", "description": "Ask before edits and commands."},
                        {"id": "accept-edits", "description": "Approve file edits."}
                    ]
                }
            }))
            .as_deref(),
            Some("default")
        );
    }
}
