//! ACP v1 JSON-RPC 2.0 wire builders, capability parsing, and mode selection.

use std::collections::HashMap;
use std::path::Path;

use dolgorae_driver_runtime::{json_arr, json_str};
use dolgorae_spi::{
    McpServerInjection, ModelDescriptor, OutputSchemaSupport, SessionCapabilities, SessionSpec,
    SettingScope, TurnInput,
};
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
        .or_else(|| init.get("agent_capabilities"))
        .and_then(|c| {
            c.get("sessionCapabilities")
                .or_else(|| c.get("session_capabilities"))
        });
    let has = |k| {
        sc.and_then(|o| o.get(k))
            .is_some_and(|v| !v.is_null() && *v != Value::Bool(false))
    };
    AgentSessionCaps {
        supports_resume: has("resume"),
        supports_close: has("close"),
    }
}

fn config_options_slice(val: &Value) -> Option<&[Value]> {
    val.get("configOptions")
        .or_else(|| val.get("config_options"))
        .and_then(Value::as_array)
        .map(Vec::as_slice)
}

fn find_config_option<'a>(val: &'a Value, id_or_cat: &str) -> Option<&'a Value> {
    config_options_slice(val)?.iter().find(|opt| {
        ["id", "configId", "config_id", "category"].iter().any(|k| {
            opt.get(*k)
                .and_then(Value::as_str)
                .is_some_and(|s| s.eq_ignore_ascii_case(id_or_cat))
        })
    })
}

fn config_option_values(opt: &Value) -> Vec<(String, String)> {
    json_arr(opt, "options")
        .iter()
        .filter_map(|e| {
            let val = e
                .as_str()
                .or_else(|| json_str(e, &["value", "id"]))
                .filter(|s| !s.is_empty())?;
            let name = json_str(e, &["name", "label", "displayName"]).unwrap_or(val);
            Some((val.to_owned(), name.to_owned()))
        })
        .collect()
}

/// Extracts the current `thought_level` value from `configOptions` on a `session/new`,
/// `session/resume`, or `session/set_config_option` response.
pub(crate) fn extract_thought_level_current_value(val: &Value) -> Option<String> {
    let opt = find_config_option(val, "thought_level")?;
    json_str(opt, &["currentValue", "current_value", "value"])
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn available_entries<'a>(res: &'a Value, group: &str, keys: &[&str]) -> Option<&'a [Value]> {
    res.get(group)
        .and_then(|g| keys.iter().find_map(|k| g.get(*k)).or(Some(g)))
        .or_else(|| keys.iter().find_map(|k| res.get(*k)))
        .and_then(Value::as_array)
        .map(Vec::as_slice)
}

fn extract_advertised_modes(res: &Value) -> Vec<String> {
    if let Some(arr) = available_entries(res, "modes", &["availableModes", "available_modes"]) {
        return arr
            .iter()
            .filter_map(|e| {
                e.as_str()
                    .or_else(|| json_str(e, &["id", "modeId", "mode_id"]))
            })
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect();
    }
    find_config_option(res, "mode")
        .map(|opt| {
            config_option_values(opt)
                .into_iter()
                .map(|(v, _)| v)
                .collect()
        })
        .unwrap_or_default()
}

fn extract_advertised_models(res: &Value, efforts: &[String]) -> Vec<ModelDescriptor> {
    if let Some(arr) = available_entries(res, "models", &["availableModels", "available_models"]) {
        let parsed: Vec<ModelDescriptor> = arr
            .iter()
            .filter_map(|e| {
                let id = e
                    .as_str()
                    .or_else(|| json_str(e, &["modelId", "model_id", "id"]))
                    .filter(|s| !s.is_empty())?;
                let display_name =
                    json_str(e, &["name", "displayName", "display_name"]).unwrap_or(id);
                Some(ModelDescriptor {
                    id: id.to_owned(),
                    display_name: display_name.to_owned(),
                    efforts: efforts.to_vec(),
                })
            })
            .collect();
        if !parsed.is_empty() {
            return parsed;
        }
    }
    find_config_option(res, "model")
        .map(|opt| {
            config_option_values(opt)
                .into_iter()
                .map(|(id, display_name)| ModelDescriptor {
                    id,
                    display_name,
                    efforts: efforts.to_vec(),
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Parses dynamic per-session capabilities advertised across `initialize` and
/// `session/new` (or `session/resume`).
pub(crate) fn parse_session_capabilities(
    caps: AgentSessionCaps,
    session_res: &Value,
) -> SessionCapabilities {
    let thought_opt = find_config_option(session_res, "thought_level");
    let has_explicit_opts = config_options_slice(session_res).is_some_and(|s| !s.is_empty());
    let effort_scope = if has_explicit_opts && thought_opt.is_none() {
        SettingScope::Unsupported
    } else {
        SettingScope::Session
    };
    let efforts: Vec<String> = thought_opt
        .map(|opt| {
            config_option_values(opt)
                .into_iter()
                .map(|(v, _)| v)
                .collect()
        })
        .unwrap_or_default();
    SessionCapabilities {
        resume: Some(caps.supports_resume),
        model_scope: SettingScope::Session,
        effort_scope,
        output_schema: OutputSchemaSupport::PromptValidated,
        models: extract_advertised_models(session_res, &efforts),
        modes: extract_advertised_modes(session_res),
        default_effort: extract_thought_level_current_value(session_res),
    }
}

/// Selects the safest advertised read-only/ask mode ID from `session/new` or
/// `session/resume`, returning `None` if none is advertised. Never selects
/// `plan`, `auto`, or `accept-edits`.
pub(crate) fn select_readonly_mode(res: &Value) -> Option<String> {
    let entries = available_entries(res, "modes", &["availableModes", "available_modes"])?;
    let advertised: Vec<(&str, Option<&str>)> = entries
        .iter()
        .filter_map(|e| {
            let id = e
                .as_str()
                .or_else(|| json_str(e, &["id", "modeId", "mode_id"]))?;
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
                json!({"name": s.name, "command": s.command.to_string_lossy(), "args": s.args, "env": env})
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

    #[test]
    fn parse_session_caps_supports_camel_and_snake_case() {
        let camel =
            json!({"agentCapabilities": {"sessionCapabilities": {"resume": {}, "close": {}}}});
        let c = parse_session_caps(&camel);
        assert!(c.supports_resume && c.supports_close);

        let snake =
            json!({"agent_capabilities": {"session_capabilities": {"resume": false, "close": {}}}});
        let s = parse_session_caps(&snake);
        assert!(!s.supports_resume && s.supports_close);
    }

    #[test]
    fn parse_session_capabilities_extracts_models_modes_and_effort() {
        let caps = AgentSessionCaps {
            supports_resume: false,
            supports_close: true,
        };
        let res = json!({
            "sessionId": "s1",
            "modes": {"currentModeId": "default", "availableModes": [{"id": "default"}, {"id": "plan"}]},
            "models": {"availableModels": [{"modelId": "gemini-2.5-pro", "name": "Gemini 2.5 Pro"}]},
            "configOptions": [{
                "id": "thought_level",
                "category": "thought_level",
                "currentValue": "medium",
                "options": [{"value": "low"}, {"value": "medium"}, {"value": "high"}]
            }]
        });
        let sc = parse_session_capabilities(caps, &res);
        assert_eq!(sc.resume, Some(false));
        assert_eq!(sc.model_scope, SettingScope::Session);
        assert_eq!(sc.effort_scope, SettingScope::Session);
        assert_eq!(sc.output_schema, OutputSchemaSupport::PromptValidated);
        assert_eq!(sc.default_effort.as_deref(), Some("medium"));
        assert_eq!(sc.modes, vec!["default", "plan"]);
        assert_eq!(sc.models[0].id, "gemini-2.5-pro");
        assert_eq!(sc.models[0].efforts, vec!["low", "medium", "high"]);
    }
}
