//! ACP v1 JSON-RPC 2.0 wire builders, capability parsing, auth/MCP inspection, and mode selection.

use std::collections::HashMap;
use std::path::Path;

use dolgorae_driver_runtime::{json_arr, json_str, verify_attached_mcps_from_value};
use dolgorae_spi::*;
use serde_json::{Value, json};

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct AgentSessionCaps {
    pub(crate) supports_resume: bool,
    pub(crate) supports_close: bool,
}

pub(crate) struct PendingPermState {
    pub(crate) native_rpc_id: Value,
    pub(crate) option_by_decision: HashMap<String, String>,
}

pub(crate) fn build_initialize_params() -> Value {
    let ver = env!("CARGO_PKG_VERSION");
    json!({"protocolVersion": 1, "clientCapabilities": {}, "clientInfo": {"name": "dolgorae", "version": ver}})
}

pub(crate) fn build_session_params(spec: &SessionSpec, resume_id: Option<&str>) -> Value {
    let cwd = resolve_abs_cwd(&spec.workspace);
    let mcps = build_mcp_servers(&spec.mcp_servers);
    let mut p = json!({"cwd": cwd, "mcpServers": mcps});
    let meta = build_session_meta(
        spec.role_instructions.as_deref(),
        spec.output_schema.as_ref(),
    );
    if let (Some(obj), Some(m)) = (p.as_object_mut(), meta) {
        obj.insert("_meta".into(), m);
    }
    if let Some(rid) = resume_id {
        p["sessionId"] = Value::String(rid.to_owned());
    }
    p
}

pub(crate) fn parse_session_caps(init: &Value) -> AgentSessionCaps {
    let ac = init
        .get("agentCapabilities")
        .or_else(|| init.get("agent_capabilities"));
    let sc = ac.and_then(|c| {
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
    let v = val
        .get("configOptions")
        .or_else(|| val.get("config_options"))?;
    v.as_array().map(Vec::as_slice)
}

fn find_config_option<'a>(val: &'a Value, id: &str) -> Option<&'a Value> {
    let keys = ["id", "configId", "config_id", "category"];
    config_options_slice(val)?.iter().find(|opt| {
        keys.iter().any(|k| {
            opt.get(*k)
                .and_then(Value::as_str)
                .is_some_and(|s| s.eq_ignore_ascii_case(id))
        })
    })
}

fn config_option_values(opt: &Value) -> Vec<(String, String)> {
    json_arr(opt, "options")
        .iter()
        .filter_map(|e| {
            let v = e
                .as_str()
                .or_else(|| json_str(e, &["value", "id"]))
                .filter(|s| !s.is_empty())?;
            let n = json_str(e, &["name", "label", "displayName"]).unwrap_or(v);
            Some((v.to_owned(), n.to_owned()))
        })
        .collect()
}

pub(crate) fn extract_config_current_value(val: &Value, id: &str) -> Option<String> {
    let opt = find_config_option(val, id)?;
    json_str(opt, &["currentValue", "current_value", "value"])
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

pub(crate) fn extract_thought_level_current_value(val: &Value) -> Option<String> {
    extract_config_current_value(val, "thought_level")
}

pub(crate) fn extract_current_model(val: &Value) -> Option<String> {
    val.get("models")
        .and_then(|m| json_str(m, &["currentModelId", "current_model_id"]))
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| extract_config_current_value(val, "model"))
}

pub(crate) fn extract_current_mode(val: &Value) -> Option<String> {
    val.get("modes")
        .and_then(|m| json_str(m, &["currentModeId", "current_mode_id"]))
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| extract_config_current_value(val, "mode"))
}

fn classify_auth_token(raw: &str) -> Option<(AuthMode, Option<String>)> {
    let t = raw.trim();
    if t.is_empty() {
        return None;
    }
    let low = t.to_ascii_lowercase();
    let has_any = |list: &str| list.split('|').any(|k| low == k);
    let sub_any = |list: &str| list.split('|').any(|k| low.contains(k));
    if has_any(
        "gemini-api-key|api-key|api_key|apikey|usage_billed|usage-billed|vertex|vertex-ai|vertex_ai|payg|pay_as_you_go|pay-as-you-go|billing",
    ) || sub_any("api-key|api_key|api key|usage_billed|usage billed|pay_as_you_go|vertex")
    {
        return Some((AuthMode::UsageBilled, Some(t.to_owned())));
    }
    if has_any("login_required|login-required|unauthenticated|logged_out|logged-out|none") {
        return Some((AuthMode::LoginRequired, None));
    }
    if has_any(
        "free|pro|ultra|standard|plus|business|enterprise|workspace|oauth-personal|oauth-business|subscription",
    ) || sub_any("oauth|subscription|code assist|google one")
        || low.ends_with("-tier")
    {
        return Some((AuthMode::Subscription, None));
    }
    None
}

pub(crate) fn parse_auth_mode(session_res: &Value) -> (EffectiveAuthMode, Option<String>) {
    let Some(ag) = session_res.pointer("/_meta/antigravity") else {
        return (EffectiveAuthMode::unknown(), None);
    };
    let explicit = json_str(ag, &["authMode", "auth_mode", "authMethod", "auth_method"]);
    let tier = ag.get("tier");
    let tid = tier.and_then(|t| t.as_str().or_else(|| json_str(t, &["id", "type", "kind"])));
    let tname = tier.and_then(|t| json_str(t, &["name", "label"]));
    let (mut seen, mut conflict) = (None, false);
    for cand in [explicit, tid, tname].into_iter().flatten() {
        let Some((mode, code)) = classify_auth_token(cand) else {
            continue;
        };
        if mode == AuthMode::UsageBilled {
            return (EffectiveAuthMode::provider_reported(mode), code);
        }
        conflict |= seen.is_some_and(|prev| prev != mode);
        seen.get_or_insert(mode);
    }
    match seen.filter(|_| !conflict) {
        Some(m) => (EffectiveAuthMode::provider_reported(m), None),
        None => (EffectiveAuthMode::unknown(), None),
    }
}

pub(crate) fn parse_attached_mcps(
    res: &Value,
    servers: &[McpServerInjection],
) -> Result<EffectiveSetting<Vec<AttachedMcpServer>>, DriverError> {
    let node = res
        .get("mcpServers")
        .or_else(|| res.get("mcp_servers"))
        .or_else(|| res.pointer("/_meta/antigravity/mcpServers"));
    verify_attached_mcps_from_value(node, servers)
}

fn available_entries<'a>(res: &'a Value, group: &str, keys: &[&str]) -> Option<&'a [Value]> {
    let from_grp = res
        .get(group)
        .and_then(|g| keys.iter().find_map(|k| g.get(*k)).or(Some(g)));
    from_grp
        .or_else(|| keys.iter().find_map(|k| res.get(*k)))
        .and_then(Value::as_array)
        .map(Vec::as_slice)
}

fn config_option_ids(val: &Value, id: &str) -> Vec<String> {
    find_config_option(val, id)
        .map(|o| {
            config_option_values(o)
                .into_iter()
                .map(|(v, _)| v)
                .collect()
        })
        .unwrap_or_default()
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
    config_option_ids(res, "mode")
}

fn extract_advertised_models(res: &Value, efforts: &[String]) -> Vec<ModelDescriptor> {
    if let Some(arr) = available_entries(res, "models", &["availableModels", "available_models"]) {
        let list: Vec<_> = arr
            .iter()
            .filter_map(|e| {
                let id = e
                    .as_str()
                    .or_else(|| json_str(e, &["modelId", "model_id", "id"]))
                    .filter(|s| !s.is_empty())?;
                let dn = json_str(e, &["name", "displayName", "display_name"]).unwrap_or(id);
                Some(ModelDescriptor {
                    id: id.into(),
                    display_name: dn.into(),
                    efforts: efforts.to_vec(),
                })
            })
            .collect();
        if !list.is_empty() {
            return list;
        }
    }
    find_config_option(res, "model")
        .map(|o| {
            config_option_values(o)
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

pub(crate) fn parse_session_capabilities(
    caps: AgentSessionCaps,
    res: &Value,
) -> SessionCapabilities {
    let thought = find_config_option(res, "thought_level");
    let has_opts = config_options_slice(res).is_some_and(|s| !s.is_empty());
    let effort_scope = if has_opts && thought.is_none() {
        SettingScope::Unsupported
    } else {
        SettingScope::Session
    };
    let efforts = config_option_ids(res, "thought_level");
    SessionCapabilities {
        resume: Some(caps.supports_resume),
        model_scope: SettingScope::Session,
        effort_scope,
        output_schema: OutputSchemaSupport::PromptValidated,
        models: extract_advertised_models(res, &efforts),
        modes: extract_advertised_modes(res),
        default_effort: extract_thought_level_current_value(res),
    }
}

pub(crate) fn select_readonly_mode(res: &Value) -> Option<String> {
    let entries = available_entries(res, "modes", &["availableModes", "available_modes"])?;
    let adv: Vec<(&str, Option<&str>)> = entries
        .iter()
        .filter_map(|e| {
            Some((
                e.as_str()
                    .or_else(|| json_str(e, &["id", "modeId", "mode_id"]))?,
                json_str(e, &["description"]),
            ))
        })
        .collect();
    let asks = |d: Option<&str>| {
        d.is_none_or(|s| {
            let l = s.to_ascii_lowercase();
            l.contains("ask") || l.contains("read-only") || l.contains("read only")
        })
    };
    ["read-only", "read_only", "ask", "default"]
        .iter()
        .find_map(|pref| {
            adv.iter()
                .find(|(id, d)| id.eq_ignore_ascii_case(pref) && (*pref != "default" || asks(*d)))
                .map(|(id, _)| (*id).to_owned())
        })
}

pub(crate) fn build_mcp_servers(servers: &[McpServerInjection]) -> Value {
    Value::Array(servers.iter().map(|s| {
        let env: Vec<Value> = s.env.iter().map(|(k, v)| json!({"name": k, "value": v})).collect();
        json!({"name": s.name, "command": s.command.to_string_lossy(), "args": s.args, "env": env})
    }).collect())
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
            let suf = att
                .media_type
                .as_deref()
                .map_or(String::new(), |mt| format!(" ({mt})"));
            lines.push(format!("- {}{suf}", att.path.display()));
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

pub(crate) fn resolve_abs_cwd(ws: &Path) -> String {
    let p = if ws.is_absolute() {
        ws.to_path_buf()
    } else {
        std::env::current_dir().map_or_else(|_| ws.to_path_buf(), |c| c.join(ws))
    };
    p.to_string_lossy().into_owned()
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
            select_readonly_mode(&json!({"modes": {"availableModes": [
                {"id": "default", "description": "Ask before edits and commands."},
                {"id": "accept-edits", "description": "Approve file edits."}
            ]}}))
            .as_deref(),
            Some("default")
        );
    }

    #[test]
    fn parse_session_caps_supports_camel_and_snake_case() {
        let c = parse_session_caps(
            &json!({"agentCapabilities": {"sessionCapabilities": {"resume": {}, "close": {}}}}),
        );
        assert!(c.supports_resume && c.supports_close);
        let s = parse_session_caps(
            &json!({"agent_capabilities": {"session_capabilities": {"resume": false, "close": {}}}}),
        );
        assert!(!s.supports_resume && s.supports_close);
    }

    #[test]
    fn parse_auth_mode_maps_all_four_modes() {
        let (sub, _) = parse_auth_mode(
            &json!({"_meta": {"antigravity": {"tier": {"id": "pro", "name": "Pro"}}}}),
        );
        assert_eq!(
            sub,
            EffectiveAuthMode::provider_reported(AuthMode::Subscription)
        );
        let (billed, code) =
            parse_auth_mode(&json!({"_meta": {"antigravity": {"tier": {"id": "gemini-api-key"}}}}));
        assert_eq!(
            billed,
            EffectiveAuthMode::provider_reported(AuthMode::UsageBilled)
        );
        assert_eq!(code.as_deref(), Some("gemini-api-key"));
        let (login, _) =
            parse_auth_mode(&json!({"_meta": {"antigravity": {"authMode": "login_required"}}}));
        assert_eq!(
            login,
            EffectiveAuthMode::provider_reported(AuthMode::LoginRequired)
        );
        let (unk, _) = parse_auth_mode(&json!({}));
        assert_eq!(unk, EffectiveAuthMode::unknown());
        let (billed_conflict, c2) = parse_auth_mode(
            &json!({"_meta": {"antigravity": {"authMode": "subscription", "tier": {"id": "gemini-api-key"}}}}),
        );
        assert_eq!(
            billed_conflict,
            EffectiveAuthMode::provider_reported(AuthMode::UsageBilled)
        );
        assert_eq!(c2.as_deref(), Some("gemini-api-key"));
        let (ambig_conflict, _) = parse_auth_mode(
            &json!({"_meta": {"antigravity": {"authMode": "subscription", "tier": {"id": "login_required"}}}}),
        );
        assert_eq!(ambig_conflict, EffectiveAuthMode::unknown());
        let (third_slot_billed, c3) = parse_auth_mode(
            &json!({"_meta": {"antigravity": {"authMode": "subscription", "tier": {"id": "login_required", "name": "Gemini API Key"}}}}),
        );
        assert_eq!(
            third_slot_billed,
            EffectiveAuthMode::provider_reported(AuthMode::UsageBilled)
        );
        assert_eq!(c3.as_deref(), Some("Gemini API Key"));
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
            "configOptions": [{"id": "thought_level", "category": "thought_level", "currentValue": "medium", "options": [{"value": "low"}, {"value": "medium"}, {"value": "high"}]}]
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
