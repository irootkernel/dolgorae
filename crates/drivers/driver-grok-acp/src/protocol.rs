//! ACP v1 JSON-RPC 2.0 wire builders, capability parsing, auth/MCP inspection, and mode selection
//! calibrated for unified Grok Build CLI v2.0 (`grok agent --no-leader stdio`).

use std::collections::HashMap;

use dolgorae_driver_runtime::*;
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

pub(crate) fn build_session_params(spec: &SessionSpec, resume_id: Option<&str>) -> Value {
    let ctx = spec.env.get(AQUARIUM_CONTEXT_ENV).map(String::as_str);
    let mut p = json!({"cwd": resolve_abs_cwd(&spec.workspace), "mcpServers": build_mcp_servers(&spec.mcp_servers, ctx)});
    if let Some(rid) = resume_id {
        p["sessionId"] = Value::String(rid.to_owned());
    }
    p
}

pub(crate) fn build_first_turn_preamble(
    role: Option<&str>,
    schema: Option<&Value>,
) -> Option<String> {
    let mut parts = Vec::new();
    if let Some(r) = role.map(str::trim).filter(|s| !s.is_empty()) {
        parts.push(r.to_owned());
    }
    if let Some(s) = schema {
        parts.push(format_schema_guidance(s));
    }
    (!parts.is_empty()).then(|| parts.join("\n\n"))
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

fn find_config_option<'a>(val: &'a Value, id: &str) -> Option<&'a Value> {
    val.get("configOptions")
        .or_else(|| val.get("config_options"))?
        .as_array()?
        .iter()
        .find(|o| {
            ["id", "configId", "config_id", "category"].iter().any(|k| {
                o.get(*k)
                    .and_then(Value::as_str)
                    .is_some_and(|s| s.eq_ignore_ascii_case(id))
            })
        })
}

fn opt_current(opt: Option<&Value>) -> Option<String> {
    json_str(opt?, &["currentValue", "current_value", "value"])
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn config_option_values(opt: &Value) -> Vec<(String, String)> {
    json_arr(opt, "options")
        .iter()
        .filter_map(|e| {
            let v = e
                .as_str()
                .or_else(|| json_str(e, &["value", "id"]))
                .filter(|s| !s.is_empty())?;
            Some((
                v.to_owned(),
                json_str(e, &["name", "label", "displayName"])
                    .unwrap_or(v)
                    .to_owned(),
            ))
        })
        .collect()
}

pub(crate) fn extract_effort_current_value(val: &Value) -> Option<String> {
    opt_current(
        find_config_option(val, "reasoning_effort")
            .or_else(|| find_config_option(val, "thought_level")),
    )
}

pub(crate) fn extract_current_model(val: &Value) -> Option<String> {
    val.get("models")
        .and_then(|m| json_str(m, &["currentModelId", "current_model_id"]))
        .or_else(|| {
            val.pointer("/_meta/modelState")
                .and_then(|m| json_str(m, &["currentModelId", "current_model_id"]))
        })
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| opt_current(find_config_option(val, "model")))
}

pub(crate) fn extract_current_mode(val: &Value) -> Option<String> {
    val.get("modes")
        .and_then(|m| json_str(m, &["currentModeId", "current_mode_id"]))
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| opt_current(find_config_option(val, "mode")))
}

fn classify_auth_token(raw: &str) -> Option<(AuthMode, Option<String>)> {
    let t = raw.trim();
    if t.is_empty() {
        return None;
    }
    let low = t.to_ascii_lowercase();
    let has = |l: &str| l.split('|').any(|k| low == k);
    let sub = |l: &str| l.split('|').any(|k| low.contains(k));
    if has(
        "api-key|api_key|apikey|xai_api_key|cursor_api_key|usage_billed|usage-billed|payg|pay_as_you_go|pay-as-you-go|bedrock|billing",
    ) || sub("api-key|api_key|api key|usage_billed|usage billed|pay_as_you_go")
    {
        return Some((AuthMode::UsageBilled, Some(t.to_owned())));
    }
    if has("login_required|login-required|unauthenticated|logged_out|logged-out|none") {
        return Some((AuthMode::LoginRequired, None));
    }
    (has("super|supergrok|free|pro|pro+|ultra|standard|plus|premium|premium+|business|team|enterprise|subscription|oauth")
        || sub("supergrok|subscription|oauth|premium"))
    .then_some((AuthMode::Subscription, None))
}

pub(crate) fn parse_cli_auth_mode(
    w: Option<&Value>,
    a: Option<&Value>,
) -> (EffectiveAuthMode, Option<String>) {
    let cands = ["authMode", "auth_mode", "authMethod", "auth_method", "tier"]
        .into_iter()
        .filter_map(|k| w?.get(k)?.as_str())
        .chain(
            [
                "authMode",
                "auth_mode",
                "subscriptionTier",
                "subscription_tier",
                "plan",
            ]
            .into_iter()
            .filter_map(|k| a?.get(k)?.as_str()),
        );
    let (mut seen, mut conflict) = (None, false);
    for c in cands {
        let Some((m, code)) = classify_auth_token(c) else {
            continue;
        };
        if m == AuthMode::UsageBilled {
            return (EffectiveAuthMode::provider_reported(m), code);
        }
        conflict |= seen.is_some_and(|p| p != m);
        seen.get_or_insert(m);
    }
    let authed = w.and_then(|v| v.get("isAuthenticated")?.as_bool());
    let tok = w.and_then(|v| v.get("hasAccessToken")?.as_bool());
    let mode = if authed == Some(false) {
        Some(AuthMode::LoginRequired)
    } else if let Some(m) = seen.filter(|_| !conflict) {
        Some(m)
    } else {
        (authed == Some(true) && tok == Some(true)).then_some(AuthMode::Subscription)
    };
    (
        mode.map_or_else(
            EffectiveAuthMode::unknown,
            EffectiveAuthMode::provider_reported,
        ),
        None,
    )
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
        .map(|o| {
            config_option_values(o)
                .into_iter()
                .map(|(v, _)| v)
                .collect()
        })
        .unwrap_or_default()
}

fn extract_advertised_models(res: &Value, efforts: &[String]) -> Vec<ModelDescriptor> {
    let from_arr = available_entries(res, "models", &["availableModels", "available_models"])
        .map(|arr| {
            arr.iter()
                .filter_map(|e| {
                    let id = e
                        .as_str()
                        .or_else(|| json_str(e, &["modelId", "model_id", "id"]))
                        .filter(|s| !s.is_empty())?;
                    let dn = json_str(e, &["name", "displayName", "display_name"]).unwrap_or(id);
                    Some((id.to_owned(), dn.to_owned()))
                })
                .collect::<Vec<_>>()
        })
        .filter(|v| !v.is_empty());
    let pairs = from_arr.unwrap_or_else(|| {
        find_config_option(res, "model")
            .map(config_option_values)
            .unwrap_or_default()
    });
    pairs
        .into_iter()
        .map(|(id, display_name)| ModelDescriptor {
            id,
            display_name,
            efforts: efforts.to_vec(),
        })
        .collect()
}

pub(crate) fn parse_session_capabilities(
    caps: AgentSessionCaps,
    res: &Value,
) -> SessionCapabilities {
    let effort_opt = find_config_option(res, "reasoning_effort")
        .or_else(|| find_config_option(res, "thought_level"));
    let has_opts = res
        .get("configOptions")
        .or_else(|| res.get("config_options"))
        .and_then(Value::as_array)
        .is_some_and(|s| !s.is_empty());
    let effort_scope = if has_opts && effort_opt.is_none() {
        SettingScope::Unsupported
    } else {
        SettingScope::Session
    };
    let efforts: Vec<String> = effort_opt
        .map(|o| {
            config_option_values(o)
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
        models: extract_advertised_models(res, &efforts),
        modes: extract_advertised_modes(res),
        default_effort: opt_current(effort_opt),
    }
}

pub(crate) fn select_readonly_mode(res: &Value) -> Option<String> {
    let arr = available_entries(res, "modes", &["availableModes", "available_modes"])?;
    let adv: Vec<_> = arr
        .iter()
        .filter_map(|e| {
            let id = e
                .as_str()
                .or_else(|| json_str(e, &["id", "modeId", "mode_id"]))?;
            Some((id, json_str(e, &["description"])))
        })
        .collect();
    let asks = |d: Option<&str>| {
        d.is_none_or(|s| {
            let l = s.to_ascii_lowercase();
            l.contains("ask") || l.contains("read-only") || l.contains("read only")
        })
    };
    ["read-only", "read_only", "ask", "plan", "default"]
        .iter()
        .find_map(|p| {
            adv.iter()
                .find(|(id, d)| id.eq_ignore_ascii_case(p) && (*p != "default" || asks(*d)))
                .map(|(id, _)| (*id).to_owned())
        })
}

pub(crate) fn build_mcp_servers(servers: &[McpServerInjection], ctx: Option<&str>) -> Value {
    Value::Array(
        servers
            .iter()
            .map(|s| {
                let mut env: Vec<Value> = s.env.iter().map(|(k, v)| json!({"name": k, "value": v})).collect();
                if let Some(v) = ctx.filter(|_| !s.env.contains_key(AQUARIUM_CONTEXT_ENV)) {
                    env.push(json!({"name": AQUARIUM_CONTEXT_ENV, "value": v}));
                }
                json!({"name": s.name, "command": s.command.to_string_lossy(), "args": s.args, "env": env})
            })
            .collect(),
    )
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
    fn parse_cli_auth_mode_maps_subscription_usage_billed_login_and_unknown() {
        let (sub, _) = parse_cli_auth_mode(
            Some(
                &json!({"status": "authenticated", "isAuthenticated": true, "hasAccessToken": true}),
            ),
            Some(&json!({"cliVersion": "2.0.21", "subscriptionTier": "Super"})),
        );
        assert_eq!(
            sub,
            EffectiveAuthMode::provider_reported(AuthMode::Subscription)
        );

        let (billed, code) = parse_cli_auth_mode(
            Some(
                &json!({"status": "authenticated", "isAuthenticated": true, "authMode": "usage_billed"}),
            ),
            Some(&json!({"subscriptionTier": "Super"})),
        );
        assert_eq!(
            billed,
            EffectiveAuthMode::provider_reported(AuthMode::UsageBilled)
        );
        assert_eq!(code.as_deref(), Some("usage_billed"));

        let (login, _) = parse_cli_auth_mode(
            Some(&json!({"status": "unauthenticated", "isAuthenticated": false})),
            Some(&json!({"subscriptionTier": null})),
        );
        assert_eq!(
            login,
            EffectiveAuthMode::provider_reported(AuthMode::LoginRequired)
        );

        let (unk, _) = parse_cli_auth_mode(None, None);
        assert_eq!(unk, EffectiveAuthMode::unknown());
    }

    #[test]
    fn parse_session_capabilities_extracts_grok_reasoning_effort_and_models() {
        let caps = AgentSessionCaps {
            supports_resume: true,
            supports_close: true,
        };
        let res = json!({
            "sessionId": "s1",
            "modes": {"currentModeId": "default", "availableModes": [{"id": "default"}, {"id": "plan"}, {"id": "ask"}]},
            "models": {"currentModelId": "grok-4.7", "availableModels": [{"modelId": "grok-4.7", "name": "Grok 4.7"}]},
            "configOptions": [
                {"id": "model", "category": "model", "currentValue": "grok-4.7", "options": [{"value": "grok-4.7", "name": "Grok 4.7"}]},
                {"id": "reasoning_effort", "category": "thought_level", "currentValue": "high", "options": [{"value": "low"}, {"value": "medium"}, {"value": "high"}, {"value": "xhigh"}]}
            ]
        });
        let sc = parse_session_capabilities(caps, &res);
        assert_eq!(sc.resume, Some(true));
        assert_eq!(sc.effort_scope, SettingScope::Session);
        assert_eq!(sc.default_effort.as_deref(), Some("high"));
        assert_eq!(sc.modes, vec!["default", "plan", "ask"]);
        assert_eq!(sc.models[0].id, "grok-4.7");
        assert_eq!(sc.models[0].efforts, vec!["low", "medium", "high", "xhigh"]);
        assert_eq!(select_readonly_mode(&res).as_deref(), Some("ask"));
    }

    #[test]
    fn extract_current_model_reads_meta_model_state() {
        let r = json!({"_meta": {"modelState": {"currentModelId": "grok-4.6"}}});
        assert_eq!(extract_current_model(&r).as_deref(), Some("grok-4.6"));
    }
}
