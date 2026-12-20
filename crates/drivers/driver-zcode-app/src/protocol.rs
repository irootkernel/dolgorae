//! ZCode Protocol v1 messages: request parameters, fixed reverse-request replies, the session
//! snapshot, and error classification (`docs/protocol/drivers-v2.md` §3b).
//!
//! Frames carry no `"jsonrpc"` field, and ZCode rejects unknown request fields with `-32602`.

use std::path::Path;

use dolgorae_driver_runtime::{format_schema_guidance, json_arr, json_i64, json_str};
use dolgorae_spi::{
    AQUARIUM_CONTEXT_ENV, DriverError, DriverErrorKind, McpServerInjection, ModelDescriptor,
    SessionSpec,
};
use serde_json::{Map, Value, json};

use crate::constraints::{SessionPlan, ToolList};
use crate::credentials::{PLAN_KIND, PROVIDER_ID, PlanKey};

/// The only mode this driver uses. `yolo` and `guarded` skip prompts, and `edit` approves
/// workspace writes by itself.
pub(crate) const MODE: &str = "build";
/// `session/create` fails without a reasoning level, and ZCode reports the levels of a model only
/// afterwards. This is ZCode's own default, the last level, for every model in the plan's list.
const DEFAULT_LEVEL: &str = "max";
pub(crate) const METHOD_NOT_FOUND: i64 = -32601;

pub(crate) fn request(id: u64, method: &str, params: &Value) -> Value {
    json!({"id": id, "method": method, "params": params})
}

pub(crate) fn reply(id: &Value, result: Value) -> Value {
    json!({"id": id, "result": result})
}

pub(crate) fn unsupported_method_reply(id: &Value) -> Value {
    json!({"id": id, "error": {"code": METHOD_NOT_FOUND, "message": "method not supported by this client"}})
}

/// Announces the Coding Plan account. ZCode answers `received` even for a wrong revision, so only
/// a successful `session/create` confirms it.
pub(crate) fn account_config(overlay_revision: &str) -> Value {
    json!({
        "revision": "dolgorae",
        "basedOnZCodeBuiltinRevision": overlay_revision,
        "providers": {PROVIDER_ID: {"access": {"type": "zhipu-account", "entitled": true}}},
        "states": {PROVIDER_ID: {"availability": "available", "entitled": true, "current": true}},
    })
}

/// Accepts `GLM-…` or `account:zai-individual-coding-plan/GLM-…` and rejects every other provider,
/// so that a usage-billed provider can never be requested.
pub(crate) fn requested_model(model: Option<&str>) -> Result<Option<String>, DriverError> {
    let Some(requested) = model.map(str::trim).filter(|m| !m.is_empty()) else {
        return Ok(None);
    };
    match requested.rsplit_once('/') {
        None => Ok(Some(requested.to_owned())),
        Some((PROVIDER_ID, id)) if !id.is_empty() => Ok(Some(id.to_owned())),
        Some(_) => Err(DriverError::InvalidConfig(format!(
            "model '{requested}' is not a Z.AI Individual Coding Plan model"
        ))),
    }
}

/// ZCode refuses every selection of a model without a reasoning level.
pub(crate) fn model_ref(model_id: &str, reasoning_level: &str) -> Value {
    json!({
        "providerId": PROVIDER_ID,
        "modelId": model_id,
        "options": {"reasoningLevel": reasoning_level},
    })
}

/// Parameters of `session/create`, or of `session/resume` when `resume_id` is set. ZCode does not
/// store the tool lists and directories, so a resume sends them again.
pub(crate) fn open_session_params(
    spec: &SessionSpec,
    plan: &SessionPlan,
    workspace: &Path,
    model_id: &str,
    resume_id: Option<&str>,
) -> Value {
    let path = workspace.to_string_lossy();
    let context = spec.env.get(AQUARIUM_CONTEXT_ENV).map(String::as_str);
    let mut params = json!({
        "workspace": {"workspacePath": path, "workspaceKey": path},
        "mcpServers": mcp_servers(&spec.mcp_servers, context),
    });
    match &plan.tools {
        Some(ToolList::Allow(tools)) => params["toolAllowlist"] = json!(tools),
        Some(ToolList::Deny(tools)) => params["toolDenylist"] = json!(tools),
        None => {}
    }
    if !plan.writes.read_roots.is_empty() {
        params["additionalDirectories"] = json!(plan.writes.read_roots);
    }
    if let Some(id) = resume_id {
        params["sessionId"] = json!(id);
        // Without a requested level, the session keeps its stored one.
        if let Some(effort) = &spec.effort {
            params["thoughtLevel"] = json!(effort);
        }
    } else {
        params["mode"] = json!(MODE);
        // ZCode checks the level of the model but then applies only `thoughtLevel`.
        let level = spec.effort.as_deref().unwrap_or(DEFAULT_LEVEL);
        params["model"] = model_ref(model_id, level);
        params["thoughtLevel"] = json!(level);
        params["persistence"] = json!("immediate");
        params["titleGenerationEnabled"] = json!(false);
    }
    params
}

fn mcp_servers(servers: &[McpServerInjection], context: Option<&str>) -> Vec<Value> {
    servers
        .iter()
        .map(|server| {
            let mut env: Vec<Value> = server
                .env
                .iter()
                .map(|(name, value)| json!({"name": name, "value": value}))
                .collect();
            if let Some(value) = context.filter(|_| !server.env.contains_key(AQUARIUM_CONTEXT_ENV))
            {
                env.push(json!({"name": AQUARIUM_CONTEXT_ENV, "value": value}));
            }
            json!({
                "name": server.name,
                "command": server.command.to_string_lossy(),
                "args": server.args,
                "env": env,
            })
        })
        .collect()
}

/// Text placed before the first prompt, because the protocol has no field for role instructions
/// or an output schema.
pub(crate) fn first_turn_preamble(role: Option<&str>, schema: Option<&Value>) -> Option<String> {
    let role = role.map(str::trim).filter(|r| !r.is_empty());
    let parts: Vec<String> = role
        .map(str::to_owned)
        .into_iter()
        .chain(schema.map(format_schema_guidance))
        .collect();
    (!parts.is_empty()).then(|| parts.join("\n\n"))
}

/// Answers `interaction/requestProviderRuntimeHeaders`. The key goes only to the Coding Plan
/// provider in Coding Plan mode.
pub(crate) fn provider_headers(params: &Value, key: Option<&PlanKey>) -> Value {
    let mode = params
        .pointer("/accountAccess/mode")
        .and_then(Value::as_str);
    if json_str(params, &["providerId"]) != Some(PROVIDER_ID) || mode != Some(PLAN_KIND) {
        return headers_refused("Dolgorae supplies the Z.AI Individual Coding Plan only");
    }
    match key {
        Some(key) => json!({"headersApplied": true, "requestAuth": {"apiKey": key.expose()}}),
        None => headers_refused("Dolgorae holds no valid Coding Plan key"),
    }
}

fn headers_refused(message: &str) -> Value {
    json!({"headersApplied": false, "errorMessage": message})
}

/// Answers `session/requestRuntimePreferences`. With automatic question resolution enabled,
/// ZCode would answer the user's questions by itself.
pub(crate) fn runtime_preferences() -> Value {
    json!({
        "nativeSearchEnhancementsEnabled": false,
        "toolSearchMode": "off",
        "memoryEnabled": false,
        "askUserQuestionAutoResolutionEnabled": false,
        "agentAlwaysBackgroundEnabled": false,
    })
}

/// A Coding Plan model together with the reasoning level that ZCode uses by default.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PlanModel {
    pub(crate) descriptor: ModelDescriptor,
    pub(crate) default_effort: Option<String>,
}

/// The parts of a session snapshot that the driver uses. `session/create`, `session/resume`,
/// `session/setModel`, `session/setThoughtLevel`, and `session/setMode` all return one.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct SessionSnapshot {
    pub(crate) session_id: Option<String>,
    pub(crate) workspace_path: Option<String>,
    pub(crate) mode: Option<String>,
    /// Current model, only when it belongs to the Coding Plan provider.
    pub(crate) model: Option<String>,
    pub(crate) models: Vec<PlanModel>,
    pub(crate) effort: Option<String>,
    pub(crate) default_effort: Option<String>,
    pub(crate) efforts: Vec<String>,
}

impl SessionSnapshot {
    pub(crate) fn parse(result: &Value) -> Self {
        let text = |pointer: &str| {
            result
                .pointer(pointer)
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        };
        let null = Value::Null;
        let model = result.pointer("/settings/model").unwrap_or(&null);
        let thought_level = result.pointer("/settings/thoughtLevel").unwrap_or(&null);
        let uses_plan = |model: &Value| json_str(model, &["providerId"]) == Some(PROVIDER_ID);
        Self {
            session_id: text("/session/sessionId"),
            workspace_path: text("/session/workspace/workspacePath"),
            mode: text("/settings/mode/current"),
            model: model
                .get("current")
                .filter(|current| uses_plan(current))
                .and_then(|current| json_str(current, &["modelId"]))
                .map(str::to_owned),
            models: json_arr(model, "available")
                .iter()
                .filter(|option| option.get("ref").is_some_and(uses_plan))
                .filter_map(plan_model)
                .collect(),
            effort: text("/settings/thoughtLevel/current"),
            default_effort: text("/settings/thoughtLevel/defaultLevel"),
            efforts: level_values(json_arr(thought_level, "available")),
        }
    }
}

fn plan_model(option: &Value) -> Option<PlanModel> {
    let id = option.pointer("/ref/modelId")?.as_str()?;
    let reasoning = option.get("reasoning").unwrap_or(&Value::Null);
    Some(PlanModel {
        descriptor: ModelDescriptor {
            id: id.to_owned(),
            display_name: json_str(option, &["label"]).unwrap_or(id).to_owned(),
            efforts: level_values(json_arr(reasoning, "levels")),
        },
        default_effort: json_str(reasoning, &["defaultLevel"]).map(str::to_owned),
    })
}

fn level_values(levels: &[Value]) -> Vec<String> {
    levels
        .iter()
        .filter_map(|level| json_str(level, &["value"]))
        .map(str::to_owned)
        .collect()
}

/// Builds an error from a JSON-RPC error object. `error.data` holds stack traces with local
/// paths, so only the code and the message are used. The caller has removed the key from both.
pub(crate) fn rpc_error(method: &str, error: &Value) -> DriverError {
    let code = json_i64(error, &["code"]);
    let kind = match code {
        Some(-32602 | -32004) => DriverErrorKind::InvalidConfig,
        Some(-32600 | METHOD_NOT_FOUND | -32700) => DriverErrorKind::Protocol,
        _ => DriverErrorKind::ProviderErrorUnknown,
    };
    let message = json_str(error, &["message"]).unwrap_or("no message");
    DriverError::classified(
        kind,
        format!("ZCode rejected '{method}': {message}"),
        code.map(|c| c.to_string()),
    )
}

/// Classifies `attribution.reason`. For `rate_limited`, `retryable: false` means an exhausted
/// quota and anything else a temporary limit.
pub(crate) fn classify_reason(reason: &str, retryable: Option<bool>) -> DriverErrorKind {
    match reason {
        // A malformed key is reported as `provider_not_configured`.
        "auth_failed" | "provider_not_configured" => DriverErrorKind::Auth,
        "rate_limited" if retryable == Some(false) => DriverErrorKind::Quota,
        "rate_limited" | "provider_overloaded" => DriverErrorKind::RateLimit,
        "timeout" | "stream_idle_timeout" => DriverErrorKind::Timeout,
        "invalid_request" => DriverErrorKind::InvalidConfig,
        _ => DriverErrorKind::ProviderErrorUnknown,
    }
}

/// Reply content for `interaction/requestUserInput`: answers keyed by the question text.
pub(crate) fn accepted_answers(answers: Map<String, Value>) -> Value {
    json!({"action": "accept", "content": {"answers": answers}})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_coding_plan_models_can_be_requested() {
        let ok = |m| requested_model(Some(m)).expect("accepted");
        assert_eq!(requested_model(None).unwrap(), None);
        assert_eq!(ok(" "), None);
        assert_eq!(ok("GLM-5.4").as_deref(), Some("GLM-5.4"));
        assert_eq!(
            ok("account:zai-individual-coding-plan/GLM-5.3").as_deref(),
            Some("GLM-5.3")
        );
        for other in [
            "zai-api/GLM-5.4",
            "account:zai-team-coding-plan/GLM-5.4",
            "account:zai-individual-coding-plan/",
            "/GLM-5.4",
        ] {
            let err = requested_model(Some(other)).expect_err(other);
            assert_eq!(err.kind(), DriverErrorKind::InvalidConfig);
        }
    }

    #[test]
    fn rate_limit_reason_separates_quota_from_temporary_limits() {
        use DriverErrorKind as K;
        for (reason, retryable, kind) in [
            ("rate_limited", Some(false), K::Quota),
            ("rate_limited", Some(true), K::RateLimit),
            ("rate_limited", None, K::RateLimit),
            ("provider_overloaded", Some(true), K::RateLimit),
            ("auth_failed", Some(false), K::Auth),
            ("provider_not_configured", None, K::Auth),
            ("timeout", None, K::Timeout),
            ("context_exceeded", None, K::ProviderErrorUnknown),
            ("some_future_reason", None, K::ProviderErrorUnknown),
        ] {
            assert_eq!(classify_reason(reason, retryable), kind, "{reason}");
        }
    }

    #[test]
    fn rpc_errors_never_include_error_data() {
        let error =
            json!({"code": -32603, "message": "boom", "data": {"stack": "/Users/x/secret"}});
        let err = rpc_error("session/create", &error);
        assert_eq!(err.native_code(), Some("-32603"));
        assert!(!format!("{err:?}").contains("/Users/x"), "{err:?}");
    }

    #[test]
    fn snapshot_reports_only_coding_plan_models() {
        let snapshot = SessionSnapshot::parse(&json!({
            "session": {"sessionId": "s1", "workspace": {"workspacePath": "/w", "workspaceKey": "/w"}},
            "settings": {
                "mode": {"current": "build"},
                "model": {
                    "current": {"providerId": "zai-api", "modelId": "GLM-5.4"},
                    "available": [
                        {"ref": {"providerId": "zai-api", "modelId": "GLM-5.4"}, "label": "API"},
                        {"ref": {"providerId": PROVIDER_ID, "modelId": "GLM-5.4"}, "label": "GLM 5.4",
                         "reasoning": {"levels": [{"value": "low", "label": "Low"}, {"value": "max", "label": "Max"}], "defaultLevel": "low"}}
                    ]
                },
                "thoughtLevel": {"enabled": true, "defaultLevel": "max", "available": [{"value": "low", "label": "Low"}]}
            }
        }));
        assert_eq!(snapshot.model, None);
        assert_eq!(snapshot.models.len(), 1);
        assert_eq!(snapshot.models[0].descriptor.efforts, ["low", "max"]);
        assert_eq!(snapshot.models[0].default_effort.as_deref(), Some("low"));
        assert_eq!(snapshot.default_effort.as_deref(), Some("max"));
        assert_eq!(snapshot.efforts, ["low"]);
    }
}
