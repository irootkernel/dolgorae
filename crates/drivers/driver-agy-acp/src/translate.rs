//! Translation from ACP v1 notifications, permission requests, errors, and
//! turn results into provider-neutral `dolgorae-spi` events and requests.

use std::collections::HashMap;

use dolgorae_driver_runtime::{json_arr, json_bool, json_i64, json_str};
use dolgorae_spi::{
    DecisionKind, DecisionOption, DriverError, DriverErrorKind, FileChangeEntry, InteractionKind,
    NormalizedEvent, ToolActivityStatus, TurnTerminalStatus, UsageMetrics,
};
use serde_json::Value;

const CWD_KEYS: &[&str] = &["cwd", "workingDirectory", "working_directory", "workdir"];
const MOVE_KEYS: &[&str] = &[
    "move_path",
    "movePath",
    "new_path",
    "newPath",
    "destination",
    "to",
];
const PATH_KEYS: &[&str] = &["path", "file_path", "filePath", "target_path", "targetPath"];
const CODE_KEYS: &[&str] = &["code", "errorCode", "error_code", "reason", "status"];

pub(crate) struct ParsedPermission {
    pub(crate) kind: InteractionKind,
    pub(crate) original_kind: String,
    pub(crate) title: String,
    pub(crate) decisions: Vec<DecisionOption>,
    pub(crate) option_by_decision: HashMap<String, String>,
    pub(crate) allow_once_decision: Option<(String, String)>,
    pub(crate) deny_decision: Option<(String, String)>,
    pub(crate) is_mode_change: bool,
}

pub(crate) fn map_session_update(
    params: &Value,
    active_turn_id: Option<&str>,
    turn_text_buf: Option<&mut String>,
    fallback_text_buf: Option<&mut Option<String>>,
) -> Option<NormalizedEvent> {
    let update = params.get("update").unwrap_or(params);
    let kind = json_str(update, &["sessionUpdate"]).unwrap_or("unknown_session_update");
    let turn_id = active_turn_id.unwrap_or_default().to_owned();

    match kind {
        "agent_message_chunk" => {
            let delta = extract_chunk_text(update);
            if let Some(buf) = turn_text_buf {
                buf.push_str(&delta);
            }
            Some(NormalizedEvent::TextDelta {
                turn_id,
                item_id: json_str(update, &["messageId", "itemId"]).map(str::to_owned),
                delta,
            })
        }
        "agent_message" => {
            let text = extract_chunk_text(update);
            if !text.is_empty()
                && let Some(slot) = fallback_text_buf
            {
                *slot = Some(text);
            }
            None
        }
        "error" => Some(map_error_event(update, active_turn_id)),
        "tool_call" | "tool_call_update" => {
            let status = match json_str(update, &["status"]) {
                Some("pending" | "in_progress") | None if kind == "tool_call" => {
                    ToolActivityStatus::Started
                }
                Some("pending" | "in_progress") | None => ToolActivityStatus::Delta,
                Some("completed") => ToolActivityStatus::Completed,
                Some("failed" | "error" | "cancelled") => ToolActivityStatus::Failed,
                Some(_) => ToolActivityStatus::Unknown,
            };
            Some(NormalizedEvent::tool_activity(
                turn_id,
                json_str(update, &["toolCallId"])
                    .unwrap_or("tool")
                    .to_owned(),
                json_str(update, &["title", "name", "kind"])
                    .unwrap_or("tool")
                    .to_owned(),
                status,
                json_str(update, &["title"]).map(str::to_owned),
                extract_command(update).map(|a| a.join(" ")),
                extract_exit_status(update),
                extract_paths(update),
            ))
        }
        "usage_update" => Some(NormalizedEvent::Usage {
            turn_id: active_turn_id.map(str::to_owned),
            metrics: extract_usage_metrics(update),
        }),
        other => Some(NormalizedEvent::Unknown {
            event_type: format!("acp.session_update.{other}"),
            payload: Some(update.clone()),
        }),
    }
}

fn code_field(node: &Value, keys: &[&str]) -> Option<String> {
    let obj = node.as_object()?;
    for key in keys {
        match obj.get(*key) {
            Some(Value::String(s)) if !s.trim().is_empty() => return Some(s.clone()),
            Some(Value::Number(n)) => return Some(n.to_string()),
            _ => {}
        }
    }
    None
}

/// Extracts the provider's original native error code from a JSON-RPC error object
/// or error notification payload, preferring structured `data.*` codes when present.
pub(crate) fn extract_native_code(val: &Value) -> Option<String> {
    let err = val.get("error").filter(|v| v.is_object()).unwrap_or(val);
    err.get("data")
        .and_then(|d| code_field(d, CODE_KEYS))
        .or_else(|| code_field(err, &["errorCode", "error_code", "reason", "status"]))
        .or_else(|| code_field(val, &["errorCode", "error_code", "reason", "status"]))
        .or_else(|| code_field(err, &["code"]))
        .or_else(|| code_field(val, &["code"]))
}

/// Classifies an extracted native code into a provider-neutral [`DriverErrorKind`],
/// falling back cleanly to [`DriverErrorKind::ProviderErrorUnknown`] for unseen codes.
pub(crate) fn classify_error_code(code: Option<&str>) -> DriverErrorKind {
    let Some(raw) = code else {
        return DriverErrorKind::ProviderErrorUnknown;
    };
    match raw.trim().to_ascii_lowercase().as_str() {
        "auth_required"
        | "unauthorized"
        | "unauthenticated"
        | "invalid_api_key"
        | "authentication_error" => DriverErrorKind::Auth,
        "quota_exceeded"
        | "resource_exhausted"
        | "usage_limit_exceeded"
        | "session_budget_exceeded" => DriverErrorKind::Quota,
        "rate_limit_exceeded" | "rate_limited" | "too_many_requests" => DriverErrorKind::RateLimit,
        "-32602" | "invalid_params" | "invalid_argument" => DriverErrorKind::InvalidConfig,
        "-32600" | "-32601" | "-32700" => DriverErrorKind::Protocol,
        "deadline_exceeded" | "timeout" | "timed_out" => DriverErrorKind::Timeout,
        _ => DriverErrorKind::ProviderErrorUnknown,
    }
}

pub(crate) fn classify_rpc_error(method: &str, err: &Value) -> DriverError {
    let native_code = extract_native_code(err);
    let kind = classify_error_code(native_code.as_deref());
    let detail = err
        .as_str()
        .map(str::to_owned)
        .or_else(|| {
            let msg = json_str(err, &["message"])?;
            match json_i64(err, &["code"]) {
                Some(c) => Some(format!("JSON-RPC error {c}: {msg}")),
                None => Some(msg.to_owned()),
            }
        })
        .unwrap_or_else(|| err.to_string());
    DriverError::classified(kind, format!("rpc '{method}': {detail}"), native_code)
}

pub(crate) fn map_error_event(val: &Value, active_turn_id: Option<&str>) -> NormalizedEvent {
    let err = val.get("error").filter(|v| v.is_object()).unwrap_or(val);
    let native_code = extract_native_code(val);
    let error_kind = classify_error_code(native_code.as_deref());
    let message = json_str(err, &["message", "error"])
        .or_else(|| json_str(val, &["message", "error"]))
        .unwrap_or("provider error")
        .to_owned();
    let will_retry = json_bool(val, &["willRetry", "will_retry", "retryable"])
        || json_bool(err, &["willRetry", "will_retry", "retryable"]);
    NormalizedEvent::Error {
        turn_id: active_turn_id.map(str::to_owned),
        message,
        will_retry,
        error_kind,
        native_code,
    }
}

/// Extracts a final assistant answer returned directly on a `session/prompt`
/// response payload when no streamed `agent_message_chunk` notifications arrived.
pub(crate) fn extract_prompt_response_text(res: &Value) -> Option<String> {
    if let Some(t) = extract_text_from_node(res.get("content")) {
        return Some(t);
    }
    if let Some(s) =
        json_str(res, &["text", "response", "finalText", "final_text"]).filter(|s| !s.is_empty())
    {
        return Some(s.to_owned());
    }
    for key in ["output", "message", "assistantMessage", "assistant_message"] {
        if let Some(t) = extract_text_from_node(res.get(key)) {
            return Some(t);
        }
    }
    if let Some(messages) = res.get("messages").and_then(Value::as_array) {
        for msg in messages.iter().rev() {
            let role_ok = json_str(msg, &["role"])
                .is_none_or(|r| matches!(r, "assistant" | "model" | "agent"));
            if role_ok && let Some(t) = extract_text_from_node(Some(msg)) {
                return Some(t);
            }
        }
    }
    None
}

fn is_thought_block(obj: &Value) -> bool {
    json_str(obj, &["type"])
        .is_some_and(|t| matches!(t.to_ascii_lowercase().as_str(), "thought" | "thinking"))
}

fn extract_text_from_node(node: Option<&Value>) -> Option<String> {
    let val = node?;
    match val {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Object(_) => {
            if is_thought_block(val) {
                return None;
            }
            if let Some(s) = json_str(val, &["text"]).filter(|s| !s.is_empty()) {
                return Some(s.to_owned());
            }
            extract_text_from_node(val.get("content"))
        }
        Value::Array(items) => {
            let mut out = String::new();
            for item in items {
                match item {
                    Value::String(s) => out.push_str(s),
                    Value::Object(_) if !is_thought_block(item) => {
                        let type_ok = json_str(item, &["type"])
                            .is_none_or(|t| t.eq_ignore_ascii_case("text"));
                        if type_ok && let Some(t) = json_str(item, &["text"]) {
                            out.push_str(t);
                        }
                    }
                    _ => {}
                }
            }
            (!out.is_empty()).then_some(out)
        }
        _ => None,
    }
}

pub(crate) fn parse_permission_request(params: &Value) -> ParsedPermission {
    let tc = params.get("toolCall").unwrap_or(&Value::Null);
    let kind_lower = json_str(tc, &["kind"])
        .unwrap_or("other")
        .to_ascii_lowercase();
    let title = json_str(tc, &["title"])
        .or_else(|| json_str(params, &["title"]))
        .unwrap_or("Permission request")
        .to_owned();
    let reason = json_str(params, &["reason"])
        .or_else(|| json_str(tc, &["title"]))
        .map(str::to_owned);
    let is_mode_change = matches!(
        kind_lower.as_str(),
        "switch_mode" | "set_mode" | "change_mode" | "mode"
    ) || title.to_ascii_lowercase().contains("switch_mode")
        || json_str(tc, &["name"]).is_some_and(|n| n.eq_ignore_ascii_case("switch_mode"));

    let kind = match kind_lower.as_str() {
        "execute" => InteractionKind::CommandApproval {
            command: extract_command(tc).unwrap_or_else(|| vec![title.clone()]),
            cwd: tc
                .get("rawInput")
                .and_then(|r| json_str(r, CWD_KEYS))
                .map(str::to_owned),
            reason,
        },
        "edit" | "delete" | "move" => InteractionKind::FileChangeApproval {
            changes: extract_file_changes(tc, &kind_lower),
            reason,
        },
        _ => {
            let mut permissions = vec![format!("acp:{kind_lower}")];
            if let Some(t) = json_str(tc, &["title"]).filter(|s| !s.is_empty()) {
                permissions.push(t.to_owned());
            }
            InteractionKind::PermissionRequest {
                permissions,
                reason,
            }
        }
    };

    let (mut decisions, mut option_by_decision) = (Vec::new(), HashMap::new());
    let (mut allow_once, mut deny_once, mut deny_always) = (None, None, None);

    for (idx, opt) in json_arr(params, "options").iter().enumerate() {
        let Some(native_id) = json_str(opt, &["optionId"]) else {
            continue;
        };
        let acp_kind = json_str(opt, &["kind"]).unwrap_or("");
        let (dec_kind, base) = match acp_kind {
            "allow_once" => (DecisionKind::AllowOnce, "allow_once"),
            "allow_always" => (DecisionKind::AllowSession, "allow_session"),
            "reject_once" => (DecisionKind::DenyOnce, "deny_once"),
            "reject_always" => (DecisionKind::DenySession, "deny_session"),
            _ => (DecisionKind::Unknown, "option"),
        };
        let decision_id = if base != "option" && !option_by_decision.contains_key(base) {
            base.to_owned()
        } else {
            format!("{base}_{idx}")
        };
        option_by_decision.insert(decision_id.clone(), native_id.to_owned());
        let pair = (decision_id.clone(), native_id.to_owned());
        match acp_kind {
            "allow_once" => {
                allow_once.get_or_insert(pair);
            }
            "reject_once" => {
                deny_once.get_or_insert(pair);
            }
            "reject_always" => {
                deny_always.get_or_insert(pair);
            }
            _ => {}
        }
        decisions.push(DecisionOption {
            decision_id,
            label: json_str(opt, &["name"]).unwrap_or("Option").to_owned(),
            kind: dec_kind,
        });
    }

    ParsedPermission {
        kind,
        original_kind: format!("acp:permission:{kind_lower}"),
        title,
        decisions,
        option_by_decision,
        allow_once_decision: allow_once,
        deny_decision: deny_once.or(deny_always),
        is_mode_change,
    }
}

pub(crate) fn map_stop_reason(stop_reason: Option<&str>) -> TurnTerminalStatus {
    match stop_reason {
        Some("end_turn" | "max_tokens" | "max_turn_requests") | None => {
            TurnTerminalStatus::Completed
        }
        Some("cancelled") => TurnTerminalStatus::Interrupted,
        Some("error" | "failed" | "refusal") => TurnTerminalStatus::Failed,
        Some(_) => TurnTerminalStatus::Unknown,
    }
}

pub(crate) fn extract_usage_metrics(val: &Value) -> UsageMetrics {
    let src = val.get("usage").unwrap_or(val);
    let u64_of = |keys: &[&str]| {
        keys.iter()
            .find_map(|k| src.get(*k).or_else(|| val.get(*k)).and_then(Value::as_u64))
    };
    let cost = val
        .get("cost")
        .and_then(|c| c.get("amount"))
        .and_then(Value::as_f64)
        .or_else(|| {
            ["totalCostUsd", "total_cost_usd"]
                .iter()
                .find_map(|k| src.get(*k).or_else(|| val.get(*k)).and_then(Value::as_f64))
        });
    UsageMetrics {
        input_tokens: u64_of(&["inputTokens", "input_tokens"]),
        output_tokens: u64_of(&["outputTokens", "output_tokens"]),
        cached_input_tokens: u64_of(&[
            "cachedInputTokens",
            "cachedReadTokens",
            "cached_input_tokens",
        ]),
        reasoning_tokens: u64_of(&["reasoningTokens", "thoughtTokens", "reasoning_tokens"]),
        total_cost_usd: cost,
    }
}

fn extract_chunk_text(update: &Value) -> String {
    extract_text_from_node(update.get("content")).unwrap_or_else(|| {
        json_str(update, &["text", "delta"])
            .unwrap_or_default()
            .to_owned()
    })
}

fn extract_command(val: &Value) -> Option<Vec<String>> {
    if let Some(raw) = val.get("rawInput") {
        let argv: Vec<String> = json_arr(raw, "command")
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect();
        if !argv.is_empty() {
            return Some(argv);
        }
        if let Some(cmd) = json_str(raw, &["command", "cmd"]).filter(|s| !s.is_empty()) {
            return Some(vec![cmd.to_owned()]);
        }
    }
    json_str(val, &["command"])
        .filter(|s| !s.is_empty())
        .map(|s| vec![s.to_owned()])
}

fn extract_exit_status(update: &Value) -> Option<i32> {
    const KEYS: &[&str] = &["exitCode", "exit_code", "exitStatus", "exit_status"];
    update
        .get("rawOutput")
        .and_then(|v| json_i64(v, KEYS))
        .or_else(|| json_i64(update, KEYS))
        .and_then(|v| i32::try_from(v).ok())
}

fn extract_paths(val: &Value) -> Vec<String> {
    let mut paths = Vec::new();
    let mut push = |p: &str| {
        if !p.is_empty() && !paths.iter().any(|e| e == p) {
            paths.push(p.to_owned());
        }
    };
    json_arr(val, "locations")
        .iter()
        .filter_map(|l| json_str(l, &["path"]))
        .for_each(&mut push);
    if let Some(raw) = val.get("rawInput") {
        PATH_KEYS
            .iter()
            .filter_map(|k| raw.get(*k).and_then(Value::as_str))
            .for_each(&mut push);
        json_arr(raw, "paths")
            .iter()
            .filter_map(Value::as_str)
            .for_each(&mut push);
    }
    paths
}

fn extract_file_changes(tc: &Value, change_kind: &str) -> Vec<FileChangeEntry> {
    let raw = tc.get("rawInput");
    let move_path = raw.and_then(|r| json_str(r, MOVE_KEYS)).map(str::to_owned);
    let unified_diff = raw
        .and_then(|r| json_str(r, &["diff", "unified_diff"]))
        .map(str::to_owned);
    extract_paths(tc)
        .into_iter()
        .map(|path| FileChangeEntry {
            path,
            move_path: move_path.clone(),
            kind: change_kind.to_owned(),
            unified_diff: unified_diff.clone(),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn classify_rpc_error_preserves_native_code_and_unknown_fallback() {
        let quota = classify_rpc_error(
            "session/prompt",
            &json!({"code": -32001, "message": "quota hit", "data": {"code": "quota_exceeded"}}),
        );
        assert_eq!(quota.kind(), DriverErrorKind::Quota);
        assert_eq!(quota.native_code(), Some("quota_exceeded"));

        let invalid = classify_rpc_error(
            "session/set_config_option",
            &json!({"code": -32602, "message": "bad option"}),
        );
        assert_eq!(invalid.kind(), DriverErrorKind::InvalidConfig);
        assert_eq!(invalid.native_code(), Some("-32602"));

        let unknown = classify_rpc_error(
            "session/prompt",
            &json!({"code": -32099, "message": "mystery", "data": {"code": "vendorFutureFault"}}),
        );
        assert_eq!(unknown.kind(), DriverErrorKind::ProviderErrorUnknown);
        assert_eq!(unknown.native_code(), Some("vendorFutureFault"));
    }

    #[test]
    fn extract_prompt_response_text_handles_unstreamed_shapes_and_excludes_thoughts() {
        assert_eq!(
            extract_prompt_response_text(&json!({
                "stopReason": "end_turn",
                "content": [
                    {"type": "thought", "text": "secret reasoning"},
                    {"type": "text", "text": "Hello "},
                    {"type": "text", "text": "world"}
                ]
            }))
            .as_deref(),
            Some("Hello world")
        );
        assert_eq!(
            extract_prompt_response_text(&json!({"stopReason": "end_turn", "text": "direct"}))
                .as_deref(),
            Some("direct")
        );
        assert_eq!(
            extract_prompt_response_text(&json!({
                "stopReason": "end_turn",
                "message": {"content": {"type": "text", "text": "from message"}}
            }))
            .as_deref(),
            Some("from message")
        );
        assert_eq!(
            extract_prompt_response_text(&json!({"stopReason": "end_turn", "usage": {}})),
            None
        );
    }
}
