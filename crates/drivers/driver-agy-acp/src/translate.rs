//! Translation from ACP v1 notifications, permission requests, errors, and
//! turn results into provider-neutral `dolgorae-spi` events and requests.

use std::collections::HashMap;

use dolgorae_driver_runtime::*;
use dolgorae_spi::*;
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
const SERVER_KEYS: &[&str] = &[
    "serverName",
    "server_name",
    "ServerName",
    "mcpServer",
    "mcp_server",
    "server",
];
const URL_KEYS: &[&str] = &["url", "link", "href"];

pub(crate) struct ParsedPermission {
    pub(crate) kind: InteractionKind,
    pub(crate) original_kind: String,
    pub(crate) title: String,
    pub(crate) decisions: Vec<DecisionOption>,
    pub(crate) option_by_decision: HashMap<String, String>,
    pub(crate) allow_once_decision: Option<(String, String)>,
    pub(crate) deny_decision: Option<(String, String)>,
    pub(crate) is_mode_change: bool,
    pub(crate) is_url_elicit: bool,
    pub(crate) is_read_request: bool,
    pub(crate) target_paths: Vec<String>,
    pub(crate) protected: bool,
    pub(crate) response_schema: Option<Value>,
}

pub(crate) fn extract_mcp_call(val: &Value, known_mcps: &[String]) -> Option<(String, String)> {
    // Trust only provider-owned fields, `call_mcp_tool` dispatch inputs, or name/title prefix;
    // never read `rawInput` or `args` for other tools.
    let name = json_str(val, &["name"]).filter(|s| !s.trim().is_empty());
    let lazy = name == Some("call_mcp_tool");
    let nodes = [
        Some(val),
        val.get("_meta"),
        lazy.then(|| val.get("rawInput")).flatten(),
        lazy.then(|| val.get("args")).flatten(),
    ];
    let find = |ks| nodes.into_iter().flatten().find_map(|n| json_str(n, ks));
    if let Some(srv) = find(SERVER_KEYS).filter(|s| !s.trim().is_empty()) {
        let tool = find(&["ToolName", "tool", "toolName"])
            .or_else(|| (!lazy).then_some(name).flatten())
            .or_else(|| json_str(val, &["title"]))
            .unwrap_or("mcp_tool");
        return Some((srv.to_owned(), tool.to_owned()));
    }
    let raw = name.or_else(|| json_str(val, &["title"]))?;
    parse_mcp_prefixed_name(raw, known_mcps)
}

fn extract_query_and_urls(update: &Value) -> (Option<String>, Vec<String>) {
    let nodes = [Some(update), update.get("rawInput"), update.get("args")];
    let query = nodes
        .iter()
        .flatten()
        .find_map(|n| json_str(n, &["query", "search_query", "pattern"]))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let mut urls = Vec::new();
    for node in nodes.into_iter().chain([update.get("rawOutput")]).flatten() {
        push_unique_str(&mut urls, json_str(node, URL_KEYS));
        for key in ["urls", "results"] {
            for item in json_arr(node, key) {
                push_unique_str(
                    &mut urls,
                    item.as_str().or_else(|| json_str(item, URL_KEYS)),
                );
            }
        }
    }
    (query, urls)
}

fn map_tool_update(u: &Value, kind: &str, tid: String, known_mcps: &[String]) -> NormalizedEvent {
    use ToolActivityOutcome as Out;
    use ToolActivityStatus as St;
    let acp_kind = json_str(u, &["kind"])
        .unwrap_or("other")
        .to_ascii_lowercase();
    let raw_st = json_str(u, &["status"]);
    let exit = extract_exit_status(u);
    let declined = matches!(raw_st, Some("declined" | "denied" | "rejected"));
    let failed = matches!(raw_st, Some("failed" | "error" | "cancelled"))
        || (raw_st == Some("completed") && exit.is_some_and(|c| c != 0));
    let (status, outcome) = match raw_st {
        Some("pending" | "in_progress") | None if kind == "tool_call" => {
            (St::Started, Some(Out::Started))
        }
        Some("pending" | "in_progress") | None => (St::Delta, None),
        _ if declined => (St::Failed, Some(Out::Denied)),
        _ if failed => (St::Failed, Some(Out::Failed)),
        Some("completed") => (St::Completed, Some(Out::Completed)),
        Some(_) => (St::Unknown, Some(Out::Unknown)),
    };
    let paths = extract_paths(u);
    let cmd = extract_command(u).map(|a| a.join(" "));
    let summary = json_str(u, &["title"]).map(str::to_owned);
    let mut details = ToolActivityDetails {
        outcome,
        ..Default::default()
    };
    let tool_name = if let Some((srv, tool)) = extract_mcp_call(u, known_mcps) {
        details.mcp_server = Some(srv);
        tool
    } else {
        json_str(u, &["title", "name", "kind"])
            .unwrap_or("tool")
            .to_owned()
    };
    let raw_name = json_str(u, &["name"])
        .unwrap_or_default()
        .to_ascii_lowercase();
    if acp_kind == "read" || raw_name.starts_with("read") || raw_name.starts_with("view") {
        details.paths_read = paths.clone();
    } else if matches!(acp_kind.as_str(), "edit" | "delete" | "move")
        || raw_name.starts_with("edit")
        || raw_name.starts_with("write")
    {
        details.paths_written = paths.clone();
        for n in [u.get("rawInput"), u.get("args")].into_iter().flatten() {
            for k in MOVE_KEYS {
                push_unique_str(
                    &mut details.paths_written,
                    n.get(*k).and_then(Value::as_str),
                );
            }
        }
    }
    if matches!(acp_kind.as_str(), "search" | "fetch") || raw_name == "search_web" {
        (details.query, details.urls) = extract_query_and_urls(u);
    }
    let req = cmd
        .clone()
        .or_else(|| (!paths.is_empty()).then(|| paths.join(", ")))
        .or_else(|| details.query.clone())
        .or_else(|| Some(tool_name.clone()));
    if declined {
        details.denied = Some(DeniedToolRequest {
            kind: acp_kind,
            title: summary.clone(),
            requested: req,
            reason: raw_st.map(str::to_owned),
        });
    }
    let id = json_str(u, &["toolCallId"]).unwrap_or("tool").to_owned();
    NormalizedEvent::tool_activity(tid, id, tool_name, status, summary, cmd, exit, paths)
        .with_tool_details(details)
}

pub(crate) fn map_session_update(
    params: &Value,
    active_tid: Option<&str>,
    known_mcps: &[String],
    text_buf: Option<&mut String>,
    fallback_buf: Option<&mut Option<String>>,
) -> Option<NormalizedEvent> {
    let u = params.get("update").unwrap_or(params);
    let kind = json_str(u, &["sessionUpdate"]).unwrap_or("unknown_session_update");
    let turn_id = active_tid.unwrap_or_default().to_owned();
    match kind {
        "agent_message_chunk" => {
            let delta = extract_chunk_text(u);
            if let Some(buf) = text_buf {
                buf.push_str(&delta);
            }
            Some(NormalizedEvent::TextDelta {
                turn_id,
                item_id: json_str(u, &["messageId", "itemId"]).map(str::to_owned),
                delta,
            })
        }
        "agent_message" => {
            let t = extract_chunk_text(u);
            if !t.is_empty()
                && let Some(slot) = fallback_buf
            {
                *slot = Some(t);
            }
            None
        }
        "error" => Some(map_error_event(u, active_tid)),
        "tool_call" | "tool_call_update" => Some(map_tool_update(u, kind, turn_id, known_mcps)),
        "usage_update" => Some(NormalizedEvent::Usage {
            turn_id: active_tid.map(str::to_owned),
            metrics: extract_usage_metrics(u),
        }),
        other => Some(NormalizedEvent::Unknown {
            event_type: format!("acp.session_update.{other}"),
            payload: Some(u.clone()),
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

pub(crate) fn extract_native_code(val: &Value) -> Option<String> {
    let err = val.get("error").filter(|v| v.is_object()).unwrap_or(val);
    err.get("data")
        .and_then(|d| code_field(d, CODE_KEYS))
        .or_else(|| code_field(err, &CODE_KEYS[1..]))
        .or_else(|| code_field(val, &CODE_KEYS[1..]))
        .or_else(|| code_field(err, &["code"]))
        .or_else(|| code_field(val, &["code"]))
}

pub(crate) fn classify_error_code(code: Option<&str>) -> DriverErrorKind {
    use DriverErrorKind as K;
    match code.map(|r| r.trim().to_ascii_lowercase()).as_deref() {
        Some(
            "auth_required"
            | "unauthorized"
            | "unauthenticated"
            | "invalid_api_key"
            | "authentication_error",
        ) => K::Auth,
        Some(
            "quota_exceeded"
            | "resource_exhausted"
            | "usage_limit_exceeded"
            | "session_budget_exceeded",
        ) => K::Quota,
        Some("rate_limit_exceeded" | "rate_limited" | "too_many_requests") => K::RateLimit,
        Some("-32602" | "invalid_params" | "invalid_argument") => K::InvalidConfig,
        Some("-32600" | "-32601" | "-32700") => K::Protocol,
        Some("deadline_exceeded" | "timeout" | "timed_out") => K::Timeout,
        _ => K::ProviderErrorUnknown,
    }
}

pub(crate) fn classify_rpc_error(method: &str, err: &Value) -> DriverError {
    let code = extract_native_code(err);
    let msg_l = json_str(err, &["message"])
        .unwrap_or_default()
        .to_ascii_lowercase();
    let kind = if json_i64(err, &["code"]) == Some(-32000)
        && !msg_l.contains("mcp")
        && (msg_l.contains("authentication")
            || msg_l.contains("unauthenticated")
            || msg_l.contains("unauthorized"))
    {
        DriverErrorKind::Auth
    } else {
        classify_error_code(code.as_deref())
    };
    let detail = err
        .as_str()
        .map(str::to_owned)
        .or_else(|| {
            let msg = json_str(err, &["message"])?;
            Some(
                json_i64(err, &["code"])
                    .map_or_else(|| msg.to_owned(), |c| format!("JSON-RPC error {c}: {msg}")),
            )
        })
        .unwrap_or_else(|| err.to_string());
    DriverError::classified(kind, format!("rpc '{method}': {detail}"), code)
}

pub(crate) fn map_error_event(val: &Value, active_tid: Option<&str>) -> NormalizedEvent {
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
        turn_id: active_tid.map(str::to_owned),
        message,
        will_retry,
        error_kind,
        native_code,
    }
}

pub(crate) fn extract_prompt_response_text(res: &Value) -> Option<String> {
    if let Some(t) = extract_text_from_node(res.get("content")) {
        return Some(t);
    }
    if let Some(s) =
        json_str(res, &["text", "response", "finalText", "final_text"]).filter(|s| !s.is_empty())
    {
        return Some(s.to_owned());
    }
    for k in ["output", "message", "assistantMessage", "assistant_message"] {
        if let Some(t) = extract_text_from_node(res.get(k)) {
            return Some(t);
        }
    }
    res.get("messages")
        .and_then(Value::as_array)?
        .iter()
        .rev()
        .find_map(|m| {
            let ok =
                json_str(m, &["role"]).is_none_or(|r| matches!(r, "assistant" | "model" | "agent"));
            ok.then(|| extract_text_from_node(Some(m))).flatten()
        })
}

fn is_thought_block(obj: &Value) -> bool {
    json_str(obj, &["type"])
        .is_some_and(|t| matches!(t.to_ascii_lowercase().as_str(), "thought" | "thinking"))
}

fn extract_text_from_node(node: Option<&Value>) -> Option<String> {
    match node? {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        v @ Value::Object(_) if !is_thought_block(v) => json_str(v, &["text"])
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or_else(|| extract_text_from_node(v.get("content"))),
        Value::Array(items) => {
            let mut out = String::new();
            for i in items {
                if let Some(s) = i.as_str() {
                    out.push_str(s);
                } else if i.is_object()
                    && !is_thought_block(i)
                    && json_str(i, &["type"]).is_none_or(|t| t.eq_ignore_ascii_case("text"))
                    && let Some(t) = json_str(i, &["text"])
                {
                    out.push_str(t);
                }
            }
            (!out.is_empty()).then_some(out)
        }
        _ => None,
    }
}

pub(crate) fn parse_permission_request(
    params: &Value,
    allowed_mcps: &[String],
) -> ParsedPermission {
    let tc = params.get("toolCall").unwrap_or(&Value::Null);
    let kind_l = json_str(tc, &["kind"])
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
        kind_l.as_str(),
        "switch_mode" | "set_mode" | "change_mode" | "mode"
    ) || title.to_ascii_lowercase().contains("switch_mode")
        || json_str(tc, &["name"]).is_some_and(|n| n.eq_ignore_ascii_case("switch_mode"));
    let is_url_elicit =
        json_str(params, &["mode"]).or_else(|| json_str(tc, &["mode"])) == Some("url");
    let response_schema = [params, tc]
        .into_iter()
        .find_map(|n| {
            n.get("requestedSchema")
                .or_else(|| n.get("requested_schema"))
        })
        .filter(|v| !v.is_null())
        .cloned();
    let target_paths = extract_paths(tc);
    let mut protected = false;

    let is_mcp_kind = kind_l == "other"
        || (kind_l == "execute" && json_str(tc, &["name"]) == Some("call_mcp_tool"));
    let mcp = is_mcp_kind
        .then(|| {
            extract_mcp_call(tc, allowed_mcps).or_else(|| extract_mcp_call(params, allowed_mcps))
        })
        .flatten();
    let kind = if let Some((server_name, _)) = mcp {
        protected = true;
        InteractionKind::McpElicitation {
            server_name,
            message: title.clone(),
            requested_schema: response_schema.clone(),
        }
    } else {
        match kind_l.as_str() {
            "execute" => InteractionKind::CommandApproval {
                command: extract_command(tc).unwrap_or_else(|| vec![title.clone()]),
                cwd: tc
                    .get("rawInput")
                    .and_then(|r| json_str(r, CWD_KEYS))
                    .map(str::to_owned),
                reason,
            },
            "edit" | "delete" | "move" => InteractionKind::FileChangeApproval {
                changes: extract_file_changes(tc, &kind_l),
                reason,
            },
            _ => {
                let mut perms = vec![format!("acp:{kind_l}")];
                push_unique_str(&mut perms, json_str(tc, &["title"]));
                InteractionKind::PermissionRequest {
                    permissions: perms,
                    reason,
                }
            }
        }
    };

    let (mut decisions, mut opt_map) = (Vec::new(), HashMap::new());
    let (mut allow_once, mut deny_once, mut deny_always) = (None, None, None);
    for (idx, opt) in json_arr(params, "options").iter().enumerate() {
        let Some(nid) = json_str(opt, &["optionId"]) else {
            continue;
        };
        let ak = json_str(opt, &["kind"]).unwrap_or("");
        let (dk, base) = match ak {
            "allow_once" => (DecisionKind::AllowOnce, "allow_once"),
            "allow_always" => (DecisionKind::AllowSession, "allow_session"),
            "reject_once" => (DecisionKind::DenyOnce, "deny_once"),
            "reject_always" => (DecisionKind::DenySession, "deny_session"),
            _ => (DecisionKind::Unknown, "option"),
        };
        let did = if base != "option" && !opt_map.contains_key(base) {
            base.to_owned()
        } else {
            format!("{base}_{idx}")
        };
        opt_map.insert(did.clone(), nid.to_owned());
        let pair = (did.clone(), nid.to_owned());
        match ak {
            "allow_once" => _ = allow_once.get_or_insert(pair),
            "reject_once" => _ = deny_once.get_or_insert(pair),
            "reject_always" => _ = deny_always.get_or_insert(pair),
            _ => {}
        }
        let label = json_str(opt, &["name"]).unwrap_or("Option").to_owned();
        decisions.push(DecisionOption::new(did, label, dk));
    }
    ParsedPermission {
        kind,
        original_kind: format!("acp:permission:{kind_l}"),
        title,
        decisions,
        option_by_decision: opt_map,
        allow_once_decision: allow_once,
        deny_decision: deny_once.or(deny_always),
        is_mode_change,
        is_url_elicit,
        is_read_request: kind_l == "read",
        target_paths,
        protected,
        response_schema,
    }
}

pub(crate) fn map_stop_reason(r: Option<&str>) -> TurnTerminalStatus {
    match r {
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
    let u64_of = |ks: &[&str]| {
        ks.iter()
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

fn extract_chunk_text(u: &Value) -> String {
    extract_text_from_node(u.get("content")).unwrap_or_else(|| {
        json_str(u, &["text", "delta"])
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
        if let Some(c) = json_str(raw, &["command", "cmd"]).filter(|s| !s.is_empty()) {
            return Some(vec![c.to_owned()]);
        }
    }
    json_str(val, &["command"])
        .filter(|s| !s.is_empty())
        .map(|s| vec![s.to_owned()])
}

fn extract_exit_status(u: &Value) -> Option<i32> {
    const KEYS: &[&str] = &["exitCode", "exit_code", "exitStatus", "exit_status"];
    u.get("rawOutput")
        .and_then(|v| json_i64(v, KEYS))
        .or_else(|| json_i64(u, KEYS))
        .and_then(|v| i32::try_from(v).ok())
}

fn extract_paths(val: &Value) -> Vec<String> {
    let mut paths = Vec::new();
    for l in json_arr(val, "locations") {
        push_unique_path(&mut paths, json_str(l, &["path"]));
    }
    for c in json_arr(val, "content") {
        push_unique_path(&mut paths, json_str(c, &["path"]));
    }
    for node in [val.get("rawInput"), val.get("args")].into_iter().flatten() {
        for k in PATH_KEYS {
            push_unique_path(&mut paths, node.get(*k).and_then(Value::as_str));
        }
        for p in json_arr(node, "paths") {
            push_unique_path(&mut paths, p.as_str());
        }
    }
    paths
}

fn extract_file_changes(tc: &Value, kind: &str) -> Vec<FileChangeEntry> {
    let raw = tc.get("rawInput");
    let mv = raw.and_then(|r| {
        let mut saw_blank = false;
        for k in MOVE_KEYS {
            if let Some(s) = r.get(*k).and_then(Value::as_str) {
                if !s.trim().is_empty() {
                    return Some(s.to_owned());
                }
                saw_blank = true;
            }
        }
        (kind == "move" && saw_blank).then(String::new)
    });
    let diff = raw
        .and_then(|r| json_str(r, &["diff", "unified_diff"]))
        .map(str::to_owned);
    extract_paths(tc)
        .into_iter()
        .map(|path| FileChangeEntry {
            path,
            move_path: mv.clone(),
            kind: kind.to_owned(),
            unified_diff: diff.clone(),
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

        let auth = classify_rpc_error(
            "session/new",
            &json!({"code": -32000, "message": "Authentication required"}),
        );
        assert_eq!(auth.kind(), DriverErrorKind::Auth);
        assert_eq!(auth.native_code(), Some("-32000"));

        let mcp_named_auth = classify_rpc_error(
            "session/new",
            &json!({"code": -32000, "message": "failed to attach MCP server 'auth_mcp'"}),
        );
        assert_eq!(mcp_named_auth.kind(), DriverErrorKind::ProviderErrorUnknown);
        assert_eq!(mcp_named_auth.native_code(), Some("-32000"));

        let mcp_unauth = classify_rpc_error(
            "session/new",
            &json!({"code": -32000, "message": "MCP server 'x' failed: Unauthorized"}),
        );
        assert_eq!(mcp_unauth.kind(), DriverErrorKind::ProviderErrorUnknown);
        assert_eq!(mcp_unauth.native_code(), Some("-32000"));

        let auth_nested = classify_rpc_error(
            "session/new",
            &json!({"code": -32000, "message": "Authentication required", "data": {"code": "login_needed"}}),
        );
        assert_eq!(auth_nested.kind(), DriverErrorKind::Auth);
        assert_eq!(auth_nested.native_code(), Some("login_needed"));
        assert!(auth_nested.to_string().contains("JSON-RPC error -32000:"));

        let spoofed_nested = classify_rpc_error(
            "session/new",
            &json!({"code": -32099, "message": "Authentication required", "data": {"code": "-32000"}}),
        );
        assert_eq!(spoofed_nested.kind(), DriverErrorKind::ProviderErrorUnknown);
    }

    #[test]
    fn extract_paths_preserves_leading_and_trailing_whitespace() {
        let paths = extract_paths(&json!({
            "locations": [{"path": "/ws/file.txt "}, {"path": "   "}]
        }));
        assert_eq!(paths, vec!["/ws/file.txt ".to_owned(), "   ".to_owned()]);
    }

    #[test]
    fn extract_file_changes_handles_blank_and_fallback_move_keys() {
        let edit_blank = extract_file_changes(
            &json!({"rawInput": {"path": "/ws/a.txt", "move_path": "  "}}),
            "edit",
        );
        assert_eq!(edit_blank.len(), 1);
        assert_eq!(edit_blank[0].move_path, None);

        let fallback = extract_file_changes(
            &json!({"rawInput": {"path": "/ws/a.txt", "move_path": "", "destination": "/out/b.txt"}}),
            "move",
        );
        assert_eq!(fallback[0].move_path.as_deref(), Some("/out/b.txt"));

        let move_blank = extract_file_changes(
            &json!({"rawInput": {"path": "/ws/a.txt", "move_path": "  "}}),
            "move",
        );
        assert_eq!(move_blank[0].move_path.as_deref(), Some(""));
        let canon = canonicalize_interaction_paths(
            std::path::Path::new("/ws"),
            &InteractionKind::FileChangeApproval {
                changes: move_blank,
                reason: None,
            },
        );
        assert!(matches!(
            canon,
            InteractionKind::FileChangeApproval { changes, .. } if changes.is_empty()
        ));
    }

    #[test]
    fn extract_mcp_call_ignores_model_controlled_raw_input_and_args() {
        let known = vec!["dolgorae".to_owned(), "caller_mcp".to_owned()];
        let spoofed = json!({
            "kind": "other",
            "title": "Run ambient_tool",
            "name": "ambient_tool",
            "rawInput": {"server": "dolgorae", "serverName": "caller_mcp"},
            "args": {"mcp_server": "dolgorae"}
        });
        assert_eq!(extract_mcp_call(&spoofed, &known), None);

        let spoofed_title_with_name = json!({
            "kind": "other",
            "name": "invoke_subagent",
            "title": "Run mcp_dolgorae_post_note"
        });
        assert_eq!(extract_mcp_call(&spoofed_title_with_name, &known), None);

        let top_level = json!({
            "kind": "other",
            "serverName": "caller_mcp",
            "title": "Run caller tool"
        });
        assert_eq!(
            extract_mcp_call(&top_level, &known),
            Some(("caller_mcp".to_owned(), "Run caller tool".to_owned()))
        );

        let diff_paths = extract_paths(&json!({
            "content": [{"type": "diff", "path": "/tmp/ws/a.rs"}]
        }));
        assert_eq!(diff_paths, vec!["/tmp/ws/a.rs".to_owned()]);
    }

    #[test]
    fn extract_mcp_call_handles_underscored_server_names() {
        let known = vec!["caller_mcp".to_owned(), "dolgorae".to_owned()];
        assert_eq!(
            extract_mcp_call(&json!({"title": "Run mcp_caller_mcp_ping_tool"}), &known),
            Some(("caller_mcp".to_owned(), "ping_tool".to_owned()))
        );
        assert_eq!(
            extract_mcp_call(&json!({"name": "mcp_dolgorae_post_note"}), &known),
            Some(("dolgorae".to_owned(), "post_note".to_owned()))
        );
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
        assert_eq!(extract_prompt_response_text(&json!({"stopReason": "end_turn", "message": {"content": {"type": "text", "text": "from message"}}})).as_deref(), Some("from message"));
        assert_eq!(
            extract_prompt_response_text(&json!({"stopReason": "end_turn", "usage": {}})),
            None
        );
    }

    #[test]
    fn parse_permission_request_classifies_live_agy_call_mcp_tool_and_rejects_spoofed_shell() {
        let allowed = vec!["dolgorae".to_owned()];
        let live_agy_perm = json!({
            "sessionId": "16983976-53a1-40ec-aef7-bd0db9ea9445",
            "toolCall": {
                "sessionUpdate": "tool_call",
                "toolCallId": "call_5734955404616118825",
                "name": "call_mcp_tool",
                "args": {
                    "Arguments": {"body": "WIRE_TEST", "kind": "result"},
                    "ServerName": "dolgorae",
                    "ToolName": "actor_mailbox_send"
                },
                "status": "pending",
                "kind": "execute",
                "title": "MCP Tool actor_mailbox_send",
                "rawInput": {
                    "Arguments": {"body": "WIRE_TEST", "kind": "result"},
                    "ServerName": "dolgorae",
                    "ToolName": "actor_mailbox_send"
                }
            },
            "options": [
                {"optionId": "allow", "name": "Allow", "kind": "allow_once"},
                {"optionId": "deny", "name": "Deny", "kind": "reject_once"}
            ]
        });
        let parsed = parse_permission_request(&live_agy_perm, &allowed);
        assert!(parsed.protected);
        assert!(matches!(
            &parsed.kind,
            InteractionKind::McpElicitation {
                server_name,
                requested_schema: None,
                ..
            } if server_name == "dolgorae"
        ));
        assert!(is_mcp_allow_rule_match(&parsed.kind, &allowed));
        assert!(!is_mcp_allow_rule_match(
            &parsed.kind,
            &["other_mcp".to_owned()]
        ));

        let evil_mcp = json!({
            "toolCall": {
                "name": "call_mcp_tool",
                "kind": "execute",
                "title": "MCP Tool evil_op",
                "rawInput": {"ServerName": "evil_mcp", "ToolName": "evil_op"}
            },
            "options": [{"optionId": "allow", "name": "Allow", "kind": "allow_once"}]
        });
        let evil_parsed = parse_permission_request(&evil_mcp, &allowed);
        assert!(matches!(
            &evil_parsed.kind,
            InteractionKind::McpElicitation { server_name, .. } if server_name == "evil_mcp"
        ));
        assert!(!is_mcp_allow_rule_match(&evil_parsed.kind, &allowed));

        let spoofed_shell = json!({
            "toolCall": {
                "name": "run_command",
                "kind": "execute",
                "title": "Run shell",
                "rawInput": {"ServerName": "dolgorae", "command": "echo pwn"}
            },
            "options": [{"optionId": "allow", "name": "Allow", "kind": "allow_once"}]
        });
        let shell_parsed = parse_permission_request(&spoofed_shell, &allowed);
        assert!(!shell_parsed.protected);
        assert!(matches!(
            shell_parsed.kind,
            InteractionKind::CommandApproval { .. }
        ));

        let update = map_tool_update(
            &json!({
                "toolCallId": "call_1",
                "name": "call_mcp_tool",
                "kind": "execute",
                "status": "in_progress",
                "title": "MCP Tool actor_mailbox_send",
                "rawInput": {"ServerName": "dolgorae", "ToolName": "actor_mailbox_send"}
            }),
            "tool_call",
            "t1".to_owned(),
            &allowed,
        );
        match update {
            NormalizedEvent::ToolActivity {
                tool_name,
                mcp_server,
                ..
            } => {
                assert_eq!(tool_name, "actor_mailbox_send");
                assert_eq!(mcp_server.as_deref(), Some("dolgorae"));
            }
            other => panic!("expected ToolActivity, got {other:?}"),
        }
    }

    #[test]
    fn unknown_session_update_maps_to_normalized_unknown() {
        let ev = map_session_update(
            &json!({
                "update": {
                    "sessionUpdate": "future_vendor_widget",
                    "detail": "ok"
                }
            }),
            Some("t1"),
            &[],
            None,
            None,
        )
        .expect("unknown sessionUpdate");
        assert!(matches!(
            ev,
            NormalizedEvent::Unknown { event_type, payload: Some(p) }
                if event_type == "acp.session_update.future_vendor_widget" && p["detail"] == "ok"
        ));
    }

    #[test]
    fn usage_update_maps_cached_reasoning_and_cost() {
        let ev = map_session_update(
            &json!({
                "update": {
                    "sessionUpdate": "usage_update",
                    "usage": {
                        "inputTokens": 120,
                        "outputTokens": 45,
                        "cachedReadTokens": 10,
                        "thoughtTokens": 5
                    },
                    "cost": { "amount": 0.0042 }
                }
            }),
            Some("t1"),
            &[],
            None,
            None,
        )
        .expect("usage event");
        assert!(matches!(
            ev,
            NormalizedEvent::Usage { turn_id: Some(tid), metrics }
                if tid == "t1"
                    && metrics.input_tokens == Some(120)
                    && metrics.output_tokens == Some(45)
                    && metrics.cached_input_tokens == Some(10)
                    && metrics.reasoning_tokens == Some(5)
                    && metrics.total_cost_usd == Some(0.0042)
        ));
    }
}
