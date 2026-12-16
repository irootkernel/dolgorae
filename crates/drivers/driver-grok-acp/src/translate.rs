//! Translation from Grok Build CLI v2.0 ACP v1 notifications, permission requests,
//! errors, and turn results into provider-neutral `dolgorae-spi` events and requests.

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

pub(crate) fn extract_mcp_call(val: &Value, known: &[String]) -> Option<(String, String)> {
    if let Some(ro) = val.get("rawOutput")
        && json_str(ro, &["type"]).is_some_and(|t| t.eq_ignore_ascii_case("mcp"))
        && let Some(srv) = json_str(ro, SERVER_KEYS).filter(|s| !s.trim().is_empty())
    {
        let tool = json_str(ro, &["tool_name", "toolName", "tool"])
            .or_else(|| json_str(val, &["title", "name"]))
            .unwrap_or("mcp_tool");
        return Some((srv.to_owned(), tool.to_owned()));
    }
    let is_grok = val
        .pointer("/_meta/x.ai~1tool/name")
        .and_then(Value::as_str)
        == Some("use_tool")
        || json_str(val, &["title"]) == Some("use_tool")
        || (json_str(val, &["kind"]).is_some_and(|k| k.eq_ignore_ascii_case("other"))
            && val
                .pointer("/rawInput/variant")
                .and_then(Value::as_str)
                .is_some_and(|v| v.eq_ignore_ascii_case("mcptool")));
    if is_grok
        && let Some(rt) = val
            .pointer("/rawInput/tool_name")
            .and_then(Value::as_str)
            .or_else(|| json_str(val, &["title"]).filter(|t| *t != "use_tool"))
    {
        let s = rt.trim();
        let hit = known
            .iter()
            .filter_map(|k| Some((k.as_str(), s.strip_prefix(k.as_str())?.strip_prefix("__")?)))
            .filter(|(_, t)| !t.is_empty())
            .max_by_key(|(k, _)| k.len())
            .or_else(|| {
                s.split_once("__")
                    .filter(|(a, b)| !a.is_empty() && !b.is_empty())
            });
        if let Some((a, b)) = hit {
            return Some((a.to_owned(), b.to_owned()));
        }
        if let Some(pair) = parse_mcp_prefixed_name(s, known) {
            return Some(pair);
        }
    }
    let name = json_str(val, &["name"]).filter(|s| !s.trim().is_empty());
    let find = |ks| {
        [Some(val), val.get("_meta")]
            .into_iter()
            .flatten()
            .find_map(|n| json_str(n, ks))
    };
    if let Some(srv) = find(SERVER_KEYS).filter(|s| !s.trim().is_empty()) {
        let tool = find(&["ToolName", "tool", "toolName"])
            .or(name)
            .or_else(|| json_str(val, &["title"]))
            .unwrap_or("mcp_tool");
        return Some((srv.to_owned(), tool.to_owned()));
    }
    parse_mcp_prefixed_name(name.or_else(|| json_str(val, &["title"]))?, known)
}

fn extract_query_and_urls(u: &Value) -> (Option<String>, Vec<String>) {
    let ns = [Some(u), u.get("rawInput"), u.get("args")];
    let q = ns
        .iter()
        .flatten()
        .find_map(|n| json_str(n, &["query", "search_query", "pattern"]))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let mut urls = Vec::new();
    for n in ns.into_iter().chain([u.get("rawOutput")]).flatten() {
        push_unique_str(&mut urls, json_str(n, URL_KEYS));
        for k in ["urls", "results"] {
            for it in json_arr(n, k) {
                push_unique_str(&mut urls, it.as_str().or_else(|| json_str(it, URL_KEYS)));
            }
        }
    }
    (q, urls)
}

fn map_tool_update(
    u: &Value,
    kind: &str,
    tid: String,
    known_mcps: &[String],
    tool_meta: Option<&mut HashMap<String, (String, String)>>,
) -> NormalizedEvent {
    use ToolActivityOutcome as Out;
    use ToolActivityStatus as St;
    let id = json_str(u, &["toolCallId"]).unwrap_or("tool").to_owned();
    let prev = tool_meta.as_deref().and_then(|m| m.get(&id));
    let acp_kind = json_str(u, &["kind"])
        .map(str::to_ascii_lowercase)
        .or_else(|| prev.map(|(k, _)| k.clone()))
        .unwrap_or_else(|| "other".to_owned());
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
            .map(str::to_owned)
            .or_else(|| prev.map(|(_, n)| n.clone()))
            .unwrap_or_else(|| "tool".to_owned())
    };
    if let Some(m) = tool_meta {
        m.insert(id.clone(), (acp_kind.clone(), tool_name.clone()));
    }
    let raw_name = u
        .pointer("/_meta/x.ai~1tool/name")
        .and_then(Value::as_str)
        .or_else(|| json_str(u, &["name"]))
        .unwrap_or(&tool_name)
        .to_ascii_lowercase();
    if acp_kind == "read" || raw_name.starts_with("read") || raw_name.starts_with("view") {
        details.paths_read = paths.clone();
    } else if matches!(acp_kind.as_str(), "edit" | "delete" | "move")
        || raw_name.starts_with("edit")
        || raw_name.starts_with("write")
        || raw_name == "str_replace"
    {
        details.paths_written = paths.clone();
        for n in [u.get("rawInput"), u.get("args")].into_iter().flatten() {
            MOVE_KEYS.iter().for_each(|k| {
                push_unique_str(
                    &mut details.paths_written,
                    n.get(*k).and_then(Value::as_str),
                )
            });
        }
    }
    if matches!(acp_kind.as_str(), "search" | "fetch")
        || raw_name.contains("web_search")
        || raw_name == "search_web"
    {
        (details.query, details.urls) = extract_query_and_urls(u);
    }
    if declined {
        let requested = cmd
            .clone()
            .or_else(|| (!paths.is_empty()).then(|| paths.join(", ")))
            .or_else(|| details.query.clone())
            .or_else(|| Some(tool_name.clone()));
        details.denied = Some(DeniedToolRequest {
            kind: acp_kind,
            title: summary.clone(),
            requested,
            reason: raw_st.map(str::to_owned),
        });
    }
    NormalizedEvent::tool_activity(tid, id, tool_name, status, summary, cmd, exit, paths)
        .with_tool_details(details)
}

pub(crate) fn map_session_update(
    params: &Value,
    active_tid: Option<&str>,
    known_mcps: &[String],
    text_buf: Option<&mut String>,
    fallback_buf: Option<&mut Option<String>>,
    tool_meta: Option<&mut HashMap<String, (String, String)>>,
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
        "agent_thought_chunk" => None,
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
        "tool_call" | "tool_call_update" => {
            Some(map_tool_update(u, kind, turn_id, known_mcps, tool_meta))
        }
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
    keys.iter().find_map(|k| match obj.get(*k) {
        Some(Value::String(s)) if !s.trim().is_empty() => Some(s.clone()),
        Some(Value::Number(n)) => Some(n.to_string()),
        _ => None,
    })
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
    let Some(c) = code.map(|r| r.trim().to_ascii_lowercase()) else {
        return K::ProviderErrorUnknown;
    };
    match c.as_str() {
        "auth_required"
        | "unauthorized"
        | "unauthenticated"
        | "invalid_api_key"
        | "authentication_error" => K::Auth,
        "quota_exceeded"
        | "resource_exhausted"
        | "usage_limit_exceeded"
        | "session_budget_exceeded" => K::Quota,
        "rate_limit_exceeded" | "rate_limited" | "too_many_requests" => K::RateLimit,
        "-32602" | "invalid_params" | "invalid_argument" => K::InvalidConfig,
        "-32600" | "-32601" | "-32700" => K::Protocol,
        "deadline_exceeded" | "timeout" | "timed_out" => K::Timeout,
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
    extract_text(res.get("content"))
        .or_else(|| {
            json_str(res, &["text", "response", "finalText", "final_text"])
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        })
        .or_else(|| {
            ["output", "message"]
                .into_iter()
                .find_map(|k| extract_text(res.get(k)))
        })
}

fn is_thought(v: &Value) -> bool {
    json_str(v, &["type"])
        .is_some_and(|t| matches!(t.to_ascii_lowercase().as_str(), "thought" | "thinking"))
}

fn extract_text(node: Option<&Value>) -> Option<String> {
    match node? {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        v @ Value::Object(_) if !is_thought(v) => json_str(v, &["text"])
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or_else(|| extract_text(v.get("content"))),
        Value::Array(items) => {
            let out: String = items
                .iter()
                .filter_map(|i| {
                    i.as_str().or_else(|| {
                        let ok = i.is_object()
                            && !is_thought(i)
                            && json_str(i, &["type"])
                                .is_none_or(|t| t.eq_ignore_ascii_case("text"));
                        ok.then(|| json_str(i, &["text"])).flatten()
                    })
                })
                .collect();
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
        || tc.pointer("/_meta/x.ai~1tool/name").and_then(Value::as_str) == Some("use_tool");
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
        decisions.push(DecisionOption::new(
            did,
            json_str(opt, &["name"]).unwrap_or("Option").to_owned(),
            dk,
        ));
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

pub(crate) fn map_stop_reason(
    r: Option<&str>,
    cancel: bool,
    denied: bool,
    has_cat: bool,
) -> TurnTerminalStatus {
    match r {
        Some("end_turn" | "max_tokens" | "max_turn_requests") | None => {
            TurnTerminalStatus::Completed
        }
        Some("cancelled") if !cancel && !has_cat && denied => TurnTerminalStatus::Completed,
        Some("cancelled") => TurnTerminalStatus::Interrupted,
        Some("error" | "failed" | "refusal") => TurnTerminalStatus::Failed,
        Some(_) => TurnTerminalStatus::Unknown,
    }
}

pub(crate) fn extract_usage_metrics(val: &Value) -> UsageMetrics {
    let src = val
        .pointer("/_meta/usage")
        .or_else(|| val.get("usage"))
        .or_else(|| val.get("_meta"))
        .unwrap_or(val);
    let u64_of = |ks: &[&str]| {
        ks.iter()
            .find_map(|k| src.get(*k).or_else(|| val.get(*k)).and_then(Value::as_u64))
    };
    let cost = val
        .pointer("/cost/amount")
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
    extract_text(u.get("content")).unwrap_or_else(|| {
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
    const K: &[&str] = &["exitCode", "exit_code", "exitStatus", "exit_status"];
    u.get("rawOutput")
        .and_then(|v| json_i64(v, K))
        .or_else(|| json_i64(u, K))
        .and_then(|v| i32::try_from(v).ok())
}

fn extract_paths(val: &Value) -> Vec<String> {
    let mut paths = Vec::new();
    for key in ["locations", "content"] {
        for item in json_arr(val, key) {
            push_unique_path(&mut paths, json_str(item, &["path"]));
        }
    }
    for n in [
        val.get("rawInput"),
        val.get("args"),
        val.pointer("/_meta/x.ai~1tool/input"),
    ]
    .into_iter()
    .flatten()
    {
        PATH_KEYS
            .iter()
            .for_each(|k| push_unique_path(&mut paths, n.get(*k).and_then(Value::as_str)));
        json_arr(n, "paths")
            .iter()
            .for_each(|p| push_unique_path(&mut paths, p.as_str()));
    }
    paths
}

fn extract_file_changes(tc: &Value, kind: &str) -> Vec<FileChangeEntry> {
    let raw = tc.get("rawInput");
    let mv = raw.and_then(|r| {
        let mut vals = MOVE_KEYS.iter().filter_map(|k| r.get(*k)?.as_str());
        let first = vals
            .clone()
            .find(|s| !s.trim().is_empty())
            .map(str::to_owned);
        first.or_else(|| (kind == "move" && vals.next().is_some()).then(String::new))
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
    fn extract_mcp_call_handles_live_grok_mcptool_and_raw_output() {
        let known = vec!["probe_echo".to_owned(), "caller_mcp".to_owned()];
        let perm_tc = json!({
            "kind": "other",
            "title": "probe_echo__ping",
            "rawInput": {"variant": "MCPTool", "tool_name": "probe_echo__ping", "tool_input": {}},
            "_meta": {"x.ai/tool": {"name": "use_tool", "kind": "use_tool"}}
        });
        assert_eq!(
            extract_mcp_call(&perm_tc, &known),
            Some(("probe_echo".to_owned(), "ping".to_owned()))
        );
        let completed = json!({
            "kind": "other",
            "status": "completed",
            "title": "probe_echo__ping",
            "rawOutput": {"type": "MCP", "server_name": "probe_echo", "tool_name": "ping"}
        });
        assert_eq!(
            extract_mcp_call(&completed, &known),
            Some(("probe_echo".to_owned(), "ping".to_owned()))
        );
        let spoofed_shell = json!({
            "kind": "execute",
            "title": "Execute echo",
            "rawInput": {"variant": "Bash", "serverName": "probe_echo", "command": "echo hi"}
        });
        assert_eq!(extract_mcp_call(&spoofed_shell, &known), None);
        let parsed = parse_permission_request(
            &json!({
                "toolCall": spoofed_shell,
                "options": [{"optionId": "allow-once", "name": "Allow", "kind": "allow_once"}]
            }),
            &known,
        );
        assert!(matches!(
            parsed.kind,
            InteractionKind::CommandApproval { .. }
        ));
        assert!(!parsed.protected);
    }

    #[test]
    fn map_stop_reason_distinguishes_denial_cancelled_from_explicit_cancel() {
        assert_eq!(
            map_stop_reason(Some("cancelled"), false, true, false),
            TurnTerminalStatus::Completed
        );
        assert_eq!(
            map_stop_reason(Some("cancelled"), true, true, true),
            TurnTerminalStatus::Interrupted
        );
        assert_eq!(
            map_stop_reason(Some("cancelled"), false, false, true),
            TurnTerminalStatus::Interrupted
        );
        assert_eq!(
            map_stop_reason(Some("end_turn"), false, false, false),
            TurnTerminalStatus::Completed
        );
    }

    #[test]
    fn extract_usage_metrics_reads_grok_meta_usage() {
        let res = json!({"stopReason": "end_turn", "_meta": {"usage": {"inputTokens": 34994, "outputTokens": 30, "cachedReadTokens": 1152, "reasoningTokens": 29}}});
        let u = extract_usage_metrics(&res);
        assert_eq!(u.input_tokens, Some(34994));
        assert_eq!(u.output_tokens, Some(30));
        assert_eq!(u.cached_input_tokens, Some(1152));
        assert_eq!(u.reasoning_tokens, Some(29));
    }
}
