//! Translation from Claude `stream-json` frames to `dolgorae-spi` events and interactions.

use std::collections::HashMap;

use dolgorae_driver_runtime::*;
use dolgorae_spi::*;
use serde_json::Value;

use crate::protocol::{ALLOW_ONCE, CANCEL, DENY_ONCE, DENY_SESSION, SUBMIT, extract_file_paths};

pub(crate) struct BuiltInteraction {
    pub(crate) request: InteractionRequest,
    pub(crate) allowed_decisions: Vec<String>,
    pub(crate) q_meta: Option<Vec<(String, String, bool)>>,
}
#[derive(Clone, Default)]
pub(crate) struct ActiveToolCall {
    pub(crate) tool_name: String,
    pub(crate) mcp_server: Option<String>,
    pub(crate) paths: Vec<String>,
    /// `Some(false)` = read, `Some(true)` = write, `None` = neither.
    pub(crate) is_write: Option<bool>,
    pub(crate) query: Option<String>,
    pub(crate) urls: Vec<String>,
    pub(crate) command: Option<String>,
}
fn parse_questions(input: &Value) -> (Vec<UserQuestionItem>, Vec<(String, String, bool)>) {
    let raw = json_arr(input, "questions");
    let fb;
    let items: &[Value] = if raw.is_empty() {
        let q = json_str(input, &["question", "prompt", "message"]).unwrap_or("Provide answer");
        fb = [serde_json::json!({"id": "q-0", "header": "Question", "question": q})];
        &fb
    } else {
        raw
    };
    let (mut out, mut meta) = (Vec::new(), Vec::new());
    for (i, q) in items.iter().enumerate() {
        let id = json_str_owned(q, &["id"]).unwrap_or_else(|| format!("q-{i}"));
        let question: String = json_str(q, &["question", "prompt"]).unwrap_or("").into();
        meta.push((
            id.clone(),
            question.clone(),
            json_bool(q, &["multiSelect", "multi_select"]),
        ));
        let options = json_arr(q, "options")
            .iter()
            .filter_map(|o| {
                Some(QuestionOption {
                    label: json_str_owned(o, &["label"])?,
                    description: json_str_owned(o, &["description"]),
                })
            })
            .collect();
        out.push(UserQuestionItem {
            id,
            header: json_str_owned(q, &["header"]),
            question,
            options,
            allows_other: json_opt_bool(q, &["allows_other", "is_other", "isOther"])
                .unwrap_or(true),
            is_secret: json_bool(q, &["is_secret", "isSecret"]),
        });
    }
    (out, meta)
}
pub(crate) fn build_interaction_request(
    iid: String,
    tid: String,
    tool: &str,
    input: &Value,
    decision_reason: Option<String>,
) -> BuiltInteraction {
    use DecisionKind as D;
    use InteractionKind as Ik;
    let reason = decision_reason.or_else(|| json_str_owned(input, &["description"]));
    let (mut protected, mut q_meta) = (false, None);
    let mut decisions = DecisionOption::list(&[
        (ALLOW_ONCE, "Allow once", D::AllowOnce),
        (DENY_ONCE, "Deny", D::DenyOnce),
    ]);
    let to_vec = |xs: &[&str]| xs.iter().map(|&s| s.to_owned()).collect::<Vec<_>>();
    let mut allowed = to_vec(&[ALLOW_ONCE, DENY_ONCE, DENY_SESSION, CANCEL]);
    let (kind, title) = match tool {
        "Bash" => {
            let cmd = json_str_owned(input, &["command"]);
            let title = cmd
                .as_deref()
                .map_or("Run Bash command".into(), |c| format!("Run command: {c}"));
            let k = Ik::CommandApproval {
                command: cmd.into_iter().collect(),
                cwd: json_str_owned(input, &["cwd"]),
                reason,
            };
            (k, title)
        }
        "Edit" | "Write" | "NotebookEdit" | "MultiEdit" => {
            let paths = extract_file_paths(input);
            let k = tool.to_ascii_lowercase();
            let changes = paths
                .iter()
                .map(|p| FileChangeEntry::new(p.clone(), None, k.clone(), None))
                .collect();
            let title = paths
                .first()
                .map_or(format!("{tool} file change"), |p| format!("{tool}: {p}"));
            (Ik::FileChangeApproval { changes, reason }, title)
        }
        "AskUserQuestion" => {
            let (questions, meta) = parse_questions(input);
            (q_meta, protected) = (Some(meta), questions.iter().any(|q| q.is_secret));
            let title = questions
                .first()
                .and_then(|q| q.header.clone())
                .unwrap_or_else(|| "User question".into());
            decisions = DecisionOption::list(&[
                (SUBMIT, "Submit", D::Submit),
                (CANCEL, "Cancel", D::Cancel),
            ]);
            allowed = to_vec(&[SUBMIT, DENY_ONCE, DENY_SESSION, CANCEL]);
            (Ik::UserQuestion { questions }, title)
        }
        _ => match parse_mcp_prefixed_name(tool, &[]) {
            Some((srv, mtool)) => {
                let msg = reason
                    .or_else(|| json_str_owned(input, &["message"]))
                    .unwrap_or_else(|| format!("Allow MCP tool {mtool} on server {srv}"));
                decisions = DecisionOption::list(&[
                    (ALLOW_ONCE, "Allow once", D::AllowOnce),
                    (DENY_ONCE, "Deny", D::DenyOnce),
                    (CANCEL, "Cancel", D::Cancel),
                ]);
                let title = format!("MCP {srv}: {mtool}");
                let k = Ik::McpElicitation {
                    server_name: srv,
                    message: msg,
                    requested_schema: None,
                };
                (k, title)
            }
            None => (
                Ik::PermissionRequest {
                    permissions: vec![tool.into()],
                    reason,
                },
                format!("Allow tool {tool}"),
            ),
        },
    };
    let mut request = InteractionRequest::new(
        iid,
        tid,
        kind,
        format!("can_use_tool:{tool}"),
        title,
        decisions,
    );
    request.protected = protected;
    BuiltInteraction {
        request,
        allowed_decisions: allowed,
        q_meta,
    }
}
pub(crate) fn build_denied_tool_request(
    tool: &str,
    title: &str,
    input: &Value,
    reason: Option<String>,
) -> DeniedToolRequest {
    let paths = extract_file_paths(input);
    let requested = match tool {
        "Bash" => json_str_owned(input, &["command"]),
        "Edit" | "Write" | "MultiEdit" | "NotebookEdit" | "Read" | "Glob" | "Grep" | "LS" => {
            (!paths.is_empty()).then(|| paths.join(", "))
        }
        "WebSearch" => json_str_owned(input, &["query"]),
        "WebFetch" => json_str_owned(input, &["url"]),
        _ => Some(tool.to_owned()),
    };
    DeniedToolRequest {
        kind: tool.to_ascii_lowercase(),
        title: (!title.is_empty()).then(|| title.to_owned()),
        requested,
        reason,
    }
}
fn extract_urls(node: Option<&Value>, out: &mut Vec<String>) {
    let Some(v) = node else { return };
    match v {
        Value::String(s) => {
            for tok in s.split(|c: char| {
                c.is_whitespace() || matches!(c, '"' | '\'' | '<' | '>' | '\\' | ',' | ']' | '}')
            }) {
                if let Some(pos) = tok.find("https://").or_else(|| tok.find("http://")) {
                    let mut clean = tok[pos..].trim_end_matches(['.', ';']);
                    while clean.ends_with(')')
                        && clean.matches(')').count() > clean.matches('(').count()
                    {
                        clean = &clean[..clean.len() - 1];
                    }
                    push_unique_str(out, Some(clean));
                }
            }
        }
        Value::Array(arr) => arr.iter().for_each(|i| extract_urls(Some(i), out)),
        Value::Object(map) => {
            for (k, c) in map {
                if matches!(k.as_str(), "url" | "href" | "link") {
                    push_unique_str(out, c.as_str());
                } else {
                    extract_urls(Some(c), out);
                }
            }
        }
        _ => {}
    }
}
fn tool_ev(
    tid: &str,
    id: String,
    name: String,
    out: ToolActivityOutcome,
    call: Option<&ActiveToolCall>,
    extra: (Option<String>, Vec<String>, Option<DeniedToolRequest>),
) -> NormalizedEvent {
    let (sum, urls, denied) = extra;
    let st = match out {
        ToolActivityOutcome::Started => ToolActivityStatus::Started,
        ToolActivityOutcome::Completed => ToolActivityStatus::Completed,
        _ => ToolActivityStatus::Failed,
    };
    let paths = call.map(|c| c.paths.clone()).unwrap_or_default();
    let (paths_read, paths_written) = match call.and_then(|c| c.is_write) {
        Some(false) => (paths.clone(), Vec::new()),
        Some(true) => (Vec::new(), paths.clone()),
        None => (Vec::new(), Vec::new()),
    };
    let mcp_server = call
        .and_then(|c| c.mcp_server.clone())
        .or_else(|| parse_mcp_prefixed_name(&name, &[]).map(|(s, _)| s));
    let det = ToolActivityDetails {
        mcp_server,
        paths_read,
        paths_written,
        query: call.and_then(|c| c.query.clone()),
        urls,
        outcome: Some(out),
        timestamp: None,
        denied,
    };
    let cmd = call.and_then(|c| c.command.clone());
    NormalizedEvent::tool_activity(tid.into(), id, name, st, sum, cmd, None, paths)
        .with_tool_details(det)
}
pub(crate) fn parse_assistant_blocks(
    frame: &Value,
    tid: &str,
    calls: &mut HashMap<String, ActiveToolCall>,
) -> (String, Vec<NormalizedEvent>) {
    let (mut text_out, mut evs) = (String::new(), Vec::new());
    let Some(msg) = frame.get("message") else {
        return (text_out, evs);
    };
    for b in json_arr(msg, "content") {
        match json_str(b, &["type"]) {
            Some("text") => {
                if let Some(t) = json_str(b, &["text"]) {
                    text_out.push_str(t);
                }
            }
            Some("tool_use") => {
                let id = json_str(b, &["id"]).unwrap_or("tool-unknown").to_owned();
                let name = json_str(b, &["name"]).unwrap_or("unknown").to_owned();
                let inp = b.get("input").unwrap_or(&Value::Null);
                let paths = extract_file_paths(inp);
                let mut call = ActiveToolCall {
                    tool_name: name.clone(),
                    paths,
                    ..Default::default()
                };
                match name.as_str() {
                    "Read" | "Glob" | "Grep" | "LS" => {
                        call.is_write = Some(false);
                        if name == "Grep" {
                            call.query = json_str_owned(inp, &["pattern"]);
                        }
                    }
                    "Edit" | "Write" | "MultiEdit" | "NotebookEdit" => call.is_write = Some(true),
                    "Bash" => call.command = json_str_owned(inp, &["command"]),
                    "WebSearch" => call.query = json_str_owned(inp, &["query"]),
                    "WebFetch" => push_unique_str(&mut call.urls, json_str(inp, &["url"])),
                    _ if name.starts_with("mcp__") => {
                        call.mcp_server = parse_mcp_prefixed_name(&name, &[]).map(|(s, _)| s)
                    }
                    _ => {}
                }
                let sum = json_str_owned(inp, &["description"])
                    .or_else(|| call.command.clone())
                    .or_else(|| call.query.clone())
                    .or_else(|| call.urls.first().cloned())
                    .or_else(|| call.paths.first().cloned());
                let extra = (sum, call.urls.clone(), None);
                evs.push(tool_ev(
                    tid,
                    id.clone(),
                    name,
                    ToolActivityOutcome::Started,
                    Some(&call),
                    extra,
                ));
                calls.insert(id, call);
            }
            _ => {}
        }
    }
    (text_out, evs)
}
pub(crate) fn parse_user_tool_results(
    frame: &Value,
    tid: &str,
    calls: &HashMap<String, ActiveToolCall>,
    denied: &mut HashMap<String, (String, DeniedToolRequest)>,
) -> Vec<NormalizedEvent> {
    let Some(msg) = frame.get("message") else {
        return Vec::new();
    };
    json_arr(msg, "content")
        .iter()
        .filter(|b| json_str(b, &["type"]) == Some("tool_result"))
        .map(|b| {
            let id = json_str(b, &["tool_use_id"])
                .unwrap_or("tool-unknown")
                .to_owned();
            let (call, den) = (calls.get(&id), denied.remove(&id));
            let name = call
                .map(|c| c.tool_name.clone())
                .or_else(|| den.as_ref().map(|(n, _)| n.clone()))
                .unwrap_or_else(|| "tool".into());
            let mut urls = call.map(|c| c.urls.clone()).unwrap_or_default();
            if matches!(name.as_str(), "WebSearch" | "WebFetch") {
                extract_urls(b.get("content"), &mut urls);
            }
            let (out, dreq) = if let Some((_, d)) = den {
                (ToolActivityOutcome::Denied, Some(d))
            } else if json_bool(b, &["is_error"]) {
                (ToolActivityOutcome::Failed, None)
            } else {
                (ToolActivityOutcome::Completed, None)
            };
            let extra = (extract_summary(b.get("content")), urls, dreq);
            tool_ev(tid, id, name, out, call, extra)
        })
        .collect()
}
pub(crate) fn flush_denied_tool_activities(
    tid: &str,
    denied: &mut HashMap<String, (String, DeniedToolRequest)>,
    calls: &HashMap<String, ActiveToolCall>,
) -> Vec<NormalizedEvent> {
    denied
        .drain()
        .map(|(id, (name, d))| {
            let call = calls.get(&id);
            let urls = call.map(|c| c.urls.clone()).unwrap_or_default();
            let extra = (None, urls, Some(d));
            tool_ev(tid, id, name, ToolActivityOutcome::Denied, call, extra)
        })
        .collect()
}
fn extract_summary(content: Option<&Value>) -> Option<String> {
    let raw = match content? {
        Value::String(s) if !s.is_empty() => s.clone(),
        Value::Array(items) => {
            let texts: Vec<&str> = items
                .iter()
                .filter_map(|i| json_str(i, &["text"]))
                .collect();
            (!texts.is_empty()).then(|| texts.join("\n"))?
        }
        _ => return None,
    };
    let mut chars = raw.chars();
    let snippet: String = chars.by_ref().take(256).collect();
    Some(if chars.next().is_some() {
        format!("{snippet}...")
    } else {
        snippet
    })
}
pub(crate) fn classify_error(
    native_code: Option<&str>,
    message: &str,
) -> (DriverErrorKind, Option<String>) {
    use DriverErrorKind as K;
    let preserved = native_code
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let c = preserved
        .as_deref()
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();
    let m = message.to_ascii_lowercase();
    let kind = if !(c.is_empty() || c == "error" || c.starts_with("error_")) {
        match c.as_str() {
            "invalid_api_key"
            | "authentication_error"
            | "unauthorized"
            | "usage_billed"
            | "login_required"
            | "auth_required"
            | "401" => K::Auth,
            "insufficient_quota" | "quota_exceeded" | "billing_error" | "credit_balance" => {
                K::Quota
            }
            "invalid_request_error" if m.contains("credit balance") => K::Quota,
            "rate_limit_error" | "rate_limit" | "overloaded_error" | "too_many_requests"
            | "429" => K::RateLimit,
            "invalid_request_error" | "invalid_config" | "unknown_flag" => K::InvalidConfig,
            "protocol_error" | "malformed_control_response" | "framing_error" => K::Protocol,
            "timeout" | "request_timeout" | "timed_out" => K::Timeout,
            "process_exit" | "process_exited" => K::ProcessExit,
            _ => K::ProviderErrorUnknown,
        }
    } else if [
        "invalid api key",
        "not logged in",
        "usage_billed",
        "authentication_error",
    ]
    .iter()
    .any(|p| m.contains(p))
    {
        K::Auth
    } else if ["credit balance", "quota exceeded", "insufficient quota"]
        .iter()
        .any(|p| m.contains(p))
    {
        K::Quota
    } else if m.contains("rate limit") || m.contains("overloaded") {
        K::RateLimit
    } else if m.contains("unknown option") || m.contains("unknown flag") {
        K::InvalidConfig
    } else {
        K::ProviderErrorUnknown
    };
    (kind, preserved)
}
fn non_empty_val(v: &Value, keys: &[&str], num: bool) -> Option<String> {
    keys.iter().find_map(|k| match v.get(*k)? {
        Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_owned()),
        Value::Number(n) if num => Some(n.to_string()),
        _ => None,
    })
}
pub(crate) fn extract_error_code(frame: &Value) -> Option<String> {
    let err = frame.get("error");
    non_empty_val(frame, &["error_code", "code"], true)
        .or_else(|| err.and_then(|e| non_empty_val(e, &["type", "code"], true)))
        .or_else(|| non_empty_val(frame, &["subtype"], false).filter(|s| s != "success"))
}
pub(crate) fn extract_error_message(frame: &Value) -> Option<String> {
    let err_msg = frame
        .get("error")
        .and_then(|e| non_empty_val(e, &["message"], false));
    if let Some(s) = non_empty_val(frame, &["error"], false).or(err_msg) {
        return Some(s);
    }
    let parts: Vec<&str> = json_arr(frame, "errors")
        .iter()
        .filter_map(|v| v.as_str().map(str::trim).filter(|s| !s.is_empty()))
        .collect();
    if !parts.is_empty() {
        return Some(parts.join("; "));
    }
    let res = json_bool(frame, &["is_error"])
        .then(|| non_empty_val(frame, &["result"], false))
        .flatten();
    non_empty_val(frame, &["message"], false).or(res)
}
pub(crate) fn classify_frame_error(frame: &Value, default_msg: &str) -> DriverError {
    let msg = extract_error_message(frame).unwrap_or_else(|| default_msg.into());
    let (mut kind, code) = classify_error(extract_error_code(frame).as_deref(), &msg);
    if kind == DriverErrorKind::Timeout {
        kind = DriverErrorKind::ProviderErrorUnknown;
    }
    DriverError::classified(kind, msg, code)
}
pub(crate) fn parse_error_frame(frame: &Value, tid: Option<String>) -> NormalizedEvent {
    let msg = extract_error_message(frame).unwrap_or_else(|| "claude provider error".into());
    let (kind, code) = classify_error(extract_error_code(frame).as_deref(), &msg);
    let retry = json_bool(frame, &["will_retry", "willRetry"]);
    NormalizedEvent::error(tid, msg, retry, kind, code)
}
pub(crate) fn parse_result_events(
    frame: &Value,
    tid: &str,
    fb: &str,
    interrupted: bool,
) -> Vec<NormalizedEvent> {
    let mut evs = Vec::new();
    let sub = json_str(frame, &["subtype"]).unwrap_or("");
    let is_err = json_bool(frame, &["is_error"]);
    let raw = json_str(frame, &["result"]).unwrap_or_default();
    let text = if raw.is_empty() { fb } else { raw }.to_owned();
    let structured = frame
        .get("structured_output")
        .filter(|v| !v.is_null())
        .cloned();
    if !is_err && (!text.is_empty() || structured.is_some()) {
        evs.push(NormalizedEvent::assistant_message(
            tid.into(),
            None,
            text,
            structured,
        ));
    }
    if let Some(metrics) = parse_usage(frame) {
        evs.push(NormalizedEvent::Usage {
            turn_id: Some(tid.into()),
            metrics,
        });
    }
    let (status, error) = if sub == "success" && !is_err {
        (TurnTerminalStatus::Completed, None)
    } else if matches!(sub, "interrupted" | "error_interrupted" | "cancelled")
        || (interrupted && sub == "error_during_execution")
    {
        (
            TurnTerminalStatus::Interrupted,
            extract_error_message(frame),
        )
    } else {
        let d = if sub.is_empty() {
            "turn failed".into()
        } else {
            format!("turn ended with subtype '{sub}'")
        };
        let msg = extract_error_message(frame).unwrap_or(d);
        let (kind, nc) = classify_error(extract_error_code(frame).as_deref(), &msg);
        evs.push(NormalizedEvent::error(
            Some(tid.into()),
            msg.clone(),
            false,
            kind,
            nc,
        ));
        (TurnTerminalStatus::Failed, Some(msg))
    };
    evs.push(NormalizedEvent::turn_completed(tid.into(), status, error));
    evs
}
fn parse_usage(frame: &Value) -> Option<UsageMetrics> {
    let u = frame.get("usage");
    let get = |k: &[&str]| u.and_then(|o| json_u64(o, k));
    let m = UsageMetrics {
        input_tokens: get(&["input_tokens"]),
        output_tokens: get(&["output_tokens"]),
        cached_input_tokens: get(&["cache_read_input_tokens", "cached_input_tokens"]),
        reasoning_tokens: get(&["reasoning_tokens"]),
        total_cost_usd: json_f64(frame, &["total_cost_usd"]),
    };
    (m != UsageMetrics::default()).then_some(m)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn unknown_assistant_block_ignored_and_unknown_error_code_preserved() {
        let mut calls = HashMap::new();
        let (text, evs) = parse_assistant_blocks(
            &json!({
                "message": {
                    "content": [
                        {"type": "vendor_future_block", "data": 123},
                        {"type": "text", "text": "hello"}
                    ]
                }
            }),
            "t1",
            &mut calls,
        );
        assert_eq!(text, "hello");
        assert!(evs.is_empty());

        let ev = parse_error_frame(
            &json!({"error_code": "vendor_future_fault", "message": "boom"}),
            Some("t1".into()),
        );
        assert!(matches!(
            ev,
            NormalizedEvent::Error {
                error_kind: DriverErrorKind::ProviderErrorUnknown,
                native_code: Some(code),
                ..
            } if code == "vendor_future_fault"
        ));
    }

    #[test]
    fn result_usage_maps_cached_reasoning_and_cost() {
        let evs = parse_result_events(
            &json!({
                "subtype": "success",
                "is_error": false,
                "result": "ok",
                "usage": {
                    "input_tokens": 120,
                    "output_tokens": 45,
                    "cache_read_input_tokens": 15,
                    "reasoning_tokens": 9
                },
                "total_cost_usd": 0.0042
            }),
            "t1",
            "",
            false,
        );
        assert!(evs.iter().any(|e| matches!(
            e,
            NormalizedEvent::Usage { turn_id: Some(tid), metrics }
                if tid == "t1"
                    && metrics.input_tokens == Some(120)
                    && metrics.output_tokens == Some(45)
                    && metrics.cached_input_tokens == Some(15)
                    && metrics.reasoning_tokens == Some(9)
                    && metrics.total_cost_usd == Some(0.0042)
        )));
    }
}
