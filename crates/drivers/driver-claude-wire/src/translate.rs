//! Translation from Claude `stream-json` frames to `dolgorae-spi` events and interactions.

use std::collections::HashMap;

use dolgorae_driver_runtime::*;
use dolgorae_spi::*;
use serde_json::Value;

use crate::protocol::{ALLOW_ONCE, CANCEL, DENY_ONCE, DENY_SESSION, SUBMIT, extract_file_paths};

pub(crate) struct BuiltInteraction {
    pub(crate) request: InteractionRequest,
    pub(crate) allowed_decisions: Vec<String>,
    pub(crate) is_user_question: bool,
    pub(crate) question_meta: Vec<(String, String, bool)>,
}

fn opts(spec: &[(&str, &str, DecisionKind)]) -> Vec<DecisionOption> {
    spec.iter()
        .map(|&(id, lbl, kind)| DecisionOption {
            decision_id: id.into(),
            label: lbl.into(),
            kind,
        })
        .collect()
}

fn svec(items: &[&str]) -> Vec<String> {
    items.iter().map(|&s| s.into()).collect()
}

fn parse_questions(input: &Value) -> (Vec<UserQuestionItem>, Vec<(String, String, bool)>) {
    let mut out = Vec::new();
    let mut meta = Vec::new();
    for (i, q) in json_arr(input, "questions").iter().enumerate() {
        let id = json_str_owned(q, &["id"]).unwrap_or_else(|| format!("q-{i}"));
        let question: String = json_str(q, &["question", "prompt"]).unwrap_or("").into();
        let multi = json_bool(q, &["multiSelect", "multi_select"]);
        let allows_other = ["allows_other", "is_other", "isOther"]
            .into_iter()
            .find_map(|k| q.get(k).and_then(Value::as_bool))
            .unwrap_or(true);
        meta.push((id.clone(), question.clone(), multi));
        out.push(UserQuestionItem {
            id,
            header: json_str_owned(q, &["header"]),
            question,
            options: json_arr(q, "options")
                .iter()
                .filter_map(|o| {
                    Some(QuestionOption {
                        label: json_str_owned(o, &["label"])?,
                        description: json_str_owned(o, &["description"]),
                    })
                })
                .collect(),
            allows_other,
            is_secret: json_bool(q, &["is_secret", "isSecret"]),
        });
    }
    if out.is_empty() {
        let q = json_str(input, &["question", "prompt", "message"]).unwrap_or("Provide answer");
        meta.push(("q-0".into(), q.into(), false));
        out.push(UserQuestionItem {
            id: "q-0".into(),
            header: Some("Question".into()),
            question: q.into(),
            options: Vec::new(),
            allows_other: true,
            is_secret: false,
        });
    }
    (out, meta)
}

pub(crate) fn build_interaction_request(
    interaction_id: String,
    turn_id: String,
    tool_name: &str,
    input: &Value,
    decision_reason: Option<String>,
) -> BuiltInteraction {
    let reason = decision_reason.or_else(|| json_str_owned(input, &["description"]));
    let mut protected = false;
    let (mut is_user_question, mut question_meta) = (false, Vec::new());
    let mut decisions = opts(&[
        (ALLOW_ONCE, "Allow once", DecisionKind::AllowOnce),
        (DENY_ONCE, "Deny", DecisionKind::DenyOnce),
    ]);
    let mut allowed = svec(&[ALLOW_ONCE, DENY_ONCE, DENY_SESSION, CANCEL]);

    let (kind, title) = match tool_name {
        "Bash" => {
            let cmd = json_str_owned(input, &["command"]);
            let title = cmd
                .as_deref()
                .map_or("Run Bash command".into(), |c| format!("Run command: {c}"));
            let k = InteractionKind::CommandApproval {
                command: cmd.into_iter().collect(),
                cwd: json_str_owned(input, &["cwd"]),
                reason,
            };
            (k, title)
        }
        "Edit" | "Write" | "NotebookEdit" | "MultiEdit" => {
            let paths = extract_file_paths(input);
            let k = tool_name.to_ascii_lowercase();
            let changes = paths
                .iter()
                .map(|p| FileChangeEntry {
                    path: p.clone(),
                    move_path: None,
                    kind: k.clone(),
                    unified_diff: None,
                })
                .collect();
            let title = paths
                .first()
                .map_or(format!("{tool_name} file change"), |p| {
                    format!("{tool_name}: {p}")
                });
            (
                InteractionKind::FileChangeApproval { changes, reason },
                title,
            )
        }
        "AskUserQuestion" => {
            let (questions, meta) = parse_questions(input);
            is_user_question = true;
            question_meta = meta;
            protected = questions.iter().any(|q| q.is_secret);
            let title = questions
                .first()
                .and_then(|q| q.header.clone())
                .unwrap_or_else(|| "User question".into());
            decisions = opts(&[
                (SUBMIT, "Submit", DecisionKind::Submit),
                (CANCEL, "Cancel", DecisionKind::Cancel),
            ]);
            allowed = svec(&[SUBMIT, DENY_ONCE, DENY_SESSION, CANCEL]);
            (InteractionKind::UserQuestion { questions }, title)
        }
        _ if tool_name.starts_with("mcp__")
            && parse_mcp_prefixed_name(tool_name, &[]).is_some() =>
        {
            let (server_name, mcp_tool) = parse_mcp_prefixed_name(tool_name, &[]).unwrap();
            let message = reason
                .or_else(|| json_str_owned(input, &["message"]))
                .unwrap_or_else(|| format!("Allow MCP tool {mcp_tool} on server {server_name}"));
            decisions = opts(&[
                (ALLOW_ONCE, "Allow once", DecisionKind::AllowOnce),
                (DENY_ONCE, "Deny", DecisionKind::DenyOnce),
                (CANCEL, "Cancel", DecisionKind::Cancel),
            ]);
            let title = format!("MCP {server_name}: {mcp_tool}");
            let k = InteractionKind::McpElicitation {
                server_name,
                message,
                requested_schema: None,
            };
            (k, title)
        }
        _ => (
            InteractionKind::PermissionRequest {
                permissions: vec![tool_name.into()],
                reason,
            },
            format!("Allow tool {tool_name}"),
        ),
    };

    let mut request = InteractionRequest::new(
        interaction_id,
        turn_id,
        kind,
        format!("can_use_tool:{tool_name}"),
        title,
        decisions,
    );
    request.protected = protected;
    BuiltInteraction {
        request,
        allowed_decisions: allowed,
        is_user_question,
        question_meta,
    }
}

pub(crate) fn parse_assistant_blocks(
    frame: &Value,
    turn_id: &str,
    tool_names: &mut HashMap<String, String>,
) -> (String, Vec<NormalizedEvent>) {
    let (mut text_out, mut events) = (String::new(), Vec::new());
    let Some(msg) = frame.get("message") else {
        return (text_out, events);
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
                let cmd = (name == "Bash")
                    .then(|| json_str(inp, &["command"]).map(str::to_owned))
                    .flatten();
                let paths = extract_file_paths(inp);
                let sum = json_str(inp, &["description"])
                    .map(str::to_owned)
                    .or_else(|| cmd.clone())
                    .or_else(|| paths.first().cloned());
                tool_names.insert(id.clone(), name.clone());
                events.push(NormalizedEvent::tool_activity(
                    turn_id.into(),
                    id,
                    name,
                    ToolActivityStatus::Started,
                    sum,
                    cmd,
                    None,
                    paths,
                ));
            }
            _ => {}
        }
    }
    (text_out, events)
}

pub(crate) fn parse_user_tool_results(
    frame: &Value,
    turn_id: &str,
    tool_names: &HashMap<String, String>,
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
            let name = tool_names
                .get(&id)
                .cloned()
                .unwrap_or_else(|| "tool".into());
            let st = if json_bool(b, &["is_error"]) {
                ToolActivityStatus::Failed
            } else {
                ToolActivityStatus::Completed
            };
            NormalizedEvent::tool_activity(
                turn_id.into(),
                id,
                name,
                st,
                extract_summary(b.get("content")),
                None,
                None,
                Vec::new(),
            )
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

/// Classifies Claude wire errors into [`DriverErrorKind`], preserving `native_code`.
/// Specific native codes take precedence over message text; message phrases only apply
/// when no specific code is present (or on generic `error_*` subtypes) and never yield `Timeout`.
pub(crate) fn classify_error(
    native_code: Option<&str>,
    message: &str,
) -> (DriverErrorKind, Option<String>) {
    let preserved = native_code
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let c = preserved
        .as_deref()
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();
    let m = message.to_ascii_lowercase();
    let generic = c.is_empty() || c == "error" || c.starts_with("error_");
    let has_msg = |keys: &str| keys.split('|').any(|k| m.contains(k));
    let kind = if !generic {
        match c.as_str() {
            "invalid_api_key"
            | "authentication_error"
            | "unauthorized"
            | "usage_billed"
            | "login_required"
            | "auth_required"
            | "401" => DriverErrorKind::Auth,
            "insufficient_quota" | "quota_exceeded" | "billing_error" | "credit_balance" => {
                DriverErrorKind::Quota
            }
            "rate_limit_error" | "rate_limit" | "overloaded_error" | "too_many_requests"
            | "429" => DriverErrorKind::RateLimit,
            "invalid_request_error" if m.contains("credit balance") => DriverErrorKind::Quota,
            "invalid_request_error" | "invalid_config" | "unknown_flag" => {
                DriverErrorKind::InvalidConfig
            }
            "protocol_error" | "malformed_control_response" | "framing_error" => {
                DriverErrorKind::Protocol
            }
            "timeout" | "request_timeout" | "timed_out" => DriverErrorKind::Timeout,
            "process_exit" | "process_exited" => DriverErrorKind::ProcessExit,
            _ => DriverErrorKind::ProviderErrorUnknown,
        }
    } else if has_msg("invalid api key|not logged in|usage_billed|authentication_error") {
        DriverErrorKind::Auth
    } else if has_msg("credit balance|quota exceeded|insufficient quota") {
        DriverErrorKind::Quota
    } else if has_msg("rate limit|overloaded") {
        DriverErrorKind::RateLimit
    } else if has_msg("unknown option|unknown flag") {
        DriverErrorKind::InvalidConfig
    } else {
        DriverErrorKind::ProviderErrorUnknown
    };
    (kind, preserved)
}

fn non_empty_str(v: &Value, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|k| {
        v.get(*k)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    })
}

fn non_empty_code(v: &Value, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|k| {
        let val = v.get(*k)?;
        if let Some(s) = val.as_str().map(str::trim).filter(|s| !s.is_empty()) {
            Some(s.to_owned())
        } else if let Some(n) = val.as_i64() {
            Some(n.to_string())
        } else {
            val.as_u64().map(|n| n.to_string())
        }
    })
}

pub(crate) fn extract_error_code(frame: &Value) -> Option<String> {
    non_empty_code(frame, &["error_code", "code"])
        .or_else(|| {
            frame
                .get("error")
                .and_then(|e| non_empty_code(e, &["type", "code"]))
        })
        .or_else(|| non_empty_str(frame, &["subtype"]).filter(|s| s != "success"))
}

pub(crate) fn extract_error_message(frame: &Value) -> Option<String> {
    if let Some(s) = non_empty_str(frame, &["error"]) {
        return Some(s);
    }
    if let Some(s) = frame
        .get("error")
        .and_then(|e| non_empty_str(e, &["message"]))
    {
        return Some(s);
    }
    let parts: Vec<&str> = json_arr(frame, "errors")
        .iter()
        .filter_map(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if !parts.is_empty() {
        return Some(parts.join("; "));
    }
    non_empty_str(frame, &["message"]).or_else(|| {
        json_bool(frame, &["is_error"])
            .then(|| non_empty_str(frame, &["result"]))
            .flatten()
    })
}

pub(crate) fn classify_frame_error(frame: &Value, default_msg: &str) -> DriverError {
    let msg = extract_error_message(frame).unwrap_or_else(|| default_msg.into());
    let code = extract_error_code(frame);
    let (mut kind, native_code) = classify_error(code.as_deref(), &msg);
    if kind == DriverErrorKind::Timeout {
        kind = DriverErrorKind::ProviderErrorUnknown;
    }
    DriverError::classified(kind, msg, native_code)
}

pub(crate) fn parse_error_frame(frame: &Value, turn_id: Option<String>) -> NormalizedEvent {
    let msg = extract_error_message(frame).unwrap_or_else(|| "claude provider error".into());
    let code = extract_error_code(frame);
    let (kind, native_code) = classify_error(code.as_deref(), &msg);
    NormalizedEvent::error(
        turn_id,
        msg,
        json_bool(frame, &["will_retry", "willRetry"]),
        kind,
        native_code,
    )
}

pub(crate) fn parse_result_events(
    frame: &Value,
    turn_id: &str,
    fallback: &str,
    was_interrupted: bool,
) -> Vec<NormalizedEvent> {
    let mut events = Vec::new();
    let subtype = json_str(frame, &["subtype"]).unwrap_or("");
    let is_error = json_bool(frame, &["is_error"]);
    let raw_text = json_str(frame, &["result"]).unwrap_or_default();
    let text = if raw_text.is_empty() {
        fallback
    } else {
        raw_text
    }
    .to_owned();
    let structured = frame
        .get("structured_output")
        .filter(|v| !v.is_null())
        .cloned();

    if !is_error && (!text.is_empty() || structured.is_some()) {
        events.push(NormalizedEvent::assistant_message(
            turn_id.into(),
            None,
            text,
            structured,
        ));
    }
    if let Some(metrics) = parse_usage(frame) {
        events.push(NormalizedEvent::Usage {
            turn_id: Some(turn_id.into()),
            metrics,
        });
    }
    let (status, error) = if subtype == "success" && !is_error {
        (TurnTerminalStatus::Completed, None)
    } else if matches!(subtype, "interrupted" | "error_interrupted" | "cancelled")
        || (was_interrupted && subtype == "error_during_execution")
    {
        (
            TurnTerminalStatus::Interrupted,
            extract_error_message(frame),
        )
    } else {
        let fb = if subtype.is_empty() {
            "turn failed".into()
        } else {
            format!("turn ended with subtype '{subtype}'")
        };
        let msg = extract_error_message(frame).unwrap_or(fb);
        let code = extract_error_code(frame);
        let (kind, native_code) = classify_error(code.as_deref(), &msg);
        events.push(NormalizedEvent::error(
            Some(turn_id.into()),
            msg.clone(),
            false,
            kind,
            native_code,
        ));
        (TurnTerminalStatus::Failed, Some(msg))
    };
    events.push(NormalizedEvent::turn_completed(
        turn_id.into(),
        status,
        error,
    ));
    events
}

fn parse_usage(frame: &Value) -> Option<UsageMetrics> {
    let u = frame.get("usage");
    let get = |keys: &[&str]| u.and_then(|o| json_u64(o, keys));
    let m = UsageMetrics {
        input_tokens: get(&["input_tokens"]),
        output_tokens: get(&["output_tokens"]),
        cached_input_tokens: get(&["cache_read_input_tokens", "cached_input_tokens"]),
        reasoning_tokens: get(&["reasoning_tokens"]),
        total_cost_usd: json_f64(frame, &["total_cost_usd"]),
    };
    (m != UsageMetrics::default()).then_some(m)
}
