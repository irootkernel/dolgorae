//! Translation from Claude Code `stream-json` frames into `dolgorae-spi` events and interactions.

use std::collections::HashMap;

use dolgorae_driver_runtime::{json_arr, json_bool, json_f64, json_str, json_u64};
use dolgorae_spi::{
    DecisionKind, DecisionOption, FileChangeEntry, InteractionKind, InteractionRequest,
    NormalizedEvent, ToolActivityStatus, TurnTerminalStatus, UsageMetrics,
};
use serde_json::Value;

use crate::protocol::{ALLOW_ONCE, DENY_ONCE, extract_file_paths};

pub(crate) fn build_interaction_request(
    interaction_id: String,
    turn_id: String,
    tool_name: &str,
    input: &Value,
    decision_reason: Option<String>,
) -> InteractionRequest {
    let reason = decision_reason.or_else(|| json_str(input, &["description"]).map(str::to_owned));
    let (kind, title) = match tool_name {
        "Bash" => {
            let cmd = json_str(input, &["command"]).map(str::to_owned);
            let title = cmd.as_deref().map_or("Run Bash command".to_owned(), |c| {
                format!("Run command: {c}")
            });
            let cwd = json_str(input, &["cwd"]).map(str::to_owned);
            let command = cmd.into_iter().collect();
            let k = InteractionKind::CommandApproval {
                command,
                cwd,
                reason,
            };
            (k, title)
        }
        "Edit" | "Write" | "NotebookEdit" | "MultiEdit" => {
            let paths = extract_file_paths(input);
            let kind_str = tool_name.to_ascii_lowercase();
            let changes = paths
                .iter()
                .map(|p| FileChangeEntry {
                    path: p.clone(),
                    move_path: None,
                    kind: kind_str.clone(),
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
        _ => (
            InteractionKind::PermissionRequest {
                permissions: vec![tool_name.to_owned()],
                reason,
            },
            format!("Allow tool {tool_name}"),
        ),
    };

    let opts = [
        (ALLOW_ONCE, "Allow once", DecisionKind::AllowOnce),
        (DENY_ONCE, "Deny", DecisionKind::DenyOnce),
    ];
    let decisions = opts
        .into_iter()
        .map(|(id, lbl, kind)| DecisionOption {
            decision_id: id.to_owned(),
            label: lbl.to_owned(),
            kind,
        })
        .collect();

    InteractionRequest {
        interaction_id,
        turn_id,
        kind,
        original_kind: format!("can_use_tool:{tool_name}"),
        title,
        decisions,
        protected: false,
        response_schema: None,
        max_response_bytes: None,
    }
}

pub(crate) fn parse_assistant_blocks(
    frame: &Value,
    turn_id: &str,
    tool_names: &mut HashMap<String, String>,
) -> (String, Vec<NormalizedEvent>) {
    let mut text_out = String::new();
    let mut events = Vec::new();
    let Some(msg) = frame.get("message") else {
        return (text_out, events);
    };

    for block in json_arr(msg, "content") {
        match json_str(block, &["type"]) {
            Some("text") => {
                if let Some(t) = json_str(block, &["text"]) {
                    text_out.push_str(t);
                }
            }
            Some("tool_use") => {
                let item_id = json_str(block, &["id"])
                    .unwrap_or("tool-unknown")
                    .to_owned();
                let tool_name = json_str(block, &["name"]).unwrap_or("unknown").to_owned();
                let input = block.get("input").unwrap_or(&Value::Null);
                let cmd = if tool_name == "Bash" {
                    json_str(input, &["command"]).map(str::to_owned)
                } else {
                    None
                };
                let paths = extract_file_paths(input);
                let summary = json_str(input, &["description"])
                    .map(str::to_owned)
                    .or_else(|| cmd.clone())
                    .or_else(|| paths.first().cloned());
                tool_names.insert(item_id.clone(), tool_name.clone());
                events.push(NormalizedEvent::tool_activity(
                    turn_id.to_owned(),
                    item_id,
                    tool_name,
                    ToolActivityStatus::Started,
                    summary,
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
    let mut out = Vec::new();
    for block in json_arr(msg, "content") {
        if json_str(block, &["type"]) != Some("tool_result") {
            continue;
        }
        let item_id = json_str(block, &["tool_use_id"])
            .unwrap_or("tool-unknown")
            .to_owned();
        let tool_name = tool_names
            .get(&item_id)
            .cloned()
            .unwrap_or_else(|| "tool".to_owned());
        let status = if json_bool(block, &["is_error"]) {
            ToolActivityStatus::Failed
        } else {
            ToolActivityStatus::Completed
        };
        out.push(NormalizedEvent::tool_activity(
            turn_id.to_owned(),
            item_id,
            tool_name,
            status,
            extract_summary(block.get("content")),
            None,
            None,
            Vec::new(),
        ));
    }
    out
}

fn extract_summary(content: Option<&Value>) -> Option<String> {
    let raw = match content? {
        Value::String(s) if !s.is_empty() => s.clone(),
        Value::Array(items) => {
            let texts: Vec<&str> = items
                .iter()
                .filter_map(|i| json_str(i, &["text"]))
                .collect();
            if texts.is_empty() {
                return None;
            }
            texts.join("\n")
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
        fallback.to_owned()
    } else {
        raw_text.to_owned()
    };
    let structured = frame
        .get("structured_output")
        .filter(|v| !v.is_null())
        .cloned();

    if !is_error && (!text.is_empty() || structured.is_some()) {
        events.push(NormalizedEvent::AssistantMessage {
            turn_id: turn_id.to_owned(),
            item_id: None,
            text,
            structured_output: structured,
        });
    }
    if let Some(metrics) = parse_usage(frame) {
        events.push(NormalizedEvent::Usage {
            turn_id: Some(turn_id.to_owned()),
            metrics,
        });
    }

    let (status, error) = if subtype == "success" && !is_error {
        (TurnTerminalStatus::Completed, None)
    } else if matches!(subtype, "interrupted" | "error_interrupted" | "cancelled")
        || (was_interrupted && (is_error || subtype.starts_with("error")))
    {
        (TurnTerminalStatus::Interrupted, extract_error(frame))
    } else {
        let fallback_err = if subtype.is_empty() {
            "turn failed".to_owned()
        } else {
            format!("turn ended with subtype '{subtype}'")
        };
        let msg = extract_error(frame).or(Some(fallback_err));
        (TurnTerminalStatus::Failed, msg)
    };
    events.push(NormalizedEvent::TurnCompleted {
        turn_id: turn_id.to_owned(),
        status,
        error,
    });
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
    let any = m.input_tokens.is_some()
        || m.output_tokens.is_some()
        || m.cached_input_tokens.is_some()
        || m.reasoning_tokens.is_some()
        || m.total_cost_usd.is_some();
    any.then_some(m)
}

fn extract_error(frame: &Value) -> Option<String> {
    if let Some(err) = json_str(frame, &["error"]).filter(|s| !s.is_empty()) {
        return Some(err.to_owned());
    }
    let parts: Vec<&str> = json_arr(frame, "errors")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    if !parts.is_empty() {
        return Some(parts.join("; "));
    }
    if json_bool(frame, &["is_error"]) {
        return json_str(frame, &["result"])
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
    }
    None
}
