//! Translation from ACP v1 notifications, permission requests, and turn results
//! into provider-neutral `dolgorae-spi` events and requests.

use std::collections::HashMap;

use dolgorae_driver_runtime::{json_arr, json_i64, json_str};
use dolgorae_spi::{
    DecisionKind, DecisionOption, FileChangeEntry, InteractionKind, NormalizedEvent,
    ToolActivityStatus, TurnTerminalStatus, UsageMetrics,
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
) -> NormalizedEvent {
    let update = params.get("update").unwrap_or(params);
    let kind = json_str(update, &["sessionUpdate"]).unwrap_or("unknown_session_update");
    let turn_id = active_turn_id.unwrap_or_default().to_owned();

    match kind {
        "agent_message_chunk" => {
            let delta = extract_chunk_text(update);
            if let Some(buf) = turn_text_buf {
                buf.push_str(&delta);
            }
            NormalizedEvent::TextDelta {
                turn_id,
                item_id: json_str(update, &["messageId", "itemId"]).map(str::to_owned),
                delta,
            }
        }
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
            NormalizedEvent::tool_activity(
                turn_id,
                json_str(update, &["toolCallId"])
                    .unwrap_or("tool")
                    .to_owned(),
                json_str(update, &["title", "kind"])
                    .unwrap_or("tool")
                    .to_owned(),
                status,
                json_str(update, &["title"]).map(str::to_owned),
                extract_command(update).map(|a| a.join(" ")),
                extract_exit_status(update),
                extract_paths(update),
            )
        }
        "usage_update" => NormalizedEvent::Usage {
            turn_id: active_turn_id.map(str::to_owned),
            metrics: extract_usage_metrics(update),
        },
        other => NormalizedEvent::Unknown {
            event_type: format!("acp.session_update.{other}"),
            payload: Some(update.clone()),
        },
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
    if let Some(c) = update.get("content") {
        if let Some(t) = json_str(c, &["text"]).or_else(|| c.as_str()) {
            return t.to_owned();
        }
        if let Some(arr) = c.as_array() {
            let joined: String = arr.iter().filter_map(|i| json_str(i, &["text"])).collect();
            if !joined.is_empty() {
                return joined;
            }
        }
    }
    json_str(update, &["text", "delta"])
        .unwrap_or_default()
        .to_owned()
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
