//! Translation from Codex `app-server` notifications and server requests to
//! provider-neutral `dolgorae-spi` events and interactive requests.

use dolgorae_driver_runtime::{
    PendingInteractionEntry, json_arr, json_bool, json_f64, json_i64, json_str, json_str_owned,
    json_u64,
};
use dolgorae_spi::*;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::protocol::{NativePendingKind, PendingState};

const PERM_OPTS: &[(&str, &str, DecisionKind)] = &[
    ("allow_once", "Allow for turn", DecisionKind::AllowOnce),
    (
        "allow_session",
        "Allow for session",
        DecisionKind::AllowSession,
    ),
    ("deny_once", "Deny", DecisionKind::DenyOnce),
];
const QUESTION_OPTS: &[(&str, &str, DecisionKind)] = &[
    ("submit", "Submit", DecisionKind::Submit),
    ("cancel", "Cancel", DecisionKind::Cancel),
];
const ELICIT_OPTS: &[(&str, &str, DecisionKind)] = &[
    ("allow_once", "Accept", DecisionKind::AllowOnce),
    ("deny_once", "Decline", DecisionKind::DenyOnce),
    ("cancel", "Cancel", DecisionKind::Cancel),
];

fn standard_approval_opts(session_label: &str) -> Vec<DecisionOption> {
    DecisionOption::list(&[
        ("allow_once", "Allow once", DecisionKind::AllowOnce),
        ("allow_session", session_label, DecisionKind::AllowSession),
        ("deny_once", "Decline", DecisionKind::DenyOnce),
        ("cancel", "Cancel", DecisionKind::Cancel),
    ])
}

fn extract_argv(params: &Value) -> Vec<String> {
    for key in ["command", "argv"] {
        let out: Vec<String> = json_arr(params, key)
            .iter()
            .filter_map(Value::as_str)
            .map(String::from)
            .collect();
        if !out.is_empty() {
            return out;
        }
    }
    json_str(params, &["command"])
        .map(|cmd| vec![cmd.into()])
        .unwrap_or_default()
}

fn parse_file_entry(path: String, item: &Value) -> FileChangeEntry {
    let (kind, nested_move) = match item.get("kind") {
        Some(obj) if obj.is_object() => (
            json_str(obj, &["type", "kind"]).unwrap_or("modify"),
            json_str_owned(obj, &["move_path", "movePath"]),
        ),
        _ => (json_str(item, &["kind", "type"]).unwrap_or("modify"), None),
    };
    let move_path = nested_move.or_else(|| json_str_owned(item, &["movePath", "move_path"]));
    let diff = json_str_owned(item, &["unifiedDiff", "unified_diff", "diff"]);
    FileChangeEntry::new(path, move_path, kind, diff)
}

pub(crate) fn extract_changes(params: &Value) -> Vec<FileChangeEntry> {
    const PATH_KEYS: &[&str] = &["path", "filePath", "file_path"];
    match params.get("changes") {
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(|x| {
                json_str(x, PATH_KEYS)
                    .filter(|p| !p.is_empty())
                    .map(|p| parse_file_entry(p.into(), x))
            })
            .collect(),
        Some(Value::Object(map)) => map
            .iter()
            .map(|(k, v)| parse_file_entry(k.clone(), v))
            .collect(),
        _ => json_str(params, PATH_KEYS)
            .map(|p| vec![parse_file_entry(p.into(), params)])
            .unwrap_or_default(),
    }
}

pub(crate) fn requests_filesystem_write(perms: &Value) -> bool {
    let Some(fs) = perms.get("fileSystem").or_else(|| perms.get("file_system")) else {
        return false;
    };
    let write = fs.get("write");
    if write
        .and_then(Value::as_array)
        .is_some_and(|a| !a.is_empty())
        || write.and_then(Value::as_bool) == Some(true)
    {
        return true;
    }
    let has_write = |entry: &Value| {
        json_bool(entry, &["write"])
            || json_str(entry, &["access", "mode", "permission"])
                .is_some_and(|v| v.to_ascii_lowercase().contains("write"))
    };
    match fs.get("entries") {
        Some(Value::Array(arr)) => arr.iter().any(has_write),
        Some(Value::Object(map)) => map.values().any(has_write),
        _ => false,
    }
}

fn summarize_permissions(val: &Value) -> Vec<String> {
    match val {
        Value::Array(arr) => arr
            .iter()
            .filter_map(|v| {
                v.as_str()
                    .or_else(|| json_str(v, &["label", "scope", "kind", "name"]))
            })
            .map(Into::into)
            .collect(),
        Value::Object(map) => map
            .iter()
            .flat_map(|(k, v)| match v.as_object() {
                Some(sub) => sub.keys().map(|sk| format!("{k}:{sk}")).collect(),
                None if !v.is_null() && v != &Value::Bool(false) => vec![k.clone()],
                None => Vec::new(),
            })
            .collect(),
        Value::String(text) => vec![text.clone()],
        _ => Vec::new(),
    }
}

fn extract_questions(params: &Value) -> (Vec<UserQuestionItem>, bool) {
    let mut has_secret = false;
    let items = json_arr(params, "questions")
        .iter()
        .map(|q| {
            let is_secret = json_bool(q, &["isSecret", "is_secret"]);
            has_secret |= is_secret;
            let options = json_arr(q, "options")
                .iter()
                .filter_map(|opt| {
                    let label = opt
                        .as_str()
                        .or_else(|| json_str(opt, &["label", "value"]))?
                        .into();
                    Some(QuestionOption {
                        label,
                        description: json_str_owned(opt, &["description"]),
                    })
                })
                .collect();
            UserQuestionItem {
                id: json_str(q, &["id"]).unwrap_or("q0").into(),
                header: json_str_owned(q, &["header"]),
                question: json_str(q, &["question"]).unwrap_or_default().into(),
                options,
                allows_other: json_bool(q, &["isOther", "allowsOther", "allows_other"]),
                is_secret,
            }
        })
        .collect();
    (items, has_secret)
}

fn extract_usage(params: &Value) -> UsageMetrics {
    let usage = params
        .get("tokenUsage")
        .and_then(|t| t.get("total").or(Some(t)))
        .or_else(|| params.get("usage"))
        .unwrap_or(params);
    UsageMetrics {
        input_tokens: json_u64(usage, &["inputTokens", "input_tokens"]),
        output_tokens: json_u64(usage, &["outputTokens", "output_tokens"]),
        cached_input_tokens: json_u64(usage, &["cachedInputTokens", "cached_input_tokens"]),
        reasoning_tokens: json_u64(
            usage,
            &[
                "reasoningOutputTokens",
                "reasoningTokens",
                "reasoning_tokens",
            ],
        ),
        total_cost_usd: json_f64(usage, &["totalCostUsd", "total_cost_usd"]),
    }
}

pub(crate) fn map_server_request(
    raw_id: Value,
    key: String,
    method: &str,
    params: &Value,
    active: Option<&str>,
    cached: Option<Vec<FileChangeEntry>>,
) -> Option<(InteractionRequest, PendingInteractionEntry<PendingState>)> {
    let id = Uuid::now_v7().to_string();
    let tid = json_str(params, &["turnId", "turn_id"])
        .or(active)
        .unwrap_or("unknown")
        .to_owned();
    let reason = json_str_owned(params, &["reason"]);
    let (mut protected, mut response_schema) = (false, None);
    let (kind, title, decisions, native_kind) = match method {
        "item/commandExecution/requestApproval" => {
            let command = extract_argv(params);
            let title = if command.is_empty() {
                "Command execution approval".into()
            } else {
                format!("Run command: {}", command.join(" "))
            };
            (
                InteractionKind::CommandApproval {
                    command,
                    cwd: json_str_owned(params, &["cwd"]),
                    reason,
                },
                title,
                standard_approval_opts("Allow for session"),
                NativePendingKind::CommandApproval,
            )
        }
        "item/fileChange/requestApproval" => {
            let mut changes = extract_changes(params);
            if changes.is_empty() {
                changes = cached.unwrap_or_default();
            }
            let grant = json_str(params, &["grantRoot", "grant_root"]);
            let suffix = grant
                .map(|r| format!(" (grantRoot={r})"))
                .unwrap_or_default();
            let merged_reason = match (reason, grant) {
                (Some(r), Some(g)) => Some(format!("{r} (grantRoot={g})")),
                (None, Some(g)) => Some(format!("grantRoot={g}")),
                (r, None) => r,
            };
            let title = format!("Approve {} file change(s){suffix}", changes.len());
            (
                InteractionKind::FileChangeApproval {
                    changes,
                    reason: merged_reason,
                },
                title,
                standard_approval_opts(&format!("Allow for session{suffix}")),
                NativePendingKind::FileChangeApproval,
            )
        }
        "item/permissions/requestApproval" => {
            protected = true;
            let native = params
                .get("permissions")
                .cloned()
                .unwrap_or_else(|| json!({}));
            (
                InteractionKind::PermissionRequest {
                    permissions: summarize_permissions(&native),
                    reason,
                },
                "Permission grant requested".into(),
                DecisionOption::list(PERM_OPTS),
                NativePendingKind::Permissions(native),
            )
        }
        "item/tool/requestUserInput" => {
            let (questions, secret) = extract_questions(params);
            protected = secret;
            let title = questions
                .first()
                .and_then(|q| q.header.clone())
                .unwrap_or_else(|| "User input requested".into());
            (
                InteractionKind::UserQuestion { questions },
                title,
                DecisionOption::list(QUESTION_OPTS),
                NativePendingKind::UserInput,
            )
        }
        "mcpServer/elicitation/request" => {
            protected = true;
            let server_name = json_str(params, &["serverName", "server_name"])
                .unwrap_or("")
                .to_owned();
            let title = if server_name.is_empty() {
                "MCP elicitation from mcp".to_owned()
            } else {
                format!("MCP elicitation from {server_name}")
            };
            response_schema = params
                .get("requestedSchema")
                .or_else(|| params.get("requested_schema"))
                .cloned()
                .filter(|v| !v.is_null());
            (
                InteractionKind::McpElicitation {
                    server_name,
                    message: json_str(params, &["message"]).unwrap_or_default().into(),
                    requested_schema: response_schema.clone(),
                },
                title,
                DecisionOption::list(ELICIT_OPTS),
                NativePendingKind::McpElicitation,
            )
        }
        _ => return None,
    };
    let allowed_decisions = decisions.iter().map(|d| d.decision_id.clone()).collect();
    let mut req = InteractionRequest::new(id, &tid, kind, method, title, decisions);
    req.protected = protected;
    req.response_schema = response_schema;
    let entry = PendingInteractionEntry {
        wire_key: key,
        turn_id: tid,
        allowed_decisions,
        state: PendingState {
            raw_id,
            native_kind,
        },
    };
    Some((req, entry))
}

fn error_message(val: &Value, fallback: &Value) -> Option<String> {
    val.get("error")
        .and_then(|err| err.as_str().or_else(|| json_str(err, &["message"])))
        .or_else(|| json_str(fallback, &["error", "message"]))
        .map(str::to_owned)
}

fn extract_native_code(val: &Value) -> Option<String> {
    let err = val.get("error").unwrap_or(val);
    let info = err
        .get("codexErrorInfo")
        .or_else(|| err.get("data").and_then(|d| d.get("codexErrorInfo")))
        .or_else(|| val.get("codexErrorInfo"));
    let from_info = info.and_then(|node| match node {
        Value::String(code) if !code.is_empty() => Some(code.clone()),
        Value::Object(map) => json_str(node, &["type"])
            .filter(|t| !t.is_empty())
            .map(str::to_owned)
            .or_else(|| map.keys().next().cloned()),
        _ => None,
    });
    from_info.or_else(|| match err.get("code") {
        Some(Value::String(code)) if !code.is_empty() => Some(code.clone()),
        Some(Value::Number(num)) => Some(num.to_string()),
        _ => None,
    })
}

pub(crate) fn classify_error_code(code: Option<&str>) -> DriverErrorKind {
    match code {
        Some("unauthorized") => DriverErrorKind::Auth,
        Some("usageLimitExceeded" | "sessionBudgetExceeded" | "apiKeySpendLimitExceeded") => {
            DriverErrorKind::Quota
        }
        Some("rateLimitExceeded") => DriverErrorKind::RateLimit,
        Some("-32602") => DriverErrorKind::InvalidConfig,
        Some("-32600" | "-32601" | "-32700") => DriverErrorKind::Protocol,
        _ => DriverErrorKind::ProviderErrorUnknown,
    }
}

pub(crate) fn classify_rpc_error(method: &str, err: &Value) -> DriverError {
    let native_code = extract_native_code(err);
    let kind = classify_error_code(native_code.as_deref());
    let detail = err
        .as_str()
        .map(str::to_owned)
        .or_else(|| json_str_owned(err, &["message"]))
        .unwrap_or_else(|| err.to_string());
    DriverError::classified(kind, format!("rpc '{method}': {detail}"), native_code)
}

fn push_unique(out: &mut Vec<String>, val: Option<&str>) {
    if let Some(s) = val.map(str::trim).filter(|s| !s.is_empty())
        && !out.iter().any(|existing| existing == s)
    {
        out.push(s.to_owned());
    }
}

fn item_outcome(
    done: bool,
    failed: bool,
    declined: bool,
) -> (ToolActivityStatus, ToolActivityOutcome) {
    match (done, declined, failed) {
        (false, _, _) => (ToolActivityStatus::Started, ToolActivityOutcome::Started),
        (true, true, _) => (ToolActivityStatus::Failed, ToolActivityOutcome::Denied),
        (true, false, true) => (ToolActivityStatus::Failed, ToolActivityOutcome::Failed),
        (true, false, false) => (
            ToolActivityStatus::Completed,
            ToolActivityOutcome::Completed,
        ),
    }
}

fn extract_command_actions(item: &Value) -> (Vec<String>, Option<String>) {
    let (mut paths_read, mut query) = (Vec::new(), None);
    let primary = json_arr(item, "commandActions");
    let actions = if primary.is_empty() {
        json_arr(item, "command_actions")
    } else {
        primary
    };
    for act in actions {
        let kind = json_str(act, &["type"]).unwrap_or_default();
        if matches!(kind, "read" | "listFiles" | "list_files" | "search") {
            push_unique(&mut paths_read, json_str(act, &["path"]));
        }
        if kind == "search" && query.is_none() {
            query = json_str_owned(act, &["query"]).filter(|q| !q.trim().is_empty());
        }
    }
    (paths_read, query)
}

fn extract_web_search(item: &Value) -> (Option<String>, Vec<String>) {
    let action = item.get("action");
    let non_empty = |s: &str| (!s.trim().is_empty()).then(|| s.to_owned());
    let query = json_str(item, &["query"])
        .and_then(non_empty)
        .or_else(|| {
            action
                .and_then(|a| json_str(a, &["query", "pattern"]))
                .and_then(non_empty)
        })
        .or_else(|| {
            action.and_then(|a| {
                json_arr(a, "queries")
                    .iter()
                    .find_map(Value::as_str)
                    .and_then(non_empty)
            })
        });
    let mut urls = Vec::new();
    if let Some(a) = action {
        push_unique(&mut urls, json_str(a, &["url", "link", "href"]));
    }
    for res in json_arr(item, "results") {
        push_unique(
            &mut urls,
            res.as_str()
                .or_else(|| json_str(res, &["url", "link", "href"])),
        );
    }
    (query, urls)
}

fn map_item(
    params: &Value,
    done: bool,
    active: Option<&str>,
    schema: bool,
) -> Option<NormalizedEvent> {
    let item = params.get("item").unwrap_or(params);
    let tid: String = json_str(params, &["turnId", "turn_id"])
        .or_else(|| json_str(item, &["turnId", "turn_id"]))
        .or(active)
        .unwrap_or("unknown")
        .into();
    let iid: String = json_str(item, &["id", "itemId", "item_id"])
        .or_else(|| json_str(params, &["itemId", "item_id"]))
        .unwrap_or("item")
        .into();
    let item_type = json_str(item, &["type"]).unwrap_or_default();
    if item_type == "agentMessage" {
        if !done {
            return None;
        }
        let text = json_str_owned(item, &["text"]).unwrap_or_else(|| {
            json_arr(item, "content")
                .iter()
                .filter_map(|p| json_str(p, &["text"]))
                .collect()
        });
        let structured = schema
            .then(|| serde_json::from_str::<Value>(&text).ok())
            .flatten();
        return Some(NormalizedEvent::assistant_message(
            tid,
            Some(iid),
            text,
            structured,
        ));
    }

    let status_str = json_str(item, &["status"]);
    let (mut failed, declined) = (status_str == Some("failed"), status_str == Some("declined"));
    let mut summary = json_str_owned(item, &["summary"]);
    let (mut cmd, mut exit, mut paths) = (None, None, Vec::new());
    let mut details = ToolActivityDetails::default();
    let (tool_name, denied_kind, denied_req): (String, &str, Option<String>) = match item_type {
        "commandExecution" => {
            let argv = extract_argv(item);
            exit = json_i64(item, &["exitCode", "exit_code", "exitStatus"])
                .and_then(|v| i32::try_from(v).ok());
            summary = json_str_owned(item, &["aggregatedOutput", "output", "summary"]);
            cmd = (!argv.is_empty()).then(|| argv.join(" "));
            failed = failed || exit.is_some_and(|c| c != 0);
            (details.paths_read, details.query) = extract_command_actions(item);
            ("command_execution".into(), "command_execution", cmd.clone())
        }
        "fileChange" => {
            let changes = extract_changes(item);
            paths = changes.iter().map(|c| c.path.clone()).collect();
            for c in &changes {
                push_unique(&mut details.paths_written, Some(c.path.as_str()));
                push_unique(&mut details.paths_written, c.move_path.as_deref());
            }
            let req = (!details.paths_written.is_empty()).then(|| details.paths_written.join(", "));
            ("file_change".into(), "file_change", req)
        }
        "mcpToolCall" => {
            let name = json_str(item, &["tool", "toolName", "name"]).unwrap_or("mcp_tool");
            details.mcp_server = json_str_owned(item, &["server", "serverName", "server_name"])
                .filter(|s| !s.trim().is_empty());
            summary = summary.or_else(|| error_message(item, item));
            (name.into(), "mcp_tool_call", Some(name.into()))
        }
        "webSearch" => {
            (details.query, details.urls) = extract_web_search(item);
            summary = summary
                .or_else(|| details.query.clone())
                .or_else(|| details.urls.first().cloned());
            let req = details
                .query
                .clone()
                .or_else(|| details.urls.first().cloned());
            ("web_search".into(), "web_search", req)
        }
        "imageView" => {
            push_unique(&mut paths, json_str(item, &["path"]));
            details.paths_read = paths.clone();
            ("image_view".into(), "image_view", paths.first().cloned())
        }
        _ => return None,
    };

    let (st, outcome) = item_outcome(done, failed, declined);
    details.outcome = Some(outcome);
    if done && declined {
        details.denied = Some(DeniedToolRequest {
            kind: denied_kind.into(),
            title: None,
            requested: denied_req,
            reason: Some("declined".into()),
        });
    }
    Some(
        NormalizedEvent::tool_activity(tid, iid, tool_name, st, summary, cmd, exit, paths)
            .with_tool_details(details),
    )
}

pub(crate) fn map_notification(
    method: &str,
    params: &Value,
    active: Option<&str>,
    schema: bool,
) -> Option<NormalizedEvent> {
    let opt_turn = json_str(params, &["turnId", "turn_id"])
        .or(active)
        .map(str::to_owned);
    let tid = opt_turn.clone().unwrap_or_else(|| "unknown".into());
    match method {
        "turn/started" => {
            let turn_id = params
                .get("turn")
                .and_then(|t| json_str_owned(t, &["id"]))
                .unwrap_or(tid);
            Some(NormalizedEvent::TurnStarted { turn_id })
        }
        "item/agentMessage/delta" => {
            let iid = json_str_owned(params, &["itemId", "item_id"]);
            let delta = json_str(params, &["delta"]).unwrap_or_default().into();
            Some(NormalizedEvent::text_delta(tid, iid, delta))
        }
        "item/started" => map_item(params, false, active, schema),
        "item/completed" => map_item(params, true, active, schema),
        "item/commandExecution/outputDelta"
        | "item/fileChange/outputDelta"
        | "item/fileChange/patchUpdated" => {
            let is_cmd = method.starts_with("item/command");
            let (def_id, name) = if is_cmd {
                ("cmd", "command_execution")
            } else {
                ("file_change", "file_change")
            };
            let iid = json_str(params, &["itemId", "item_id"])
                .unwrap_or(def_id)
                .into();
            let paths = if is_cmd {
                Vec::new()
            } else {
                extract_changes(params)
                    .into_iter()
                    .map(|c| c.path)
                    .collect()
            };
            let delta = json_str_owned(params, &["delta", "patch"]);
            Some(NormalizedEvent::tool_activity(
                tid,
                iid,
                name,
                ToolActivityStatus::Delta,
                delta,
                None,
                None,
                paths,
            ))
        }
        "thread/tokenUsage/updated" => Some(NormalizedEvent::Usage {
            turn_id: opt_turn,
            metrics: extract_usage(params),
        }),
        "turn/completed" => {
            let turn = params.get("turn").unwrap_or(params);
            let status = match json_str(turn, &["status"]).unwrap_or("completed") {
                "completed" | "success" => TurnTerminalStatus::Completed,
                "interrupted" | "cancelled" | "canceled" => TurnTerminalStatus::Interrupted,
                "failed" | "error" => TurnTerminalStatus::Failed,
                _ => TurnTerminalStatus::Unknown,
            };
            let turn_id = json_str_owned(turn, &["id"]).unwrap_or(tid);
            Some(NormalizedEvent::turn_completed(
                turn_id,
                status,
                error_message(turn, params),
            ))
        }
        "error" => {
            let native = extract_native_code(params);
            let kind = classify_error_code(native.as_deref());
            let msg =
                error_message(params, params).unwrap_or_else(|| "codex error notification".into());
            let retry = json_bool(params, &["willRetry", "will_retry"]);
            Some(NormalizedEvent::error(opt_turn, msg, retry, kind, native))
        }
        _ => Some(NormalizedEvent::unknown(method, Some(params.clone()))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn item_started_always_maps_to_started_and_mcp_error_and_queries_fallback() {
        let started_declined = map_notification(
            "item/started",
            &json!({
                "turnId": "t1",
                "item": {
                    "id": "c1",
                    "type": "commandExecution",
                    "command": "echo hi",
                    "status": "declined",
                    "exitCode": 1
                }
            }),
            Some("t1"),
            false,
        )
        .expect("started event");
        assert!(matches!(
            started_declined,
            NormalizedEvent::ToolActivity {
                status: ToolActivityStatus::Started,
                outcome: Some(ToolActivityOutcome::Started),
                denied: None,
                ..
            }
        ));

        let mcp_err = map_notification(
            "item/completed",
            &json!({
                "turnId": "t1",
                "item": {
                    "id": "m1",
                    "type": "mcpToolCall",
                    "server": "srv_a",
                    "tool": "do_work",
                    "status": "failed",
                    "error": { "message": "tool crashed" }
                }
            }),
            Some("t1"),
            false,
        )
        .expect("mcp failed event");
        assert!(matches!(
            mcp_err,
            NormalizedEvent::ToolActivity {
                mcp_server: Some(srv),
                tool_name,
                status: ToolActivityStatus::Failed,
                outcome: Some(ToolActivityOutcome::Failed),
                summary: Some(sum),
                ..
            } if srv == "srv_a" && tool_name == "do_work" && sum == "tool crashed"
        ));

        let ws_queries = map_notification(
            "item/completed",
            &json!({
                "turnId": "t1",
                "item": {
                    "id": "w1",
                    "type": "webSearch",
                    "query": "",
                    "action": { "type": "search", "queries": ["first query", "second"] },
                    "results": ["https://example.org/a", { "link": "https://example.org/b" }]
                }
            }),
            Some("t1"),
            false,
        )
        .expect("ws queries event");
        assert!(matches!(
            ws_queries,
            NormalizedEvent::ToolActivity {
                tool_name,
                query: Some(q),
                urls,
                ..
            } if tool_name == "web_search"
                && q == "first query"
                && urls == vec!["https://example.org/a", "https://example.org/b"]
        ));

        // item/completed: status == "declined" with exitCode == 1 prefers Denied over Failed.
        let declined_with_exit = map_notification(
            "item/completed",
            &json!({
                "turnId": "t1",
                "item": {
                    "id": "c-dec",
                    "type": "commandExecution",
                    "command": "rm -rf /tmp/x",
                    "status": "declined",
                    "exitCode": 1
                }
            }),
            Some("t1"),
            false,
        )
        .expect("declined with exit");
        assert!(matches!(
            declined_with_exit,
            NormalizedEvent::ToolActivity {
                status: ToolActivityStatus::Failed,
                outcome: Some(ToolActivityOutcome::Denied),
                exit_status: Some(1),
                denied: Some(DeniedToolRequest {
                    kind,
                    reason: Some(reason),
                    ..
                }),
                ..
            } if kind == "command_execution" && reason == "declined"
        ));

        // item/completed: status == "failed" or non-zero exitCode without declined -> Failed, denied: None.
        for (id, status, exit) in [("c-fail", "failed", 0), ("c-nz", "completed", 1)] {
            let failed_ev = map_notification(
                "item/completed",
                &json!({
                    "turnId": "t1",
                    "item": {
                        "id": id,
                        "type": "commandExecution",
                        "command": "false",
                        "status": status,
                        "exitCode": exit
                    }
                }),
                Some("t1"),
                false,
            )
            .expect("failed command");
            assert!(matches!(
                failed_ev,
                NormalizedEvent::ToolActivity {
                    status: ToolActivityStatus::Failed,
                    outcome: Some(ToolActivityOutcome::Failed),
                    denied: None,
                    ..
                }
            ));
        }
    }

    #[test]
    fn unknown_notification_maps_to_normalized_unknown() {
        let ev = map_notification(
            "vendor/futureMetric",
            &json!({"turnId": "t1", "value": 42}),
            Some("t1"),
            false,
        )
        .expect("unknown notification");
        assert!(matches!(
            ev,
            NormalizedEvent::Unknown { event_type, payload: Some(p) }
                if event_type == "vendor/futureMetric" && p["value"] == 42
        ));
    }

    #[test]
    fn all_five_codex_wire_server_requests_translate_faithfully() {
        // 1. CommandApproval
        let (cmd_req, _) = map_server_request(
            json!(101),
            "101".into(),
            "item/commandExecution/requestApproval",
            &json!({"turnId": "t1", "command": ["cargo", "check"], "cwd": "/ws"}),
            Some("t1"),
            None,
        )
        .expect("command approval");
        assert!(Uuid::parse_str(&cmd_req.interaction_id).is_ok());
        assert!(matches!(
            cmd_req.kind,
            InteractionKind::CommandApproval { command, .. }
                if command == vec!["cargo".to_owned(), "check".to_owned()]
        ));

        // 2. FileChangeApproval (falls back to cached item/started changes + discloses grantRoot)
        let cached = vec![FileChangeEntry::new(
            "src/main.rs",
            Some("src/app.rs".into()),
            "update",
            None,
        )];
        let (fc_req, _) = map_server_request(
            json!(102),
            "102".into(),
            "item/fileChange/requestApproval",
            &json!({"turnId": "t1", "grantRoot": "/ws/extra"}),
            Some("t1"),
            Some(cached),
        )
        .expect("file change approval");
        assert!(fc_req.title.contains("grantRoot=/ws/extra"));
        assert!(
            fc_req
                .decisions
                .iter()
                .any(|d| d.decision_id == "allow_session" && d.label.contains("grantRoot="))
        );
        assert!(matches!(
            fc_req.kind,
            InteractionKind::FileChangeApproval { changes, reason: Some(r) }
                if changes.len() == 1
                    && changes[0].path == "src/main.rs"
                    && changes[0].kind == "update"
                    && changes[0].move_path.as_deref() == Some("src/app.rs")
                    && r.contains("grantRoot=/ws/extra")
        ));

        // 3. PermissionRequest (protected=true, native secret token not leaked into SPI labels)
        let (perm_req, perm_entry) = map_server_request(
            json!(103),
            "103".into(),
            "item/permissions/requestApproval",
            &json!({
                "turnId": "t1",
                "permissions": {"opaqueNativeToken": "SECRET_NATIVE_GRANT_PROFILE"}
            }),
            Some("t1"),
            None,
        )
        .expect("permission request");
        assert!(perm_req.protected);
        let ser = serde_json::to_string(&perm_req).expect("serialize perm_req");
        assert!(!ser.contains("SECRET_NATIVE_GRANT_PROFILE"));
        assert!(matches!(
            perm_req.kind,
            InteractionKind::PermissionRequest { permissions, .. } if !permissions.is_empty()
        ));
        assert!(matches!(
            perm_entry.state.native_kind,
            NativePendingKind::Permissions(v)
                if v["opaqueNativeToken"] == "SECRET_NATIVE_GRANT_PROFILE"
        ));

        // 4. UserQuestion (isSecret sets protected=true)
        let (q_req, _) = map_server_request(
            json!(104),
            "104".into(),
            "item/tool/requestUserInput",
            &json!({
                "turnId": "t1",
                "questions": [{
                    "id": "q-secret",
                    "header": "Secret",
                    "question": "Provide token?",
                    "isSecret": true,
                    "options": [{"label": "use-env"}]
                }]
            }),
            Some("t1"),
            None,
        )
        .expect("user question");
        assert!(q_req.protected);
        assert!(matches!(
            q_req.kind,
            InteractionKind::UserQuestion { questions }
                if questions.len() == 1 && questions[0].id == "q-secret" && questions[0].is_secret
        ));

        // 5. McpElicitation
        let (e_req, _) = map_server_request(
            json!(105),
            "105".into(),
            "mcpServer/elicitation/request",
            &json!({
                "turnId": "t1",
                "serverName": "vault-mcp",
                "message": "Confirm secret access",
                "requestedSchema": {"type": "object"}
            }),
            Some("t1"),
            None,
        )
        .expect("mcp elicitation");
        assert!(e_req.protected);
        assert!(matches!(
            e_req.kind,
            InteractionKind::McpElicitation { server_name, requested_schema: Some(_), .. }
                if server_name == "vault-mcp"
        ));
    }

    #[test]
    fn token_usage_maps_cached_reasoning_and_cost() {
        let ev = map_notification(
            "thread/tokenUsage/updated",
            &json!({
                "turnId": "t1",
                "tokenUsage": {
                    "total": {
                        "inputTokens": 120,
                        "outputTokens": 30,
                        "cachedInputTokens": 15,
                        "reasoningOutputTokens": 7,
                        "totalCostUsd": 0.0042
                    }
                }
            }),
            Some("t1"),
            false,
        )
        .expect("usage event");
        assert!(matches!(
            ev,
            NormalizedEvent::Usage { turn_id: Some(tid), metrics }
                if tid == "t1"
                    && metrics.input_tokens == Some(120)
                    && metrics.output_tokens == Some(30)
                    && metrics.cached_input_tokens == Some(15)
                    && metrics.reasoning_tokens == Some(7)
                    && metrics.total_cost_usd == Some(0.0042)
        ));
    }
}
