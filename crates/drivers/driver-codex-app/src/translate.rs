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

fn item_status(done: bool, failed: bool) -> ToolActivityStatus {
    match (done, failed) {
        (false, _) => ToolActivityStatus::Started,
        (true, true) => ToolActivityStatus::Failed,
        (true, false) => ToolActivityStatus::Completed,
    }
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
    let failed = json_str(item, &["status"]) == Some("failed");
    let summary = json_str_owned(item, &["summary"]);
    match json_str(item, &["type"]).unwrap_or_default() {
        "agentMessage" if done => {
            let text = json_str_owned(item, &["text"]).unwrap_or_else(|| {
                json_arr(item, "content")
                    .iter()
                    .filter_map(|p| json_str(p, &["text"]))
                    .collect()
            });
            let structured = schema
                .then(|| serde_json::from_str::<Value>(&text).ok())
                .flatten();
            Some(NormalizedEvent::assistant_message(
                tid,
                Some(iid),
                text,
                structured,
            ))
        }
        "commandExecution" => {
            let argv = extract_argv(item);
            let exit = json_i64(item, &["exitCode", "exit_code", "exitStatus"])
                .and_then(|v| i32::try_from(v).ok());
            let cmd_sum = json_str_owned(item, &["aggregatedOutput", "output", "summary"]);
            let cmd = (!argv.is_empty()).then(|| argv.join(" "));
            let st = item_status(done, failed || exit.is_some_and(|c| c != 0));
            Some(NormalizedEvent::tool_activity(
                tid,
                iid,
                "command_execution",
                st,
                cmd_sum,
                cmd,
                exit,
                Vec::new(),
            ))
        }
        "fileChange" => {
            let paths = extract_changes(item).into_iter().map(|c| c.path).collect();
            Some(NormalizedEvent::tool_activity(
                tid,
                iid,
                "file_change",
                item_status(done, failed),
                summary,
                None,
                None,
                paths,
            ))
        }
        "mcpToolCall" => {
            let name = json_str(item, &["tool", "toolName", "name"]).unwrap_or("mcp_tool");
            Some(NormalizedEvent::tool_activity(
                tid,
                iid,
                name,
                item_status(done, failed),
                summary,
                None,
                None,
                Vec::new(),
            ))
        }
        _ => None,
    }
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
