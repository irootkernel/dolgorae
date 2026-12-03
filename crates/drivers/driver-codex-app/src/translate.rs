//! Translation from Codex `app-server` notifications and server requests to
//! provider-neutral `dolgorae-spi` events and interactive requests.

use dolgorae_driver_runtime::{
    json_bool as b, json_str as s, json_str_owned as s_own, json_u64 as u,
};
use dolgorae_spi::{
    DecisionKind, DecisionOption, DriverError, DriverErrorKind, FileChangeEntry, InteractionKind,
    InteractionRequest, NormalizedEvent, QuestionOption, ToolActivityStatus, TurnTerminalStatus,
    UsageMetrics, UserQuestionItem,
};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::protocol::{NativePendingKind, PendingInteraction};

fn opts(items: &[(&str, &str, DecisionKind)]) -> Vec<DecisionOption> {
    items
        .iter()
        .map(|&(id, label, kind)| DecisionOption {
            decision_id: id.into(),
            label: label.into(),
            kind,
        })
        .collect()
}

fn extract_argv(params: &Value) -> Vec<String> {
    for k in ["command", "argv"] {
        if let Some(arr) = params.get(k).and_then(Value::as_array) {
            let out: Vec<String> = arr
                .iter()
                .filter_map(Value::as_str)
                .map(Into::into)
                .collect();
            if !out.is_empty() {
                return out;
            }
        }
    }
    params
        .get("command")
        .and_then(Value::as_str)
        .map(|c| vec![c.into()])
        .unwrap_or_default()
}

fn file_entry(path: String, item: &Value) -> FileChangeEntry {
    let (kind, nested_move) = match item.get("kind") {
        Some(obj) if obj.is_object() => (
            s(obj, &["type", "kind"]).unwrap_or("modify"),
            s_own(obj, &["move_path", "movePath"]),
        ),
        _ => (s(item, &["kind", "type"]).unwrap_or("modify"), None),
    };
    FileChangeEntry {
        path,
        move_path: nested_move.or_else(|| s_own(item, &["movePath", "move_path"])),
        kind: kind.into(),
        unified_diff: s_own(item, &["unifiedDiff", "unified_diff", "diff"]),
    }
}

pub(crate) fn extract_changes(params: &Value) -> Vec<FileChangeEntry> {
    match params.get("changes") {
        Some(Value::Array(list)) => list
            .iter()
            .filter_map(|i| {
                s(i, &["path", "filePath", "file_path"])
                    .filter(|p| !p.is_empty())
                    .map(|p| file_entry(p.into(), i))
            })
            .collect(),
        Some(Value::Object(map)) => map.iter().map(|(p, i)| file_entry(p.clone(), i)).collect(),
        _ => s(params, &["path", "filePath", "file_path"])
            .map(|p| vec![file_entry(p.into(), params)])
            .unwrap_or_default(),
    }
}

/// Returns true if a Codex `permissions` payload requests any filesystem write access.
pub(crate) fn requests_filesystem_write(perms: &Value) -> bool {
    let Some(fs) = perms.get("fileSystem").or_else(|| perms.get("file_system")) else {
        return false;
    };
    let w = fs.get("write");
    if w.and_then(Value::as_array).is_some_and(|a| !a.is_empty())
        || w.and_then(Value::as_bool) == Some(true)
    {
        return true;
    }
    let has_w = |e: &Value| {
        b(e, &["write"])
            || s(e, &["access", "mode", "permission"])
                .is_some_and(|m| m.to_ascii_lowercase().contains("write"))
    };
    match fs.get("entries") {
        Some(Value::Array(arr)) => arr.iter().any(has_w),
        Some(Value::Object(map)) => map.values().any(has_w),
        _ => false,
    }
}

fn summarize_permissions(val: &Value) -> Vec<String> {
    let mut out = Vec::new();
    match val {
        Value::Array(arr) => out.extend(
            arr.iter()
                .filter_map(|v| {
                    v.as_str()
                        .or_else(|| s(v, &["label", "scope", "kind", "name"]))
                })
                .map(Into::into),
        ),
        Value::Object(map) => {
            for (k, v) in map {
                if let Some(sub) = v.as_object() {
                    out.extend(sub.keys().map(|sk| format!("{k}:{sk}")));
                } else if !v.is_null() && v != &Value::Bool(false) {
                    out.push(k.clone());
                }
            }
        }
        Value::String(st) => out.push(st.clone()),
        _ => {}
    }
    out
}

fn extract_questions(params: &Value) -> (Vec<UserQuestionItem>, bool) {
    let (mut secret, mut items) = (false, Vec::new());
    let Some(qs) = params.get("questions").and_then(Value::as_array) else {
        return (items, false);
    };
    for q in qs {
        let is_secret = b(q, &["isSecret", "is_secret"]);
        secret |= is_secret;
        let options = q
            .get("options")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|o| {
                o.as_str()
                    .or_else(|| s(o, &["label", "value"]))
                    .map(|lbl| QuestionOption {
                        label: lbl.into(),
                        description: s_own(o, &["description"]),
                    })
            })
            .collect();
        items.push(UserQuestionItem {
            id: s(q, &["id"]).unwrap_or("q0").into(),
            header: s_own(q, &["header"]),
            question: s(q, &["question"]).unwrap_or_default().into(),
            options,
            allows_other: b(q, &["isOther", "allowsOther", "allows_other"]),
            is_secret,
        });
    }
    (items, secret)
}

pub(crate) fn map_server_request(
    raw_id: Value,
    key: String,
    method: &str,
    params: &Value,
    active_turn: Option<&str>,
    cached: Option<Vec<FileChangeEntry>>,
) -> Option<(InteractionRequest, PendingInteraction)> {
    use DecisionKind::*;
    let turn_id = s(params, &["turnId", "turn_id"])
        .or(active_turn)
        .unwrap_or("unknown")
        .to_owned();
    let reason = s_own(params, &["reason"]);
    let std_opts = |sess: &str| {
        opts(&[
            ("allow_once", "Allow once", AllowOnce),
            ("allow_session", sess, AllowSession),
            ("deny_once", "Decline", DenyOnce),
            ("cancel", "Cancel", Cancel),
        ])
    };
    let (mut protected, mut schema) = (false, None);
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
                    cwd: s_own(params, &["cwd"]),
                    reason,
                },
                title,
                std_opts("Allow for session"),
                NativePendingKind::CommandApproval,
            )
        }
        "item/fileChange/requestApproval" => {
            let mut changes = extract_changes(params);
            if changes.is_empty() {
                changes = cached.unwrap_or_default();
            }
            let n = changes.len();
            let (t, r, sess) = match s(params, &["grantRoot", "grant_root"]) {
                Some(rt) => (
                    format!("Approve {n} file change(s) (grantRoot={rt})"),
                    Some(reason.map_or_else(
                        || format!("grantRoot={rt}"),
                        |r| format!("{r} (grantRoot={rt})"),
                    )),
                    format!("Allow for session (grantRoot={rt})"),
                ),
                None => (
                    format!("Approve {n} file change(s)"),
                    reason,
                    "Allow for session".into(),
                ),
            };
            (
                InteractionKind::FileChangeApproval { changes, reason: r },
                t,
                std_opts(&sess),
                NativePendingKind::FileChangeApproval,
            )
        }
        "item/permissions/requestApproval" => {
            protected = true;
            let native = params
                .get("permissions")
                .cloned()
                .unwrap_or_else(|| json!({}));
            let ds = opts(&[
                ("allow_once", "Allow for turn", AllowOnce),
                ("allow_session", "Allow for session", AllowSession),
                ("deny_once", "Deny", DenyOnce),
            ]);
            (
                InteractionKind::PermissionRequest {
                    permissions: summarize_permissions(&native),
                    reason,
                },
                "Permission grant requested".into(),
                ds,
                NativePendingKind::Permissions(native),
            )
        }
        "item/tool/requestUserInput" => {
            let (questions, any_secret) = extract_questions(params);
            protected = any_secret;
            let t = questions
                .first()
                .and_then(|q| q.header.clone())
                .unwrap_or_else(|| "User input requested".into());
            (
                InteractionKind::UserQuestion { questions },
                t,
                opts(&[("submit", "Submit", Submit), ("cancel", "Cancel", Cancel)]),
                NativePendingKind::UserInput,
            )
        }
        "mcpServer/elicitation/request" => {
            protected = true;
            let srv = s(params, &["serverName", "server_name"])
                .unwrap_or("mcp")
                .to_owned();
            schema = params
                .get("requestedSchema")
                .or_else(|| params.get("requested_schema"))
                .cloned()
                .filter(|v| !v.is_null());
            let ds = opts(&[
                ("allow_once", "Accept", AllowOnce),
                ("deny_once", "Decline", DenyOnce),
                ("cancel", "Cancel", Cancel),
            ]);
            (
                InteractionKind::McpElicitation {
                    server_name: srv.clone(),
                    message: s(params, &["message"]).unwrap_or_default().into(),
                    requested_schema: schema.clone(),
                },
                format!("MCP elicitation from {srv}"),
                ds,
                NativePendingKind::McpElicitation,
            )
        }
        _ => return None,
    };

    let allowed = decisions.iter().map(|d| d.decision_id.clone()).collect();
    Some((
        InteractionRequest {
            interaction_id: Uuid::now_v7().to_string(),
            turn_id: turn_id.clone(),
            kind,
            original_kind: method.into(),
            title,
            decisions,
            protected,
            response_schema: schema,
            max_response_bytes: None,
        },
        PendingInteraction {
            raw_id,
            key,
            turn_id,
            native_kind,
            allowed,
        },
    ))
}

fn err_str(v: &Value, fallback: &Value) -> Option<String> {
    v.get("error")
        .and_then(|x| x.as_str().or_else(|| s(x, &["message"])))
        .or_else(|| s(fallback, &["error", "message"]))
        .map(str::to_owned)
}

fn info_code(val: &Value) -> Option<String> {
    match val {
        Value::String(code) if !code.is_empty() => Some(code.clone()),
        Value::Object(map) => map
            .get("type")
            .and_then(Value::as_str)
            .filter(|t| !t.is_empty())
            .map(str::to_owned)
            .or_else(|| map.keys().next().cloned()),
        _ => None,
    }
}

fn extract_native_code(val: &Value) -> Option<String> {
    let err = val.get("error").unwrap_or(val);
    err.get("codexErrorInfo")
        .or_else(|| err.get("data").and_then(|d| d.get("codexErrorInfo")))
        .or_else(|| val.get("codexErrorInfo"))
        .and_then(info_code)
        .or_else(|| match err.get("code") {
            Some(Value::String(code)) if !code.is_empty() => Some(code.clone()),
            Some(Value::Number(n)) => Some(n.to_string()),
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
        .or_else(|| s_own(err, &["message"]))
        .unwrap_or_else(|| err.to_string());
    DriverError::classified(kind, format!("rpc '{method}': {detail}"), native_code)
}

fn map_item(
    params: &Value,
    done: bool,
    active: Option<&str>,
    schema: bool,
) -> Option<NormalizedEvent> {
    let item = params.get("item").unwrap_or(params);
    let turn_id: String = s(params, &["turnId", "turn_id"])
        .or_else(|| s(item, &["turnId", "turn_id"]))
        .or(active)
        .unwrap_or("unknown")
        .into();
    let item_id: String = s(item, &["id", "itemId", "item_id"])
        .or_else(|| s(params, &["itemId", "item_id"]))
        .unwrap_or("item")
        .into();
    let failed = s(item, &["status"]) == Some("failed");
    let st = |f: bool| match (done, f) {
        (false, _) => ToolActivityStatus::Started,
        (true, true) => ToolActivityStatus::Failed,
        (true, false) => ToolActivityStatus::Completed,
    };

    match s(item, &["type"]).unwrap_or_default() {
        "agentMessage" if done => {
            let text = s_own(item, &["text"]).unwrap_or_else(|| {
                item.get("content")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(|x| s(x, &["text"]))
                    .collect()
            });
            let structured_output = schema
                .then(|| serde_json::from_str::<Value>(&text).ok())
                .flatten();
            Some(NormalizedEvent::AssistantMessage {
                turn_id,
                item_id: Some(item_id),
                text,
                structured_output,
            })
        }
        "commandExecution" => {
            let argv = extract_argv(item);
            let exit_status = item
                .as_object()
                .and_then(|o| {
                    ["exitCode", "exit_code", "exitStatus"]
                        .iter()
                        .find_map(|k| o.get(*k)?.as_i64())
                })
                .and_then(|i| i32::try_from(i).ok());
            Some(NormalizedEvent::ToolActivity {
                turn_id,
                item_id,
                tool_name: "command_execution".into(),
                status: st(failed || exit_status.is_some_and(|c| c != 0)),
                summary: s_own(item, &["aggregatedOutput", "output", "summary"]),
                command: (!argv.is_empty()).then(|| argv.join(" ")),
                exit_status,
                paths: Vec::new(),
            })
        }
        "fileChange" => Some(NormalizedEvent::ToolActivity {
            turn_id,
            item_id,
            tool_name: "file_change".into(),
            status: st(failed),
            summary: s_own(item, &["summary"]),
            command: None,
            exit_status: None,
            paths: extract_changes(item).into_iter().map(|c| c.path).collect(),
        }),
        "mcpToolCall" => Some(NormalizedEvent::ToolActivity {
            turn_id,
            item_id,
            tool_name: s(item, &["tool", "toolName", "name"])
                .unwrap_or("mcp_tool")
                .into(),
            status: st(failed),
            summary: s_own(item, &["summary"]),
            command: None,
            exit_status: None,
            paths: Vec::new(),
        }),
        _ => None,
    }
}

pub(crate) fn map_notification(
    method: &str,
    params: &Value,
    active: Option<&str>,
    schema: bool,
) -> Option<NormalizedEvent> {
    let opt_turn = s(params, &["turnId", "turn_id"])
        .or(active)
        .map(str::to_owned);
    let tid = opt_turn.clone().unwrap_or_else(|| "unknown".into());
    match method {
        "turn/started" => Some(NormalizedEvent::TurnStarted {
            turn_id: params
                .get("turn")
                .and_then(|t| s_own(t, &["id"]))
                .unwrap_or(tid),
        }),
        "item/agentMessage/delta" => Some(NormalizedEvent::TextDelta {
            turn_id: tid,
            item_id: s_own(params, &["itemId", "item_id"]),
            delta: s(params, &["delta"]).unwrap_or_default().into(),
        }),
        "item/started" => map_item(params, false, active, schema),
        "item/completed" => map_item(params, true, active, schema),
        "item/commandExecution/outputDelta"
        | "item/fileChange/outputDelta"
        | "item/fileChange/patchUpdated" => {
            let is_cmd = method.starts_with("item/command");
            Some(NormalizedEvent::ToolActivity {
                turn_id: tid,
                item_id: s(params, &["itemId", "item_id"])
                    .unwrap_or(if is_cmd { "cmd" } else { "file_change" })
                    .into(),
                tool_name: if is_cmd {
                    "command_execution"
                } else {
                    "file_change"
                }
                .into(),
                status: ToolActivityStatus::Delta,
                summary: s_own(params, &["delta", "patch"]),
                command: None,
                exit_status: None,
                paths: if is_cmd {
                    Vec::new()
                } else {
                    extract_changes(params)
                        .into_iter()
                        .map(|c| c.path)
                        .collect()
                },
            })
        }
        "thread/tokenUsage/updated" => {
            let ug = params
                .get("tokenUsage")
                .and_then(|t| t.get("total").or(Some(t)))
                .or_else(|| params.get("usage"))
                .unwrap_or(params);
            let metrics = UsageMetrics {
                input_tokens: u(ug, &["inputTokens", "input_tokens"]),
                output_tokens: u(ug, &["outputTokens", "output_tokens"]),
                cached_input_tokens: u(ug, &["cachedInputTokens", "cached_input_tokens"]),
                reasoning_tokens: u(
                    ug,
                    &[
                        "reasoningOutputTokens",
                        "reasoningTokens",
                        "reasoning_tokens",
                    ],
                ),
                total_cost_usd: ug
                    .get("totalCostUsd")
                    .or_else(|| ug.get("total_cost_usd"))
                    .and_then(Value::as_f64),
            };
            Some(NormalizedEvent::Usage {
                turn_id: opt_turn,
                metrics,
            })
        }
        "turn/completed" => {
            let turn = params.get("turn").unwrap_or(params);
            let status = match s(turn, &["status"]).unwrap_or("completed") {
                "completed" | "success" => TurnTerminalStatus::Completed,
                "interrupted" | "cancelled" | "canceled" => TurnTerminalStatus::Interrupted,
                "failed" | "error" => TurnTerminalStatus::Failed,
                _ => TurnTerminalStatus::Unknown,
            };
            Some(NormalizedEvent::TurnCompleted {
                turn_id: s_own(turn, &["id"]).unwrap_or(tid),
                status,
                error: err_str(turn, params),
            })
        }
        "error" => {
            let native_code = extract_native_code(params);
            let error_kind = classify_error_code(native_code.as_deref());
            Some(NormalizedEvent::Error {
                turn_id: opt_turn,
                message: err_str(params, params)
                    .unwrap_or_else(|| "codex error notification".into()),
                will_retry: b(params, &["willRetry", "will_retry"]),
                error_kind,
                native_code,
            })
        }
        _ => Some(NormalizedEvent::Unknown {
            event_type: method.into(),
            payload: Some(params.clone()),
        }),
    }
}
