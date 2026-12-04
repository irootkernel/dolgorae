//! Translation from Codex `app-server` notifications and server requests to
//! provider-neutral `dolgorae-spi` events and interactive requests.

use dolgorae_driver_runtime::{
    json_arr as arr, json_bool as b, json_f64 as f, json_i64 as i, json_str as s,
    json_str_owned as so, json_u64 as u,
};
use dolgorae_spi::{
    DecisionKind as Dk, DriverErrorKind as Ek, InteractionKind as Ik, NormalizedEvent as Ev,
    ToolActivityStatus as Ts, TurnTerminalStatus as Tts, *,
};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::protocol::{NativePendingKind as Npk, PendingInteraction};

const PERM_OPTS: &[(&str, &str, Dk)] = &[
    ("allow_once", "Allow for turn", Dk::AllowOnce),
    ("allow_session", "Allow for session", Dk::AllowSession),
    ("deny_once", "Deny", Dk::DenyOnce),
];
const Q_OPTS: &[(&str, &str, Dk)] = &[
    ("submit", "Submit", Dk::Submit),
    ("cancel", "Cancel", Dk::Cancel),
];
const ELICIT_OPTS: &[(&str, &str, Dk)] = &[
    ("allow_once", "Accept", Dk::AllowOnce),
    ("deny_once", "Decline", Dk::DenyOnce),
    ("cancel", "Cancel", Dk::Cancel),
];

fn std_opts(sl: &str) -> Vec<DecisionOption> {
    DecisionOption::list(&[
        ("allow_once", "Allow once", Dk::AllowOnce),
        ("allow_session", sl, Dk::AllowSession),
        ("deny_once", "Decline", Dk::DenyOnce),
        ("cancel", "Cancel", Dk::Cancel),
    ])
}

fn extract_argv(p: &Value) -> Vec<String> {
    for k in ["command", "argv"] {
        let out: Vec<_> = arr(p, k)
            .iter()
            .filter_map(Value::as_str)
            .map(String::from)
            .collect();
        if !out.is_empty() {
            return out;
        }
    }
    s(p, &["command"])
        .map(|c| vec![c.into()])
        .unwrap_or_default()
}

fn file_entry(path: String, it: &Value) -> FileChangeEntry {
    let (kind, nm) = match it.get("kind") {
        Some(o) if o.is_object() => (
            s(o, &["type", "kind"]).unwrap_or("modify"),
            so(o, &["move_path", "movePath"]),
        ),
        _ => (s(it, &["kind", "type"]).unwrap_or("modify"), None),
    };
    let mv = nm.or_else(|| so(it, &["movePath", "move_path"]));
    FileChangeEntry::new(
        path,
        mv,
        kind,
        so(it, &["unifiedDiff", "unified_diff", "diff"]),
    )
}

pub(crate) fn extract_changes(p: &Value) -> Vec<FileChangeEntry> {
    let pk = &["path", "filePath", "file_path"];
    match p.get("changes") {
        Some(Value::Array(xs)) => xs
            .iter()
            .filter_map(|x| {
                s(x, pk)
                    .filter(|v| !v.is_empty())
                    .map(|v| file_entry(v.into(), x))
            })
            .collect(),
        Some(Value::Object(m)) => m.iter().map(|(k, v)| file_entry(k.clone(), v)).collect(),
        _ => s(p, pk)
            .map(|v| vec![file_entry(v.into(), p)])
            .unwrap_or_default(),
    }
}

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
    let hw = |e: &Value| {
        b(e, &["write"])
            || s(e, &["access", "mode", "permission"])
                .is_some_and(|v| v.to_ascii_lowercase().contains("write"))
    };
    match fs.get("entries") {
        Some(Value::Array(a)) => a.iter().any(hw),
        Some(Value::Object(m)) => m.values().any(hw),
        _ => false,
    }
}

fn summarize_permissions(val: &Value) -> Vec<String> {
    let ks = &["label", "scope", "kind", "name"];
    match val {
        Value::Array(a) => a
            .iter()
            .filter_map(|v| v.as_str().or_else(|| s(v, ks)))
            .map(Into::into)
            .collect(),
        Value::Object(m) => m
            .iter()
            .flat_map(|(k, v)| match v.as_object() {
                Some(sub) => sub.keys().map(|sk| format!("{k}:{sk}")).collect(),
                None if !v.is_null() && v != &Value::Bool(false) => vec![k.clone()],
                None => Vec::new(),
            })
            .collect(),
        Value::String(st) => vec![st.clone()],
        _ => Vec::new(),
    }
}

fn extract_questions(p: &Value) -> (Vec<UserQuestionItem>, bool) {
    let mut sec = false;
    let items = arr(p, "questions")
        .iter()
        .map(|q| {
            let is_secret = b(q, &["isSecret", "is_secret"]);
            sec |= is_secret;
            let options = arr(q, "options")
                .iter()
                .filter_map(|o| {
                    let label = o.as_str().or_else(|| s(o, &["label", "value"]))?.into();
                    Some(QuestionOption {
                        label,
                        description: so(o, &["description"]),
                    })
                })
                .collect();
            UserQuestionItem {
                id: s(q, &["id"]).unwrap_or("q0").into(),
                header: so(q, &["header"]),
                question: s(q, &["question"]).unwrap_or_default().into(),
                options,
                allows_other: b(q, &["isOther", "allowsOther", "allows_other"]),
                is_secret,
            }
        })
        .collect();
    (items, sec)
}

pub(crate) fn map_server_request(
    raw_id: Value,
    key: String,
    method: &str,
    p: &Value,
    active: Option<&str>,
    cached: Option<Vec<FileChangeEntry>>,
) -> Option<(InteractionRequest, PendingInteraction)> {
    let tid = s(p, &["turnId", "turn_id"])
        .or(active)
        .unwrap_or("unknown")
        .to_owned();
    let reason = so(p, &["reason"]);
    let (mut prot, mut schema) = (false, None);
    let (kind, title, ds, nk) = match method {
        "item/commandExecution/requestApproval" => {
            let cmd = extract_argv(p);
            let t = if cmd.is_empty() {
                "Command execution approval".into()
            } else {
                format!("Run command: {}", cmd.join(" "))
            };
            let k = Ik::CommandApproval {
                command: cmd,
                cwd: so(p, &["cwd"]),
                reason,
            };
            (k, t, std_opts("Allow for session"), Npk::CommandApproval)
        }
        "item/fileChange/requestApproval" => {
            let mut ch = extract_changes(p);
            if ch.is_empty() {
                ch = cached.unwrap_or_default();
            }
            let (n, gr) = (ch.len(), s(p, &["grantRoot", "grant_root"]));
            let suf = gr.map(|r| format!(" (grantRoot={r})")).unwrap_or_default();
            let r = match (reason, gr) {
                (Some(r), Some(g)) => Some(format!("{r} (grantRoot={g})")),
                (None, Some(g)) => Some(format!("grantRoot={g}")),
                (r, None) => r,
            };
            let k = Ik::FileChangeApproval {
                changes: ch,
                reason: r,
            };
            let (t, sl) = (
                format!("Approve {n} file change(s){suf}"),
                format!("Allow for session{suf}"),
            );
            (k, t, std_opts(&sl), Npk::FileChangeApproval)
        }
        "item/permissions/requestApproval" => {
            prot = true;
            let nat = p.get("permissions").cloned().unwrap_or_else(|| json!({}));
            let k = Ik::PermissionRequest {
                permissions: summarize_permissions(&nat),
                reason,
            };
            (
                k,
                "Permission grant requested".into(),
                DecisionOption::list(PERM_OPTS),
                Npk::Permissions(nat),
            )
        }
        "item/tool/requestUserInput" => {
            let (qs, sec) = extract_questions(p);
            prot = sec;
            let t = qs
                .first()
                .and_then(|q| q.header.clone())
                .unwrap_or_else(|| "User input requested".into());
            (
                Ik::UserQuestion { questions: qs },
                t,
                DecisionOption::list(Q_OPTS),
                Npk::UserInput,
            )
        }
        "mcpServer/elicitation/request" => {
            prot = true;
            let srv = s(p, &["serverName", "server_name"])
                .unwrap_or("mcp")
                .to_owned();
            let sc = p
                .get("requestedSchema")
                .or_else(|| p.get("requested_schema"));
            schema = sc.cloned().filter(|v| !v.is_null());
            let k = Ik::McpElicitation {
                server_name: srv.clone(),
                message: s(p, &["message"]).unwrap_or_default().into(),
                requested_schema: schema.clone(),
            };
            (
                k,
                format!("MCP elicitation from {srv}"),
                DecisionOption::list(ELICIT_OPTS),
                Npk::McpElicitation,
            )
        }
        _ => return None,
    };
    let allowed = ds.iter().map(|d| d.decision_id.clone()).collect();
    let id = Uuid::now_v7().to_string();
    let mut req = InteractionRequest::new(id, tid.clone(), kind, method, title, ds);
    req.protected = prot;
    req.response_schema = schema;
    Some((
        req,
        PendingInteraction {
            raw_id,
            key,
            turn_id: tid,
            native_kind: nk,
            allowed,
        },
    ))
}

fn err_str(v: &Value, fb: &Value) -> Option<String> {
    let e = v
        .get("error")
        .and_then(|x| x.as_str().or_else(|| s(x, &["message"])));
    e.or_else(|| s(fb, &["error", "message"]))
        .map(str::to_owned)
}

fn info_code(val: &Value) -> Option<String> {
    match val {
        Value::String(c) if !c.is_empty() => Some(c.clone()),
        Value::Object(m) => s(val, &["type"])
            .filter(|t| !t.is_empty())
            .map(str::to_owned)
            .or_else(|| m.keys().next().cloned()),
        _ => None,
    }
}

fn extract_native_code(val: &Value) -> Option<String> {
    let err = val.get("error").unwrap_or(val);
    let info = err
        .get("codexErrorInfo")
        .or_else(|| err.get("data").and_then(|d| d.get("codexErrorInfo")))
        .or_else(|| val.get("codexErrorInfo"));
    info.and_then(info_code).or_else(|| match err.get("code") {
        Some(Value::String(c)) if !c.is_empty() => Some(c.clone()),
        Some(Value::Number(n)) => Some(n.to_string()),
        _ => None,
    })
}

pub(crate) fn classify_error_code(code: Option<&str>) -> Ek {
    match code {
        Some("unauthorized") => Ek::Auth,
        Some("usageLimitExceeded" | "sessionBudgetExceeded" | "apiKeySpendLimitExceeded") => {
            Ek::Quota
        }
        Some("rateLimitExceeded") => Ek::RateLimit,
        Some("-32602") => Ek::InvalidConfig,
        Some("-32600" | "-32601" | "-32700") => Ek::Protocol,
        _ => Ek::ProviderErrorUnknown,
    }
}

pub(crate) fn classify_rpc_error(method: &str, err: &Value) -> DriverError {
    let nc = extract_native_code(err);
    let kind = classify_error_code(nc.as_deref());
    let detail = err
        .as_str()
        .map(str::to_owned)
        .or_else(|| so(err, &["message"]))
        .unwrap_or_else(|| err.to_string());
    DriverError::classified(kind, format!("rpc '{method}': {detail}"), nc)
}

fn map_item(p: &Value, done: bool, active: Option<&str>, schema: bool) -> Option<Ev> {
    let it = p.get("item").unwrap_or(p);
    let tk = &["turnId", "turn_id"];
    let tid: String = s(p, tk)
        .or_else(|| s(it, tk))
        .or(active)
        .unwrap_or("unknown")
        .into();
    let iid: String = s(it, &["id", "itemId", "item_id"])
        .or_else(|| s(p, &["itemId", "item_id"]))
        .unwrap_or("item")
        .into();
    let failed = s(it, &["status"]) == Some("failed");
    let st = |fl: bool| match (done, fl) {
        (false, _) => Ts::Started,
        (true, true) => Ts::Failed,
        (true, false) => Ts::Completed,
    };
    let sum = so(it, &["summary"]);
    match s(it, &["type"]).unwrap_or_default() {
        "agentMessage" if done => {
            let txt = so(it, &["text"]).unwrap_or_else(|| {
                arr(it, "content")
                    .iter()
                    .filter_map(|x| s(x, &["text"]))
                    .collect()
            });
            let sv = schema
                .then(|| serde_json::from_str::<Value>(&txt).ok())
                .flatten();
            Some(Ev::assistant_message(tid, Some(iid), txt, sv))
        }
        "commandExecution" => {
            let argv = extract_argv(it);
            let ex =
                i(it, &["exitCode", "exit_code", "exitStatus"]).and_then(|v| i32::try_from(v).ok());
            let cs = so(it, &["aggregatedOutput", "output", "summary"]);
            let cmd = (!argv.is_empty()).then(|| argv.join(" "));
            let s0 = st(failed || ex.is_some_and(|c| c != 0));
            Some(Ev::tool_activity(
                tid,
                iid,
                "command_execution",
                s0,
                cs,
                cmd,
                ex,
                Vec::new(),
            ))
        }
        "fileChange" => {
            let ps = extract_changes(it).into_iter().map(|c| c.path).collect();
            Some(Ev::tool_activity(
                tid,
                iid,
                "file_change",
                st(failed),
                sum,
                None,
                None,
                ps,
            ))
        }
        "mcpToolCall" => {
            let n = s(it, &["tool", "toolName", "name"]).unwrap_or("mcp_tool");
            Some(Ev::tool_activity(
                tid,
                iid,
                n,
                st(failed),
                sum,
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
    p: &Value,
    active: Option<&str>,
    schema: bool,
) -> Option<Ev> {
    let opt_t = s(p, &["turnId", "turn_id"]).or(active).map(str::to_owned);
    let tid = opt_t.clone().unwrap_or_else(|| "unknown".into());
    match method {
        "turn/started" => {
            let turn_id = p.get("turn").and_then(|t| so(t, &["id"])).unwrap_or(tid);
            Some(Ev::TurnStarted { turn_id })
        }
        "item/agentMessage/delta" => {
            let d = s(p, &["delta"]).unwrap_or_default().into();
            Some(Ev::text_delta(tid, so(p, &["itemId", "item_id"]), d))
        }
        "item/started" => map_item(p, false, active, schema),
        "item/completed" => map_item(p, true, active, schema),
        "item/commandExecution/outputDelta"
        | "item/fileChange/outputDelta"
        | "item/fileChange/patchUpdated" => {
            let cmd = method.starts_with("item/command");
            let (di, nm) = if cmd {
                ("cmd", "command_execution")
            } else {
                ("file_change", "file_change")
            };
            let iid = s(p, &["itemId", "item_id"]).unwrap_or(di).into();
            let ps = if cmd {
                Vec::new()
            } else {
                extract_changes(p).into_iter().map(|c| c.path).collect()
            };
            let sm = so(p, &["delta", "patch"]);
            Some(Ev::tool_activity(
                tid,
                iid,
                nm,
                Ts::Delta,
                sm,
                None,
                None,
                ps,
            ))
        }
        "thread/tokenUsage/updated" => {
            let ug = p
                .get("tokenUsage")
                .and_then(|t| t.get("total").or(Some(t)))
                .or_else(|| p.get("usage"))
                .unwrap_or(p);
            let rk = &[
                "reasoningOutputTokens",
                "reasoningTokens",
                "reasoning_tokens",
            ];
            let metrics = UsageMetrics {
                input_tokens: u(ug, &["inputTokens", "input_tokens"]),
                output_tokens: u(ug, &["outputTokens", "output_tokens"]),
                cached_input_tokens: u(ug, &["cachedInputTokens", "cached_input_tokens"]),
                reasoning_tokens: u(ug, rk),
                total_cost_usd: f(ug, &["totalCostUsd", "total_cost_usd"]),
            };
            Some(Ev::Usage {
                turn_id: opt_t,
                metrics,
            })
        }
        "turn/completed" => {
            let t = p.get("turn").unwrap_or(p);
            let st = match s(t, &["status"]).unwrap_or("completed") {
                "completed" | "success" => Tts::Completed,
                "interrupted" | "cancelled" | "canceled" => Tts::Interrupted,
                "failed" | "error" => Tts::Failed,
                _ => Tts::Unknown,
            };
            Some(Ev::turn_completed(
                so(t, &["id"]).unwrap_or(tid),
                st,
                err_str(t, p),
            ))
        }
        "error" => {
            let nc = extract_native_code(p);
            let ek = classify_error_code(nc.as_deref());
            let msg = err_str(p, p).unwrap_or_else(|| "codex error notification".into());
            let r = b(p, &["willRetry", "will_retry"]);
            Some(Ev::error(opt_t, msg, r, ek, nc))
        }
        _ => Some(Ev::unknown(method, Some(p.clone()))),
    }
}
