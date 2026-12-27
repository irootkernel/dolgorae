//! CLI command execution helpers backing `dolgorae`.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use dolgorae_api::{API_VERSION, BoundUdsServer, DaemonLock, ServerConfig, UdsClient, url_encode};
use dolgorae_core::{
    AccessMode, AnswerInteractionRequest, ApprovalPolicy, CORE_VERSION, CapabilitiesSnapshot,
    CoreConfig, CoreEngine, CreateSessionRequest, ExitProof, InlineInstructions, InteractionList,
    LeaderExitStatus, MAX_PAGE_BYTES, MailboxMessage, MailboxMessageKind, MailboxPage,
    MailboxToolProfile, PgidEmptyStatus, PostMailboxRequest, PurgeSessionResponse,
    ResumeSessionRequest, RoleDetail, SessionPolicy, SessionSnapshot, SubmitTurnRequest,
    TimelinePage, TurnAccepted, TurnListResponse, TurnRecord, TurnResult, WaitMode,
    WaitSessionsRequest, WaitSessionsResponse, WriterLease,
};
use dolgorae_mcp::{McpMailboxProfile, McpMode, McpServer, McpServerConfig};
use dolgorae_spi::AgentDriver;
use serde::Serialize;
use serde_json::{Value, json};
use zeroize::Zeroizing;

/// Environment lookup seam allowing in-process CLI tests to run without mutating
/// process-global `std::env`.
pub(crate) enum CliEnv {
    Os,
    #[cfg(test)]
    Map(BTreeMap<OsString, OsString>),
}

impl CliEnv {
    pub(crate) fn os() -> Self {
        Self::Os
    }

    #[cfg(test)]
    pub(crate) fn from_map<I, K, V>(iter: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<OsString>,
        V: Into<OsString>,
    {
        Self::Map(
            iter.into_iter()
                .map(|(k, v)| (k.into(), v.into()))
                .collect(),
        )
    }

    pub(crate) fn var_os(&self, key: &str) -> Option<OsString> {
        match self {
            Self::Os => std::env::var_os(key),
            #[cfg(test)]
            Self::Map(map) => map.get(std::ffi::OsStr::new(key)).cloned(),
        }
    }

    pub(crate) fn var(&self, key: &str) -> Result<String, std::env::VarError> {
        match self.var_os(key) {
            Some(v) => v.into_string().map_err(std::env::VarError::NotUnicode),
            None => Err(std::env::VarError::NotPresent),
        }
    }
}

pub fn resolve_home_dir(explicit: Option<PathBuf>, env: &CliEnv) -> Result<PathBuf, String> {
    if let Some(p) = explicit {
        return Ok(p);
    }
    if let Some(v) = env.var_os("DOLGORAE_HOME")
        && !v.is_empty()
    {
        return Ok(PathBuf::from(v));
    }
    if let Some(home) = env.var_os("HOME")
        && !home.is_empty()
    {
        return Ok(PathBuf::from(home).join(".dolgorae"));
    }
    Err(
        "unable to determine Dolgorae home directory (set --home, DOLGORAE_HOME, or HOME)"
            .to_owned(),
    )
}

pub fn resolve_socket_path(explicit: Option<PathBuf>, home_dir: &Path, env: &CliEnv) -> PathBuf {
    if let Some(p) = explicit {
        return p;
    }
    if let Some(v) = env.var_os("DOLGORAE_SOCKET")
        && !v.is_empty()
    {
        return PathBuf::from(v);
    }
    home_dir.join("run").join("dolgorae.sock")
}

pub fn print_value<T: Serialize>(
    stdout: &mut (dyn Write + Send),
    json_mode: bool,
    value: &T,
    human: impl FnOnce() -> String,
) -> Result<(), String> {
    let line = if json_mode {
        serde_json::to_string_pretty(value).unwrap_or_else(|_| "{}".to_owned())
    } else {
        human()
    };
    writeln!(stdout, "{line}")
        .and_then(|()| stdout.flush())
        .map_err(|e| format!("failed to write stdout: {e}"))
}

pub fn run_version(stdout: &mut (dyn Write + Send), json_mode: bool) -> Result<(), String> {
    let payload = json!({
        "name": "dolgorae",
        "version": format!("v{CORE_VERSION}"),
        "api_version": API_VERSION,
    });
    print_value(stdout, json_mode, &payload, || {
        format!("dolgorae v{CORE_VERSION}")
    })
}

pub async fn run_serve(
    home_dir: PathBuf,
    socket_path: PathBuf,
    drivers: Vec<Arc<dyn AgentDriver>>,
) -> Result<(), String> {
    // CRITICAL: acquire exclusive DaemonLock BEFORE opening SQLite / running recovery.
    let lock = DaemonLock::acquire(&home_dir).map_err(|e| e.to_string())?;

    let mut cfg = CoreConfig::new(home_dir);
    cfg.mcp_bin_path = std::env::current_exe().ok();
    cfg.socket_path = Some(socket_path.clone());

    let engine = Arc::new(
        CoreEngine::new(cfg, drivers)
            .await
            .map_err(|e| e.to_string())?,
    );
    let server = BoundUdsServer::bind(lock, engine, ServerConfig::new(socket_path.clone()))
        .await
        .map_err(|e| e.to_string())?;

    tracing::info!(
        socket = %socket_path.display(),
        version = CORE_VERSION,
        "dolgorae serve listening"
    );

    server
        .serve_until(shutdown_signal())
        .await
        .map_err(|e| e.to_string())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}

/// Runs the stdio MCP server. Live JSON-RPC framing continues to bind
/// `tokio::io::stdin()` / `tokio::io::stdout()` directly via `McpServer::run_stdio`.
pub async fn run_mcp(
    scoped: bool,
    mailbox_profile: McpMailboxProfile,
    socket_path: PathBuf,
    env: &CliEnv,
) -> Result<(), String> {
    let mode = if scoped {
        McpMode::ScopedActor
    } else {
        McpMode::ExternalHost
    };
    let actor_token = if scoped {
        env.var("DOLGORAE_ACTOR_TOKEN").ok().map(Zeroizing::new)
    } else {
        None
    };
    let self_session_id = env.var("DOLGORAE_SESSION_ID").ok();

    let server = McpServer::new(McpServerConfig {
        mode,
        mailbox_profile,
        socket_path,
        actor_token,
        self_session_id,
    })
    .map_err(|e| e.to_string())?;

    let stdin = tokio::io::BufReader::new(tokio::io::stdin());
    let stdout = tokio::io::stdout();
    server
        .run_stdio(stdin, stdout)
        .await
        .map_err(|e| e.to_string())
}

pub async fn run_driver_list(
    stdout: &mut (dyn Write + Send),
    json_mode: bool,
    socket_path: &Path,
    drivers: Vec<Arc<dyn AgentDriver>>,
) -> Result<(), String> {
    let client = UdsClient::new(socket_path.to_path_buf());
    let caps = match client
        .get_json::<CapabilitiesSnapshot>("/v2/capabilities")
        .await
    {
        Ok(c) => c.drivers,
        Err(_) => {
            let mut out = Vec::with_capacity(drivers.len());
            for d in drivers {
                match d.probe().await {
                    Ok(c) => out.push(c),
                    Err(e) => {
                        return Err(format!("driver probe failed: {e}"));
                    }
                }
            }
            out
        }
    };
    print_value(stdout, json_mode, &caps, || {
        caps.iter()
            .map(|c| {
                let state = if c.available {
                    "available"
                } else {
                    "unavailable"
                };
                let ver = c.cli_version.as_deref().unwrap_or("-");
                format!("{}\t{}\t{}", c.driver_id, state, ver)
            })
            .collect::<Vec<_>>()
            .join("\n")
    })
}

pub async fn run_role_list(
    stdout: &mut (dyn Write + Send),
    json_mode: bool,
    client: &UdsClient,
    workspace: Option<PathBuf>,
) -> Result<(), String> {
    let path = match workspace.as_deref().and_then(Path::to_str) {
        Some(ws) => format!("/v2/roles?workspace={}", url_encode(ws)),
        None => "/v2/roles".to_owned(),
    };
    let resp: Value = client.get_json(&path).await.map_err(|e| e.to_string())?;
    print_value(stdout, json_mode, &resp, || {
        resp["roles"]
            .as_array()
            .map(|arr| {
                arr.iter()
                    .map(|r| {
                        format!(
                            "{}\t{}\t{}",
                            r["name"].as_str().unwrap_or("-"),
                            r["source"].as_str().unwrap_or("-"),
                            r["access"].as_str().unwrap_or("-")
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("\n")
            })
            .unwrap_or_default()
    })
}

pub async fn run_role_show(
    stdout: &mut (dyn Write + Send),
    json_mode: bool,
    client: &UdsClient,
    name: &str,
    workspace: Option<PathBuf>,
) -> Result<(), String> {
    let mut path = format!("/v2/roles/{}", url_encode(name));
    if let Some(ws) = workspace.as_deref().and_then(Path::to_str) {
        path.push_str(&format!("?workspace={}", url_encode(ws)));
    }
    let detail: RoleDetail = client.get_json(&path).await.map_err(|e| e.to_string())?;
    print_value(stdout, json_mode, &detail, || {
        format!(
            "Role: {} ({:?})\nAccess: {:?}\nApproval: {:?}\nSHA256: {}\n\n{}",
            detail.summary.name,
            detail.summary.source,
            detail.summary.access,
            detail.summary.approval_policy,
            detail.summary.snapshot_sha256,
            detail.instructions
        )
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn run_session_start(
    stdout: &mut (dyn Write + Send),
    stderr: &mut (dyn Write + Send),
    env: &CliEnv,
    json_mode: bool,
    client: &UdsClient,
    workspace: PathBuf,
    driver: Option<String>,
    role: Option<String>,
    instructions_name: Option<String>,
    instructions_text: Option<String>,
    parent_session_id: Option<String>,
    model: Option<String>,
    effort: Option<String>,
    access: Option<AccessMode>,
    approval_policy: Option<ApprovalPolicy>,
    output_schema: Option<String>,
    allow_delegation: bool,
    mailbox_tools: Option<MailboxToolProfile>,
    max_depth: Option<u8>,
    allow_collaboration: Option<bool>,
    explicit_context_refs: Vec<String>,
) -> Result<(), String> {
    let inline_instructions = match (instructions_name, instructions_text) {
        (Some(name), Some(text)) => Some(InlineInstructions { name, text }),
        (None, None) => None,
        _ => {
            return Err(
                "--instructions-name and --instructions-text must be provided together".to_owned(),
            );
        }
    };
    let ambient = env.var_os(dolgorae_core::AQUARIUM_CONTEXT_ENV);
    let (context_refs, ambient_diag) =
        dolgorae_core::merge_cli_context_refs(&explicit_context_refs, ambient.as_deref())
            .map_err(|e| e.to_string())?;
    if let Some(diag) = ambient_diag {
        let _ = writeln!(stderr, "{diag}");
    }
    let parsed_schema = match output_schema {
        Some(raw) => Some(
            serde_json::from_str::<Value>(&raw)
                .map_err(|e| format!("invalid --output-schema JSON: {e}"))?,
        ),
        None => None,
    };
    let policy = if max_depth.is_some() || allow_collaboration.is_some() {
        let mut p = SessionPolicy::default();
        if let Some(d) = max_depth {
            p.max_delegation_depth = d;
        }
        if let Some(c) = allow_collaboration {
            p.allow_actor_collaboration = c;
        }
        Some(p)
    } else {
        None
    };

    let req = CreateSessionRequest {
        workspace,
        driver,
        role,
        inline_instructions,
        parent_session_id,
        model,
        effort,
        access,
        approval_policy,
        output_schema: parsed_schema,
        allow_delegation,
        mailbox_tools,
        policy,
        context_refs,
        constraints: Default::default(),
        mcp_servers: Vec::new(),
        require_mcp_attach_verification: None,
    };
    let snap: SessionSnapshot = client
        .post_json("/v2/sessions", &req)
        .await
        .map_err(|e| e.to_string())?;
    print_value(stdout, json_mode, &snap, || format_session_human(&snap))
}

#[allow(clippy::too_many_arguments)]
pub async fn run_session_list(
    stdout: &mut (dyn Write + Send),
    json_mode: bool,
    client: &UdsClient,
    parent: Option<String>,
    root: Option<String>,
    status: Option<String>,
    workspace: Option<String>,
    context_ref: Option<String>,
) -> Result<(), String> {
    let mut path = "/v2/sessions".to_owned();
    let mut qs = Vec::new();
    if let Some(p) = parent {
        qs.push(format!("parent_session_id={}", url_encode(&p)));
    }
    if let Some(r) = root {
        qs.push(format!("root_session_id={}", url_encode(&r)));
    }
    if let Some(s) = status {
        qs.push(format!("status={}", url_encode(&s)));
    }
    if let Some(ws) = workspace {
        qs.push(format!("workspace={}", url_encode(&ws)));
    }
    if let Some(cr) = context_ref {
        qs.push(format!("context_ref={}", url_encode(&cr)));
    }
    if !qs.is_empty() {
        path.push('?');
        path.push_str(&qs.join("&"));
    }
    let val: Value = client.get_json(&path).await.map_err(|e| e.to_string())?;
    print_value(stdout, json_mode, &val, || {
        val["sessions"]
            .as_array()
            .map(|arr| {
                arr.iter()
                    .map(|s| {
                        let refs = s["context_refs"]
                            .as_array()
                            .map(|items| {
                                items
                                    .iter()
                                    .filter_map(Value::as_str)
                                    .collect::<Vec<_>>()
                                    .join(",")
                            })
                            .unwrap_or_default();
                        let activity = match (
                            s["activity_status"]["state"].as_str(),
                            s["activity_status"]["blocked_kind"].as_str(),
                        ) {
                            (Some("blocked"), Some(kind)) => format!("blocked/{kind}"),
                            (Some(state), _) => state.to_owned(),
                            _ => "-".to_owned(),
                        };
                        format!(
                            "{}\t{}\t{}\tactivity={}\trev={}\tcontext_refs=[{}]",
                            s["session_id"].as_str().unwrap_or("-"),
                            s["driver"].as_str().unwrap_or("-"),
                            s["status"].as_str().unwrap_or("-"),
                            activity,
                            s["revision"].as_u64().unwrap_or(0),
                            refs
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("\n")
            })
            .unwrap_or_default()
    })
}

pub async fn run_session_get(
    stdout: &mut (dyn Write + Send),
    json_mode: bool,
    client: &UdsClient,
    session_id: &str,
) -> Result<(), String> {
    let snap: SessionSnapshot = client
        .get_json(&format!("/v2/sessions/{}", url_encode(session_id)))
        .await
        .map_err(|e| e.to_string())?;
    print_value(stdout, json_mode, &snap, || format_session_human(&snap))
}

pub async fn run_session_activity(
    stdout: &mut (dyn Write + Send),
    json_mode: bool,
    client: &UdsClient,
    session_id: &str,
) -> Result<(), String> {
    let snap: SessionSnapshot = client
        .get_json(&format!("/v2/sessions/{}", url_encode(session_id)))
        .await
        .map_err(|e| e.to_string())?;
    let payload = json!({
        "session_id": snap.session_id,
        "status": snap.status,
        "activity_status": snap.activity_status,
        "revision": snap.revision,
        "head_cursor": snap.head_cursor,
        "active_turn_id": snap.active_turn_id,
        "pending_interaction_count": snap.pending_interaction_count,
    });
    print_value(stdout, json_mode, &payload, || {
        format!(
            "session={} activity={} lifecycle={} rev={} head={} active_turn={} pending_interactions={}",
            snap.session_id,
            snap.activity_status,
            snap.status.as_str(),
            snap.revision,
            snap.head_cursor,
            snap.active_turn_id.as_deref().unwrap_or("-"),
            snap.pending_interaction_count,
        )
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn run_session_resume(
    stdout: &mut (dyn Write + Send),
    json_mode: bool,
    client: &UdsClient,
    session_id: &str,
    model: Option<String>,
    effort: Option<String>,
    access: Option<AccessMode>,
    approval_policy: Option<ApprovalPolicy>,
) -> Result<(), String> {
    let req = ResumeSessionRequest {
        model,
        effort,
        access,
        approval_policy,
    };
    let snap: SessionSnapshot = client
        .post_json(
            &format!("/v2/sessions/{}/resume", url_encode(session_id)),
            &req,
        )
        .await
        .map_err(|e| e.to_string())?;
    print_value(stdout, json_mode, &snap, || format_session_human(&snap))
}

pub async fn run_session_close(
    stdout: &mut (dyn Write + Send),
    json_mode: bool,
    client: &UdsClient,
    session_id: &str,
) -> Result<(), String> {
    let snap: SessionSnapshot = client
        .delete_json(&format!("/v2/sessions/{}", url_encode(session_id)))
        .await
        .map_err(|e| e.to_string())?;
    print_value(stdout, json_mode, &snap, || format_session_human(&snap))
}

pub async fn run_session_purge(
    stdout: &mut (dyn Write + Send),
    json_mode: bool,
    client: &UdsClient,
    session_id: &str,
) -> Result<(), String> {
    let resp: PurgeSessionResponse = client
        .post_empty(&format!("/v2/sessions/{}/purge", url_encode(session_id)))
        .await
        .map_err(|e| e.to_string())?;
    print_value(stdout, json_mode, &resp, || format_purge_human(&resp))
}

pub async fn run_session_wait(
    stdout: &mut (dyn Write + Send),
    json_mode: bool,
    client: &UdsClient,
    session_ids: Vec<String>,
    mode: WaitMode,
    timeout_ms: u64,
    waiter_session_id: Option<String>,
) -> Result<(), String> {
    let req = WaitSessionsRequest {
        waiter_session_id,
        session_ids,
        mode,
        timeout_ms,
    };
    let resp: WaitSessionsResponse = client
        .post_json("/v2/sessions/wait", &req)
        .await
        .map_err(|e| e.to_string())?;
    print_value(stdout, json_mode, &resp, || {
        let mut lines = vec![format!(
            "timed_out={} completed=[{}]",
            resp.timed_out,
            resp.completed_session_ids.join(", ")
        )];
        for snap in &resp.sessions {
            lines.push(format_session_human(snap));
        }
        lines.join("\n")
    })
}

pub async fn run_session_turn(
    stdout: &mut (dyn Write + Send),
    json_mode: bool,
    client: &UdsClient,
    session_id: &str,
    text: String,
    effort: Option<String>,
    output_schema: Option<String>,
) -> Result<(), String> {
    let output_schema_override = match output_schema {
        Some(raw) => Some(
            serde_json::from_str::<Value>(&raw)
                .map_err(|e| format!("invalid --output-schema JSON: {e}"))?,
        ),
        None => None,
    };
    let req = SubmitTurnRequest {
        text,
        effort,
        attachments: Vec::new(),
        output_schema_override,
    };
    let acc: TurnAccepted = client
        .post_json(
            &format!("/v2/sessions/{}/turns", url_encode(session_id)),
            &req,
        )
        .await
        .map_err(|e| e.to_string())?;
    print_value(stdout, json_mode, &acc, || {
        let mut line = format!(
            "turn={} session={} rev={}",
            acc.turn_id, acc.session_id, acc.revision
        );
        if let Some(applied) = acc.effort_applied {
            line.push_str(&format!(" effort_applied={applied}"));
        }
        line
    })
}

pub async fn run_session_turns(
    stdout: &mut (dyn Write + Send),
    json_mode: bool,
    client: &UdsClient,
    session_id: &str,
) -> Result<(), String> {
    let resp: TurnListResponse = client
        .get_json(&format!("/v2/sessions/{}/turns", url_encode(session_id)))
        .await
        .map_err(|e| e.to_string())?;
    print_value(stdout, json_mode, &resp, || {
        resp.turns
            .iter()
            .map(format_turn_human)
            .collect::<Vec<_>>()
            .join("\n")
    })
}

pub async fn run_session_turn_get(
    stdout: &mut (dyn Write + Send),
    json_mode: bool,
    client: &UdsClient,
    session_id: &str,
    turn_id: &str,
) -> Result<(), String> {
    let record: TurnRecord = client
        .get_json(&format!(
            "/v2/sessions/{}/turns/{}",
            url_encode(session_id),
            url_encode(turn_id)
        ))
        .await
        .map_err(|e| e.to_string())?;
    print_value(stdout, json_mode, &record, || format_turn_human(&record))
}

pub async fn run_session_turn_result(
    stdout: &mut (dyn Write + Send),
    json_mode: bool,
    client: &UdsClient,
    session_id: &str,
    turn_id: &str,
) -> Result<(), String> {
    let result: TurnResult = client
        .get_json(&format!(
            "/v2/sessions/{}/turns/{}/result",
            url_encode(session_id),
            url_encode(turn_id)
        ))
        .await
        .map_err(|e| e.to_string())?;
    print_value(stdout, json_mode, &result, || {
        format_turn_result_human(&result)
    })
}

pub async fn run_session_interrupt(
    stdout: &mut (dyn Write + Send),
    json_mode: bool,
    client: &UdsClient,
    session_id: &str,
    turn_id: &str,
) -> Result<(), String> {
    let resp: Value = client
        .post_empty(&format!(
            "/v2/sessions/{}/turns/{}/interrupt",
            url_encode(session_id),
            url_encode(turn_id)
        ))
        .await
        .map_err(|e| e.to_string())?;
    print_value(stdout, json_mode, &resp, || {
        format!("interrupt requested for turn {turn_id}")
    })
}

pub async fn run_session_timeline(
    stdout: &mut (dyn Write + Send),
    json_mode: bool,
    client: &UdsClient,
    session_id: &str,
    page_token: Option<String>,
    limit: usize,
) -> Result<(), String> {
    let mut path = format!(
        "/v2/sessions/{}/timeline?limit={limit}",
        url_encode(session_id)
    );
    if let Some(tok) = page_token {
        path.push_str(&format!("&page_token={}", url_encode(&tok)));
    }
    let page: TimelinePage = client.get_json(&path).await.map_err(|e| e.to_string())?;
    print_value(stdout, json_mode, &page, || {
        page.items
            .iter()
            .map(|i| {
                format!(
                    "[{}] {} {}",
                    i.cursor,
                    i.kind,
                    i.inline_text.as_deref().unwrap_or("")
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    })
}

pub async fn run_session_events(
    stdout: &mut (dyn Write + Send),
    json_mode: bool,
    client: &UdsClient,
    session_id: &str,
    after: Option<String>,
    max_events: Option<usize>,
) -> Result<(), String> {
    let path = format!("/v2/sessions/{}/events", url_encode(session_id));
    let mut stream = client
        .open_sse(&path, after.as_deref())
        .await
        .map_err(|e| e.to_string())?;
    let mut count = 0usize;
    while let Some(frame) = stream.next_frame().await.map_err(|e| e.to_string())? {
        if json_mode {
            writeln!(
                stdout,
                "{}",
                json!({
                    "id": frame.id,
                    "event": frame.event,
                    "data": serde_json::from_str::<Value>(&frame.data).unwrap_or(Value::String(frame.data)),
                })
            )
            .map_err(|e| format!("failed to write stdout: {e}"))?;
        } else {
            writeln!(
                stdout,
                "id={} event={} data={}",
                frame.id.as_deref().unwrap_or("-"),
                frame.event.as_deref().unwrap_or("message"),
                frame.data
            )
            .map_err(|e| format!("failed to write stdout: {e}"))?;
        }
        count += 1;
        if let Some(limit) = max_events
            && count >= limit
        {
            break;
        }
    }
    stdout
        .flush()
        .map_err(|e| format!("failed to write stdout: {e}"))
}

pub async fn run_session_interactions(
    stdout: &mut (dyn Write + Send),
    json_mode: bool,
    client: &UdsClient,
    session_id: &str,
    all: bool,
) -> Result<(), String> {
    let path = format!(
        "/v2/sessions/{}/interactions?pending_only={}",
        url_encode(session_id),
        !all
    );
    let list: InteractionList = client.get_json(&path).await.map_err(|e| e.to_string())?;
    print_value(stdout, json_mode, &list, || {
        list.interactions
            .iter()
            .map(|i| format!("{}\t{:?}\t{}", i.interaction_id, i.status, i.title))
            .collect::<Vec<_>>()
            .join("\n")
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn run_session_answer(
    stdout: &mut (dyn Write + Send),
    json_mode: bool,
    client: &UdsClient,
    session_id: &str,
    interaction_id: &str,
    turn_id: String,
    session_generation: u64,
    expected_interaction_revision: u64,
    expected_session_revision: Option<u64>,
    decision_id: String,
    payload: Option<String>,
) -> Result<(), String> {
    let parsed_payload = match payload {
        Some(raw) => Some(
            serde_json::from_str::<Value>(&raw)
                .map_err(|e| format!("invalid --payload JSON: {e}"))?,
        ),
        None => None,
    };
    let req = AnswerInteractionRequest {
        turn_id,
        session_generation,
        expected_interaction_revision,
        expected_session_revision,
        decision_id,
        answers: BTreeMap::new(),
        payload: parsed_payload,
    };
    let resp: Value = client
        .post_json(
            &format!(
                "/v2/sessions/{}/interactions/{}/answer",
                url_encode(session_id),
                url_encode(interaction_id)
            ),
            &req,
        )
        .await
        .map_err(|e| e.to_string())?;
    print_value(stdout, json_mode, &resp, || {
        format!(
            "interaction {} resolved (rev={})",
            interaction_id,
            resp["session_revision"].as_u64().unwrap_or(0)
        )
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn run_mailbox_send(
    stdout: &mut (dyn Write + Send),
    json_mode: bool,
    client: &UdsClient,
    session_id: &str,
    kind: MailboxMessageKind,
    body: String,
    subject: Option<String>,
    from_session_id: Option<String>,
) -> Result<(), String> {
    let req = PostMailboxRequest {
        from_session_id,
        kind,
        subject,
        body,
        artifact_ids: Vec::new(),
    };
    let msg: MailboxMessage = client
        .post_json(
            &format!("/v2/sessions/{}/mailbox", url_encode(session_id)),
            &req,
        )
        .await
        .map_err(|e| e.to_string())?;
    print_value(stdout, json_mode, &msg, || {
        format!(
            "sent {} (kind={} sender={}) at cursor {}",
            msg.message_id,
            msg.kind.as_str(),
            msg.sender_kind.as_str(),
            msg.cursor
        )
    })
}

pub async fn run_mailbox_read(
    stdout: &mut (dyn Write + Send),
    json_mode: bool,
    client: &UdsClient,
    session_id: &str,
    after: Option<String>,
    limit: usize,
) -> Result<(), String> {
    let mut path = format!(
        "/v2/sessions/{}/mailbox?limit={limit}",
        url_encode(session_id)
    );
    if let Some(a) = after {
        path.push_str(&format!("&after={}", url_encode(&a)));
    }
    let page: MailboxPage = client.get_json(&path).await.map_err(|e| e.to_string())?;
    print_value(stdout, json_mode, &page, || {
        page.messages
            .iter()
            .map(|m| {
                format!(
                    "[{}] ({}/{}) {} {}",
                    m.cursor,
                    m.kind.as_str(),
                    m.sender_kind.as_str(),
                    m.subject.as_deref().unwrap_or("-"),
                    m.inline_body.as_deref().unwrap_or("<artifact>")
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    })
}

pub async fn run_workspace_lease(
    stdout: &mut (dyn Write + Send),
    json_mode: bool,
    client: &UdsClient,
    workspace: PathBuf,
    session_id: String,
) -> Result<(), String> {
    let lease: WriterLease = client
        .post_json(
            "/v2/workspaces/lease",
            &json!({ "workspace": workspace, "session_id": session_id }),
        )
        .await
        .map_err(|e| e.to_string())?;
    print_value(stdout, json_mode, &lease, || {
        format!(
            "lease acquired by {} on {}",
            lease.holder_session_id, lease.workspace
        )
    })
}

pub async fn run_workspace_transfer(
    stdout: &mut (dyn Write + Send),
    json_mode: bool,
    client: &UdsClient,
    workspace: PathBuf,
    from_session_id: String,
    to_session_id: String,
) -> Result<(), String> {
    let lease: WriterLease = client
        .post_json(
            "/v2/workspaces/lease/transfer",
            &json!({
                "workspace": workspace,
                "from_session_id": from_session_id,
                "to_session_id": to_session_id,
            }),
        )
        .await
        .map_err(|e| e.to_string())?;
    print_value(stdout, json_mode, &lease, || {
        format!(
            "lease transferred to {} on {}",
            lease.holder_session_id, lease.workspace
        )
    })
}

pub async fn run_workspace_release(
    stdout: &mut (dyn Write + Send),
    json_mode: bool,
    client: &UdsClient,
    workspace: PathBuf,
    session_id: String,
) -> Result<(), String> {
    let ws_str = workspace
        .to_str()
        .ok_or_else(|| "workspace path must be valid UTF-8".to_owned())?;
    let resp: Value = client
        .delete_json(&format!(
            "/v2/workspaces/lease?workspace={}&session_id={}",
            url_encode(ws_str),
            url_encode(&session_id)
        ))
        .await
        .map_err(|e| e.to_string())?;
    print_value(stdout, json_mode, &resp, || {
        format!("released={}", resp["released"].as_bool().unwrap_or(false))
    })
}

pub async fn run_artifact_read(
    stdout: &mut (dyn Write + Send),
    json_mode: bool,
    client: &UdsClient,
    artifact_id: &str,
    offset: u64,
    max_bytes: usize,
) -> Result<(), String> {
    if !json_mode {
        let bytes = client
            .get_artifact_slice(artifact_id, offset, max_bytes)
            .await
            .map_err(|e| e.to_string())?;
        stdout
            .write_all(&bytes)
            .and_then(|()| stdout.flush())
            .map_err(|e| format!("failed to write artifact bytes to stdout: {e}"))?;
        return Ok(());
    }

    let (mut raw, mut eof) = if max_bytes < MAX_PAGE_BYTES {
        let mut fetched = client
            .get_artifact_slice(artifact_id, offset, max_bytes.saturating_add(1))
            .await
            .map_err(|e| e.to_string())?;
        let eof = fetched.len() <= max_bytes;
        if !eof {
            fetched.truncate(max_bytes);
        }
        (fetched, eof)
    } else if max_bytes == MAX_PAGE_BYTES {
        let fetched = client
            .get_artifact_slice(artifact_id, offset, max_bytes)
            .await
            .map_err(|e| e.to_string())?;
        let eof = if fetched.len() < max_bytes {
            true
        } else {
            client
                .get_artifact_slice(artifact_id, offset.saturating_add(fetched.len() as u64), 1)
                .await
                .map_err(|e| e.to_string())?
                .is_empty()
        };
        (fetched, eof)
    } else {
        let fetched = client
            .get_artifact_slice(artifact_id, offset, max_bytes)
            .await
            .map_err(|e| e.to_string())?;
        let eof = fetched.len() < max_bytes;
        (fetched, eof)
    };

    if !eof && let Err(err) = std::str::from_utf8(&raw) {
        let valid_up_to = err.valid_up_to();
        if valid_up_to > 0 && raw.len() - valid_up_to < 4 && err.error_len().is_none() {
            raw.truncate(valid_up_to);
            eof = false;
        }
    }

    let byte_len = raw.len();
    let next_offset = offset.saturating_add(byte_len as u64);
    let (encoding, content) = match std::str::from_utf8(&raw) {
        Ok(text) => ("utf-8", text.to_owned()),
        Err(_) => ("hex", encode_hex(&raw)),
    };
    let payload = json!({
        "artifact_id": artifact_id,
        "offset": offset,
        "byte_len": byte_len,
        "next_offset": next_offset,
        "eof": eof,
        "encoding": encoding,
        "content": content,
    });
    print_value(stdout, true, &payload, String::new)
}

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn format_turn_human(turn: &TurnRecord) -> String {
    let mut line = format!(
        "turn={} session={} gen={} status={} denied={} created_at={} completed_at={}",
        turn.turn_id,
        turn.session_id,
        turn.session_generation,
        turn.status.as_str(),
        turn.denied_interactions_count,
        turn.created_at,
        turn.completed_at.as_deref().unwrap_or("-"),
    );
    if let Some(ref code) = turn.error_code {
        line.push_str(&format!(" error_code={code}"));
    }
    if let Some(ref msg) = turn.error_message {
        line.push_str(&format!(" error={msg}"));
    }
    if !turn.delivered_mailbox_message_ids.is_empty() {
        line.push_str(&format!(
            " delivered_mailbox=[{}]",
            turn.delivered_mailbox_message_ids.join(",")
        ));
    }
    line
}

fn format_turn_result_human(result: &TurnResult) -> String {
    let mut lines = vec![format!(
        "{} rev={} head={} pruned={}",
        format_turn_human(&result.turn),
        result.revision,
        result.head_cursor,
        result.assistant_output_pruned,
    )];
    if let Some(ref msg) = result.assistant_message {
        let mut meta = format!("assistant cursor={}", msg.cursor);
        if let Some(ref art) = msg.artifact {
            meta.push_str(&format!(
                " artifact={} ({} bytes)",
                art.artifact_id, art.byte_len
            ));
        }
        if msg.structured_output_omitted {
            meta.push_str(" structured_output_omitted=true");
        } else if msg.structured_output.is_some() {
            meta.push_str(" structured_output=present");
        }
        if let Some(ref val) = msg.schema_validation {
            meta.push_str(&format!(" validated={}", val.validated));
        }
        lines.push(meta);
        if let Some(ref text) = msg.inline_text {
            lines.push(text.clone());
        }
    }
    lines.join("\n")
}

fn format_exit_proof_human(proof: &ExitProof) -> String {
    let leader = match proof.leader_exit {
        LeaderExitStatus::Code { code } => format!("code({code})"),
        LeaderExitStatus::Signal { signal } => format!("signal({signal})"),
        LeaderExitStatus::Unknown => "unknown".to_owned(),
    };
    let pgid_empty = match proof.pgid_empty {
        PgidEmptyStatus::Empty => "empty",
        PgidEmptyStatus::NotEmpty => "not_empty",
        PgidEmptyStatus::Unknown => "unknown",
    };
    match proof.pgid {
        Some(pgid) => format!("pgid={pgid},leader_exit={leader},pgid_empty={pgid_empty}"),
        None => format!("leader_exit={leader},pgid_empty={pgid_empty}"),
    }
}

fn format_purge_human(resp: &PurgeSessionResponse) -> String {
    format!(
        "session={} purged={} purged_at={} events={} turns={} interactions={} mailbox={} artifacts={} preserved_shared_artifacts={}",
        resp.session_id,
        resp.purged,
        resp.purged_at,
        resp.deleted_events,
        resp.deleted_turns,
        resp.deleted_interactions,
        resp.deleted_mailbox_messages,
        resp.deleted_artifacts,
        resp.preserved_shared_artifacts
    )
}

fn format_session_human(snap: &SessionSnapshot) -> String {
    let mut line = format!(
        "session={} driver={} status={:?} activity={} gen={} rev={} head={} active_turn={} context_refs=[{}]",
        snap.session_id,
        snap.driver,
        snap.status,
        snap.activity_status,
        snap.session_generation,
        snap.revision,
        snap.head_cursor,
        snap.active_turn_id.as_deref().unwrap_or("-"),
        snap.context_refs.join(",")
    );
    if let Some(ref name) = snap.instruction_name {
        line.push_str(&format!(" instruction_name={name}"));
    }
    if let Some(ref sha) = snap.instruction_sha256 {
        line.push_str(&format!(" instruction_sha256={sha}"));
    }
    if let Some(avail) = snap.effective_settings.mailbox_output_available.value {
        line.push_str(&format!(" mailbox_output_available={avail}"));
    }
    if let Some(ref proof) = snap.exit_proof {
        line.push_str(&format!(" exit_proof=({})", format_exit_proof_human(proof)));
    }
    line
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::time::{Duration, Instant};

    use dolgorae_spi::test_support::{FakeDriver, ScriptedFollowUp, TestTempDir, TurnScript};
    use dolgorae_spi::{
        DecisionKind, DecisionOption, InteractionRequest, LeaderExitStatus, PgidEmptyStatus,
    };
    use tokio::sync::oneshot;

    use super::*;
    use crate::{ClapErrorOutput, run_cli_with_io};

    struct InProcessDaemon {
        home: TestTempDir,
        sock: PathBuf,
        shutdown: Option<oneshot::Sender<()>>,
        task: Option<tokio::task::JoinHandle<()>>,
        _fake: Arc<FakeDriver>,
    }

    impl InProcessDaemon {
        async fn start(label: &str, fake: Arc<FakeDriver>) -> Self {
            let home = TestTempDir::new(label);
            let sock = home.path().join("run").join("dolgorae.sock");
            let lock = DaemonLock::acquire(home.path()).expect("acquire daemon lock");
            let mut cfg = CoreConfig::new(home.path().to_path_buf());
            cfg.mcp_bin_path = std::env::current_exe().ok();
            cfg.socket_path = Some(sock.clone());
            let drivers: Vec<Arc<dyn AgentDriver>> =
                vec![Arc::clone(&fake) as Arc<dyn AgentDriver>];
            let engine = Arc::new(CoreEngine::new(cfg, drivers).await.expect("create engine"));
            let server = BoundUdsServer::bind(lock, engine, ServerConfig::new(sock.clone()))
                .await
                .expect("bind in-process UDS server");
            let (tx, rx) = oneshot::channel::<()>();
            let task = tokio::spawn(async move {
                let _ = server
                    .serve_until(async {
                        let _ = rx.await;
                    })
                    .await;
            });
            Self {
                home,
                sock,
                shutdown: Some(tx),
                task: Some(task),
                _fake: fake,
            }
        }

        fn env(&self) -> CliEnv {
            CliEnv::from_map([
                ("HOME", self.home.path().to_str().unwrap()),
                ("DOLGORAE_HOME", self.home.path().to_str().unwrap()),
                ("DOLGORAE_SOCKET", self.sock.to_str().unwrap()),
            ])
        }

        fn env_with_ambient(&self, ambient: Option<&str>) -> CliEnv {
            let mut entries = vec![
                ("HOME", self.home.path().to_str().unwrap().to_owned()),
                (
                    "DOLGORAE_HOME",
                    self.home.path().to_str().unwrap().to_owned(),
                ),
                ("DOLGORAE_SOCKET", self.sock.to_str().unwrap().to_owned()),
            ];
            if let Some(val) = ambient {
                entries.push((dolgorae_core::AQUARIUM_CONTEXT_ENV, val.to_owned()));
            }
            CliEnv::from_map(entries)
        }

        async fn run(&self, env: &CliEnv, args: &[&str]) -> (i32, Vec<u8>, Vec<u8>) {
            let mut full_args = vec![
                "dolgorae",
                "--home",
                self.home.path().to_str().unwrap(),
                "--socket",
                self.sock.to_str().unwrap(),
            ];
            full_args.extend_from_slice(args);
            let mut stdout = Vec::new();
            let mut stderr = Vec::new();
            let code = run_cli_with_io(
                full_args,
                env,
                &mut stdout,
                &mut stderr,
                ClapErrorOutput::Plain,
                None,
            )
            .await;
            (code, stdout, stderr)
        }

        async fn run_json(&self, env: &CliEnv, args: &[&str]) -> Value {
            let mut full = vec!["--json"];
            full.extend_from_slice(args);
            let (code, stdout, stderr) = self.run(env, &full).await;
            assert_eq!(
                code,
                0,
                "cli {args:?} failed ({code}): stdout={} stderr={}",
                String::from_utf8_lossy(&stdout),
                String::from_utf8_lossy(&stderr)
            );
            serde_json::from_slice(&stdout).expect("cli stdout valid JSON")
        }

        async fn stop(mut self) {
            if let Some(tx) = self.shutdown.take() {
                let _ = tx.send(());
            }
            if let Some(task) = self.task.take() {
                let _ = task.await;
            }
        }
    }

    impl Drop for InProcessDaemon {
        fn drop(&mut self) {
            if let Some(tx) = self.shutdown.take() {
                let _ = tx.send(());
            }
            if let Some(task) = self.task.take() {
                task.abort();
            }
        }
    }

    fn permission_request(id: &str) -> InteractionRequest {
        InteractionRequest::new(
            id,
            "turn-placeholder",
            dolgorae_spi::InteractionKind::CommandApproval {
                command: vec!["echo".into(), "ok".into()],
                cwd: None,
                reason: Some("test approval".into()),
            },
            "command_approval",
            "Approve echo",
            DecisionOption::list(&[
                ("allow_once", "Allow", DecisionKind::AllowOnce),
                ("deny_once", "Deny", DecisionKind::DenyOnce),
            ]),
        )
    }

    #[tokio::test]
    async fn cli_artifact_read_raw_and_json_pagination_are_lossless() {
        let fake = FakeDriver::with_id("codex-app");
        let daemon = InProcessDaemon::start("cli-art", fake).await;
        let env = daemon.env();
        let client = UdsClient::new(daemon.sock.clone());

        // Multi-byte UTF-8 payload intentionally without a trailing newline.
        let original_str = "abc한글🐬dolgorae-끝-🌊-end";
        let original_bytes = original_str.as_bytes().to_vec();
        let uploaded = client
            .post_artifact_bytes("text/plain; charset=utf-8", original_bytes.clone())
            .await
            .expect("upload utf-8 artifact");

        // 1a. Non-JSON full read: exact raw bytes, no spurious trailing '\n', no U+FFFD.
        let (code, full_out, full_err) = daemon
            .run(&env, &["artifact", "read", &uploaded.artifact_id])
            .await;
        assert_eq!(code, 0, "stderr={}", String::from_utf8_lossy(&full_err));
        assert_eq!(full_out, original_bytes);
        let full_reup = client
            .post_artifact_bytes("text/plain; charset=utf-8", full_out)
            .await
            .expect("reupload raw full read");
        assert_eq!(full_reup.sha256, uploaded.sha256);

        // 1b. Non-JSON unaligned chunk reads (5 bytes cuts inside 3-byte '한' and 4-byte '🐬').
        let mut raw_reconstructed = Vec::new();
        let mut raw_offset = 0usize;
        while raw_offset < original_bytes.len() {
            let off = raw_offset.to_string();
            let (code, out, err) = daemon
                .run(
                    &env,
                    &[
                        "artifact",
                        "read",
                        &uploaded.artifact_id,
                        "--offset",
                        &off,
                        "--max-bytes",
                        "5",
                    ],
                )
                .await;
            assert_eq!(
                code,
                0,
                "raw chunk read failed at offset {raw_offset}: stderr={}",
                String::from_utf8_lossy(&err)
            );
            assert!(
                !out.is_empty(),
                "expected non-empty raw chunk at offset {raw_offset}"
            );
            assert!(
                !out.windows(3).any(|w| w == [0xef, 0xbf, 0xbd]),
                "raw stdout must not emit UTF-8 replacement bytes"
            );
            raw_offset += out.len();
            raw_reconstructed.extend_from_slice(&out);
        }
        assert_eq!(raw_reconstructed, original_bytes);
        let chunk_reup = client
            .post_artifact_bytes("text/plain; charset=utf-8", raw_reconstructed)
            .await
            .expect("reupload raw chunked read");
        assert_eq!(chunk_reup.sha256, uploaded.sha256);

        // 2. `--json artifact read` with unaligned max_bytes=5 advances losslessly via next_offset
        //    using UTF-8 boundary alignment until eof == true.
        let mut json_reconstructed = String::new();
        let mut next_offset = 0u64;
        let mut page_count = 0usize;
        loop {
            let off = next_offset.to_string();
            let page = daemon
                .run_json(
                    &env,
                    &[
                        "artifact",
                        "read",
                        &uploaded.artifact_id,
                        "--offset",
                        &off,
                        "--max-bytes",
                        "5",
                    ],
                )
                .await;
            page_count += 1;
            assert!(page_count <= 32, "pagination failed to terminate");
            assert_eq!(page["artifact_id"], json!(uploaded.artifact_id));
            assert_eq!(page["offset"], json!(next_offset));
            assert_eq!(
                page["encoding"],
                json!("utf-8"),
                "expected UTF-8 aligned page at offset {next_offset}: {page}"
            );
            let content = page["content"].as_str().expect("string content");
            let byte_len = page["byte_len"].as_u64().expect("byte_len");
            assert_eq!(byte_len as usize, content.len());
            assert_eq!(
                page["next_offset"].as_u64().expect("next_offset"),
                next_offset + byte_len
            );
            json_reconstructed.push_str(content);
            next_offset = page["next_offset"].as_u64().unwrap();
            if page["eof"].as_bool().expect("eof bool") {
                break;
            }
            assert!(byte_len > 0, "non-EOF page must make forward progress");
        }
        assert!(page_count > 1, "expected multi-page JSON pagination");
        assert_eq!(json_reconstructed, original_str);
        let json_reup = client
            .post_artifact_bytes("text/plain; charset=utf-8", json_reconstructed.into_bytes())
            .await
            .expect("reupload json paginated read");
        assert_eq!(json_reup.sha256, uploaded.sha256);

        // 3. `--json artifact read` starting mid-codepoint (offset 4 lands on continuation byte of '한')
        //    must fall back losslessly to `encoding == "hex"` matching the exact raw slice bytes.
        let mid_offset = 4usize;
        let mid_len = 5usize;
        let mid_page = daemon
            .run_json(
                &env,
                &[
                    "artifact",
                    "read",
                    &uploaded.artifact_id,
                    "--offset",
                    &mid_offset.to_string(),
                    "--max-bytes",
                    &mid_len.to_string(),
                ],
            )
            .await;
        assert_eq!(mid_page["encoding"], json!("hex"));
        assert_eq!(mid_page["offset"], json!(mid_offset));
        assert_eq!(mid_page["byte_len"], json!(mid_len));
        assert_eq!(mid_page["next_offset"], json!(mid_offset + mid_len));
        assert_eq!(mid_page["eof"], json!(false));
        let expected_hex: String = original_bytes[mid_offset..mid_offset + mid_len]
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert_eq!(mid_page["content"], json!(expected_hex));

        daemon.stop().await;
    }

    #[tokio::test]
    async fn cli_session_start_ambient_merge_diagnostics_and_list_filters() {
        let fake = FakeDriver::with_id("codex-app");
        let daemon = InProcessDaemon::start("cli-ctx", fake).await;
        let ws1 = TestTempDir::new("cli-ctx-w1");
        let ws2 = TestTempDir::new("cli-ctx-w2");
        let base_env = daemon.env();

        async fn run_start(
            daemon: &InProcessDaemon,
            ambient: Option<&str>,
            extra_args: &[&str],
        ) -> (i32, String, String) {
            let env = daemon.env_with_ambient(ambient);
            let mut args = vec!["--json", "session", "start"];
            args.extend_from_slice(extra_args);
            let (code, stdout, stderr) = daemon.run(&env, &args).await;
            (
                code,
                String::from_utf8_lossy(&stdout).into_owned(),
                String::from_utf8_lossy(&stderr).into_owned(),
            )
        }

        // 1. No CLI ambient & no explicit ref -> context_refs == [].
        let (code, stdout, stderr) = run_start(
            &daemon,
            None,
            &[
                "--workspace",
                ws1.path().to_str().unwrap(),
                "--driver",
                "codex-app",
            ],
        )
        .await;
        assert_eq!(code, 0, "plain start failed: {stderr}");
        let s_plain: Value = serde_json::from_str(&stdout).expect("json");
        assert_eq!(s_plain["context_refs"], json!([]));
        assert!(stderr.trim().is_empty(), "unexpected stderr: {stderr}");

        // 2. Valid ambient + explicit --context-ref: explicit first, ambient second, deduped, zero stderr warning.
        let (code, stdout, stderr) = run_start(
            &daemon,
            Some(r#"{"v":1,"refs":["aq:gul:tab:dup-1","aq:podway:task:amb-2"]}"#),
            &[
                "--workspace",
                ws1.path().to_str().unwrap(),
                "--driver",
                "codex-app",
                "--context-ref",
                "aq:gaori:run:exp-1",
                "--context-ref",
                "aq:gul:tab:dup-1",
            ],
        )
        .await;
        assert_eq!(code, 0, "valid merge failed: {stderr}");
        let s_merged: Value = serde_json::from_str(&stdout).expect("json");
        assert_eq!(
            s_merged["context_refs"],
            json!([
                "aq:gaori:run:exp-1",
                "aq:gul:tab:dup-1",
                "aq:podway:task:amb-2"
            ])
        );
        assert!(stderr.trim().is_empty(), "unexpected stderr: {stderr}");

        // 3. Unparseable ambient -> succeeds with exactly 1 stderr diagnostic and valid JSON stdout.
        let (code, stdout, stderr) = run_start(
            &daemon,
            Some("{not json"),
            &[
                "--workspace",
                ws1.path().to_str().unwrap(),
                "--driver",
                "codex-app",
                "--context-ref",
                "aq:gaori:run:exp-only",
            ],
        )
        .await;
        assert_eq!(code, 0);
        let s_unparse: Value = serde_json::from_str(&stdout).expect("valid json stdout");
        assert_eq!(s_unparse["context_refs"], json!(["aq:gaori:run:exp-only"]));
        assert_eq!(stderr.lines().count(), 1, "expected 1 diagnostic: {stderr}");

        // 4. v != 1 -> succeeds with 1 stderr diagnostic.
        let (code, stdout, stderr) = run_start(
            &daemon,
            Some(r#"{"v":2,"refs":["aq:podway:task:ignored"]}"#),
            &[
                "--workspace",
                ws1.path().to_str().unwrap(),
                "--driver",
                "codex-app",
            ],
        )
        .await;
        assert_eq!(code, 0);
        let s_v2: Value = serde_json::from_str(&stdout).expect("valid json stdout");
        assert_eq!(s_v2["context_refs"], json!([]));
        assert_eq!(stderr.lines().count(), 1, "expected 1 diagnostic: {stderr}");

        // 5. Mixed invalid + valid ambient refs -> keeps valid, drops invalid, 1 stderr diagnostic.
        let (code, stdout, stderr) = run_start(
            &daemon,
            Some(r#"{"v":1,"refs":["bad-ref","aq:podway:task:good-1",42]}"#),
            &[
                "--workspace",
                ws1.path().to_str().unwrap(),
                "--driver",
                "codex-app",
            ],
        )
        .await;
        assert_eq!(code, 0);
        let s_mixed: Value = serde_json::from_str(&stdout).expect("valid json stdout");
        assert_eq!(s_mixed["context_refs"], json!(["aq:podway:task:good-1"]));
        assert_eq!(stderr.lines().count(), 1, "expected 1 diagnostic: {stderr}");

        // 6. Overflow beyond 16 refs -> keeps 16, drops overflow, 1 stderr diagnostic.
        let amb_refs: Vec<String> = (0..17).map(|i| format!("aq:podway:task:ovf-{i}")).collect();
        let amb_ovf = json!({ "v": 1, "refs": amb_refs }).to_string();
        let (code, stdout, stderr) = run_start(
            &daemon,
            Some(&amb_ovf),
            &[
                "--workspace",
                ws2.path().to_str().unwrap(),
                "--driver",
                "codex-app",
                "--context-ref",
                "aq:gaori:run:slot-0",
            ],
        )
        .await;
        assert_eq!(code, 0);
        let s_ovf: Value = serde_json::from_str(&stdout).expect("valid json stdout");
        let ovf_arr = s_ovf["context_refs"].as_array().unwrap();
        assert_eq!(ovf_arr.len(), 16);
        assert_eq!(ovf_arr[0], "aq:gaori:run:slot-0");
        assert_eq!(ovf_arr[15], "aq:podway:task:ovf-14");
        assert_eq!(stderr.lines().count(), 1, "expected 1 diagnostic: {stderr}");

        // 7. Malformed explicit --context-ref fails closed before calling daemon.
        let (code, _stdout, _stderr) = run_start(
            &daemon,
            None,
            &[
                "--workspace",
                ws1.path().to_str().unwrap(),
                "--driver",
                "codex-app",
                "--context-ref",
                "not-a-valid-ref",
            ],
        )
        .await;
        assert_eq!(
            code, 1,
            "malformed explicit --context-ref must fail closed with exit 1"
        );

        // 8. Delete ws2 and verify `dolgorae session list --workspace <deleted> --context-ref <ref>`.
        let ws2_path_str = ws2.path().to_str().unwrap().to_owned();
        drop(ws2);
        let listed = daemon
            .run_json(
                &base_env,
                &[
                    "session",
                    "list",
                    "--workspace",
                    &ws2_path_str,
                    "--context-ref",
                    "aq:gaori:run:slot-0",
                ],
            )
            .await;
        assert_eq!(listed["sessions"].as_array().unwrap().len(), 1);
        assert_eq!(listed["sessions"][0]["session_id"], s_ovf["session_id"]);

        // 9. Human-readable CLI session get & list include context_refs.
        let (code, stdout, _) = daemon
            .run(
                &base_env,
                &["session", "get", s_merged["session_id"].as_str().unwrap()],
            )
            .await;
        assert_eq!(code, 0);
        let human_get_out = String::from_utf8_lossy(&stdout);
        assert!(
            human_get_out.contains(
                "context_refs=[aq:gaori:run:exp-1,aq:gul:tab:dup-1,aq:podway:task:amb-2]"
            ),
            "human session get missing context_refs: {human_get_out}"
        );

        let (code, stdout, _) = daemon
            .run(
                &base_env,
                &["session", "list", "--context-ref", "aq:gaori:run:exp-1"],
            )
            .await;
        assert_eq!(code, 0);
        let human_list_out = String::from_utf8_lossy(&stdout);
        assert!(
            human_list_out.contains(
                "context_refs=[aq:gaori:run:exp-1,aq:gul:tab:dup-1,aq:podway:task:amb-2]"
            ),
            "human session list missing context_refs: {human_list_out}"
        );

        daemon.stop().await;
    }

    #[tokio::test]
    async fn cli_session_purge_and_exit_proof_json_and_human() {
        let fake = FakeDriver::with_id("codex-app");
        fake.set_next_exit_proof(ExitProof {
            pgid: Some(4242),
            leader_exit: LeaderExitStatus::Code { code: 0 },
            pgid_empty: PgidEmptyStatus::Empty,
        });
        let daemon = InProcessDaemon::start("cli-purge", fake).await;
        let ws = TestTempDir::new("cli-purge-ws");
        let env = daemon.env();

        let started = daemon
            .run_json(
                &env,
                &[
                    "session",
                    "start",
                    "--workspace",
                    ws.path().to_str().unwrap(),
                    "--driver",
                    "codex-app",
                ],
            )
            .await;
        let sid = started["session_id"].as_str().unwrap().to_owned();
        assert!(started.get("exit_proof").is_none());

        // Purging active session fails with exit code 1.
        let (code, _, _) = daemon.run(&env, &["session", "purge", &sid]).await;
        assert_eq!(code, 1);

        // Close session in human-readable mode and verify exit_proof is formatted.
        let (code, stdout, _) = daemon.run(&env, &["session", "close", &sid]).await;
        assert_eq!(code, 0);
        let close_human_str = String::from_utf8_lossy(&stdout);
        assert!(
            close_human_str.contains("exit_proof=(") && close_human_str.contains("pgid_empty="),
            "expected formatted exit_proof on human session close: {close_human_str}"
        );

        // JSON `session get` reports persisted exit_proof with separate leader_exit & pgid_empty.
        let fetched = daemon.run_json(&env, &["session", "get", &sid]).await;
        assert_eq!(fetched["status"], "closed");
        assert!(fetched["exit_proof"]["leader_exit"]["kind"].is_string());
        assert!(fetched["exit_proof"]["pgid_empty"].is_string());

        // Human-readable `session get` also formats exit_proof.
        let (code, stdout, _) = daemon.run(&env, &["session", "get", &sid]).await;
        assert_eq!(code, 0);
        assert!(String::from_utf8_lossy(&stdout).contains("exit_proof=("));

        // Purge session with --json and verify confirmation payload.
        let purged = daemon.run_json(&env, &["session", "purge", &sid]).await;
        assert_eq!(purged["session_id"], sid);
        assert_eq!(purged["purged"], json!(true));
        assert!(purged["deleted_events"].as_u64().unwrap() >= 2);

        // Repeat purge fails with exit code 1 (404 NOT_FOUND).
        let (code, _, _) = daemon.run(&env, &["session", "purge", &sid]).await;
        assert_eq!(code, 1);

        // Human-readable purge confirmation formatting.
        let started2 = daemon
            .run_json(
                &env,
                &[
                    "session",
                    "start",
                    "--workspace",
                    ws.path().to_str().unwrap(),
                    "--driver",
                    "codex-app",
                ],
            )
            .await;
        let sid2 = started2["session_id"].as_str().unwrap().to_owned();
        let _ = daemon.run_json(&env, &["session", "close", &sid2]).await;
        let (code, stdout, _) = daemon.run(&env, &["session", "purge", &sid2]).await;
        assert_eq!(code, 0);
        let purge_human = String::from_utf8_lossy(&stdout);
        assert!(
            purge_human.contains(&format!("session={sid2}")) && purge_human.contains("purged=true"),
            "unexpected human purge output: {purge_human}"
        );

        daemon.stop().await;
    }

    #[tokio::test]
    async fn cli_session_start_inline_instructions_json_human_and_unpaired_flags() {
        let fake = FakeDriver::with_id("codex-app");
        let daemon = InProcessDaemon::start("cli-instr", fake).await;
        let ws = TestTempDir::new("cli-instr-ws");
        let env = daemon.env();

        let text = "Keep docs synchronized with code.";
        let expected_sha = dolgorae_core::parse_inline_instructions("doc-sync", text).unwrap();

        // 1. JSON start with paired --instructions-name and --instructions-text.
        let started = daemon
            .run_json(
                &env,
                &[
                    "session",
                    "start",
                    "--workspace",
                    ws.path().to_str().unwrap(),
                    "--driver",
                    "codex-app",
                    "--instructions-name",
                    "doc-sync",
                    "--instructions-text",
                    text,
                ],
            )
            .await;
        let sid = started["session_id"].as_str().unwrap().to_owned();
        assert!(started["role"].is_null());
        assert_eq!(started["instruction_name"], "doc-sync");
        assert_eq!(started["instruction_sha256"], expected_sha);

        // 2. Human-readable `session get` prints instruction_name and instruction_sha256.
        let (code, stdout, _) = daemon.run(&env, &["session", "get", &sid]).await;
        assert_eq!(code, 0);
        let get_human_str = String::from_utf8_lossy(&stdout);
        assert!(
            get_human_str.contains("instruction_name=doc-sync")
                && get_human_str.contains(&format!("instruction_sha256={expected_sha}")),
            "expected instruction metadata in human output: {get_human_str}"
        );

        // 3. Human-readable `session start` also prints instruction_name and instruction_sha256.
        let (code, stdout, _) = daemon
            .run(
                &env,
                &[
                    "session",
                    "start",
                    "--workspace",
                    ws.path().to_str().unwrap(),
                    "--driver",
                    "codex-app",
                    "--instructions-name",
                    "doc-sync",
                    "--instructions-text",
                    text,
                ],
            )
            .await;
        assert_eq!(code, 0);
        let start_human_str = String::from_utf8_lossy(&stdout);
        assert!(
            start_human_str.contains("instruction_name=doc-sync")
                && start_human_str.contains(&format!("instruction_sha256={expected_sha}")),
            "expected instruction metadata in human start output: {start_human_str}"
        );

        // 4. Unpaired --instructions-name or --instructions-text fails with exit code 1.
        for unpaired in [
            vec![
                "session",
                "start",
                "--workspace",
                ws.path().to_str().unwrap(),
                "--driver",
                "codex-app",
                "--instructions-name",
                "only-name",
            ],
            vec![
                "session",
                "start",
                "--workspace",
                ws.path().to_str().unwrap(),
                "--driver",
                "codex-app",
                "--instructions-text",
                "only text",
            ],
        ] {
            let (code, _, stderr) = daemon.run(&env, &unpaired).await;
            assert_eq!(code, 1, "expected exit 1 for {unpaired:?}");
            let stderr_text = String::from_utf8_lossy(&stderr);
            assert!(
                stderr_text.contains("--instructions-name")
                    && stderr_text.contains("--instructions-text"),
                "expected clear pairing error, got: {stderr_text}"
            );
        }

        // 5. Supplying both --role and inline instructions fails with exit code 1.
        let (code, _, _) = daemon
            .run(
                &env,
                &[
                    "session",
                    "start",
                    "--workspace",
                    ws.path().to_str().unwrap(),
                    "--driver",
                    "codex-app",
                    "--role",
                    "qa",
                    "--instructions-name",
                    "doc-sync",
                    "--instructions-text",
                    text,
                ],
            )
            .await;
        assert_eq!(code, 1);

        // 6. clap parse errors return exit code 2.
        let (code, _, _) = daemon.run(&env, &["session", "start"]).await;
        assert_eq!(code, 2);
        let (code, _, _) = daemon.run(&env, &["--bogus"]).await;
        assert_eq!(code, 2);

        daemon.stop().await;
    }

    #[tokio::test]
    async fn cli_mailbox_tools_kind_human_output_and_scoped_self_only_mcp() {
        let fake = FakeDriver::with_id("codex-app");
        let daemon = InProcessDaemon::start("cli-mbx", fake).await;
        let ws = TestTempDir::new("cli-mbx-ws");
        let env = daemon.env();

        // 1. Start session with --mailbox-tools self_only and verify mailbox_output_available=true.
        let started = daemon
            .run_json(
                &env,
                &[
                    "session",
                    "start",
                    "--workspace",
                    ws.path().to_str().unwrap(),
                    "--driver",
                    "codex-app",
                    "--mailbox-tools",
                    "self_only",
                ],
            )
            .await;
        let sid = started["session_id"].as_str().unwrap().to_owned();
        assert_eq!(started["mailbox_tools"], "self_only");
        assert_eq!(
            started["effective_settings"]["mailbox_output_available"]["value"],
            json!(true)
        );

        let (code, stdout, _) = daemon.run(&env, &["session", "get", &sid]).await;
        assert_eq!(code, 0);
        assert!(
            String::from_utf8_lossy(&stdout).contains("mailbox_output_available=true"),
            "expected mailbox_output_available=true in human output"
        );

        // 2. Send a typed note via CLI `session mailbox-send --kind note`.
        let sent = daemon
            .run_json(
                &env,
                &[
                    "session",
                    "mailbox-send",
                    &sid,
                    "cli note body",
                    "--kind",
                    "note",
                    "--subject",
                    "cli-subj",
                ],
            )
            .await;
        assert_eq!(sent["kind"], "note");
        assert_eq!(sent["sender_kind"], "host");

        // 3. `mcp --mailbox-profile self-only` without `--scoped` fails with exit code 1.
        let (code, _, stderr) = daemon
            .run(&env, &["mcp", "--mailbox-profile", "self-only"])
            .await;
        assert_eq!(code, 1);
        assert!(String::from_utf8_lossy(&stderr).contains("--scoped"));

        // 4. In-process `McpServer::run_stdio` with `--scoped --mailbox-profile self-only`
        //    lists only the 2 mailbox tools.
        let server = McpServer::new(McpServerConfig {
            mode: McpMode::ScopedActor,
            mailbox_profile: McpMailboxProfile::SelfOnly,
            socket_path: daemon.sock.clone(),
            actor_token: Some(Zeroizing::new("dummy-token-for-list".to_owned())),
            self_session_id: Some(sid.clone()),
        })
        .expect("create self-only scoped MCP server");
        let req = format!(
            "{}\n",
            json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}})
        );
        let reader = tokio::io::BufReader::new(Cursor::new(req.into_bytes()));
        let mut writer = Vec::new();
        server
            .run_stdio(reader, &mut writer)
            .await
            .expect("run in-process MCP stdio");
        let resp: Value = serde_json::from_slice(&writer).expect("parse mcp json");
        let tool_names: Vec<&str> = resp["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap())
            .collect();
        assert_eq!(tool_names, vec!["actor_mailbox_send", "actor_mailbox_read"]);

        daemon.stop().await;
    }

    #[tokio::test]
    async fn task120_cli_session_activity_json_and_human_output() {
        let fake = FakeDriver::with_id("codex-app");
        fake.set_default_turn_script(TurnScript::complete_with_text("hello back"));
        let daemon = InProcessDaemon::start("cli-act", fake).await;
        let ws = TestTempDir::new("cli-act-ws");
        let env = daemon.env();

        let started = daemon
            .run_json(
                &env,
                &[
                    "session",
                    "start",
                    "--workspace",
                    ws.path().to_str().unwrap(),
                    "--driver",
                    "codex-app",
                ],
            )
            .await;
        let sid = started["session_id"].as_str().unwrap().to_owned();
        assert_eq!(started["status"], "active");
        assert_eq!(started["activity_status"]["state"], "idle");
        assert!(started["activity_status"].get("blocked_kind").is_none());

        // `dolgorae session activity <id> --json` and human output while idle.
        let act_idle = daemon.run_json(&env, &["session", "activity", &sid]).await;
        assert_eq!(act_idle["session_id"], sid);
        assert_eq!(act_idle["status"], "active");
        assert_eq!(act_idle["activity_status"]["state"], "idle");

        let (code, stdout, _) = daemon.run(&env, &["session", "activity", &sid]).await;
        assert_eq!(code, 0);
        let human_str = String::from_utf8_lossy(&stdout);
        assert!(
            human_str.contains("activity=idle") && human_str.contains("lifecycle=active"),
            "unexpected human output: {human_str}"
        );

        // Run a turn and wait -> `activity` becomes `done` in both `session activity` and `session get`/`list`.
        let _turn = daemon
            .run_json(&env, &["session", "turn", &sid, "hello world"])
            .await;
        let _waited = daemon
            .run_json(&env, &["session", "wait", &sid, "--timeout-ms", "5000"])
            .await;
        let act_done = daemon.run_json(&env, &["session", "activity", &sid]).await;
        assert_eq!(act_done["activity_status"]["state"], "done");
        assert_eq!(act_done["status"], "active");

        let (code, stdout, _) = daemon.run(&env, &["session", "get", &sid]).await;
        assert_eq!(code, 0);
        assert!(String::from_utf8_lossy(&stdout).contains("activity=done"));

        let (code, stdout, _) = daemon.run(&env, &["session", "list"]).await;
        assert_eq!(code, 0);
        assert!(String::from_utf8_lossy(&stdout).contains("activity=done"));

        let closed = daemon.run_json(&env, &["session", "close", &sid]).await;
        assert_eq!(closed["status"], "closed");
        assert_eq!(closed["activity_status"]["state"], "done");

        daemon.stop().await;
    }

    #[tokio::test]
    async fn cli_session_answer_optional_expected_session_revision() {
        let fake = FakeDriver::with_id("codex-app");
        fake.enqueue_turn_script(TurnScript::wait_for_interaction(
            permission_request("int-1"),
            ScriptedFollowUp {
                text: Some("approved 1".to_owned()),
                ..Default::default()
            },
            true,
        ));
        fake.enqueue_turn_script(TurnScript::wait_for_interaction(
            permission_request("int-2"),
            ScriptedFollowUp {
                text: Some("approved 2".to_owned()),
                ..Default::default()
            },
            true,
        ));
        let daemon = InProcessDaemon::start("cli-ans", fake).await;
        let ws = TestTempDir::new("cli-ans-ws");
        let env = daemon.env();

        let started = daemon
            .run_json(
                &env,
                &[
                    "session",
                    "start",
                    "--workspace",
                    ws.path().to_str().unwrap(),
                    "--driver",
                    "codex-app",
                    "--access",
                    "workspace-write",
                    "--approval-policy",
                    "interactive",
                ],
            )
            .await;
        let sid = started["session_id"].as_str().unwrap().to_owned();

        // Turn 1: answer WITHOUT `--expected-session-revision`.
        let _t1 = daemon
            .run_json(&env, &["session", "turn", &sid, "parity_permission"])
            .await;
        let deadline1 = Instant::now() + Duration::from_secs(5);
        let ilist1 = loop {
            let ilist = daemon
                .run_json(&env, &["session", "interactions", &sid])
                .await;
            if let Some(arr) = ilist["interactions"].as_array()
                && !arr.is_empty()
            {
                break ilist;
            }
            assert!(
                Instant::now() < deadline1,
                "turn 1 pending interaction timed out"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        let rec1 = &ilist1["interactions"][0];
        let iid1 = rec1["interaction_id"].as_str().unwrap().to_owned();
        let tid1 = rec1["turn_id"].as_str().unwrap().to_owned();
        let gen1 = rec1["session_generation"].as_u64().unwrap().to_string();
        let irev1 = ilist1["interaction_revision"].as_u64().unwrap().to_string();
        let allow_id1 = rec1["decisions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|d| d["kind"] == "allow_once" || d["kind"] == "allow_session")
            .expect("allow decision")["decision_id"]
            .as_str()
            .unwrap()
            .to_owned();

        let ans1 = daemon
            .run_json(
                &env,
                &[
                    "session",
                    "answer",
                    &sid,
                    &iid1,
                    "--turn-id",
                    &tid1,
                    "--session-generation",
                    &gen1,
                    "--expected-interaction-revision",
                    &irev1,
                    "--decision-id",
                    &allow_id1,
                ],
            )
            .await;
        assert_eq!(ans1["status"], "resolved");
        let waited1 = daemon
            .run_json(&env, &["session", "wait", &sid, "--timeout-ms", "5000"])
            .await;
        assert_eq!(waited1["timed_out"], json!(false));

        // Turn 2: answer WITH explicit `--expected-session-revision`.
        let _t2 = daemon
            .run_json(&env, &["session", "turn", &sid, "parity_permission"])
            .await;
        let deadline2 = Instant::now() + Duration::from_secs(5);
        let ilist2 = loop {
            let ilist = daemon
                .run_json(&env, &["session", "interactions", &sid])
                .await;
            let snap = daemon.run_json(&env, &["session", "get", &sid]).await;
            if let Some(arr) = ilist["interactions"].as_array()
                && !arr.is_empty()
                && snap["activity_status"]["state"] == "blocked"
            {
                break ilist;
            }
            assert!(
                Instant::now() < deadline2,
                "turn 2 pending interaction timed out"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        let rec2 = &ilist2["interactions"][0];
        let iid2 = rec2["interaction_id"].as_str().unwrap().to_owned();
        let tid2 = rec2["turn_id"].as_str().unwrap().to_owned();
        let gen2 = rec2["session_generation"].as_u64().unwrap().to_string();
        let irev2_u64 = ilist2["interaction_revision"].as_u64().unwrap();
        let srev2_u64 = ilist2["session_revision"].as_u64().unwrap();
        assert!(
            irev2_u64 < srev2_u64,
            "co-fired activity_status_changed must place interaction_revision ({irev2_u64}) strictly below session_revision ({srev2_u64})"
        );
        let irev2 = irev2_u64.to_string();
        let allow_id2 = rec2["decisions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|d| d["kind"] == "allow_once" || d["kind"] == "allow_session")
            .expect("allow decision")["decision_id"]
            .as_str()
            .unwrap()
            .to_owned();

        let ans2 = daemon
            .run_json(
                &env,
                &[
                    "session",
                    "answer",
                    &sid,
                    &iid2,
                    "--turn-id",
                    &tid2,
                    "--session-generation",
                    &gen2,
                    "--expected-interaction-revision",
                    &irev2,
                    "--expected-session-revision",
                    &irev2,
                    "--decision-id",
                    &allow_id2,
                ],
            )
            .await;
        assert_eq!(ans2["status"], "resolved");
        let waited2 = daemon
            .run_json(&env, &["session", "wait", &sid, "--timeout-ms", "5000"])
            .await;
        assert_eq!(waited2["timed_out"], json!(false));

        let closed = daemon.run_json(&env, &["session", "close", &sid]).await;
        assert_eq!(closed["status"], "closed");

        daemon.stop().await;
    }

    #[test]
    fn create_session_request_omits_none_require_mcp_attach_verification() {
        let req = CreateSessionRequest {
            workspace: PathBuf::from("/tmp/ws"),
            driver: Some("mock-drv".to_owned()),
            role: None,
            inline_instructions: None,
            parent_session_id: None,
            model: None,
            effort: None,
            access: None,
            approval_policy: None,
            output_schema: None,
            allow_delegation: false,
            mailbox_tools: None,
            policy: None,
            context_refs: vec!["aq:podway:task:t165".to_owned()],
            constraints: Default::default(),
            mcp_servers: Vec::new(),
            require_mcp_attach_verification: None,
        };
        let encoded = serde_json::to_value(&req).expect("serialize request");
        assert!(encoded.get("require_mcp_attach_verification").is_none());
        let decoded: CreateSessionRequest =
            serde_json::from_value(encoded).expect("deserialize request");
        assert_eq!(decoded.require_mcp_attach_verification, None);
    }
}
