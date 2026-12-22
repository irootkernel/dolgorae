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
        require_mcp_attach_verification: true,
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
