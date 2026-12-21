//! Dual-mode stdio MCP integration tests for `dolgorae-mcp` over a real local
//! UDS `dolgorae-api` server (isolated TempDir homes/sockets, zero live CLIs).

#![allow(deprecated)]

use std::collections::HashMap;
use std::fs;
use std::future::Future;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dolgorae_api::{BoundUdsServer, DaemonLock, ServerConfig, UdsClient};
use dolgorae_core::{
    AccessMode, AgentDriver, ApprovalPolicy, CallerContext, CoreConfig, CoreEngine,
    CreateSessionRequest, DecisionKind, DecisionOption, DriverCapabilities, DriverError,
    DriverSession, ExitProof, InteractionAnswer, InteractionKind, InteractionRequest,
    NormalizedEvent, ResumeSpec, SessionPolicy, SessionSpec, TurnAck, TurnInput,
    TurnTerminalStatus,
};
use dolgorae_mcp::{McpError, McpMode, McpServer, McpServerConfig};
use dolgorae_spi::{EventReceiver, EventSender, event_channel};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::oneshot;
use zeroize::Zeroizing;

static TMP_SEQ: AtomicU64 = AtomicU64::new(1);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        let n = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = PathBuf::from("/tmp").join(format!("dg-m-{label}-{}-{n}", std::process::id()));
        fs::create_dir_all(&dir).expect("create temp dir");
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).expect("chmod 0700");
        Self { path: dir }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

struct MockCtrl {
    tx: EventSender,
    answers: Mutex<Vec<InteractionAnswer>>,
    prompts: Mutex<Vec<String>>,
}

impl MockCtrl {
    async fn emit(&self, ev: NormalizedEvent) {
        self.tx.send(ev).await.expect("emit");
    }
}

struct MockSession {
    prov_id: String,
    rx: Mutex<Option<EventReceiver>>,
    ctrl: Arc<MockCtrl>,
    turn_seq: AtomicU64,
}

impl DriverSession for MockSession {
    fn provider_session_id(&self) -> &str {
        &self.prov_id
    }

    fn take_events(&mut self) -> Option<EventReceiver> {
        self.rx.lock().unwrap().take()
    }

    fn send_turn<'life0, 'async_trait>(
        &'life0 self,
        input: TurnInput,
    ) -> Pin<Box<dyn Future<Output = Result<TurnAck, DriverError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            self.ctrl.prompts.lock().unwrap().push(input.text);
            let n = self.turn_seq.fetch_add(1, Ordering::Relaxed) + 1;
            Ok(TurnAck::new(format!("turn-{n}")))
        })
    }

    fn interrupt_turn<'life0, 'life1, 'async_trait>(
        &'life0 self,
        _turn_id: &'life1 str,
    ) -> Pin<Box<dyn Future<Output = Result<(), DriverError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async { Ok(()) })
    }

    fn answer_interaction<'life0, 'async_trait>(
        &'life0 self,
        answer: InteractionAnswer,
    ) -> Pin<Box<dyn Future<Output = Result<(), DriverError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            self.ctrl.answers.lock().unwrap().push(answer);
            Ok(())
        })
    }

    fn close<'life0, 'async_trait>(
        &'life0 self,
    ) -> Pin<Box<dyn Future<Output = Result<ExitProof, DriverError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async { Ok(ExitProof::unknown()) })
    }
}

struct MockDriver {
    seq: AtomicU64,
    ctrls: Mutex<HashMap<u64, Arc<MockCtrl>>>,
    started_specs: Mutex<Vec<SessionSpec>>,
}

impl MockDriver {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            seq: AtomicU64::new(0),
            ctrls: Mutex::new(HashMap::new()),
            started_specs: Mutex::new(Vec::new()),
        })
    }

    fn started_specs(&self) -> Vec<SessionSpec> {
        self.started_specs.lock().unwrap().clone()
    }

    fn last_ctrl(&self) -> Arc<MockCtrl> {
        let n = self.seq.load(Ordering::Relaxed);
        self.ctrls.lock().unwrap().get(&n).cloned().expect("ctrl")
    }
}

impl AgentDriver for MockDriver {
    fn driver_id(&self) -> &'static str {
        "mock-drv"
    }

    fn probe<'life0, 'async_trait>(
        &'life0 self,
    ) -> Pin<Box<dyn Future<Output = Result<DriverCapabilities, DriverError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async {
            Ok(DriverCapabilities {
                driver_id: "mock-drv".to_owned(),
                cli_version: Some("1.0.0".to_owned()),
                available: true,
                unavailable_reason: None,
                models: Vec::new(),
                qualified_versions: Vec::new(),
                features: Default::default(),
                supports_effort: true,
                supports_interactive_approval: true,
                native_output_schema: true,
                supports_mcp_injection: true,
                supports_resume: true,
            })
        })
    }

    fn start_session<'life0, 'async_trait>(
        &'life0 self,
        spec: SessionSpec,
    ) -> Pin<
        Box<dyn Future<Output = Result<Box<dyn DriverSession>, DriverError>> + Send + 'async_trait>,
    >
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            self.started_specs.lock().unwrap().push(spec);
            let n = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
            let (tx, rx) = event_channel(64);
            let ctrl = Arc::new(MockCtrl {
                tx,
                answers: Mutex::new(Vec::new()),
                prompts: Mutex::new(Vec::new()),
            });
            self.ctrls.lock().unwrap().insert(n, Arc::clone(&ctrl));
            Ok(Box::new(MockSession {
                prov_id: format!("prov-{n}"),
                rx: Mutex::new(Some(rx)),
                ctrl,
                turn_seq: AtomicU64::new(0),
            }) as Box<dyn DriverSession>)
        })
    }

    fn resume_session<'life0, 'async_trait>(
        &'life0 self,
        spec: ResumeSpec,
    ) -> Pin<
        Box<dyn Future<Output = Result<Box<dyn DriverSession>, DriverError>> + Send + 'async_trait>,
    >
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            let n = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
            let (tx, rx) = event_channel(64);
            let ctrl = Arc::new(MockCtrl {
                tx,
                answers: Mutex::new(Vec::new()),
                prompts: Mutex::new(Vec::new()),
            });
            self.ctrls.lock().unwrap().insert(n, Arc::clone(&ctrl));
            Ok(Box::new(MockSession {
                prov_id: spec.provider_session_id,
                rx: Mutex::new(Some(rx)),
                ctrl,
                turn_seq: AtomicU64::new(0),
            }) as Box<dyn DriverSession>)
        })
    }
}

struct McpTestHarness {
    client_tx: tokio::io::DuplexStream,
    client_rx: BufReader<tokio::io::DuplexStream>,
    _server_task: tokio::task::JoinHandle<Result<(), McpError>>,
    next_id: u64,
}

impl McpTestHarness {
    fn spawn(server: McpServer) -> Self {
        let (client_tx, srv_rx) = tokio::io::duplex(64 * 1024);
        let (srv_tx, client_rx) = tokio::io::duplex(64 * 1024);
        let task =
            tokio::spawn(async move { server.run_stdio(BufReader::new(srv_rx), srv_tx).await });
        Self {
            client_tx,
            client_rx: BufReader::new(client_rx),
            _server_task: task,
            next_id: 1,
        }
    }

    async fn rpc(&mut self, method: &str, params: Value) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        let line = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        })
        .to_string();
        self.client_tx.write_all(line.as_bytes()).await.unwrap();
        self.client_tx.write_all(b"\n").await.unwrap();
        self.client_tx.flush().await.unwrap();

        let mut resp_line = String::new();
        self.client_rx.read_line(&mut resp_line).await.unwrap();
        let val: Value = serde_json::from_str(&resp_line).expect("valid jsonrpc");
        assert_eq!(val["id"], json!(id));
        val
    }

    async fn call_tool(&mut self, name: &str, arguments: Value) -> (bool, Value) {
        let resp = self
            .rpc(
                "tools/call",
                json!({ "name": name, "arguments": arguments }),
            )
            .await;
        let is_err = resp["result"]["isError"].as_bool().unwrap_or(false);
        let text = resp["result"]["content"][0]["text"]
            .as_str()
            .expect("text content");
        let parsed: Value = serde_json::from_str(text).expect("json tool payload");
        (is_err, parsed)
    }

    async fn call_tool_raw_args(&mut self, name: &str, raw_arguments_json: &str) -> (bool, Value) {
        let id = self.next_id;
        self.next_id += 1;
        let line = format!(
            r#"{{"jsonrpc":"2.0","id":{id},"method":"tools/call","params":{{"name":"{name}","arguments":{raw_arguments_json}}}}}"#
        );
        self.client_tx.write_all(line.as_bytes()).await.unwrap();
        self.client_tx.write_all(b"\n").await.unwrap();
        self.client_tx.flush().await.unwrap();

        let mut resp_line = String::new();
        self.client_rx.read_line(&mut resp_line).await.unwrap();
        let resp: Value = serde_json::from_str(&resp_line).expect("valid jsonrpc");
        assert_eq!(resp["id"], json!(id));
        let is_err = resp["result"]["isError"].as_bool().unwrap_or(false);
        let text = resp["result"]["content"][0]["text"]
            .as_str()
            .expect("text content");
        let parsed: Value = serde_json::from_str(text).expect("json tool payload");
        (is_err, parsed)
    }
}

async fn start_daemon(
    home: &Path,
    drv: Arc<MockDriver>,
) -> (
    PathBuf,
    Arc<CoreEngine>,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let lock = DaemonLock::acquire(home).unwrap();
    let sock = home.join("run/dolgorae.sock");
    let mut cfg = CoreConfig::new(home.to_path_buf());
    cfg.socket_path = Some(sock.clone());
    let engine = Arc::new(CoreEngine::new(cfg, vec![drv]).await.unwrap());
    let server = BoundUdsServer::bind(lock, Arc::clone(&engine), ServerConfig::new(sock.clone()))
        .await
        .unwrap();
    let (tx, rx) = oneshot::channel();
    let handle = tokio::spawn(async move {
        let _ = server
            .serve_until(async move {
                let _ = rx.await;
            })
            .await;
    });
    (sock, engine, tx, handle)
}

#[tokio::test]
async fn external_host_mode_epic_squad_workflow() {
    let home = TempDir::new("ext-home");
    let ws = TempDir::new("ext-ws");
    let drv = MockDriver::new();
    let (sock, _engine, stop_tx, srv_handle) = start_daemon(home.path(), drv.clone()).await;

    let mcp = McpServer::new(McpServerConfig {
        mode: McpMode::ExternalHost,
        mailbox_profile: dolgorae_mcp::McpMailboxProfile::Full,
        socket_path: sock,
        actor_token: None,
        self_session_id: None,
    })
    .unwrap();
    let mut h = McpTestHarness::spawn(mcp);

    // Initialize + tools/list (exact 19 external tools with inputSchema).
    let init = h
        .rpc("initialize", json!({ "protocolVersion": "2025-06-18" }))
        .await;
    assert_eq!(init["result"]["protocolVersion"], "2025-06-18");
    assert_eq!(init["result"]["serverInfo"]["name"], "dolgorae");

    let list = h.rpc("tools/list", json!({})).await;
    let tools = list["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 19);
    assert!(tools.iter().all(|t| t.get("inputSchema").is_some()));

    // Start two WorkspaceWrite workers (epic-squad pattern).
    let (err, s1) = h
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path(),
                "driver": "mock-drv",
                "access": "workspace_write"
            }),
        )
        .await;
    assert!(!err, "start s1 failed: {s1}");
    let ctrl1 = drv.last_ctrl();
    let s1_id = s1["session_id"].as_str().unwrap().to_owned();

    let (err, s2) = h
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path(),
                "driver": "mock-drv",
                "access": "workspace_write"
            }),
        )
        .await;
    assert!(!err, "start s2 failed: {s2}");
    let s2_id = s2["session_id"].as_str().unwrap().to_owned();

    // Acquire + transfer + release writer lease via MCP.
    let (err, lease) = h
        .call_tool(
            "dolgorae_writer_lease",
            json!({ "workspace": ws.path(), "session_id": s1_id }),
        )
        .await;
    assert!(!err && lease["holder_session_id"] == s1_id);

    let (err, xfer) = h
        .call_tool(
            "dolgorae_writer_transfer",
            json!({
                "workspace": ws.path(),
                "from_session_id": s1_id,
                "to_session_id": s2_id
            }),
        )
        .await;
    assert!(!err && xfer["holder_session_id"] == s2_id);

    let (err, rel) = h
        .call_tool(
            "dolgorae_writer_lease",
            json!({ "workspace": ws.path(), "session_id": s2_id, "release": true }),
        )
        .await;
    assert!(!err && rel["released"] == json!(true));

    // Submit turn on s1, complete it, and wait via `dolgorae_session_wait(any)`.
    let (err, turn) = h
        .call_tool(
            "dolgorae_turn_submit",
            json!({ "session_id": s1_id, "text": "implement feature" }),
        )
        .await;
    assert!(!err);
    ctrl1
        .emit(NormalizedEvent::TurnCompleted {
            turn_id: turn["turn_id"].as_str().unwrap().to_owned(),
            status: TurnTerminalStatus::Completed,
            error: None,
        })
        .await;

    let (err, wait_res) = h
        .call_tool(
            "dolgorae_session_wait",
            json!({
                "session_ids": [s1_id, s2_id],
                "mode": "any",
                "timeout_ms": 5000
            }),
        )
        .await;
    assert!(!err && wait_res["timed_out"] == json!(false));
    assert_eq!(wait_res["completed_session_ids"], json!([s1_id]));

    // Close both sessions cleanly.
    let (err, _) = h
        .call_tool("dolgorae_session_close", json!({ "session_id": s1_id }))
        .await;
    assert!(!err);
    let (err, _) = h
        .call_tool("dolgorae_session_close", json!({ "session_id": s2_id }))
        .await;
    assert!(!err);

    let _ = stop_tx.send(());
    let _ = srv_handle.await;
}

fn decode_hex(s: &str) -> Vec<u8> {
    let bytes = s.as_bytes();
    assert_eq!(bytes.len() % 2, 0);
    (0..bytes.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(std::str::from_utf8(&bytes[i..i + 2]).unwrap(), 16).unwrap())
        .collect()
}

async fn read_entire_artifact_via_mcp(h: &mut McpTestHarness, artifact_id: &str) -> Vec<u8> {
    let mut out = Vec::new();
    let mut offset = 0u64;
    let mut pages = 0usize;
    loop {
        pages += 1;
        assert!(pages < 32, "pagination did not reach eof");
        let resp = h
            .rpc(
                "tools/call",
                json!({
                    "name": "dolgorae_artifact_read",
                    "arguments": {
                        "artifact_id": artifact_id,
                        "offset": offset,
                    }
                }),
            )
            .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        assert!(
            text.len() <= dolgorae_core::MAX_INLINE_BYTES,
            "MCP artifact_read response {} exceeded 256 KiB",
            text.len()
        );
        let page: Value = serde_json::from_str(text).unwrap();
        let encoding = page["encoding"].as_str().unwrap();
        let content = page["content"].as_str().unwrap();
        let chunk = match encoding {
            "utf-8" => content.as_bytes().to_vec(),
            "hex" => decode_hex(content),
            other => panic!("unexpected encoding {other}"),
        };
        assert_eq!(chunk.len() as u64, page["bytes_read"].as_u64().unwrap());
        out.extend_from_slice(&chunk);
        offset = page["next_offset"].as_u64().unwrap();
        if page["eof"].as_bool().unwrap() {
            break;
        }
    }
    out
}

#[tokio::test]
async fn oversized_tool_response_spills_and_artifact_read_paginates_losslessly() {
    let home = TempDir::new("spill-home");
    let ws = TempDir::new("spill-ws");
    let drv = MockDriver::new();
    let (sock, _engine, stop_tx, srv_handle) = start_daemon(home.path(), drv.clone()).await;

    let mut h = McpTestHarness::spawn(
        McpServer::new(McpServerConfig {
            mode: McpMode::ExternalHost,
            mailbox_profile: dolgorae_mcp::McpMailboxProfile::Full,
            socket_path: sock.clone(),
            actor_token: None,
            self_session_id: None,
        })
        .unwrap(),
    );

    // Start session and emit 4 AssistantMessage events of 100 KiB each (~400 KiB timeline page).
    let (err, sess) = h
        .call_tool(
            "dolgorae_session_start",
            json!({ "workspace": ws.path(), "driver": "mock-drv" }),
        )
        .await;
    assert!(!err);
    let sid = sess["session_id"].as_str().unwrap().to_owned();
    let ctrl = drv.last_ctrl();

    let (err, turn) = h
        .call_tool(
            "dolgorae_turn_submit",
            json!({ "session_id": sid, "text": "generate big timeline" }),
        )
        .await;
    assert!(!err);
    let tid = turn["turn_id"].as_str().unwrap().to_owned();

    let msg_chunk = "M".repeat(100 * 1024);
    for idx in 0..4 {
        ctrl.emit(NormalizedEvent::AssistantMessage {
            turn_id: tid.clone(),
            item_id: Some(format!("big-{idx}")),
            text: format!("{idx}:{msg_chunk}"),
            structured_output: None,
        })
        .await;
    }
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: tid,
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    tokio::time::sleep(Duration::from_millis(80)).await;

    // B2(a): `dolgorae_timeline_read` exceeds 256 KiB -> MUST spill to a real ArtifactRef!
    let raw_resp = h
        .rpc(
            "tools/call",
            json!({
                "name": "dolgorae_timeline_read",
                "arguments": { "session_id": sid, "limit": 50 }
            }),
        )
        .await;
    assert_eq!(raw_resp["result"]["isError"], json!(false));
    let raw_text = raw_resp["result"]["content"][0]["text"].as_str().unwrap();
    assert!(raw_text.len() <= dolgorae_core::MAX_INLINE_BYTES);
    let spill_val: Value = serde_json::from_str(raw_text).unwrap();
    assert_eq!(spill_val["spilled"], json!(true));
    let spill_art_id = spill_val["artifact"]["artifact_id"]
        .as_str()
        .expect("spilled artifact_id")
        .to_owned();
    assert!(
        spill_val["artifact"]["byte_len"].as_u64().unwrap()
            > dolgorae_core::MAX_INLINE_BYTES as u64
    );

    // Reconstruct the spilled JSON byte-for-byte via paginated `dolgorae_artifact_read`!
    let reconstructed_bytes = read_entire_artifact_via_mcp(&mut h, &spill_art_id).await;
    let reconstructed_json: Value =
        serde_json::from_slice(&reconstructed_bytes).expect("reconstructed spilled timeline JSON");
    assert_eq!(reconstructed_json["session_id"], sid);
    let big_items = reconstructed_json["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|i| i["kind"] == "assistant_message")
        .count();
    assert_eq!(big_items, 4);

    // B2(b): Upload 300 KiB multi-byte UTF-8 artifact AND 300 KiB binary artifact,
    // paginate BOTH using default `dolgorae_artifact_read` to EOF with zero truncation!
    let client = UdsClient::new(sock);
    let utf8_unit = "가나다라마바사아자차카타파하-Dolgorae-🐬\n";
    let mut utf8_payload = String::new();
    while utf8_payload.len() < 300 * 1024 {
        utf8_payload.push_str(utf8_unit);
    }
    let utf8_art = client
        .post_artifact_bytes(
            "text/plain; charset=utf-8",
            utf8_payload.as_bytes().to_vec(),
        )
        .await
        .unwrap();
    let got_utf8 = read_entire_artifact_via_mcp(&mut h, &utf8_art.artifact_id).await;
    assert_eq!(got_utf8, utf8_payload.as_bytes());

    let bin_payload: Vec<u8> = (0..(300 * 1024)).map(|i| (i % 256) as u8).collect();
    let bin_art = client
        .post_artifact_bytes("application/octet-stream", bin_payload.clone())
        .await
        .unwrap();
    let got_bin = read_entire_artifact_via_mcp(&mut h, &bin_art.artifact_id).await;
    assert_eq!(got_bin, bin_payload);

    let _ = stop_tx.send(());
    let _ = srv_handle.await;
}

#[tokio::test]
async fn scoped_actor_mode_fail_closed_delegation_sse_approvals_and_boundaries() {
    let home = TempDir::new("scoped-home");
    let ws = TempDir::new("scoped-ws");
    fs::create_dir_all(ws.path().join(".dolgorae/roles")).unwrap();
    fs::write(
        ws.path().join(".dolgorae/roles/lead.md"),
        "---\ndriver: mock-drv\n---\nLead role.",
    )
    .unwrap();

    let drv = MockDriver::new();
    let (sock, engine, stop_tx, srv_handle) = start_daemon(home.path(), drv.clone()).await;

    // Fail closed when token is missing or empty.
    assert!(matches!(
        McpServer::new(McpServerConfig {
            mode: McpMode::ScopedActor,
            mailbox_profile: dolgorae_mcp::McpMailboxProfile::Full,
            socket_path: sock.clone(),
            actor_token: None,
            self_session_id: None,
        }),
        Err(McpError::MissingActorToken)
    ));

    // Create root delegating session (max_delegation_depth = 1, role = lead, collaboration = false).
    let root = engine
        .create_session(
            &CallerContext::ExternalHost,
            CreateSessionRequest {
                workspace: ws.path().to_path_buf(),
                driver: Some("mock-drv".to_owned()),
                role: Some("lead".to_owned()),
                inline_instructions: None,
                parent_session_id: None,
                model: None,
                effort: None,
                access: Some(AccessMode::ReadOnly),
                approval_policy: Some(ApprovalPolicy::Interactive),
                output_schema: None,
                allow_delegation: true,
                mailbox_tools: None,
                policy: Some(SessionPolicy {
                    max_delegation_depth: 1,
                    allow_actor_collaboration: false,
                }),
                context_refs: Vec::new(),
                constraints: Default::default(),
                mcp_servers: Vec::new(),
                require_mcp_attach_verification: true,
            },
        )
        .await
        .unwrap();
    let root_tok = engine
        .mint_actor_token(&CallerContext::ExternalHost, &root.session_id)
        .await
        .unwrap();

    let mut scoped = McpTestHarness::spawn(
        McpServer::new(McpServerConfig {
            mode: McpMode::ScopedActor,
            mailbox_profile: dolgorae_mcp::McpMailboxProfile::Full,
            socket_path: sock.clone(),
            actor_token: Some(root_tok),
            self_session_id: Some(root.session_id.clone()),
        })
        .unwrap(),
    );

    // Scoped tools/list exposes EXACTLY 7 tools.
    let list = scoped.rpc("tools/list", json!({})).await;
    assert_eq!(list["result"]["tools"].as_array().unwrap().len(), 7);

    // Calling external host tool in scoped mode -> FORBIDDEN_SCOPE.
    let (is_err, body) = scoped
        .call_tool("dolgorae_interaction_answer", json!({}))
        .await;
    assert!(is_err && body["error"]["code"] == "FORBIDDEN_SCOPE");

    // Ancestor role cycle (`lead` on same workspace) -> DELEGATION_CYCLE.
    let (is_err, body) = scoped
        .call_tool(
            "actor_delegate",
            json!({ "role": "lead", "prompt": "loop" }),
        )
        .await;
    assert!(is_err && body["error"]["code"] == "DELEGATION_CYCLE");

    // Valid `actor_delegate` spawns child + submits prompt.
    let (is_err, delegated) = scoped
        .call_tool(
            "actor_delegate",
            json!({ "prompt": "inspect src", "driver": "mock-drv" }),
        )
        .await;
    assert!(!is_err, "delegate failed: {delegated}");
    let child_id = delegated["session"]["session_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let child_turn_id = delegated["turn"]["turn_id"].as_str().unwrap().to_owned();
    let child_ctrl = drv.last_ctrl();

    // Child emits approval -> External Host discovers it over SSE and answers via External MCP!
    let host_client = UdsClient::new(sock.clone());
    let mut child_sse = host_client
        .open_sse(&format!("/v2/sessions/{child_id}/events"), Some("0"))
        .await
        .unwrap();
    child_ctrl
        .emit(NormalizedEvent::InteractionRequested {
            request: InteractionRequest {
                interaction_id: "int-child-1".to_owned(),
                turn_id: child_turn_id.clone(),
                kind: InteractionKind::CommandApproval {
                    command: vec!["git".to_owned(), "status".to_owned()],
                    cwd: None,
                    reason: None,
                },
                original_kind: "command_approval".to_owned(),
                title: "Git status".to_owned(),
                decisions: vec![DecisionOption {
                    decision_id: "allow".to_owned(),
                    label: "Allow".to_owned(),
                    kind: DecisionKind::AllowOnce,
                }],
                protected: false,
                response_schema: None,
                max_response_bytes: None,
            },
        })
        .await;

    let mut int_payload = None;
    for _ in 0..10 {
        let f = tokio::time::timeout(Duration::from_secs(2), child_sse.next_frame())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if f.event.as_deref() == Some("interaction_requested") {
            int_payload = Some(serde_json::from_str::<Value>(&f.data).unwrap());
            break;
        }
    }
    let int_ev = int_payload.expect("host saw child interaction_requested over SSE");
    let rec = &int_ev["payload"];

    let mut ext = McpTestHarness::spawn(
        McpServer::new(McpServerConfig {
            mode: McpMode::ExternalHost,
            mailbox_profile: dolgorae_mcp::McpMailboxProfile::Full,
            socket_path: sock.clone(),
            actor_token: None,
            self_session_id: None,
        })
        .unwrap(),
    );
    let (is_err, ans) = ext
        .call_tool(
            "dolgorae_interaction_answer",
            json!({
                "session_id": child_id,
                "interaction_id": "int-child-1",
                "turn_id": child_turn_id,
                "session_generation": rec["session_generation"],
                "expected_interaction_revision": rec["interaction_revision"],
                "expected_session_revision": rec["session_revision"],
                "decision_id": "allow"
            }),
        )
        .await;
    assert!(!is_err, "host answer failed: {ans}");
    assert_eq!(ans["status"], "resolved");

    // Child trying to delegate grandchild exceeds depth 1 -> DELEGATION_DEPTH_EXCEEDED.
    let child_tok = engine
        .mint_actor_token(&CallerContext::ExternalHost, &child_id)
        .await
        .unwrap();
    let mut child_mcp = McpTestHarness::spawn(
        McpServer::new(McpServerConfig {
            mode: McpMode::ScopedActor,
            mailbox_profile: dolgorae_mcp::McpMailboxProfile::Full,
            socket_path: sock.clone(),
            actor_token: Some(child_tok),
            self_session_id: Some(child_id.clone()),
        })
        .unwrap(),
    );
    let (is_err, depth_err) = child_mcp
        .call_tool("actor_delegate", json!({ "prompt": "too deep" }))
        .await;
    assert!(is_err && depth_err["error"]["code"] == "DELEGATION_DEPTH_EXCEEDED");

    // Second child (sibling) -> peer mailbox rejected when allow_actor_collaboration == false!
    let (_, delegated2) = scoped
        .call_tool("actor_delegate", json!({ "prompt": "sibling" }))
        .await;
    let sibling_id = delegated2["session"]["session_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let (is_err, peer_err) = child_mcp
        .call_tool(
            "actor_mailbox_send",
            json!({ "target_session_id": sibling_id, "body": "psst" }),
        )
        .await;
    assert!(is_err && peer_err["error"]["code"] == "FORBIDDEN_SCOPE");

    // Child -> parent mailbox succeeds & parent reads via `actor_mailbox_read`!
    let (is_err, _) = child_mcp
        .call_tool(
            "actor_mailbox_send",
            json!({ "target_session_id": root.session_id, "body": "done!" }),
        )
        .await;
    assert!(!is_err);
    let (is_err, mbox) = scoped.call_tool("actor_mailbox_read", json!({})).await;
    assert!(!is_err && mbox["messages"].as_array().unwrap().len() == 1);

    // Forged token -> UNAUTHORIZED.
    let mut forged = McpTestHarness::spawn(
        McpServer::new(McpServerConfig {
            mode: McpMode::ScopedActor,
            mailbox_profile: dolgorae_mcp::McpMailboxProfile::Full,
            socket_path: sock,
            actor_token: Some(Zeroizing::new("not-a-valid-token".to_owned())),
            self_session_id: Some(root.session_id.clone()),
        })
        .unwrap(),
    );
    let (is_err, unauth) = forged.call_tool("actor_mailbox_read", json!({})).await;
    assert!(is_err && unauth["error"]["code"] == "UNAUTHORIZED");

    // Parent inspects status & cancels child via `actor_child_status` / `actor_child_cancel`.
    let (is_err, st) = scoped
        .call_tool(
            "actor_child_status",
            json!({ "child_session_id": child_id }),
        )
        .await;
    assert!(!is_err && st["session"]["session_id"] == child_id);
    let (is_err, canceled) = scoped
        .call_tool(
            "actor_child_cancel",
            json!({ "child_session_id": child_id }),
        )
        .await;
    assert!(!is_err && canceled["status"] == "closed");

    let _ = stop_tx.send(());
    let _ = srv_handle.await;
}

#[tokio::test]
async fn mcp_context_refs_input_and_r3_17_strict_d11_omission() {
    let home = TempDir::new("mcp-ctx-home");
    let ws = TempDir::new("mcp-ctx-ws");
    let drv = MockDriver::new();
    let (sock, engine, stop_tx, srv_handle) = start_daemon(home.path(), drv).await;

    // External Host MCP accepts context_refs input on dolgorae_session_start,
    // stores them in SQLite (visible on HTTP), and omits context_refs from all
    // model-facing MCP SessionSnapshot tool results (R3-17 strict D11).
    let mut ext = McpTestHarness::spawn(
        McpServer::new(McpServerConfig {
            mode: McpMode::ExternalHost,
            mailbox_profile: dolgorae_mcp::McpMailboxProfile::Full,
            socket_path: sock.clone(),
            actor_token: None,
            self_session_id: None,
        })
        .unwrap(),
    );

    let (is_err, started) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path(),
                "driver": "mock-drv",
                "allow_delegation": true,
                "context_refs": [
                    "aq:dolgorae:session:sess-launcher-9",
                    "aq:podway:task:t-138"
                ]
            }),
        )
        .await;
    assert!(!is_err, "start failed: {started}");
    assert!(
        started.get("context_refs").is_none(),
        "R3-17 strict D11: dolgorae_session_start MCP result must omit context_refs: {started}"
    );
    let root_id = started["session_id"].as_str().unwrap().to_owned();

    // HTTP / core snapshot STILL exposes full stored context_refs.
    let http_root = engine
        .get_session(&CallerContext::ExternalHost, &root_id)
        .await
        .expect("http get root");
    assert_eq!(
        http_root.context_refs,
        vec![
            "aq:dolgorae:session:sess-launcher-9",
            "aq:podway:task:t-138"
        ]
    );

    // dolgorae_session_get omits context_refs.
    let (is_err, got) = ext
        .call_tool("dolgorae_session_get", json!({ "session_id": root_id }))
        .await;
    assert!(!is_err);
    assert!(got.get("context_refs").is_none());

    // Scoped Actor MCP actor_delegate inherits non-Dolgorae parent refs in SQLite
    // and omits context_refs from actor_delegate, actor_child_status, actor_child_wait, actor_child_cancel.
    let root_tok = engine
        .mint_actor_token(&CallerContext::ExternalHost, &root_id)
        .await
        .unwrap();
    let mut scoped = McpTestHarness::spawn(
        McpServer::new(McpServerConfig {
            mode: McpMode::ScopedActor,
            mailbox_profile: dolgorae_mcp::McpMailboxProfile::Full,
            socket_path: sock.clone(),
            actor_token: Some(root_tok),
            self_session_id: Some(root_id.clone()),
        })
        .unwrap(),
    );
    let (is_err, delegated) = scoped
        .call_tool("actor_delegate", json!({ "prompt": "check inheritance" }))
        .await;
    assert!(!is_err, "delegate failed: {delegated}");
    assert!(
        delegated["session"].get("context_refs").is_none(),
        "actor_delegate MCP result must omit context_refs"
    );
    let child_id = delegated["session"]["session_id"]
        .as_str()
        .unwrap()
        .to_owned();

    let http_child = engine
        .get_session(&CallerContext::ExternalHost, &child_id)
        .await
        .expect("http get child");
    assert_eq!(http_child.context_refs, vec!["aq:podway:task:t-138"]);

    let (is_err, child_st) = scoped
        .call_tool(
            "actor_child_status",
            json!({ "child_session_id": child_id }),
        )
        .await;
    assert!(!is_err);
    assert!(child_st["session"].get("context_refs").is_none());

    let (is_err, waited) = ext
        .call_tool(
            "dolgorae_session_wait",
            json!({ "session_ids": [child_id], "timeout_ms": 200 }),
        )
        .await;
    assert!(!is_err);
    for s in waited["sessions"].as_array().unwrap() {
        assert!(s.get("context_refs").is_none());
    }

    let (is_err, scoped_waited) = scoped
        .call_tool(
            "actor_child_wait",
            json!({ "child_session_ids": [child_id], "timeout_ms": 200 }),
        )
        .await;
    assert!(!is_err);
    for s in scoped_waited["sessions"].as_array().unwrap() {
        assert!(s.get("context_refs").is_none());
    }

    let (is_err, canceled) = scoped
        .call_tool(
            "actor_child_cancel",
            json!({ "child_session_id": child_id }),
        )
        .await;
    assert!(!is_err);
    assert!(canceled.get("context_refs").is_none());

    let (is_err, closed) = ext
        .call_tool("dolgorae_session_close", json!({ "session_id": root_id }))
        .await;
    assert!(!is_err);
    assert!(closed.get("context_refs").is_none());

    // D13 static check: dolgorae-mcp production source never reads AQUARIUM_CONTEXT.
    let src_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    for entry in fs::read_dir(&src_dir).expect("read mcp src") {
        let p = entry.unwrap().path();
        if p.extension().and_then(|e| e.to_str()) == Some("rs") {
            let content = fs::read_to_string(&p).unwrap();
            let prod = content.split("#[cfg(test)]").next().unwrap_or(&content);
            assert!(
                !prod.contains("AQUARIUM_CONTEXT"),
                "dolgorae-mcp must never read AQUARIUM_CONTEXT ({})",
                p.display()
            );
        }
    }

    let _ = stop_tx.send(());
    let _ = srv_handle.await;
}

#[tokio::test]
async fn external_host_session_start_advertises_and_enforces_constraints() {
    let home = TempDir::new("mcp-c124-home");
    let ws = TempDir::new("mcp-c124-ws");
    let drv = MockDriver::new();
    let (sock, _engine, stop_tx, srv_handle) = start_daemon(home.path(), drv).await;

    let mut ext = McpTestHarness::spawn(
        McpServer::new(McpServerConfig {
            mode: McpMode::ExternalHost,
            mailbox_profile: dolgorae_mcp::McpMailboxProfile::Full,
            socket_path: sock,
            actor_token: None,
            self_session_id: None,
        })
        .unwrap(),
    );

    // 1. tools/list advertises `constraints` on `dolgorae_session_start`.
    let list = ext.rpc("tools/list", json!({})).await;
    let start_tool = list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "dolgorae_session_start")
        .expect("dolgorae_session_start tool");
    let c_props = &start_tool["inputSchema"]["properties"]["constraints"]["properties"];
    for field in [
        "write_scope",
        "read_scope",
        "network_access",
        "non_persistent_history",
        "tool_surface",
        "config_isolation",
        "web_search",
    ] {
        let prop = c_props.get(field).unwrap_or_else(|| {
            panic!("dolgorae_session_start inputSchema missing constraints.{field}")
        });
        assert_eq!(prop["type"], json!(["object", "null"]));
        assert_eq!(prop["additionalProperties"], json!(false));
    }
    assert_eq!(
        c_props["tool_surface"]["properties"]["value"]["additionalProperties"],
        json!(false)
    );

    // 2. Optional unenforceable constraint succeeds with unverified evidence and omits context_refs.
    let (is_err, ok_body) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path().to_str().unwrap(),
                "driver": "mock-drv",
                "constraints": {
                    "read_scope": { "value": "workspace_only", "required": false }
                }
            }),
        )
        .await;
    assert!(!is_err, "optional constraint should succeed: {ok_body}");
    assert_eq!(
        ok_body["effective_settings"]["read_scope"]["evidence"],
        "unverified"
    );
    assert_eq!(
        ok_body["effective_settings"]["auth_mode"]["value"],
        "unknown"
    );
    assert!(ok_body.get("context_refs").is_none());

    // 3. Required unenforceable constraint returns MCP tool error with 501 DRIVER_UNSUPPORTED.
    let (is_err, err_body) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path().to_str().unwrap(),
                "driver": "mock-drv",
                "constraints": {
                    "network_access": { "value": false, "required": true }
                }
            }),
        )
        .await;
    assert!(is_err, "required unenforceable constraint must fail");
    assert_eq!(err_body["error"]["code"], "DRIVER_UNSUPPORTED");

    // 4. Unknown constraint key and unknown nested tool_surface field fail closed with 400 BAD_REQUEST.
    let (is_err, bad_body) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path().to_str().unwrap(),
                "driver": "mock-drv",
                "constraints": {
                    "unknown_constraint": { "value": false, "required": true }
                }
            }),
        )
        .await;
    assert!(is_err, "unknown constraint key must fail closed");
    assert_eq!(bad_body["error"]["code"], "BAD_REQUEST");

    let (is_err, bad_nested) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path().to_str().unwrap(),
                "driver": "mock-drv",
                "constraints": {
                    "tool_surface": {
                        "value": { "native_tools": "workspace_files", "bogus": 1 },
                        "required": true
                    }
                }
            }),
        )
        .await;
    assert!(is_err, "unknown nested tool_surface field must fail closed");
    assert_eq!(bad_nested["error"]["code"], "BAD_REQUEST");

    // 5. Required unenforceable TASK-125 constraints fail with 501 DRIVER_UNSUPPORTED,
    //    while optional ones succeed with unverified reports.
    let (is_err, req_iso_err) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path().to_str().unwrap(),
                "driver": "mock-drv",
                "constraints": {
                    "config_isolation": { "value": true, "required": true }
                }
            }),
        )
        .await;
    assert!(is_err && req_iso_err["error"]["code"] == "DRIVER_UNSUPPORTED");

    let (is_err, opt_t125) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path().to_str().unwrap(),
                "driver": "mock-drv",
                "constraints": {
                    "tool_surface": {
                        "value": { "native_tools": "workspace_files", "allowed_mcp_servers": [] },
                        "required": false
                    },
                    "config_isolation": { "value": true, "required": false },
                    "web_search": { "value": false, "required": false }
                }
            }),
        )
        .await;
    assert!(
        !is_err,
        "optional TASK-125 constraints should succeed: {opt_t125}"
    );
    assert_eq!(
        opt_t125["effective_settings"]["tool_surface"]["evidence"],
        "unverified"
    );
    assert_eq!(
        opt_t125["effective_settings"]["web_search"]["evidence"],
        "unverified"
    );
    assert_eq!(
        opt_t125["effective_settings"]["config_isolation"]["group_1"]["evidence"],
        "unverified"
    );

    // 6. MCP rejects empty and whitespace-only allowed_mcp_servers entries with BAD_REQUEST,
    //    and accepts optional tool_surface `none` and `full`.
    for bad_srv in ["", "   "] {
        let (is_err, bad_mcp) = ext
            .call_tool(
                "dolgorae_session_start",
                json!({
                    "workspace": ws.path().to_str().unwrap(),
                    "driver": "mock-drv",
                    "constraints": {
                        "tool_surface": {
                            "value": { "native_tools": "workspace_files", "allowed_mcp_servers": [bad_srv] },
                            "required": true
                        }
                    }
                }),
            )
            .await;
        assert!(
            is_err && bad_mcp["error"]["code"] == "BAD_REQUEST",
            "expected BAD_REQUEST for allowed_mcp_servers=[{bad_srv:?}], got {bad_mcp}"
        );
    }
    for group in ["none", "full"] {
        let (is_err, snap) = ext
            .call_tool(
                "dolgorae_session_start",
                json!({
                    "workspace": ws.path().to_str().unwrap(),
                    "driver": "mock-drv",
                    "constraints": {
                        "tool_surface": {
                            "value": { "native_tools": group, "allowed_mcp_servers": [] },
                            "required": false
                        }
                    }
                }),
            )
            .await;
        assert!(
            !is_err,
            "optional tool_surface={group} should succeed: {snap}"
        );
        assert_eq!(
            snap["effective_settings"]["tool_surface"]["evidence"],
            "unverified"
        );
    }

    // 7. TASK-126: dolgorae_session_start advertises and validates mcp_servers (400 on unknown/reserved, 501 when unattached).
    let tools_list = ext.rpc("tools/list", json!({})).await;
    let start_tool = tools_list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "dolgorae_session_start")
        .expect("dolgorae_session_start listed");
    assert!(
        start_tool["inputSchema"]["properties"]["mcp_servers"].is_object(),
        "dolgorae_session_start schema must advertise mcp_servers"
    );
    let (is_err, unk_mcp) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path().to_str().unwrap(),
                "driver": "mock-drv",
                "mcp_servers": [{ "name": "docs", "command": "/bin/echo", "extra": 1 }]
            }),
        )
        .await;
    assert!(
        is_err && unk_mcp["error"]["code"] == "BAD_REQUEST",
        "unknown mcp_servers field must fail BAD_REQUEST: {unk_mcp}"
    );
    let (is_err, res_mcp) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path().to_str().unwrap(),
                "driver": "mock-drv",
                "mcp_servers": [{ "name": "dolgorae", "command": "/bin/echo" }]
            }),
        )
        .await;
    assert!(
        is_err && res_mcp["error"]["code"] == "BAD_REQUEST",
        "reserved dolgorae name must fail BAD_REQUEST: {res_mcp}"
    );
    let (is_err, unatt_mcp) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path().to_str().unwrap(),
                "driver": "mock-drv",
                "mcp_servers": [{
                    "name": "docs",
                    "command": "/bin/echo",
                    "env": { "TOK": "MCP_SECRET_NEVER_ECHOED_126" }
                }]
            }),
        )
        .await;
    assert!(
        is_err && unatt_mcp["error"]["code"] == "DRIVER_UNSUPPORTED",
        "unverified mcp attach must fail DRIVER_UNSUPPORTED: {unatt_mcp}"
    );
    assert!(
        !serde_json::to_string(&unatt_mcp)
            .unwrap()
            .contains("MCP_SECRET_NEVER_ECHOED_126")
    );

    // 8. TASK-135: dolgorae_session_start advertises and forwards constraints.read_roots.
    let rr_schema =
        &start_tool["inputSchema"]["properties"]["constraints"]["properties"]["read_roots"];
    assert!(
        rr_schema.is_object(),
        "dolgorae_session_start constraints schema must advertise read_roots"
    );
    assert_eq!(
        rr_schema["properties"]["value"]["items"]["pattern"],
        ".*\\S.*"
    );
    let ro_dir = TempDir::new("mcp-t135-ro");
    let missing_ro = ws.path().join("mcp-missing-ro-135");
    let (is_err, missing_rr) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path().to_str().unwrap(),
                "driver": "mock-drv",
                "constraints": {
                    "read_roots": { "value": [missing_ro.to_str().unwrap()], "required": false }
                }
            }),
        )
        .await;
    assert!(
        is_err && missing_rr["error"]["code"] == "BAD_REQUEST",
        "non-existent read_roots must fail BAD_REQUEST: {missing_rr}"
    );
    let (is_err, req_rr) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path().to_str().unwrap(),
                "driver": "mock-drv",
                "constraints": {
                    "read_roots": { "value": [ro_dir.path().to_str().unwrap()], "required": true }
                }
            }),
        )
        .await;
    assert!(
        is_err && req_rr["error"]["code"] == "DRIVER_UNSUPPORTED",
        "required read_roots on unsupported driver must fail DRIVER_UNSUPPORTED: {req_rr}"
    );
    let (is_err, opt_rr) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path().to_str().unwrap(),
                "driver": "mock-drv",
                "constraints": {
                    "read_roots": { "value": [ro_dir.path().to_str().unwrap()], "required": false }
                }
            }),
        )
        .await;
    assert!(!is_err, "optional read_roots should succeed: {opt_rr}");
    assert_eq!(
        opt_rr["effective_settings"]["read_roots"],
        json!({ "value": null, "evidence": "unverified" })
    );
    assert_eq!(
        opt_rr["effective_settings"]["read_scope"],
        json!({ "value": null, "evidence": "unverified" })
    );

    let _ = stop_tx.send(());
    let _ = srv_handle.await;
}

#[tokio::test]
async fn task128_external_host_mcp_turn_list_and_turn_get() {
    use dolgorae_core::{DecisionKind, DecisionOption, InteractionKind, InteractionRequest};

    let home = TempDir::new("mcp-t128-home");
    let ws = TempDir::new("mcp-t128-ws");
    let drv = MockDriver::new();
    let (sock, _engine, stop_tx, srv_handle) = start_daemon(home.path(), drv.clone()).await;

    let mcp = McpServer::new(McpServerConfig {
        mode: McpMode::ExternalHost,
        mailbox_profile: dolgorae_mcp::McpMailboxProfile::Full,
        socket_path: sock,
        actor_token: None,
        self_session_id: None,
    })
    .unwrap();
    let mut ext = McpTestHarness::spawn(mcp);

    let tools_list = ext.rpc("tools/list", json!({})).await;
    let names: Vec<&str> = tools_list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert!(names.contains(&"dolgorae_turn_list"));
    assert!(names.contains(&"dolgorae_turn_get"));

    let (is_err, sess) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path().to_str().unwrap(),
                "driver": "mock-drv",
                "approval_policy": "auto_deny"
            }),
        )
        .await;
    assert!(!is_err, "start failed: {sess}");
    let sid = sess["session_id"].as_str().unwrap().to_owned();
    let ctrl = drv.last_ctrl();

    // Turn 1: denied + no final answer -> completed_after_denial / DENIED_INTERACTION.
    let (is_err, t1) = ext
        .call_tool(
            "dolgorae_turn_submit",
            json!({ "session_id": sid, "text": "MCP_SECRET_PROMPT_1" }),
        )
        .await;
    assert!(!is_err, "submit t1 failed: {t1}");
    let t1_id = t1["turn_id"].as_str().unwrap().to_owned();
    ctrl.emit(NormalizedEvent::InteractionRequested {
        request: InteractionRequest {
            interaction_id: "mcp-int-1".to_owned(),
            turn_id: t1_id.clone(),
            kind: InteractionKind::CommandApproval {
                command: vec!["false".to_owned()],
                cwd: None,
                reason: None,
            },
            original_kind: "command".to_owned(),
            title: "Deny".to_owned(),
            decisions: vec![DecisionOption {
                decision_id: "deny_once".to_owned(),
                label: "Deny".to_owned(),
                kind: DecisionKind::DenyOnce,
            }],
            protected: false,
            response_schema: None,
            max_response_bytes: None,
        },
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionResolved {
        interaction_id: "mcp-int-1".to_owned(),
        turn_id: t1_id.clone(),
        decision_id: Some("deny_once".to_owned()),
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t1_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;

    let mut r1 = Value::Null;
    for _ in 0..100 {
        let (is_err, val) = ext
            .call_tool(
                "dolgorae_turn_get",
                json!({ "session_id": sid, "turn_id": t1_id }),
            )
            .await;
        assert!(!is_err, "turn_get failed: {val}");
        if val["status"] == "completed_after_denial" {
            r1 = val;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(r1["status"], "completed_after_denial");
    assert_eq!(r1["error_code"], "DENIED_INTERACTION");
    assert_eq!(r1["denied_interactions_count"], 1);
    assert!(
        !serde_json::to_string(&r1)
            .unwrap()
            .contains("MCP_SECRET_PROMPT_1")
    );

    // Turn 2: completed with assistant message; turn_list & turn_get must omit assistant body.
    let (is_err, t2) = ext
        .call_tool(
            "dolgorae_turn_submit",
            json!({ "session_id": sid, "text": "MCP_SECRET_PROMPT_2" }),
        )
        .await;
    assert!(!is_err, "submit t2 failed: {t2}");
    let t2_id = t2["turn_id"].as_str().unwrap().to_owned();
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: t2_id.clone(),
        item_id: Some("mcp-msg-2".to_owned()),
        text: "MCP_SECRET_ASSISTANT_BODY_2".to_owned(),
        structured_output: Some(json!({"secret": "MCP_SECRET_STRUCTURED_2"})),
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t2_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;

    for _ in 0..100 {
        let (is_err, val) = ext
            .call_tool(
                "dolgorae_turn_get",
                json!({ "session_id": sid, "turn_id": t2_id }),
            )
            .await;
        assert!(!is_err);
        if val["status"] == "completed" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let (is_err, list_val) = ext
        .call_tool("dolgorae_turn_list", json!({ "session_id": sid }))
        .await;
    assert!(!is_err, "turn_list failed: {list_val}");
    let turns = list_val["turns"].as_array().unwrap();
    assert_eq!(turns.len(), 2);
    assert_eq!(turns[0]["turn_id"], t1_id);
    assert_eq!(turns[1]["turn_id"], t2_id);
    assert_eq!(turns[1]["status"], "completed");
    assert_eq!(turns[1]["denied_interactions_count"], 0);
    let list_str = serde_json::to_string(&list_val).unwrap();
    assert!(!list_str.contains("MCP_SECRET_PROMPT_2"));
    assert!(!list_str.contains("MCP_SECRET_ASSISTANT_BODY_2"));
    assert!(!list_str.contains("MCP_SECRET_STRUCTURED_2"));

    // Missing turn or unknown session returns MCP tool error NOT_FOUND.
    let (is_err, missing) = ext
        .call_tool(
            "dolgorae_turn_get",
            json!({ "session_id": sid, "turn_id": "missing-turn" }),
        )
        .await;
    assert!(is_err && missing["error"]["code"] == "NOT_FOUND");
    let (is_err_s, missing_s) = ext
        .call_tool(
            "dolgorae_turn_list",
            json!({ "session_id": "no-such-session" }),
        )
        .await;
    assert!(is_err_s && missing_s["error"]["code"] == "NOT_FOUND");

    let _ = stop_tx.send(());
    let _ = srv_handle.await;

    // Also verify `completed_after_denial` / `DENIED_INTERACTION` (with `output_schema`
    // configured and no final answer) AND post-denial `OUTPUT_SCHEMA_MISMATCH` via
    // External Host MCP when core enforces `output_schema` (`native_output_schema = false`).
    struct NonNativeSchemaSession {
        prov_id: String,
        rx: Mutex<Option<EventReceiver>>,
        tx: EventSender,
        turn_seq: AtomicU64,
    }
    impl DriverSession for NonNativeSchemaSession {
        fn provider_session_id(&self) -> &str {
            &self.prov_id
        }
        fn take_events(&mut self) -> Option<EventReceiver> {
            self.rx.lock().unwrap().take()
        }
        fn send_turn<'life0, 'async_trait>(
            &'life0 self,
            _input: TurnInput,
        ) -> Pin<Box<dyn Future<Output = Result<TurnAck, DriverError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {
                let n = self.turn_seq.fetch_add(1, Ordering::Relaxed) + 1;
                let tid = format!("nn-turn-{n}");
                let tx = self.tx.clone();
                let tid_c = tid.clone();
                tokio::spawn(async move {
                    let int_id = format!("nn-int-{n}");
                    let _ = tx
                        .send(NormalizedEvent::InteractionRequested {
                            request: InteractionRequest {
                                interaction_id: int_id.clone(),
                                turn_id: tid_c.clone(),
                                kind: InteractionKind::CommandApproval {
                                    command: vec!["false".to_owned()],
                                    cwd: None,
                                    reason: None,
                                },
                                original_kind: "command".to_owned(),
                                title: "Deny".to_owned(),
                                decisions: vec![DecisionOption {
                                    decision_id: "deny_once".to_owned(),
                                    label: "Deny".to_owned(),
                                    kind: DecisionKind::DenyOnce,
                                }],
                                protected: false,
                                response_schema: None,
                                max_response_bytes: None,
                            },
                        })
                        .await;
                    let _ = tx
                        .send(NormalizedEvent::InteractionResolved {
                            interaction_id: int_id,
                            turn_id: tid_c.clone(),
                            decision_id: Some("deny_once".to_owned()),
                        })
                        .await;
                    if n >= 2 {
                        let _ = tx
                            .send(NormalizedEvent::AssistantMessage {
                                turn_id: tid_c.clone(),
                                item_id: Some(format!("nn-msg-{n}")),
                                text: "MCP_SECRET_NOT_JSON_OUTPUT".to_owned(),
                                structured_output: None,
                            })
                            .await;
                    }
                    let _ = tx
                        .send(NormalizedEvent::TurnCompleted {
                            turn_id: tid_c,
                            status: TurnTerminalStatus::Completed,
                            error: None,
                        })
                        .await;
                });
                Ok(TurnAck::new(tid))
            })
        }
        fn interrupt_turn<'life0, 'life1, 'async_trait>(
            &'life0 self,
            _: &'life1 str,
        ) -> Pin<Box<dyn Future<Output = Result<(), DriverError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async { Ok(()) })
        }
        fn answer_interaction<'life0, 'async_trait>(
            &'life0 self,
            _: InteractionAnswer,
        ) -> Pin<Box<dyn Future<Output = Result<(), DriverError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async { Ok(()) })
        }
        fn close<'life0, 'async_trait>(
            &'life0 self,
        ) -> Pin<Box<dyn Future<Output = Result<ExitProof, DriverError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async { Ok(ExitProof::unknown()) })
        }
    }
    struct NonNativeSchemaDriver;
    impl AgentDriver for NonNativeSchemaDriver {
        fn driver_id(&self) -> &'static str {
            "nn-schema-drv"
        }
        fn probe<'life0, 'async_trait>(
            &'life0 self,
        ) -> Pin<
            Box<dyn Future<Output = Result<DriverCapabilities, DriverError>> + Send + 'async_trait>,
        >
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async {
                Ok(DriverCapabilities {
                    driver_id: "nn-schema-drv".to_owned(),
                    cli_version: Some("1.0.0".to_owned()),
                    available: true,
                    unavailable_reason: None,
                    models: Vec::new(),
                    qualified_versions: Vec::new(),
                    features: Default::default(),
                    supports_effort: true,
                    supports_interactive_approval: true,
                    native_output_schema: false,
                    supports_mcp_injection: true,
                    supports_resume: true,
                })
            })
        }
        fn start_session<'life0, 'async_trait>(
            &'life0 self,
            _spec: SessionSpec,
        ) -> Pin<
            Box<
                dyn Future<Output = Result<Box<dyn DriverSession>, DriverError>>
                    + Send
                    + 'async_trait,
            >,
        >
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async {
                let (tx, rx) = event_channel(16);
                Ok(Box::new(NonNativeSchemaSession {
                    prov_id: "nn-prov-1".to_owned(),
                    rx: Mutex::new(Some(rx)),
                    tx,
                    turn_seq: AtomicU64::new(0),
                }) as Box<dyn DriverSession>)
            })
        }
        fn resume_session<'life0, 'async_trait>(
            &'life0 self,
            spec: ResumeSpec,
        ) -> Pin<
            Box<
                dyn Future<Output = Result<Box<dyn DriverSession>, DriverError>>
                    + Send
                    + 'async_trait,
            >,
        >
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {
                let (tx, rx) = event_channel(16);
                Ok(Box::new(NonNativeSchemaSession {
                    prov_id: spec.provider_session_id,
                    rx: Mutex::new(Some(rx)),
                    tx,
                    turn_seq: AtomicU64::new(0),
                }) as Box<dyn DriverSession>)
            })
        }
    }

    let home_nn = TempDir::new("mcp-t128-nn");
    let sock_nn = home_nn.path().join("dolgorae.sock");
    let mut cfg_nn = CoreConfig::new(home_nn.path().to_path_buf());
    cfg_nn.socket_path = Some(sock_nn.clone());
    let eng_nn = Arc::new(
        CoreEngine::new(cfg_nn, vec![Arc::new(NonNativeSchemaDriver)])
            .await
            .unwrap(),
    );
    let lock_nn = DaemonLock::acquire(home_nn.path()).unwrap();
    let srv_nn = BoundUdsServer::bind(lock_nn, eng_nn, ServerConfig::new(sock_nn.clone()))
        .await
        .unwrap();
    let (stop_nn_tx, stop_nn_rx) = oneshot::channel();
    let h_nn = tokio::spawn(async move {
        let _ = srv_nn
            .serve_until(async move {
                let _ = stop_nn_rx.await;
            })
            .await;
    });
    let mcp_nn = McpServer::new(McpServerConfig {
        mode: McpMode::ExternalHost,
        mailbox_profile: dolgorae_mcp::McpMailboxProfile::Full,
        socket_path: sock_nn,
        actor_token: None,
        self_session_id: None,
    })
    .unwrap();
    let mut ext_nn = McpTestHarness::spawn(mcp_nn);
    let (s_err, nn_sess) = ext_nn
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path().to_str().unwrap(),
                "driver": "nn-schema-drv",
                "output_schema": {
                    "type": "object",
                    "required": ["ok"],
                    "properties": { "ok": { "type": "boolean" } }
                }
            }),
        )
        .await;
    assert!(!s_err, "nn start failed: {nn_sess}");
    assert_eq!(
        nn_sess["effective_settings"]["output_schema"],
        json!({
            "value": { "configured": true, "native_enforcement": false },
            "evidence": "dolgorae_enforced"
        })
    );
    let nn_sid = nn_sess["session_id"].as_str().unwrap().to_owned();
    // Turn 1 under output_schema: denied interaction with no output -> completed_after_denial / DENIED_INTERACTION.
    let (t_err_d, nn_td) = ext_nn
        .call_tool(
            "dolgorae_turn_submit",
            json!({ "session_id": nn_sid, "text": "MCP_SECRET_PROMPT_NN_DENY" }),
        )
        .await;
    assert!(!t_err_d, "nn deny turn submit failed: {nn_td}");
    let nn_tid_d = nn_td["turn_id"].as_str().unwrap().to_owned();
    let mut nn_deny_rec = Value::Null;
    for _ in 0..100 {
        let (ge, gv) = ext_nn
            .call_tool(
                "dolgorae_turn_get",
                json!({ "session_id": nn_sid, "turn_id": nn_tid_d }),
            )
            .await;
        assert!(!ge, "nn turn get failed: {gv}");
        if gv["status"] == "completed_after_denial" {
            nn_deny_rec = gv;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(nn_deny_rec["status"], "completed_after_denial");
    assert_eq!(nn_deny_rec["error_code"], "DENIED_INTERACTION");
    assert_eq!(nn_deny_rec["denied_interactions_count"], 1);

    // Turn 2 under output_schema: denied interaction + non-matching assistant answer -> OUTPUT_SCHEMA_MISMATCH.
    let (t_err, nn_t) = ext_nn
        .call_tool(
            "dolgorae_turn_submit",
            json!({ "session_id": nn_sid, "text": "MCP_SECRET_PROMPT_NN" }),
        )
        .await;
    assert!(!t_err, "nn turn submit failed: {nn_t}");
    let nn_tid = nn_t["turn_id"].as_str().unwrap().to_owned();

    let mut nn_rec = Value::Null;
    for _ in 0..100 {
        let (ge, gv) = ext_nn
            .call_tool(
                "dolgorae_turn_get",
                json!({ "session_id": nn_sid, "turn_id": nn_tid }),
            )
            .await;
        assert!(!ge, "nn turn get failed: {gv}");
        if gv["status"] == "failed" {
            nn_rec = gv;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(nn_rec["status"], "failed");
    assert_eq!(nn_rec["error_code"], "OUTPUT_SCHEMA_MISMATCH");
    assert_eq!(nn_rec["denied_interactions_count"], 1);
    let (le, lv) = ext_nn
        .call_tool("dolgorae_turn_list", json!({ "session_id": nn_sid }))
        .await;
    assert!(!le, "nn turn list failed: {lv}");
    let lv_arr = lv["turns"].as_array().unwrap();
    assert_eq!(lv_arr.len(), 2);
    assert_eq!(lv_arr[0]["status"], "completed_after_denial");
    assert_eq!(lv_arr[1]["error_code"], "OUTPUT_SCHEMA_MISMATCH");
    let lv_str = serde_json::to_string(&lv).unwrap();
    assert!(!lv_str.contains("MCP_SECRET_PROMPT_NN"));
    assert!(!lv_str.contains("MCP_SECRET_NOT_JSON_OUTPUT"));

    let _ = stop_nn_tx.send(());
    let _ = h_nn.await;
}

#[tokio::test]
async fn mcp_session_purge_and_exit_proof_external_only() {
    let home = TempDir::new("mcp-t129-home");
    let ws = TempDir::new("mcp-t129-ws");
    let drv = MockDriver::new();
    let (sock, engine, stop_tx, srv_handle) = start_daemon(home.path(), drv.clone()).await;

    let ext_mcp = McpServer::new(McpServerConfig {
        mode: McpMode::ExternalHost,
        mailbox_profile: dolgorae_mcp::McpMailboxProfile::Full,
        socket_path: sock.clone(),
        actor_token: None,
        self_session_id: None,
    })
    .unwrap();
    let mut ext = McpTestHarness::spawn(ext_mcp);

    // External Host tools/list exposes dolgorae_session_purge.
    let list = ext.rpc("tools/list", json!({})).await;
    let ext_names: Vec<&str> = list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(ext_names.contains(&"dolgorae_session_purge"));

    let (is_err, sess) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path().to_str().unwrap(),
                "driver": "mock-drv",
                "allow_delegation": true,
                "context_refs": ["aq:podway:task:t129-mcp"]
            }),
        )
        .await;
    assert!(!is_err, "start failed: {sess}");
    assert!(sess.get("exit_proof").is_none());
    assert!(sess.get("context_refs").is_none());
    let sid = sess["session_id"].as_str().unwrap().to_owned();

    // Scoped actor mode must NOT expose or allow dolgorae_session_purge.
    let token = engine
        .mint_actor_token(&dolgorae_core::CallerContext::ExternalHost, &sid)
        .await
        .unwrap();
    let scoped_mcp = McpServer::new(McpServerConfig {
        mode: McpMode::ScopedActor,
        mailbox_profile: dolgorae_mcp::McpMailboxProfile::Full,
        socket_path: sock.clone(),
        actor_token: Some(token),
        self_session_id: Some(sid.clone()),
    })
    .unwrap();
    let mut scoped = McpTestHarness::spawn(scoped_mcp);
    let scoped_list = scoped.rpc("tools/list", json!({})).await;
    let scoped_names: Vec<&str> = scoped_list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(!scoped_names.contains(&"dolgorae_session_purge"));
    let (scoped_err, _) = scoped
        .call_tool("dolgorae_session_purge", json!({ "session_id": sid }))
        .await;
    assert!(scoped_err);

    // Purging active session returns SNAPSHOT_CONFLICT.
    let (active_err, active_val) = ext
        .call_tool("dolgorae_session_purge", json!({ "session_id": sid }))
        .await;
    assert!(active_err && active_val["error"]["code"] == "SNAPSHOT_CONFLICT");

    // Close returns persisted exit_proof (while omitting context_refs under D11).
    let (close_err, closed) = ext
        .call_tool("dolgorae_session_close", json!({ "session_id": sid }))
        .await;
    assert!(!close_err, "close failed: {closed}");
    assert!(closed.get("exit_proof").is_some());
    assert!(closed.get("context_refs").is_none());

    let (get_err, fetched) = ext
        .call_tool("dolgorae_session_get", json!({ "session_id": sid }))
        .await;
    assert!(!get_err);
    assert_eq!(fetched["exit_proof"], closed["exit_proof"]);
    assert!(fetched.get("context_refs").is_none());

    // Purge returns explicit confirmation payload, and repeat returns NOT_FOUND.
    let (purge_err, purged) = ext
        .call_tool("dolgorae_session_purge", json!({ "session_id": sid }))
        .await;
    assert!(!purge_err, "purge failed: {purged}");
    assert_eq!(purged["session_id"], sid);
    assert_eq!(purged["purged"], json!(true));
    assert!(purged["deleted_events"].as_u64().unwrap() >= 2);

    let (repeat_err, repeat_val) = ext
        .call_tool("dolgorae_session_purge", json!({ "session_id": sid }))
        .await;
    assert!(repeat_err && repeat_val["error"]["code"] == "NOT_FOUND");

    let _ = stop_tx.send(());
    let _ = srv_handle.await;
}

#[tokio::test]
async fn mcp_session_start_inline_instructions_and_rejections() {
    let home = TempDir::new("mcp-t130-home");
    let ws = TempDir::new("mcp-t130-ws");
    fs::create_dir_all(ws.path().join(".dolgorae/roles")).unwrap();
    fs::write(
        ws.path().join(".dolgorae/roles/auditor.md"),
        "---\ndriver: mock-drv\naccess: read_only\n---\nAudit everything.",
    )
    .unwrap();

    let drv = MockDriver::new();
    let (sock, _engine, stop_tx, srv_handle) = start_daemon(home.path(), drv.clone()).await;

    let ext_mcp = McpServer::new(McpServerConfig {
        mode: McpMode::ExternalHost,
        mailbox_profile: dolgorae_mcp::McpMailboxProfile::Full,
        socket_path: sock.clone(),
        actor_token: None,
        self_session_id: None,
    })
    .unwrap();
    let mut ext = McpTestHarness::spawn(ext_mcp);

    // 1. Verify schema advertises inline_instructions with additionalProperties: false.
    let list = ext.rpc("tools/list", json!({})).await;
    let start_tool = list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "dolgorae_session_start")
        .expect("dolgorae_session_start tool");
    let inline_schema = &start_tool["inputSchema"]["properties"]["inline_instructions"];
    assert_eq!(inline_schema["type"], "object");
    assert_eq!(inline_schema["additionalProperties"], json!(false));
    assert_eq!(inline_schema["required"], json!(["name", "text"]));

    // 2. Start inline session via MCP -> returns instruction_name and exact SHA-256 (omits context_refs).
    let text = "Maintain workspace wiki without prompting.";
    let expected_sha = dolgorae_core::parse_inline_instructions("wiki-agent", text).unwrap();
    let (is_err, started) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path().to_str().unwrap(),
                "driver": "mock-drv",
                "inline_instructions": {
                    "name": "wiki-agent",
                    "text": text
                },
                "context_refs": ["aq:podway:task:t130-mcp"]
            }),
        )
        .await;
    assert!(!is_err, "inline start failed: {started}");
    assert!(started["role"].is_null());
    assert_eq!(started["instruction_name"], "wiki-agent");
    assert_eq!(started["instruction_sha256"], expected_sha);
    assert!(started.get("context_refs").is_none());

    let sid = started["session_id"].as_str().unwrap().to_owned();
    let (get_err, fetched) = ext
        .call_tool("dolgorae_session_get", json!({ "session_id": sid }))
        .await;
    assert!(!get_err, "session_get failed: {fetched}");
    assert_eq!(fetched["instruction_name"], "wiki-agent");
    assert_eq!(fetched["instruction_sha256"], expected_sha);
    assert!(fetched.get("context_refs").is_none());

    // 3. Role-file session continues working unchanged.
    let (role_err, role_started) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path().to_str().unwrap(),
                "role": "auditor"
            }),
        )
        .await;
    assert!(!role_err, "role start failed: {role_started}");
    assert_eq!(role_started["role"], "auditor");
    assert_eq!(role_started["instruction_name"], "auditor");
    assert_eq!(
        role_started["instruction_sha256"].as_str().unwrap().len(),
        64
    );

    // 4. Rejections -> BAD_REQUEST.
    let (both_err, both_val) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path().to_str().unwrap(),
                "driver": "mock-drv",
                "role": "auditor",
                "inline_instructions": { "name": "wiki-agent", "text": text }
            }),
        )
        .await;
    assert!(both_err && both_val["error"]["code"] == "BAD_REQUEST");

    let (unknown_err, unknown_val) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path().to_str().unwrap(),
                "driver": "mock-drv",
                "inline_instructions": { "name": "wiki-agent", "text": text, "unexpected": true }
            }),
        )
        .await;
    assert!(unknown_err && unknown_val["error"]["code"] == "BAD_REQUEST");

    let _ = stop_tx.send(());
    let _ = srv_handle.await;
}

#[tokio::test]
async fn task131_mcp_self_only_profile_kind_and_structured_limit_errors() {
    let home = TempDir::new("t131-mcp-home");
    let ws = TempDir::new("t131-mcp-ws");
    let drv = MockDriver::new();

    let lock = DaemonLock::acquire(home.path()).unwrap();
    let sock = home.path().join("run/dolgorae.sock");
    let mut cfg = CoreConfig::new(home.path().to_path_buf());
    cfg.socket_path = Some(sock.clone());
    cfg.mcp_bin_path = Some(PathBuf::from("/usr/local/bin/dolgorae"));
    cfg.max_mailbox_messages_per_session = 2;
    cfg.max_mailbox_message_bytes = 128;
    let engine = Arc::new(CoreEngine::new(cfg, vec![drv]).await.unwrap());
    let server = BoundUdsServer::bind(lock, Arc::clone(&engine), ServerConfig::new(sock.clone()))
        .await
        .unwrap();
    let (stop_tx, stop_rx) = oneshot::channel();
    let srv_handle = tokio::spawn(async move {
        let _ = server
            .serve_until(async move {
                let _ = stop_rx.await;
            })
            .await;
    });

    let ext_mcp = McpServer::new(McpServerConfig {
        mode: McpMode::ExternalHost,
        mailbox_profile: dolgorae_mcp::McpMailboxProfile::Full,
        socket_path: sock.clone(),
        actor_token: None,
        self_session_id: None,
    })
    .unwrap();
    let mut ext = McpTestHarness::spawn(ext_mcp);

    // 1. Start session with mailbox_tools: "self_only" via External Host MCP.
    let (is_err, started) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path().to_str().unwrap(),
                "driver": "mock-drv",
                "mailbox_tools": "self_only"
            }),
        )
        .await;
    assert!(!is_err, "self_only start failed: {started}");
    let sid = started["session_id"].as_str().unwrap().to_owned();
    assert_eq!(started["mailbox_tools"], "self_only");
    assert_eq!(
        started["effective_settings"]["mailbox_output_available"],
        json!({ "value": true, "evidence": "dolgorae_enforced" })
    );

    // 2. Host sends note with kind: "instruction" via dolgorae_mailbox_send.
    let (send_err, m1) = ext
        .call_tool(
            "dolgorae_mailbox_send",
            json!({
                "session_id": sid,
                "kind": "instruction",
                "subject": "setup",
                "body": "host instruction"
            }),
        )
        .await;
    assert!(!send_err, "host send failed: {m1}");
    assert_eq!(m1["kind"], "instruction");
    assert_eq!(m1["sender_kind"], "host");

    // 3. Spawn Scoped Actor MCP in SelfOnly profile.
    let self_tok = engine
        .mint_actor_token(&CallerContext::ExternalHost, &sid)
        .await
        .unwrap();
    let self_mcp = McpServer::new(McpServerConfig {
        mode: McpMode::ScopedActor,
        mailbox_profile: dolgorae_mcp::McpMailboxProfile::SelfOnly,
        socket_path: sock.clone(),
        actor_token: Some(self_tok),
        self_session_id: Some(sid.clone()),
    })
    .unwrap();
    let mut scoped = McpTestHarness::spawn(self_mcp);

    // tools/list exposes ONLY actor_mailbox_send and actor_mailbox_read.
    let list = scoped.rpc("tools/list", json!({})).await;
    let names: Vec<&str> = list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, vec!["actor_mailbox_send", "actor_mailbox_read"]);

    // Non-mailbox scoped tool -> FORBIDDEN_SCOPE.
    let (del_err, del_val) = scoped
        .call_tool("actor_delegate", json!({ "prompt": "blocked" }))
        .await;
    assert!(del_err && del_val["error"]["code"] == "FORBIDDEN_SCOPE");

    // Sending to another target_session_id -> FORBIDDEN_SCOPE.
    let (other_err, other_val) = scoped
        .call_tool(
            "actor_mailbox_send",
            json!({ "target_session_id": "sess-other", "body": "no" }),
        )
        .await;
    assert!(other_err && other_val["error"]["code"] == "FORBIDDEN_SCOPE");

    // Sending to self (omitting target_session_id) with kind: "note" -> succeeds as sender_kind: "self".
    let (self_send_err, m2) = scoped
        .call_tool(
            "actor_mailbox_send",
            json!({ "kind": "note", "body": "self finding" }),
        )
        .await;
    assert!(!self_send_err, "self send failed: {m2}");
    assert_eq!(m2["kind"], "note");
    assert_eq!(m2["sender_kind"], "self");

    // Reading own mailbox returns both messages with kind and sender_kind.
    let (read_err, page) = scoped.call_tool("actor_mailbox_read", json!({})).await;
    assert!(!read_err, "self read failed: {page}");
    assert_eq!(page["messages"].as_array().unwrap().len(), 2);

    // 4. Structured MCP tool errors on both limits (PAYLOAD_TOO_LARGE + details.limit_kind).
    let (byte_err, byte_val) = scoped
        .call_tool(
            "actor_mailbox_send",
            json!({ "kind": "note", "body": "b".repeat(200) }),
        )
        .await;
    assert!(byte_err);
    assert_eq!(byte_val["error"]["code"], "PAYLOAD_TOO_LARGE");
    assert_eq!(
        byte_val["error"]["details"]["limit_kind"],
        "mailbox_message_bytes"
    );

    let (self_send_2_err, _) = scoped
        .call_tool(
            "actor_mailbox_send",
            json!({ "kind": "note", "body": "second self finding" }),
        )
        .await;
    assert!(!self_send_2_err);

    let (cnt_err, cnt_val) = scoped
        .call_tool(
            "actor_mailbox_send",
            json!({ "kind": "note", "body": "third self message fails" }),
        )
        .await;
    assert!(cnt_err);
    assert_eq!(cnt_val["error"]["code"], "PAYLOAD_TOO_LARGE");
    assert_eq!(
        cnt_val["error"]["details"]["limit_kind"],
        "mailbox_message_count"
    );

    // Host control channel stays open despite actor count saturation.
    let (host2_err, host2_val) = ext
        .call_tool(
            "dolgorae_mailbox_send",
            json!({
                "session_id": sid,
                "kind": "alert",
                "subject": "still-open",
                "body": "host control 2/2"
            }),
        )
        .await;
    assert!(!host2_err, "host control 2/2 should succeed: {host2_val}");

    let _ = stop_tx.send(());
    let _ = srv_handle.await;

    // 5. Large actor_mailbox_read page (> 256 KiB) in self_only profile paginates inline
    // without calling POST /v2/artifacts (which would return 403 FORBIDDEN_SCOPE).
    let home_big = TempDir::new("mcp-t131-big-page");
    let mut cfg_big = CoreConfig::new(home_big.path().to_path_buf());
    let sock_big = home_big.path().join("dolgorae.sock");
    cfg_big.socket_path = Some(sock_big.clone());
    cfg_big.mcp_bin_path = Some(PathBuf::from("/usr/local/bin/dolgorae"));
    cfg_big.max_mailbox_messages_per_session = 64;
    cfg_big.max_mailbox_message_bytes = 512 * 1024;
    let engine_big = Arc::new(
        CoreEngine::new(cfg_big, vec![MockDriver::new()])
            .await
            .unwrap(),
    );
    let lock_big = dolgorae_api::DaemonLock::acquire(home_big.path()).unwrap();
    let bound_big = BoundUdsServer::bind(
        lock_big,
        Arc::clone(&engine_big),
        ServerConfig::new(sock_big.clone()),
    )
    .await
    .unwrap();
    let (stop_big_tx, stop_big_rx) = oneshot::channel();
    let h_big = tokio::spawn(async move {
        let _ = bound_big
            .serve_until(async move {
                let _ = stop_big_rx.await;
            })
            .await;
    });
    let snap_big = engine_big
        .create_session(
            &CallerContext::ExternalHost,
            dolgorae_core::CreateSessionRequest {
                workspace: ws.path().to_path_buf(),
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
                mailbox_tools: Some(dolgorae_core::MailboxToolProfile::SelfOnly),
                policy: None,
                context_refs: Vec::new(),
                constraints: Default::default(),
                mcp_servers: Vec::new(),
                require_mcp_attach_verification: true,
            },
        )
        .await
        .expect("start big page self_only");
    for i in 0..8 {
        engine_big
            .post_mailbox_message(
                &CallerContext::ExternalHost,
                &snap_big.session_id,
                dolgorae_core::PostMailboxRequest {
                    from_session_id: None,
                    kind: dolgorae_core::MailboxMessageKind::Note,
                    subject: Some(format!("p-{i}")),
                    body: "k".repeat(48 * 1024),
                    artifact_ids: Vec::new(),
                },
            )
            .await
            .expect("post 48k note");
    }
    let tok_big = engine_big
        .mint_actor_token(&CallerContext::ExternalHost, &snap_big.session_id)
        .await
        .expect("mint tok big");
    let mcp_big = McpServer::new(McpServerConfig {
        mode: McpMode::ScopedActor,
        mailbox_profile: dolgorae_mcp::McpMailboxProfile::SelfOnly,
        socket_path: sock_big,
        actor_token: Some(tok_big),
        self_session_id: Some(snap_big.session_id.clone()),
    })
    .expect("mcp big");
    let mut scoped_big = McpTestHarness::spawn(mcp_big);
    let mut collected_ids = Vec::new();
    let mut next_after: Option<String> = None;
    loop {
        let args = match next_after.as_deref() {
            Some(tok) => json!({ "after": tok, "limit": 20 }),
            None => json!({ "limit": 20 }),
        };
        let (big_err, big_page) = scoped_big.call_tool("actor_mailbox_read", args).await;
        assert!(
            !big_err,
            "self_only big read must paginate inline: {big_page}"
        );
        assert!(serde_json::to_string(&big_page).unwrap().len() <= dolgorae_core::MAX_INLINE_BYTES);
        let msgs = big_page["messages"].as_array().unwrap();
        assert!(!msgs.is_empty());
        for m in msgs {
            collected_ids.push(m["message_id"].as_str().unwrap().to_owned());
        }
        match big_page.get("next_page_token").and_then(Value::as_str) {
            Some(tok) => {
                assert!(tok.starts_with("tok:"), "expected tok:<cursor>, got {tok}");
                next_after = Some(tok.to_owned());
            }
            None => break,
        }
    }
    assert_eq!(collected_ids.len(), 8);
    let unique_ids: std::collections::BTreeSet<_> = collected_ids.iter().collect();
    assert_eq!(unique_ids.len(), 8);

    // Single message whose JSON-escaped body inflates past 256 KiB also preserves
    // message_id/cursor on actor_mailbox_send and advances cleanly on actor_mailbox_read.
    let escaped_body = "\n".repeat(200 * 1024);
    let (esc_send_err, esc_send_val) = scoped_big
        .call_tool(
            "actor_mailbox_send",
            json!({ "kind": "note", "body": escaped_body }),
        )
        .await;
    assert!(
        !esc_send_err,
        "self_only escaped send failed: {esc_send_val}"
    );
    assert!(esc_send_val["message_id"].as_str().is_some());
    assert_eq!(esc_send_val["inline_body"], Value::Null);
    assert_eq!(esc_send_val["inline_body_omitted"], true);

    let mut seen_esc = false;
    let mut cursor_after: Option<String> = None;
    let mut guard = 0;
    loop {
        guard += 1;
        assert!(guard <= 20, "pagination loop exceeded expected bounds");
        let a = match cursor_after.as_deref() {
            Some(tok) => json!({ "after": tok, "limit": 20 }),
            None => json!({ "limit": 20 }),
        };
        let (re, rp) = scoped_big.call_tool("actor_mailbox_read", a).await;
        assert!(
            !re,
            "paginated read with oversized single entry failed: {rp}"
        );
        for m in rp["messages"].as_array().unwrap() {
            if m["message_id"] == esc_send_val["message_id"] {
                seen_esc = true;
                assert_eq!(m["inline_body_omitted"], true);
            }
        }
        match rp.get("next_page_token").and_then(Value::as_str) {
            Some(tok) => cursor_after = Some(tok.to_owned()),
            None => break,
        }
    }
    assert!(
        seen_esc,
        "single >256KiB escaped entry must still appear cleanly"
    );

    // Spilled (> 256 KiB) mailbox message read via self_only returns `inline_body: null`
    // and `artifact` metadata WITHOUT `inline_body_omitted`, and cannot read artifact bytes.
    let spilled_msg = engine_big
        .post_mailbox_message(
            &CallerContext::ExternalHost,
            &snap_big.session_id,
            dolgorae_core::PostMailboxRequest {
                from_session_id: None,
                kind: dolgorae_core::MailboxMessageKind::Note,
                subject: Some("spilled-note".to_owned()),
                body: "S".repeat(260 * 1024),
                artifact_ids: Vec::new(),
            },
        )
        .await
        .expect("post spilled host note");
    assert!(spilled_msg.artifact.is_some());
    let (sp_err, sp_read) = scoped_big
        .call_tool(
            "actor_mailbox_read",
            json!({ "after": esc_send_val["cursor"].as_str().unwrap(), "limit": 10 }),
        )
        .await;
    assert!(!sp_err, "self_only spilled read failed: {sp_read}");
    let sp_msgs = sp_read["messages"].as_array().unwrap();
    let sp_entry = sp_msgs
        .iter()
        .find(|m| m["message_id"] == spilled_msg.message_id)
        .expect("spilled message in actor_mailbox_read");
    assert_eq!(sp_entry["inline_body"], Value::Null);
    assert!(sp_entry["artifact"]["artifact_id"].as_str().is_some());
    assert!(
        sp_entry.get("inline_body_omitted").is_none(),
        "spilled artifact entries must not set inline_body_omitted: {sp_entry}"
    );
    let (art_err, art_val) = scoped_big
        .call_tool(
            "actor_artifact_read",
            json!({ "artifact_id": sp_entry["artifact"]["artifact_id"].as_str().unwrap() }),
        )
        .await;
    assert!(art_err && art_val["error"]["code"] == "FORBIDDEN_SCOPE");

    let _ = stop_big_tx.send(());
    let _ = h_big.await;
}

#[tokio::test]
async fn task131_mcp_profiles_delegation_and_kind_framing() {
    let home = TempDir::new("t131-mcp-all-home");
    let ws = TempDir::new("t131-mcp-all-ws");
    let drv = MockDriver::new();

    let lock = DaemonLock::acquire(home.path()).unwrap();
    let sock = home.path().join("run/dolgorae.sock");
    let mut cfg = CoreConfig::new(home.path().to_path_buf());
    cfg.socket_path = Some(sock.clone());
    cfg.mcp_bin_path = Some(PathBuf::from("/usr/local/bin/dolgorae"));
    let engine = Arc::new(CoreEngine::new(cfg, vec![drv.clone()]).await.unwrap());
    let server = BoundUdsServer::bind(lock, Arc::clone(&engine), ServerConfig::new(sock.clone()))
        .await
        .unwrap();
    let (stop_tx, stop_rx) = oneshot::channel();
    let srv_handle = tokio::spawn(async move {
        let _ = server
            .serve_until(async move {
                let _ = stop_rx.await;
            })
            .await;
    });

    let ext_mcp = McpServer::new(McpServerConfig {
        mode: McpMode::ExternalHost,
        mailbox_profile: dolgorae_mcp::McpMailboxProfile::Full,
        socket_path: sock.clone(),
        actor_token: None,
        self_session_id: None,
    })
    .unwrap();
    let mut ext = McpTestHarness::spawn(ext_mcp);

    // 1. None profile default + rejected full on non-delegating root + opt-in self_only root.
    let (none_err, none_sess) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({ "workspace": ws.path().to_str().unwrap(), "driver": "mock-drv" }),
        )
        .await;
    assert!(!none_err);
    assert_eq!(none_sess["mailbox_tools"], "none");
    assert_eq!(
        none_sess["effective_settings"]["mailbox_output_available"],
        json!({ "value": false, "evidence": "dolgorae_enforced" })
    );

    let (full_bad_err, full_bad_val) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path().to_str().unwrap(),
                "driver": "mock-drv",
                "mailbox_tools": "full"
            }),
        )
        .await;
    assert!(full_bad_err && full_bad_val["error"]["code"] == "BAD_REQUEST");

    let (so_err, so_sess) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path().to_str().unwrap(),
                "driver": "mock-drv",
                "mailbox_tools": "self_only"
            }),
        )
        .await;
    assert!(!so_err, "self_only start failed: {so_sess}");
    assert_eq!(so_sess["mailbox_tools"], "self_only");

    // 2. Delegating root & child -> mailbox_tools="full", rejecting none/self_only, and Core injects MCP args.
    let (del_bad_err, del_bad_val) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path().to_str().unwrap(),
                "driver": "mock-drv",
                "allow_delegation": true,
                "mailbox_tools": "self_only"
            }),
        )
        .await;
    assert!(del_bad_err && del_bad_val["error"]["code"] == "BAD_REQUEST");

    let (root_err, root_sess) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path().to_str().unwrap(),
                "driver": "mock-drv",
                "allow_delegation": true
            }),
        )
        .await;
    assert!(!root_err);
    assert_eq!(root_sess["mailbox_tools"], "full");
    let root_sid = root_sess["session_id"].as_str().unwrap().to_owned();

    for rejected in ["none", "self_only"] {
        let (c_bad_err, c_bad_val) = ext
            .call_tool(
                "dolgorae_session_start",
                json!({
                    "workspace": ws.path().to_str().unwrap(),
                    "driver": "mock-drv",
                    "parent_session_id": root_sid,
                    "mailbox_tools": rejected
                }),
            )
            .await;
        assert!(c_bad_err && c_bad_val["error"]["code"] == "BAD_REQUEST");
    }

    let (c_err, child_sess) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path().to_str().unwrap(),
                "driver": "mock-drv",
                "parent_session_id": root_sid
            }),
        )
        .await;
    assert!(!c_err, "child start failed: {child_sess}");
    assert_eq!(child_sess["mailbox_tools"], "full");
    let child_sid = child_sess["session_id"].as_str().unwrap().to_owned();
    let child_ctrl = drv.last_ctrl();

    // Verify Core actually injected the expected internal MCP args on MockDriver SessionSpecs:
    // [0]=none root, [1]=self_only root, [2]=delegating root, [3]=delegated child.
    let specs = drv.started_specs();
    assert_eq!(specs.len(), 4);
    assert!(specs[0].mcp_servers.is_empty());
    assert_eq!(specs[1].mcp_servers.len(), 1);
    assert_eq!(specs[1].mcp_servers[0].name, "dolgorae");
    assert!(
        specs[1].mcp_servers[0]
            .args
            .windows(2)
            .any(|w| w == ["mcp", "--scoped"])
            && specs[1].mcp_servers[0]
                .args
                .windows(2)
                .any(|w| w == ["--mailbox-profile", "self-only"]),
        "expected self-only MCP args on SessionSpec, got {:?}",
        specs[1].mcp_servers[0].args
    );
    for idx in [2usize, 3usize] {
        assert_eq!(specs[idx].mcp_servers.len(), 1);
        assert_eq!(specs[idx].mcp_servers[0].name, "dolgorae");
        assert!(
            specs[idx].mcp_servers[0]
                .args
                .windows(2)
                .any(|w| w == ["mcp", "--scoped"])
                && !specs[idx].mcp_servers[0]
                    .args
                    .iter()
                    .any(|a| a == "self-only"),
            "expected full scoped MCP args on SessionSpec {idx}, got {:?}",
            specs[idx].mcp_servers[0].args
        );
    }

    // Scoped MCP in Full profile preserves all 7 tools.
    let child_tok = engine
        .mint_actor_token(&CallerContext::ExternalHost, &child_sid)
        .await
        .unwrap();
    let full_scoped = McpServer::new(McpServerConfig {
        mode: McpMode::ScopedActor,
        mailbox_profile: dolgorae_mcp::McpMailboxProfile::Full,
        socket_path: sock.clone(),
        actor_token: Some(child_tok),
        self_session_id: Some(child_sid.clone()),
    })
    .unwrap();
    let mut scoped_full = McpTestHarness::spawn(full_scoped);
    let full_tools = scoped_full.rpc("tools/list", json!({})).await;
    assert_eq!(full_tools["result"]["tools"].as_array().unwrap().len(), 7);

    // 3. Send multiple kinds via External Host MCP + self via Scoped MCP, submit Turn 1, verify framing & record.
    let (h_err, h_note) = ext
        .call_tool(
            "dolgorae_mailbox_send",
            json!({ "session_id": child_sid, "kind": "alert", "subject": "urgency", "body": "host-alert-body" }),
        )
        .await;
    assert!(!h_err, "host mailbox send failed: {h_note}");
    let (s_err, s_res) = scoped_full
        .call_tool(
            "actor_mailbox_send",
            json!({ "target_session_id": child_sid, "kind": "result", "body": "self-result-body" }),
        )
        .await;
    assert!(!s_err, "self mailbox send failed: {s_res}");
    assert_eq!(s_res["sender_kind"], "self");
    let (t1_err, t1_val) = ext
        .call_tool(
            "dolgorae_turn_submit",
            json!({ "session_id": child_sid, "text": "MCP_T1" }),
        )
        .await;
    assert!(!t1_err, "t1 failed: {t1_val}");
    let t1_id = t1_val["turn_id"].as_str().unwrap().to_owned();
    child_ctrl
        .emit(NormalizedEvent::TurnCompleted {
            turn_id: t1_id.clone(),
            status: TurnTerminalStatus::Completed,
            error: None,
        })
        .await;
    let mut t1_completed = false;
    for _ in 0..100 {
        let (ge, gv) = ext
            .call_tool(
                "dolgorae_turn_get",
                json!({ "session_id": child_sid, "turn_id": t1_id }),
            )
            .await;
        if !ge && gv["status"] == "completed" {
            t1_completed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        t1_completed,
        "MCP turn 1 must complete before polling timeout"
    );

    let (t2_err, t2_val) = ext
        .call_tool(
            "dolgorae_turn_submit",
            json!({ "session_id": child_sid, "text": "MCP_T2" }),
        )
        .await;
    assert!(!t2_err, "t2 failed: {t2_val}");

    {
        let prompts = child_ctrl.prompts.lock().unwrap();
        assert_eq!(prompts.len(), 2);
        assert!(prompts[0].contains("[kind: alert | sender: host |"));
        assert!(prompts[0].contains("[kind: result | sender: self |"));
        assert!(prompts[0].ends_with("MCP_T1"));
        assert_eq!(prompts[1], "MCP_T2");
    }

    let (tl_err, tl_val) = ext
        .call_tool("dolgorae_turn_list", json!({ "session_id": child_sid }))
        .await;
    assert!(!tl_err);
    assert_eq!(
        tl_val["turns"][0]["delivered_mailbox_message_ids"],
        json!([h_note["message_id"], s_res["message_id"]])
    );
    assert_eq!(
        tl_val["turns"][1]["delivered_mailbox_message_ids"],
        json!([])
    );

    let _ = stop_tx.send(());
    let _ = srv_handle.await;
}

#[tokio::test]
async fn task120_mcp_session_tools_expose_activity_status_and_preserve_d11() {
    let home = TempDir::new("t120-mcp-home");
    let ws = TempDir::new("t120-mcp-ws");
    let drv = MockDriver::new();

    let lock = DaemonLock::acquire(home.path()).unwrap();
    let sock = home.path().join("run/dolgorae.sock");
    let mut cfg = CoreConfig::new(home.path().to_path_buf());
    cfg.socket_path = Some(sock.clone());
    cfg.mcp_bin_path = Some(PathBuf::from("/usr/local/bin/dolgorae"));
    let engine = Arc::new(CoreEngine::new(cfg, vec![drv.clone()]).await.unwrap());
    let server = BoundUdsServer::bind(lock, Arc::clone(&engine), ServerConfig::new(sock.clone()))
        .await
        .unwrap();
    let (stop_tx, stop_rx) = oneshot::channel();
    let srv_handle = tokio::spawn(async move {
        let _ = server
            .serve_until(async move {
                let _ = stop_rx.await;
            })
            .await;
    });

    let mut ext = McpTestHarness::spawn(
        McpServer::new(McpServerConfig {
            mode: McpMode::ExternalHost,
            mailbox_profile: dolgorae_mcp::McpMailboxProfile::Full,
            socket_path: sock.clone(),
            actor_token: None,
            self_session_id: None,
        })
        .unwrap(),
    );

    // External Host `dolgorae_session_start`: returns `activity_status` (`idle`), omits `context_refs` (D11)
    let (se, sv) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path(),
                "driver": "mock-drv",
                "allow_delegation": true,
                "context_refs": ["aq:podway:session:t120"]
            }),
        )
        .await;
    assert!(!se, "start failed: {sv}");
    let root_sid = sv["session_id"].as_str().unwrap().to_owned();
    assert_eq!(sv["status"], "active");
    assert_eq!(sv["activity_status"]["state"], "idle");
    assert!(sv.get("context_refs").is_none());

    // Submit turn -> `dolgorae_session_get` reports `working`, then completion reports `done`
    let (te, tv) = ext
        .call_tool(
            "dolgorae_turn_submit",
            json!({ "session_id": root_sid, "text": "ping" }),
        )
        .await;
    assert!(!te, "turn submit failed: {tv}");
    let tid = tv["turn_id"].as_str().unwrap().to_owned();

    let (ge1, gv1) = ext
        .call_tool("dolgorae_session_get", json!({ "session_id": root_sid }))
        .await;
    assert!(!ge1);
    assert_eq!(gv1["activity_status"]["state"], "working");
    assert!(gv1.get("context_refs").is_none());

    drv.last_ctrl()
        .emit(NormalizedEvent::TurnCompleted {
            turn_id: tid,
            status: TurnTerminalStatus::Completed,
            error: None,
        })
        .await;

    let (we, wv) = ext
        .call_tool(
            "dolgorae_session_wait",
            json!({ "session_ids": [root_sid], "mode": "all", "timeout_ms": 3000 }),
        )
        .await;
    assert!(!we, "wait failed: {wv}");
    assert_eq!(wv["sessions"][0]["activity_status"]["state"], "done");
    assert!(wv["sessions"][0].get("context_refs").is_none());

    // Scoped Actor `actor_delegate` & `actor_child_status` expose `activity_status` and omit `context_refs`
    let root_token = drv.started_specs()[0].mcp_servers[0]
        .env
        .get("DOLGORAE_ACTOR_TOKEN")
        .cloned()
        .expect("root actor token");
    let mut scoped = McpTestHarness::spawn(
        McpServer::new(McpServerConfig {
            mode: McpMode::ScopedActor,
            mailbox_profile: dolgorae_mcp::McpMailboxProfile::Full,
            socket_path: sock,
            actor_token: Some(Zeroizing::new(root_token)),
            self_session_id: Some(root_sid.clone()),
        })
        .unwrap(),
    );
    let (de, dv) = scoped
        .call_tool(
            "actor_delegate",
            json!({ "driver": "mock-drv", "prompt": "child task" }),
        )
        .await;
    assert!(!de, "delegate failed: {dv}");
    let child_sid = dv["session"]["session_id"].as_str().unwrap().to_owned();
    assert_eq!(dv["session"]["activity_status"]["state"], "idle");
    assert!(dv["session"].get("context_refs").is_none());

    let (ce, cv) = scoped
        .call_tool(
            "actor_child_status",
            json!({ "child_session_id": child_sid }),
        )
        .await;
    assert!(!ce, "child_status failed: {cv}");
    assert_eq!(cv["session"]["activity_status"]["state"], "working");
    assert!(cv["session"].get("context_refs").is_none());

    // External Host `dolgorae_session_close` retains `done` on root
    let (cle, clv) = ext
        .call_tool("dolgorae_session_close", json!({ "session_id": root_sid }))
        .await;
    assert!(!cle);
    assert_eq!(clv["status"], "closed");
    assert_eq!(clv["activity_status"]["state"], "done");

    let _ = stop_tx.send(());
    let _ = srv_handle.await;
}

#[tokio::test]
async fn task153_mcp_require_mcp_attach_verification_strict_bool_and_forwarding() {
    use dolgorae_core::DriverFeatures;

    struct UnverifiedMcpDriver {
        seq: AtomicU64,
        started: Mutex<Vec<SessionSpec>>,
    }

    impl AgentDriver for UnverifiedMcpDriver {
        fn driver_id(&self) -> &'static str {
            "unverified-drv"
        }

        fn supports_caller_mcp_attach_verification(&self) -> bool {
            false
        }

        fn probe<'life0, 'async_trait>(
            &'life0 self,
        ) -> Pin<
            Box<dyn Future<Output = Result<DriverCapabilities, DriverError>> + Send + 'async_trait>,
        >
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async {
                Ok(DriverCapabilities::from_features(
                    "unverified-drv",
                    Some("1.0.0".to_owned()),
                    true,
                    None,
                    &["1.0.0"],
                    DriverFeatures {
                        mcp_injection: Some(true),
                        caller_mcp_attach_verification: Some(false),
                        ..DriverFeatures::default()
                    },
                ))
            })
        }

        fn start_session<'life0, 'async_trait>(
            &'life0 self,
            spec: SessionSpec,
        ) -> Pin<
            Box<
                dyn Future<Output = Result<Box<dyn DriverSession>, DriverError>>
                    + Send
                    + 'async_trait,
            >,
        >
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            self.started.lock().unwrap().push(spec);
            let n = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
            Box::pin(async move {
                let (tx, rx) = event_channel(16);
                let ctrl = Arc::new(MockCtrl {
                    tx,
                    answers: Mutex::new(Vec::new()),
                    prompts: Mutex::new(Vec::new()),
                });
                Ok(Box::new(MockSession {
                    prov_id: format!("prov-unv-{n}"),
                    rx: Mutex::new(Some(rx)),
                    ctrl,
                    turn_seq: AtomicU64::new(0),
                }) as Box<dyn DriverSession>)
            })
        }

        fn resume_session<'life0, 'async_trait>(
            &'life0 self,
            _spec: ResumeSpec,
        ) -> Pin<
            Box<
                dyn Future<Output = Result<Box<dyn DriverSession>, DriverError>>
                    + Send
                    + 'async_trait,
            >,
        >
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async { Err(DriverError::Unsupported("not needed".into())) })
        }
    }

    let home = TempDir::new("mcp-t153-home");
    let ws = TempDir::new("mcp-t153-ws");
    let drv = Arc::new(UnverifiedMcpDriver {
        seq: AtomicU64::new(0),
        started: Mutex::new(Vec::new()),
    });
    let lock = DaemonLock::acquire(home.path()).expect("acquire lock");
    let sock = home.path().join("run").join("mcp-t153.sock");
    let mut cfg = CoreConfig::new(home.path().to_path_buf());
    cfg.socket_path = Some(sock.clone());
    let engine = Arc::new(
        CoreEngine::new(cfg, vec![Arc::clone(&drv) as Arc<dyn AgentDriver>])
            .await
            .expect("engine"),
    );
    let server = BoundUdsServer::bind(lock, Arc::clone(&engine), ServerConfig::new(sock.clone()))
        .await
        .expect("bind");
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let srv_handle = tokio::spawn(async move {
        let _ = server
            .serve_until(async move {
                let _ = stop_rx.await;
            })
            .await;
    });

    let mut ext = McpTestHarness::spawn(
        McpServer::new(McpServerConfig {
            mode: McpMode::ExternalHost,
            mailbox_profile: dolgorae_mcp::McpMailboxProfile::Full,
            socket_path: sock,
            actor_token: None,
            self_session_id: None,
        })
        .unwrap(),
    );
    ext.rpc(
        "initialize",
        json!({ "protocolVersion": "2024-11-05", "capabilities": {}, "clientInfo": { "name": "t153", "version": "1" } }),
    )
    .await;

    // 1. tools/list advertises require_mcp_attach_verification schema with default: true.
    let tools_list = ext.rpc("tools/list", json!({})).await;
    let start_tool = tools_list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "dolgorae_session_start")
        .expect("dolgorae_session_start");
    assert_eq!(
        start_tool["inputSchema"]["properties"]["require_mcp_attach_verification"],
        json!({ "type": "boolean", "default": true })
    );

    // 2. Explicit JSON null and non-boolean values fail with BAD_REQUEST (400).
    for bad_val in [json!(null), json!("false"), json!(1), json!([])] {
        let (is_err, resp) = ext
            .call_tool(
                "dolgorae_session_start",
                json!({
                    "workspace": ws.path().to_str().unwrap(),
                    "driver": "unverified-drv",
                    "mcp_servers": [{ "name": "docs", "command": "/bin/echo" }],
                    "require_mcp_attach_verification": bad_val
                }),
            )
            .await;
        assert!(
            is_err && resp["error"]["code"] == "BAD_REQUEST",
            "bad_val={bad_val} must fail BAD_REQUEST: {resp}"
        );
    }

    // 3. Omitted and explicit true fail with DRIVER_UNSUPPORTED (501) pre-spawn.
    for args in [
        json!({
            "workspace": ws.path().to_str().unwrap(),
            "driver": "unverified-drv",
            "mcp_servers": [{ "name": "docs", "command": "/bin/echo" }]
        }),
        json!({
            "workspace": ws.path().to_str().unwrap(),
            "driver": "unverified-drv",
            "mcp_servers": [{ "name": "docs", "command": "/bin/echo" }],
            "require_mcp_attach_verification": true
        }),
    ] {
        let (is_err, resp) = ext.call_tool("dolgorae_session_start", args).await;
        assert!(
            is_err && resp["error"]["code"] == "DRIVER_UNSUPPORTED",
            "default/true must fail DRIVER_UNSUPPORTED: {resp}"
        );
    }
    assert!(drv.started.lock().unwrap().is_empty());

    // 4. Explicit false forwards on unverified-drv, injects AQUARIUM_CONTEXT, reports
    //    evidence="unverified", hides env secrets, and omits context_refs (D11).
    let secret = "MCP_T153_SECRET_CANARY_42";
    let (is_err, snap) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path().to_str().unwrap(),
                "driver": "unverified-drv",
                "context_refs": ["aq:doksuri:task:t153"],
                "mcp_servers": [{
                    "name": "docs",
                    "command": "/bin/echo",
                    "env": { "TOK": secret }
                }],
                "require_mcp_attach_verification": false
            }),
        )
        .await;
    assert!(!is_err, "opt-in MCP forwarding failed: {snap}");
    assert_eq!(
        snap["effective_settings"]["mcp_servers"],
        json!({
            "value": [{
                "name": "docs",
                "attached": true,
                "tool_count": 0,
                "runs_outside_provider_sandbox": true
            }],
            "evidence": "unverified"
        })
    );
    assert!(snap.get("context_refs").is_none());
    assert!(!serde_json::to_string(&snap).unwrap().contains(secret));
    let specs = drv.started.lock().unwrap().clone();
    assert_eq!(specs.len(), 1);
    let injected = specs[0]
        .mcp_servers
        .iter()
        .find(|s| s.name == "docs")
        .expect("docs forwarded");
    assert_eq!(injected.env.get("TOK").map(String::as_str), Some(secret));
    assert!(
        injected
            .env
            .get("AQUARIUM_CONTEXT")
            .is_some_and(|v| v.contains("aq:doksuri:task:t153"))
    );

    let _ = stop_tx.send(());
    let _ = srv_handle.await;
}

#[tokio::test]
async fn mcp_interaction_answer_relaxed_expected_session_revision_occ_and_validation() {
    let home = TempDir::new("mcp-occ-home");
    let ws = TempDir::new("mcp-occ-ws");
    let drv = MockDriver::new();
    let (sock, _engine, stop_tx, srv_handle) = start_daemon(home.path(), drv.clone()).await;

    let mut ext = McpTestHarness::spawn(
        McpServer::new(McpServerConfig {
            mode: McpMode::ExternalHost,
            mailbox_profile: dolgorae_mcp::McpMailboxProfile::Full,
            socket_path: sock.clone(),
            actor_token: None,
            self_session_id: None,
        })
        .unwrap(),
    );
    let _ = ext.rpc("initialize", json!({})).await;

    // 1. Verify tools/list schema for dolgorae_interaction_answer.
    let tools_resp = ext.rpc("tools/list", json!({})).await;
    let ans_tool = tools_resp["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "dolgorae_interaction_answer")
        .expect("dolgorae_interaction_answer");
    let required = ans_tool["inputSchema"]["required"].as_array().unwrap();
    assert!(
        !required
            .iter()
            .any(|v| v.as_str() == Some("expected_session_revision")),
        "expected_session_revision must not be in required: {required:?}"
    );
    assert_eq!(
        ans_tool["inputSchema"]["properties"]["expected_session_revision"],
        json!({ "type": ["integer", "null"], "minimum": 0 })
    );

    // 2. Start session + turn.
    let (is_err, started) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path().to_str().unwrap(),
                "driver": "mock-drv",
                "access": "workspace_write",
                "approval_policy": "interactive"
            }),
        )
        .await;
    assert!(!is_err, "start failed: {started}");
    let sid = started["session_id"].as_str().unwrap().to_owned();
    let ctrl = drv.last_ctrl();

    let (is_err, turn) = ext
        .call_tool(
            "dolgorae_turn_submit",
            json!({ "session_id": sid, "text": "mcp occ test" }),
        )
        .await;
    assert!(!is_err, "turn failed: {turn}");
    let tid = turn["turn_id"].as_str().unwrap().to_owned();

    let emit_and_advance = |iid: &str| {
        let iid = iid.to_owned();
        let tid = tid.clone();
        let sid = sid.clone();
        let ctrl = Arc::clone(&ctrl);
        let host_client = UdsClient::new(sock.clone());
        async move {
            ctrl.emit(NormalizedEvent::InteractionRequested {
                request: InteractionRequest {
                    interaction_id: iid.clone(),
                    turn_id: tid.clone(),
                    kind: InteractionKind::CommandApproval {
                        command: vec!["echo".to_owned(), iid.clone()],
                        cwd: None,
                        reason: None,
                    },
                    original_kind: "command_approval".to_owned(),
                    title: format!("Run {iid}"),
                    decisions: vec![DecisionOption {
                        decision_id: "allow".to_owned(),
                        label: "Allow".to_owned(),
                        kind: DecisionKind::AllowOnce,
                    }],
                    protected: false,
                    response_schema: None,
                    max_response_bytes: None,
                },
            })
            .await;

            let mut card = None;
            for _ in 0..80 {
                let ilist: Value = host_client
                    .get_json(&format!(
                        "/v2/sessions/{sid}/interactions?pending_only=true"
                    ))
                    .await
                    .expect("list interactions");
                if let Some(rec) = ilist["interactions"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|r| r["interaction_id"].as_str() == Some(iid.as_str()))
                {
                    card = Some(rec.clone());
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            let rec = card.expect("pending interaction");
            let card_irev = rec["interaction_revision"].as_u64().unwrap();
            let card_srev = rec["session_revision"].as_u64().unwrap();
            let sess_gen = rec["session_generation"].as_u64().unwrap();
            assert_eq!(card_srev, card_irev + 1);

            ctrl.emit(NormalizedEvent::Usage {
                turn_id: Some(tid.clone()),
                metrics: dolgorae_core::UsageMetrics {
                    input_tokens: Some(8),
                    output_tokens: Some(4),
                    ..Default::default()
                },
            })
            .await;
            ctrl.emit(NormalizedEvent::tool_activity(
                tid.clone(),
                format!("tool-{iid}"),
                "shell",
                dolgorae_core::ToolActivityStatus::Started,
                Some("concurrent activity".to_owned()),
                Some("true".to_owned()),
                None,
                Vec::new(),
            ))
            .await;

            let target_rev = card_srev + 2;
            let mut cur_rev = 0;
            for _ in 0..80 {
                let snap: Value = host_client
                    .get_json(&format!("/v2/sessions/{sid}"))
                    .await
                    .expect("get session");
                cur_rev = snap["revision"].as_u64().unwrap();
                if cur_rev >= target_rev {
                    assert_eq!(snap["interaction_revision"].as_u64().unwrap(), card_irev);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            assert!(cur_rev >= target_rev);
            (sess_gen, card_irev, card_srev, cur_rev)
        }
    };

    // Card 1: 400 BAD_REQUEST for -1, "5", 1.5, true, > u64::MAX; 409 SNAPSHOT_CONFLICT for stale/out-of-range.
    let (gen1, irev1, srev1, cur_rev1) = emit_and_advance("int-mcp-1").await;
    for raw_bad in ["-1", "\"5\"", "1.5", "true", "18446744073709551616"] {
        let raw_args = format!(
            r#"{{"session_id":"{sid}","interaction_id":"int-mcp-1","turn_id":"{tid}","session_generation":{gen1},"expected_interaction_revision":{irev1},"expected_session_revision":{raw_bad},"decision_id":"allow"}}"#
        );
        let (is_err, body) = ext
            .call_tool_raw_args("dolgorae_interaction_answer", &raw_args)
            .await;
        assert!(
            is_err && body["error"]["code"] == "BAD_REQUEST",
            "raw_bad={raw_bad}, body={body}"
        );
    }

    for bad_args in [
        json!({
            "session_id": sid,
            "interaction_id": "int-mcp-1",
            "turn_id": tid,
            "session_generation": gen1,
            "expected_interaction_revision": irev1 - 1,
            "expected_session_revision": srev1,
            "decision_id": "allow"
        }),
        json!({
            "session_id": sid,
            "interaction_id": "int-mcp-1",
            "turn_id": tid,
            "session_generation": gen1 + 1,
            "expected_interaction_revision": irev1,
            "expected_session_revision": srev1,
            "decision_id": "allow"
        }),
        json!({
            "session_id": sid,
            "interaction_id": "int-mcp-1",
            "turn_id": tid,
            "session_generation": gen1,
            "expected_interaction_revision": irev1,
            "expected_session_revision": 0,
            "decision_id": "allow"
        }),
        json!({
            "session_id": sid,
            "interaction_id": "int-mcp-1",
            "turn_id": tid,
            "session_generation": gen1,
            "expected_interaction_revision": irev1,
            "expected_session_revision": irev1 - 1,
            "decision_id": "allow"
        }),
        json!({
            "session_id": sid,
            "interaction_id": "int-mcp-1",
            "turn_id": tid,
            "session_generation": gen1,
            "expected_interaction_revision": irev1,
            "expected_session_revision": cur_rev1 + 1,
            "decision_id": "allow"
        }),
    ] {
        let (is_err, body) = ext
            .call_tool("dolgorae_interaction_answer", bad_args.clone())
            .await;
        assert!(
            is_err && body["error"]["code"] == "SNAPSHOT_CONFLICT",
            "bad_args={bad_args}, body={body}"
        );
    }

    // 1) Some(card_session_rev) succeeds.
    let (is_err, ans1) = ext
        .call_tool(
            "dolgorae_interaction_answer",
            json!({
                "session_id": sid,
                "interaction_id": "int-mcp-1",
                "turn_id": tid,
                "session_generation": gen1,
                "expected_interaction_revision": irev1,
                "expected_session_revision": srev1,
                "decision_id": "allow"
            }),
        )
        .await;
    assert!(!is_err, "ans1={ans1}");
    assert_eq!(ans1["status"], "resolved");

    // 2) Some(card_interaction_rev) succeeds.
    let (gen2, irev2, _srev2, _cur_rev2) = emit_and_advance("int-mcp-2").await;
    let (is_err, ans2) = ext
        .call_tool(
            "dolgorae_interaction_answer",
            json!({
                "session_id": sid,
                "interaction_id": "int-mcp-2",
                "turn_id": tid,
                "session_generation": gen2,
                "expected_interaction_revision": irev2,
                "expected_session_revision": irev2,
                "decision_id": "allow"
            }),
        )
        .await;
    assert!(!is_err, "ans2={ans2}");
    assert_eq!(ans2["status"], "resolved");

    // 3) Omitted expected_session_revision succeeds.
    let (gen3, irev3, _srev3, _cur_rev3) = emit_and_advance("int-mcp-3").await;
    let (is_err, ans3) = ext
        .call_tool(
            "dolgorae_interaction_answer",
            json!({
                "session_id": sid,
                "interaction_id": "int-mcp-3",
                "turn_id": tid,
                "session_generation": gen3,
                "expected_interaction_revision": irev3,
                "decision_id": "allow"
            }),
        )
        .await;
    assert!(!is_err, "ans3={ans3}");
    assert_eq!(ans3["status"], "resolved");

    // 4) Explicit JSON null expected_session_revision succeeds.
    let (gen4, irev4, _srev4, _cur_rev4) = emit_and_advance("int-mcp-4").await;
    let (is_err, ans4) = ext
        .call_tool(
            "dolgorae_interaction_answer",
            json!({
                "session_id": sid,
                "interaction_id": "int-mcp-4",
                "turn_id": tid,
                "session_generation": gen4,
                "expected_interaction_revision": irev4,
                "expected_session_revision": null,
                "decision_id": "allow"
            }),
        )
        .await;
    assert!(!is_err, "ans4={ans4}");
    assert_eq!(ans4["status"], "resolved");

    let _ = stop_tx.send(());
    let _ = srv_handle.await;
}

#[tokio::test]
async fn task156_mcp_turn_result_and_spill_envelope() {
    let home = TempDir::new("t156-mcp-home");
    let ws = TempDir::new("t156-mcp-ws");
    let drv = MockDriver::new();
    let (sock, _engine, stop_tx, srv_handle) = start_daemon(home.path(), drv.clone()).await;

    let mcp = McpServer::new(McpServerConfig {
        mode: McpMode::ExternalHost,
        mailbox_profile: dolgorae_mcp::McpMailboxProfile::Full,
        socket_path: sock,
        actor_token: None,
        self_session_id: None,
    })
    .unwrap();
    let mut ext = McpTestHarness::spawn(mcp);

    // 1. tools/list has exact 19 External Host tools including dolgorae_turn_result.
    let list = ext.rpc("tools/list", json!({})).await;
    let tools = list["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 19);
    assert!(tools.iter().any(|t| t["name"] == "dolgorae_turn_result"));

    // Start session with context_refs to verify D11 omission on dolgorae_turn_result.
    let (is_err, s) = ext
        .call_tool(
            "dolgorae_session_start",
            json!({
                "workspace": ws.path(),
                "driver": "mock-drv",
                "context_refs": ["aq:doksuri:task:TASK-156"]
            }),
        )
        .await;
    assert!(!is_err, "start failed: {s}");
    let sid = s["session_id"].as_str().unwrap().to_owned();
    let ctrl = drv.last_ctrl();

    // 2. Normal inline + structured_output turn result.
    let (is_err, t1) = ext
        .call_tool(
            "dolgorae_turn_submit",
            json!({ "session_id": sid, "text": "inline" }),
        )
        .await;
    assert!(!is_err);
    let tid1 = t1["turn_id"].as_str().unwrap().to_owned();
    ctrl.emit(NormalizedEvent::TurnStarted {
        turn_id: tid1.clone(),
    })
    .await;
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: tid1.clone(),
        item_id: Some("mcp-m1".to_owned()),
        text: "mcp inline answer".to_owned(),
        structured_output: Some(json!({"status": "ok"})),
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: tid1.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;

    let mut r1 = Value::Null;
    for _ in 0..80 {
        let (err, val) = ext
            .call_tool(
                "dolgorae_turn_result",
                json!({ "session_id": sid, "turn_id": tid1 }),
            )
            .await;
        assert!(!err, "turn_result failed: {val}");
        if val["turn"]["status"] == "completed" {
            r1 = val;
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert_eq!(r1["turn"]["status"], "completed");
    assert_eq!(r1["assistant_message"]["inline_text"], "mcp inline answer");
    assert_eq!(
        r1["assistant_message"]["structured_output"],
        json!({"status": "ok"})
    );
    assert_eq!(r1["assistant_message"]["structured_output_omitted"], false);
    assert_eq!(r1["assistant_output_pruned"], false);
    assert!(r1.get("context_refs").is_none());

    // 3. Serialized MCP TurnResult > 256 KiB (e.g. ~140 KiB in BOTH inline_text and structured_output)
    //    MUST return the standard `{ spilled: true, artifact, note }` MCP spill envelope readable via dolgorae_artifact_read.
    let (is_err, t2) = ext
        .call_tool(
            "dolgorae_turn_submit",
            json!({ "session_id": sid, "text": "mcp spill envelope" }),
        )
        .await;
    assert!(!is_err);
    let tid2 = t2["turn_id"].as_str().unwrap().to_owned();
    let payload_140k = "k".repeat(140 * 1024);
    let text_140k = format!(r#"{{"data":"{payload_140k}"}}"#);
    ctrl.emit(NormalizedEvent::TurnStarted {
        turn_id: tid2.clone(),
    })
    .await;
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: tid2.clone(),
        item_id: Some("mcp-m2".to_owned()),
        text: text_140k.clone(),
        structured_output: Some(json!({ "data": payload_140k })),
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: tid2.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    // Wait until turn_get shows completed before calling dolgorae_turn_result.
    for _ in 0..80 {
        let (err, tg) = ext
            .call_tool(
                "dolgorae_turn_get",
                json!({ "session_id": sid, "turn_id": tid2 }),
            )
            .await;
        assert!(!err);
        if tg["status"] == "completed" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    let (is_err, spilled) = ext
        .call_tool(
            "dolgorae_turn_result",
            json!({ "session_id": sid, "turn_id": tid2 }),
        )
        .await;
    assert!(!is_err, "spilled turn_result failed: {spilled}");
    assert_eq!(
        spilled["spilled"], true,
        "expected MCP spill envelope: {spilled}"
    );
    assert!(spilled["note"].as_str().is_some());
    let spilled_art_id = spilled["artifact"]["artifact_id"]
        .as_str()
        .expect("spilled artifact_id")
        .to_owned();
    let mut reconstructed = String::new();
    let mut offset = 0u64;
    loop {
        let (err, page) = ext
            .call_tool(
                "dolgorae_artifact_read",
                json!({ "artifact_id": spilled_art_id, "offset": offset, "max_bytes": 65536 }),
            )
            .await;
        assert!(!err, "artifact_read failed: {page}");
        reconstructed.push_str(page["content"].as_str().unwrap());
        if page["eof"] == true {
            break;
        }
        offset = page["next_offset"].as_u64().unwrap();
    }
    let parsed_spilled: Value =
        serde_json::from_str(&reconstructed).expect("parse reconstructed TurnResult");
    assert_eq!(parsed_spilled["turn"]["turn_id"], tid2);
    assert_eq!(
        parsed_spilled["assistant_message"]["inline_text"],
        text_140k
    );
    assert_eq!(
        parsed_spilled["assistant_message"]["structured_output_omitted"],
        false
    );

    // 4. Error parity: empty/whitespace turn_id -> BAD_REQUEST; missing turn -> NOT_FOUND.
    let (err_empty, body_empty) = ext
        .call_tool(
            "dolgorae_turn_result",
            json!({ "session_id": sid, "turn_id": "" }),
        )
        .await;
    assert!(err_empty && body_empty["error"]["code"] == "BAD_REQUEST");

    let (err_ws, body_ws) = ext
        .call_tool(
            "dolgorae_turn_result",
            json!({ "session_id": sid, "turn_id": "   " }),
        )
        .await;
    assert!(err_ws && body_ws["error"]["code"] == "BAD_REQUEST");

    let (err_nf, body_nf) = ext
        .call_tool(
            "dolgorae_turn_result",
            json!({ "session_id": sid, "turn_id": "no-such-turn" }),
        )
        .await;
    assert!(err_nf && body_nf["error"]["code"] == "NOT_FOUND");

    let _ = stop_tx.send(());
    let _ = srv_handle.await;
}
