//! Integration tests for `dolgorae-api`: exclusive `DaemonLock`, safe UDS
//! permissions, `LOCAL_PEERCRED` check, all 22 OpenAPI v2 routes, `8 MiB`/`64 MiB`
//! `413 PAYLOAD_TOO_LARGE` bounds, SSE `id:`/`Last-Event-ID`/`heartbeat`/`refresh_required`,
//! and real `RecvError::Lagged` no-silent-gap recovery.

#![allow(deprecated)]
use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use bytes::Bytes;
use dolgorae_api::{
    ApiError, BoundUdsServer, DaemonLock, ServerConfig, UdsClient, build_app_router,
    verify_peer_uid,
};
use dolgorae_core::{
    AccessMode, AnswerInteractionRequest, ApprovalBehaviorValue, ApprovalPolicy, AuthMode,
    CallerContext, CapabilitiesSnapshot, CoreConfig, CoreEngine, CreateSessionRequest, Cursor,
    DecisionKind, DecisionOption, DriverBinaryIdentity, DriverFeatures, EffectiveAuthMode,
    EffectiveSetting, EffectiveSettings, ErrorCode, InteractionKind, InteractionList,
    InteractionRequest, MAX_ARTIFACT_BYTES, MAX_RECEIVE_BYTES, MailboxMessage, MailboxPage,
    NormalizedEvent, PostMailboxRequest, RoleDetail, SessionCapabilities, SessionStatus,
    SubmitTurnRequest, TimelinePage, TurnTerminalStatus, WaitMode, WaitSessionsRequest,
    WaitSessionsResponse, WriteScope, WriterLease,
};
use dolgorae_spi::AgentDriver;
use dolgorae_spi::test_support::{
    FakeDriver, FakeSessionHandle, FaultStub, TestTempDir, TurnScript,
};
use http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use hyper::body::Frame;
use serde_json::{Value, json};
use serde_yaml_ng::Value as YamlValue;
use tokio::sync::{mpsc, oneshot};
use tower::ServiceExt;
use zeroize::Zeroizing;

fn mock_driver() -> Arc<FakeDriver> {
    let drv = FakeDriver::with_id("mock-drv");
    drv.update_capabilities(|c| {
        c.models = Vec::new();
        c.minimum_version = None;
        c.features = DriverFeatures::default();
        c.supports_effort = true;
        c.supports_interactive_approval = true;
        c.native_output_schema = true;
        c.supports_mcp_injection = true;
        c.supports_resume = true;
    });
    drv.set_default_session_capabilities(SessionCapabilities::default());
    drv
}

trait EmitExt {
    async fn emit(&self, ev: NormalizedEvent);
}

impl EmitExt for FakeSessionHandle {
    async fn emit(&self, ev: NormalizedEvent) {
        self.emit_event(ev).await.expect("emit mock event");
    }
}

async fn wait_for_http<T, F, Fut>(label: &str, mut fetch: F) -> T
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<T>>,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(val) = fetch().await {
            return val;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for HTTP condition: {label}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

struct RunningServer {
    socket_path: PathBuf,
    engine: Arc<CoreEngine>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    handle: tokio::task::JoinHandle<Result<(), ApiError>>,
}

impl RunningServer {
    async fn start(
        home: &Path,
        drv: Arc<FakeDriver>,
        broadcast_cap: usize,
        max_retained: u64,
        heartbeat: Duration,
    ) -> Self {
        Self::start_with_drivers(home, vec![drv], broadcast_cap, max_retained, heartbeat).await
    }

    async fn start_with_drivers(
        home: &Path,
        drivers: Vec<Arc<dyn AgentDriver>>,
        broadcast_cap: usize,
        max_retained: u64,
        heartbeat: Duration,
    ) -> Self {
        let mut cfg = CoreConfig::new(home.to_path_buf());
        cfg.event_broadcast_capacity = broadcast_cap;
        cfg.max_retained_events_per_session = max_retained;
        Self::start_with_config(home, drivers, cfg, heartbeat).await
    }

    async fn start_with_config(
        home: &Path,
        drivers: Vec<Arc<dyn AgentDriver>>,
        mut cfg: CoreConfig,
        heartbeat: Duration,
    ) -> Self {
        let lock = DaemonLock::acquire(home).expect("acquire lock");
        let socket_path = home.join("run").join("dolgorae.sock");
        cfg.socket_path = Some(socket_path.clone());

        let engine = Arc::new(CoreEngine::new(cfg, drivers).await.expect("init engine"));
        let server = BoundUdsServer::bind(
            lock,
            Arc::clone(&engine),
            ServerConfig {
                socket_path: socket_path.clone(),
                heartbeat_interval: heartbeat,
            },
        )
        .await
        .expect("bind uds");

        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            server
                .serve_until(async move {
                    let _ = shutdown_rx.await;
                })
                .await
        });

        Self {
            socket_path,
            engine,
            shutdown_tx: Some(shutdown_tx),
            handle,
        }
    }

    async fn stop(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        self.handle.await.expect("join server").expect("clean stop");
    }
}

fn create_req(ws: &Path) -> CreateSessionRequest {
    CreateSessionRequest {
        workspace: ws.to_path_buf(),
        driver: Some("mock-drv".to_owned()),
        role: None,
        inline_instructions: None,
        parent_session_id: None,
        model: None,
        effort: None,
        access: Some(AccessMode::WorkspaceWrite),
        approval_policy: Some(ApprovalPolicy::Interactive),
        output_schema: None,
        allow_delegation: false,
        mailbox_tools: None,
        policy: None,
        context_refs: Vec::new(),
        constraints: Default::default(),
        mcp_servers: Vec::new(),
        require_mcp_attach_verification: None,
    }
}

#[tokio::test]
async fn daemon_lock_rejects_second_serve_and_unsafe_paths() {
    let home = TestTempDir::new("lock-home");
    let ws = TestTempDir::new("lock-ws");
    let drv = mock_driver();

    // Loose permissions directory rejected by DaemonLock::acquire.
    let loose_home = TestTempDir::new("loose-home");
    fs::set_permissions(loose_home.path(), fs::Permissions::from_mode(0o755)).unwrap();
    assert!(matches!(
        DaemonLock::acquire(loose_home.path()),
        Err(ApiError::UnsafePath(_))
    ));

    // Symlink socket path rejected by BoundUdsServer::bind.
    let sym_home = TestTempDir::new("sym-home");
    let sym_lock = DaemonLock::acquire(sym_home.path()).unwrap();
    let sym_sock = sym_home.path().join("run").join("sym.sock");
    std::os::unix::fs::symlink(ws.path(), &sym_sock).unwrap();
    let sym_eng = Arc::new(
        CoreEngine::new(
            CoreConfig::new(sym_home.path().to_path_buf()),
            vec![drv.clone()],
        )
        .await
        .unwrap(),
    );
    assert!(matches!(
        BoundUdsServer::bind(sym_lock, sym_eng, ServerConfig::new(sym_sock)).await,
        Err(ApiError::UnsafePath(_))
    ));

    // B1(a): Existing regular file at socket_path MUST return UnsafePath WITHOUT deleting it!
    let reg_home = TestTempDir::new("reg-home");
    let reg_lock = DaemonLock::acquire(reg_home.path()).unwrap();
    let reg_file = reg_home.path().join("run").join("precious.db");
    fs::write(&reg_file, b"keep-me-intact").unwrap();
    let reg_eng = Arc::new(
        CoreEngine::new(
            CoreConfig::new(reg_home.path().to_path_buf()),
            vec![drv.clone()],
        )
        .await
        .unwrap(),
    );
    assert!(matches!(
        BoundUdsServer::bind(reg_lock, reg_eng, ServerConfig::new(reg_file.clone())).await,
        Err(ApiError::UnsafePath(_))
    ));
    assert_eq!(
        fs::read(&reg_file).expect("regular file preserved"),
        b"keep-me-intact"
    );

    // Start first daemon and create an active session.
    let srv =
        RunningServer::start(home.path(), drv.clone(), 64, 1000, Duration::from_secs(10)).await;
    let client = UdsClient::new(srv.socket_path.clone());

    // B1(b): Second daemon with a DIFFERENT home pointing at an ALREADY-LIVE socket
    // MUST return AlreadyRunning WITHOUT unlinking or disrupting the first daemon!
    let other_home = TestTempDir::new("other-home");
    let other_lock = DaemonLock::acquire(other_home.path()).unwrap();
    let other_eng = Arc::new(
        CoreEngine::new(CoreConfig::new(other_home.path().to_path_buf()), vec![drv])
            .await
            .unwrap(),
    );
    assert!(matches!(
        BoundUdsServer::bind(
            other_lock,
            other_eng,
            ServerConfig::new(srv.socket_path.clone())
        )
        .await,
        Err(ApiError::AlreadyRunning(_))
    ));

    // Socket permissions must be 0600 inside 0700 run dir.
    let run_mode = fs::metadata(home.path().join("run"))
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(run_mode, 0o700);
    let sock_mode = fs::symlink_metadata(&srv.socket_path)
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(sock_mode, 0o600);

    let snap: dolgorae_core::SessionSnapshot = client
        .post_json("/v2/sessions", &create_req(ws.path()))
        .await
        .expect("create session");
    assert_eq!(snap.status, SessionStatus::Active);

    // Second daemon on same home MUST fail with AlreadyRunning without touching DB!
    let second = DaemonLock::acquire(home.path());
    assert!(matches!(second, Err(ApiError::AlreadyRunning(_))));

    // First daemon's session MUST remain Active (no startup recovery ran!).
    let still_active: dolgorae_core::SessionSnapshot = client
        .get_json(&format!("/v2/sessions/{}", snap.session_id))
        .await
        .expect("get session");
    assert_eq!(still_active.status, SessionStatus::Active);
    assert_eq!(still_active.session_generation, 1);

    // Peer UID mismatch check returns UNAUTHORIZED.
    assert_eq!(
        verify_peer_uid(9999, 1000).unwrap_err().code,
        ErrorCode::Unauthorized
    );

    let sock_path = srv.socket_path.clone();
    srv.stop().await;
    assert!(
        !sock_path.exists(),
        "socket must be unlinked on clean shutdown"
    );
}

#[tokio::test]
async fn all_twenty_one_routes_auth_size_caps_and_sse_framing() {
    let home = TestTempDir::new("routes-home");
    let ws = TestTempDir::new("routes-ws");
    fs::create_dir_all(ws.path().join(".dolgorae/roles")).unwrap();
    fs::write(
        ws.path().join(".dolgorae/roles/reviewer.md"),
        "---\ndriver: mock-drv\n---\nReview carefully.",
    )
    .unwrap();

    let drv = mock_driver();
    let mut cfg = CoreConfig::new(home.path().to_path_buf());
    cfg.event_broadcast_capacity = 64;
    cfg.max_retained_events_per_session = 5;
    cfg.max_mailbox_message_bytes = 128;
    let srv = RunningServer::start_with_config(
        home.path(),
        vec![drv.clone()],
        cfg,
        Duration::from_millis(80),
    )
    .await;
    let client = UdsClient::new(srv.socket_path.clone());

    // 1. GET /v2/health & N2: unknown route 404 JSON + bad query param 400 JSON
    let health: Value = client.get_json("/v2/health").await.expect("health");
    assert_eq!(health["status"], "ok");
    assert_eq!(health["api_version"], "v2");
    assert_eq!(
        client
            .get_json::<Value>("/v2/does-not-exist")
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    assert_eq!(
        client
            .get_json::<Value>("/v2/sessions/sess-x/timeline?limit=notanint")
            .await
            .unwrap_err()
            .code,
        ErrorCode::BadRequest
    );

    // 2. GET /v2/capabilities
    let caps: CapabilitiesSnapshot = client.get_json("/v2/capabilities").await.expect("caps");
    assert_eq!(caps.drivers.len(), 1);

    // 3-4. GET /v2/roles & /v2/roles/{name}
    let roles_val: Value = client
        .get_json(&format!(
            "/v2/roles?workspace={}",
            dolgorae_api::url_encode(ws.path().to_str().unwrap())
        ))
        .await
        .expect("roles");
    assert_eq!(roles_val["roles"].as_array().unwrap().len(), 1);
    let role_detail: RoleDetail = client
        .get_json(&format!(
            "/v2/roles/reviewer?workspace={}",
            dolgorae_api::url_encode(ws.path().to_str().unwrap())
        ))
        .await
        .expect("role detail");
    assert_eq!(role_detail.summary.name, "reviewer");

    // Invalid bearer token -> 401 UNAUTHORIZED
    let bad_client = UdsClient::new(srv.socket_path.clone())
        .with_bearer_token(Zeroizing::new("forged-token".to_owned()));
    assert_eq!(
        bad_client
            .get_json::<Value>("/v2/sessions")
            .await
            .unwrap_err()
            .code,
        ErrorCode::Unauthorized
    );

    // 5-6. POST & GET /v2/sessions, GET /v2/sessions/{id}
    let s1: dolgorae_core::SessionSnapshot = client
        .post_json("/v2/sessions", &create_req(ws.path()))
        .await
        .expect("s1");
    let ctrl1 = drv.last_session();

    // Fast configurable mailbox byte cap -> 413 PAYLOAD_TOO_LARGE
    // (Full > 8 MiB JSON body & > 64 MiB stream saturation run in `test-deploy-int`.)
    let over_cap_req = PostMailboxRequest {
        from_session_id: None,
        kind: Default::default(),
        subject: None,
        body: "x".repeat(256),
        artifact_ids: Vec::new(),
    };
    let err_cap = client
        .post_json::<_, Value>(
            &format!("/v2/sessions/{}/mailbox", s1.session_id),
            &over_cap_req,
        )
        .await
        .unwrap_err();
    assert_eq!(err_cap.code, ErrorCode::PayloadTooLarge);
    let s2: dolgorae_core::SessionSnapshot = client
        .post_json("/v2/sessions", &create_req(ws.path()))
        .await
        .expect("s2");

    let list_val: Value = client
        .get_json("/v2/sessions")
        .await
        .expect("list sessions");
    assert_eq!(list_val["sessions"].as_array().unwrap().len(), 2);
    let got_s1: dolgorae_core::SessionSnapshot = client
        .get_json(&format!("/v2/sessions/{}", s1.session_id))
        .await
        .expect("get s1");
    assert_eq!(got_s1.session_id, s1.session_id);

    // 16-18. Writer lease: POST, transfer, DELETE
    let lease: WriterLease = client
        .post_json(
            "/v2/workspaces/lease",
            &json!({ "workspace": ws.path(), "session_id": s1.session_id }),
        )
        .await
        .expect("acquire lease");
    assert_eq!(lease.holder_session_id, s1.session_id);
    let transferred: WriterLease = client
        .post_json(
            "/v2/workspaces/lease/transfer",
            &json!({
                "workspace": ws.path(),
                "from_session_id": s1.session_id,
                "to_session_id": s2.session_id,
            }),
        )
        .await
        .expect("transfer lease");
    assert_eq!(transferred.holder_session_id, s2.session_id);
    let released: Value = client
        .delete_json(&format!(
            "/v2/workspaces/lease?workspace={}&session_id={}",
            dolgorae_api::url_encode(ws.path().to_str().unwrap()),
            s2.session_id
        ))
        .await
        .expect("release lease");
    assert_eq!(released["released"], json!(true));

    // 9. POST /v2/sessions/{id}/turns & 10. interrupt
    let turn: dolgorae_core::TurnAccepted = client
        .post_json(
            &format!("/v2/sessions/{}/turns", s1.session_id),
            &SubmitTurnRequest {
                text: "hello".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit turn");

    // 11. SSE: malformed Last-Event-ID -> 400 BAD_REQUEST
    assert_eq!(
        client
            .open_sse(
                &format!("/v2/sessions/{}/events", s1.session_id),
                Some("01")
            )
            .await
            .err()
            .expect("bad cursor")
            .code,
        ErrorCode::BadRequest
    );

    // Valid SSE: exclusive replay after cursor 1 -> receives cursor 2 (`turn_started`),
    // then ephemeral `text_delta` (NO `id:`), then `heartbeat` (NO `id:`)!
    let mut sse = client
        .open_sse(&format!("/v2/sessions/{}/events", s1.session_id), Some("1"))
        .await
        .expect("open sse");
    let frame_replay = tokio::time::timeout(Duration::from_secs(2), sse.next_frame())
        .await
        .expect("replay frame")
        .unwrap()
        .unwrap();
    assert_eq!(frame_replay.id.as_deref(), Some("2"));
    assert_eq!(frame_replay.event.as_deref(), Some("turn_started"));

    ctrl1
        .emit(NormalizedEvent::TextDelta {
            turn_id: turn.turn_id.clone(),
            item_id: Some("m1".to_owned()),
            delta: "안녕하세요 돌고래 🐬🚀".to_owned(),
        })
        .await;
    let mut saw_delta = false;
    let mut saw_hb = false;
    for _ in 0..8 {
        if saw_delta && saw_hb {
            break;
        }
        let f = tokio::time::timeout(Duration::from_secs(2), sse.next_frame())
            .await
            .expect("frame timeout")
            .unwrap()
            .unwrap();
        if f.event.as_deref() == Some("text_delta") {
            assert_eq!(f.id, None, "ephemeral text_delta MUST NOT carry id:");
            assert!(
                f.data.contains("안녕하세요 돌고래 🐬🚀") && !f.data.contains('\u{FFFD}'),
                "multi-byte UTF-8 SSE payload must decode losslessly: {}",
                f.data
            );
            saw_delta = true;
        } else if f.event.as_deref() == Some("heartbeat") {
            assert_eq!(f.id, None, "heartbeat MUST NOT carry id:");
            saw_hb = true;
        }
    }
    assert!(saw_delta && saw_hb);
    drop(sse);

    // 12-13. Interactions list + answer (409 on stale revision, 200 on fresh revision)
    ctrl1
        .emit(NormalizedEvent::InteractionRequested {
            request: InteractionRequest {
                interaction_id: "int-api-1".to_owned(),
                turn_id: turn.turn_id.clone(),
                kind: InteractionKind::CommandApproval {
                    command: vec!["echo".to_owned()],
                    cwd: None,
                    reason: None,
                },
                original_kind: "command_approval".to_owned(),
                title: "Echo".to_owned(),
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
    let ilist: InteractionList = wait_for_http("int-api-1 pending interaction", || async {
        let list: InteractionList = client
            .get_json(&format!(
                "/v2/sessions/{}/interactions?pending_only=true",
                s1.session_id
            ))
            .await
            .expect("list interactions");
        (!list.interactions.is_empty()).then_some(list)
    })
    .await;
    assert_eq!(ilist.interactions.len(), 1);

    let stale_ans = AnswerInteractionRequest {
        turn_id: turn.turn_id.clone(),
        session_generation: ilist.interactions[0].session_generation,
        expected_interaction_revision: 0,
        expected_session_revision: Some(ilist.session_revision),
        decision_id: "allow".to_owned(),
        answers: BTreeMap::new(),
        payload: None,
    };
    assert_eq!(
        client
            .post_json::<_, Value>(
                &format!(
                    "/v2/sessions/{}/interactions/int-api-1/answer",
                    s1.session_id
                ),
                &stale_ans
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::SnapshotConflict
    );

    let ok_ans = AnswerInteractionRequest {
        expected_interaction_revision: ilist.interaction_revision,
        ..stale_ans
    };
    let answered: Value = client
        .post_json(
            &format!(
                "/v2/sessions/{}/interactions/int-api-1/answer",
                s1.session_id
            ),
            &ok_ans,
        )
        .await
        .expect("answer ok");
    assert_eq!(answered["status"], "resolved");

    let intr: Value = client
        .post_empty(&format!(
            "/v2/sessions/{}/turns/{}/interrupt",
            s1.session_id, turn.turn_id
        ))
        .await
        .expect("interrupt");
    assert_eq!(intr["status"], "interrupt_requested");

    ctrl1
        .emit(NormalizedEvent::TurnCompleted {
            turn_id: turn.turn_id.clone(),
            status: TurnTerminalStatus::Completed,
            error: None,
        })
        .await;

    // 15. POST /v2/sessions/wait
    let waited: WaitSessionsResponse = client
        .post_json(
            "/v2/sessions/wait",
            &WaitSessionsRequest {
                waiter_session_id: None,
                session_ids: vec![s1.session_id.clone()],
                mode: WaitMode::All,
                timeout_ms: 2_000,
            },
        )
        .await
        .expect("wait");
    assert!(!waited.timed_out);

    // 14. Mailbox POST + GET (also triggers retention prune with max_retained=5!)
    for i in 0..4 {
        let _: MailboxMessage = client
            .post_json(
                &format!("/v2/sessions/{}/mailbox", s1.session_id),
                &PostMailboxRequest {
                    from_session_id: None,
                    kind: Default::default(),
                    subject: Some(format!("s{i}")),
                    body: format!("b{i}"),
                    artifact_ids: Vec::new(),
                },
            )
            .await
            .expect("mailbox post");
    }
    let mpage: MailboxPage = client
        .get_json(&format!(
            "/v2/sessions/{}/mailbox?after=0&limit=10",
            s1.session_id
        ))
        .await
        .expect("mailbox list");
    assert_eq!(mpage.messages.len(), 4);

    // Pruned cursor 1 on SSE -> emits `refresh_required` with NO `id:` and closes cleanly!
    let mut pruned_sse = client
        .open_sse(&format!("/v2/sessions/{}/events", s1.session_id), Some("1"))
        .await
        .expect("open pruned sse");
    let rr = tokio::time::timeout(Duration::from_secs(2), pruned_sse.next_frame())
        .await
        .expect("refresh_required")
        .unwrap()
        .unwrap();
    assert_eq!(rr.event.as_deref(), Some("refresh_required"));
    assert_eq!(rr.id, None);
    assert!(rr.data.contains("session"));

    // 10b. Timeline GET
    let tl: TimelinePage = client
        .get_json(&format!("/v2/sessions/{}/timeline?limit=2", s1.session_id))
        .await
        .expect("timeline");
    assert_eq!(tl.items.len(), 2);

    // 19. Artifacts POST + GET slice read (fast test-int counterpart;
    // > 64 MiB streaming saturation runs in `test-deploy-int`).
    let art = client
        .post_artifact_bytes("text/plain", b"hello-artifact-bytes".to_vec())
        .await
        .expect("upload artifact");
    let slice = client
        .get_artifact_slice(&art.artifact_id, 6, 8)
        .await
        .expect("download slice");
    assert_eq!(slice, b"artifact");

    // 8. POST /v2/sessions/{id}/resume & 7. DELETE /v2/sessions/{id}
    let resumed: dolgorae_core::SessionSnapshot = client
        .post_empty(&format!("/v2/sessions/{}/resume", s1.session_id))
        .await
        .expect("resume");
    assert_eq!(resumed.session_generation, 2);

    let closed: dolgorae_core::SessionSnapshot = client
        .delete_json(&format!("/v2/sessions/{}", s1.session_id))
        .await
        .expect("close");
    assert_eq!(closed.status, SessionStatus::Closed);

    // Revoked token after close -> 401 UNAUTHORIZED
    let tok_s2 = srv
        .engine
        .mint_actor_token(&CallerContext::ExternalHost, &s2.session_id)
        .await
        .unwrap();
    let _: dolgorae_core::SessionSnapshot = client
        .delete_json(&format!("/v2/sessions/{}", s2.session_id))
        .await
        .unwrap();
    let revoked_client = UdsClient::new(srv.socket_path.clone()).with_bearer_token(tok_s2);
    assert_eq!(
        revoked_client
            .get_json::<Value>("/v2/sessions")
            .await
            .unwrap_err()
            .code,
        ErrorCode::Unauthorized
    );

    srv.stop().await;
}

#[tokio::test]
#[ignore = "deploy-tier"]
async fn deploy_http_8mib_body_and_64mib_artifact_stream_saturation() {
    let home = TestTempDir::new("cap8m64m-home");
    let drv = mock_driver();
    let srv = RunningServer::start(home.path(), drv, 64, 100, Duration::from_secs(30)).await;
    let client = UdsClient::new(srv.socket_path.clone());

    // > 8 MiB JSON body -> 413 PAYLOAD_TOO_LARGE
    let huge_req = PostMailboxRequest {
        from_session_id: None,
        kind: Default::default(),
        subject: None,
        body: "x".repeat(MAX_RECEIVE_BYTES + 1024),
        artifact_ids: Vec::new(),
    };
    let err_8m = client
        .post_json::<_, Value>("/v2/sessions/sess-any/mailbox", &huge_req)
        .await
        .unwrap_err();
    assert_eq!(err_8m.code, ErrorCode::PayloadTooLarge);

    // Streaming > 64 MiB (258 x 256 KiB chunks) over local UDS -> 413 PAYLOAD_TOO_LARGE
    let (chunk_tx, chunk_rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
    let feeder = tokio::spawn(async move {
        let chunk = Bytes::from(vec![b'x'; 256 * 1024]);
        let count = (MAX_ARTIFACT_BYTES / (256 * 1024)) + 2;
        for _ in 0..count {
            if chunk_tx.send(Ok(Frame::data(chunk.clone()))).await.is_err() {
                break;
            }
        }
    });
    let err_64m = client
        .post_artifact_stream("application/octet-stream", chunk_rx)
        .await
        .unwrap_err();
    feeder.abort();
    assert_eq!(err_64m.code, ErrorCode::PayloadTooLarge);

    srv.stop().await;
}

#[tokio::test]
#[ignore = "deploy-tier"]
async fn deploy_sse_broadcast_lag_recovers_without_silent_gap() {
    let home = TestTempDir::new("lag-home");
    let ws = TestTempDir::new("lag-ws");
    let drv = mock_driver();

    // 32 KiB subject per durable mailbox event => 40 events = ~1.28 MiB of SSE
    // frames, saturating the OS UDS socket buffer + SSE mpsc(8) channel while
    // the client is stalled and guaranteeing tokio::sync::broadcast(4) returns
    // RecvError::Lagged(n)!
    let big_subject = "S".repeat(32 * 1024);

    // Case A: tiny broadcast capacity (4) + generous retention (100) ->
    // 40 large bursts trigger RecvError::Lagged(n), and SSE MUST re-replay
    // every missed durable cursor contiguously with ZERO silent gaps!
    let srv = RunningServer::start(home.path(), drv.clone(), 4, 100, Duration::from_secs(30)).await;
    let client = UdsClient::new(srv.socket_path.clone());
    let snap: dolgorae_core::SessionSnapshot = client
        .post_json("/v2/sessions", &create_req(ws.path()))
        .await
        .expect("create session"); // cursor 1

    let mut sse = client
        .open_sse(
            &format!("/v2/sessions/{}/events", snap.session_id),
            Some("1"),
        )
        .await
        .expect("open sse");

    for i in 0..40 {
        let _: MailboxMessage = client
            .post_json(
                &format!("/v2/sessions/{}/mailbox", snap.session_id),
                &PostMailboxRequest {
                    from_session_id: None,
                    kind: Default::default(),
                    subject: Some(format!("burst-{i}-{big_subject}")),
                    body: "b".to_owned(),
                    artifact_ids: Vec::new(),
                },
            )
            .await
            .expect("burst mailbox");
    }

    let mut seen_cursors = Vec::new();
    while seen_cursors.len() < 40 {
        let frame = tokio::time::timeout(Duration::from_secs(5), sse.next_frame())
            .await
            .expect("frame timeout")
            .expect("frame ok")
            .expect("not eof");
        if let Some(id) = frame.id {
            seen_cursors.push(Cursor::parse(&id).unwrap().value());
        }
    }
    let expected: Vec<u64> = (2..=41).collect();
    assert_eq!(
        seen_cursors, expected,
        "lagged SSE MUST recover every durable cursor with zero silent gaps"
    );
    drop(sse);
    srv.stop().await;

    // Case B: tiny broadcast capacity (4) + tiny retention (5) ->
    // 40 large bursts saturate the UDS buffer and trigger RecvError::Lagged(n)
    // beyond the 5-event retention window -> SSE MUST emit `refresh_required`
    // (NO id:) and terminate cleanly!
    let home2 = TestTempDir::new("lag-prune-home");
    let srv2 = RunningServer::start(home2.path(), drv, 4, 5, Duration::from_secs(30)).await;
    let client2 = UdsClient::new(srv2.socket_path.clone());
    let snap2: dolgorae_core::SessionSnapshot = client2
        .post_json("/v2/sessions", &create_req(ws.path()))
        .await
        .expect("s2");

    let mut sse2 = client2
        .open_sse(
            &format!("/v2/sessions/{}/events", snap2.session_id),
            Some("1"),
        )
        .await
        .expect("open sse2");

    for i in 0..40 {
        let _: MailboxMessage = client2
            .post_json(
                &format!("/v2/sessions/{}/mailbox", snap2.session_id),
                &PostMailboxRequest {
                    from_session_id: None,
                    kind: Default::default(),
                    subject: Some(format!("p-{i}-{big_subject}")),
                    body: "b".to_owned(),
                    artifact_ids: Vec::new(),
                },
            )
            .await
            .expect("prune burst");
    }

    let mut saw_refresh = false;
    let mut prev_cursor = 1u64;
    for _ in 0..60 {
        let maybe_frame = tokio::time::timeout(Duration::from_secs(5), sse2.next_frame())
            .await
            .expect("timeout")
            .expect("ok");
        let Some(frame) = maybe_frame else {
            break;
        };
        if frame.event.as_deref() == Some("refresh_required") {
            assert_eq!(frame.id, None, "refresh_required must NOT carry id:");
            assert!(frame.data.contains("session"));
            saw_refresh = true;
            break;
        }
        if let Some(id) = frame.id {
            let c = Cursor::parse(&id).unwrap().value();
            assert_eq!(
                c,
                prev_cursor + 1,
                "must NEVER silently skip a cursor before refresh_required"
            );
            prev_cursor = c;
            if prev_cursor == 41 {
                break;
            }
        }
    }
    assert!(
        saw_refresh,
        "stalled SSE with broadcast(4) + retention(5) over 1.28 MiB burst MUST trigger RecvError::Lagged -> refresh_required (prev_cursor={prev_cursor})"
    );
    srv2.stop().await;
}

async fn raw_http(sock: &Path, req: &str) -> (u16, Value) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::UnixStream;

    let mut stream = UnixStream::connect(sock).await.expect("connect uds");
    stream.write_all(req.as_bytes()).await.expect("write");
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.expect("read");
    let text = String::from_utf8(buf).expect("utf8");
    let (head, body) = text.split_once("\r\n\r\n").expect("http split");
    let status: u16 = head
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let val: Value = serde_json::from_str(body).unwrap_or_else(|_| json!({ "raw": body }));
    (status, val)
}

#[tokio::test]
async fn http_context_refs_header_merge_and_list_filters() {
    let home = TestTempDir::new("api-ctx-home");
    let ws = TestTempDir::new("api-ctx-ws");
    let drv = mock_driver();
    let srv = RunningServer::start(home.path(), drv, 64, 100, Duration::from_secs(30)).await;
    let client = UdsClient::new(srv.socket_path.clone());

    // 1. Capabilities exposes context_refs discovery metadata.
    let caps: CapabilitiesSnapshot = client.get_json("/v2/capabilities").await.expect("caps");
    let ctx_caps = caps
        .context_refs
        .as_ref()
        .expect("context_refs capability advertised");
    assert!(ctx_caps.supported);
    assert_eq!(ctx_caps.max_refs, 16);

    // 2. POST /v2/sessions merges body first, then Aquarium-Context header, dedup keeping first.
    let body_json = serde_json::to_string(&json!({
        "workspace": ws.path(),
        "driver": "mock-drv",
        "context_refs": ["aq:podway:task:t-body", "aq:gul:tab:dup-1"]
    }))
    .unwrap();
    let req = format!(
        "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nAquarium-Context: aq:gul:tab:dup-1, aq:gaori:run:r-hdr\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body_json.len(),
        body_json
    );
    let (status, created) = raw_http(&srv.socket_path, &req).await;
    assert_eq!(status, 201, "expected 201, got {created}");
    assert_eq!(
        created["context_refs"],
        json!([
            "aq:podway:task:t-body",
            "aq:gul:tab:dup-1",
            "aq:gaori:run:r-hdr"
        ])
    );

    // 3. Combined raw explicit count > 16 (16 in body + 1 dup in header = 17) fails closed with 400!
    let refs_16: Vec<String> = (0..16).map(|i| format!("aq:podway:task:t-{i}")).collect();
    let over_body = serde_json::to_string(&json!({
        "workspace": ws.path(),
        "driver": "mock-drv",
        "context_refs": refs_16
    }))
    .unwrap();
    let over_req = format!(
        "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nAquarium-Context: aq:podway:task:t-0\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        over_body.len(),
        over_body
    );
    let (status, err) = raw_http(&srv.socket_path, &over_req).await;
    assert_eq!(
        status, 400,
        "expected 400 for 16+1 raw explicit refs: {err}"
    );
    assert_eq!(err["error"]["code"], "BAD_REQUEST");

    // 4. Duplicate Aquarium-Context headers fail with 400 BAD_REQUEST.
    let dup_hdr_body = serde_json::to_string(&json!({
        "workspace": ws.path(),
        "driver": "mock-drv"
    }))
    .unwrap();
    let dup_hdr_req = format!(
        "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nAquarium-Context: aq:podway:task:t-1\r\nAquarium-Context: aq:podway:task:t-2\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        dup_hdr_body.len(),
        dup_hdr_body
    );
    let (status, err) = raw_http(&srv.socket_path, &dup_hdr_req).await;
    assert_eq!(status, 400, "expected 400 for repeated header: {err}");
    assert_eq!(err["error"]["code"], "BAD_REQUEST");

    // 5. GET /v2/sessions filters by workspace and context_ref (including malformed -> 400).
    let list_url = format!(
        "/v2/sessions?workspace={}&context_ref={}",
        dolgorae_api::url_encode(ws.path().to_str().unwrap()),
        dolgorae_api::url_encode("aq:gaori:run:r-hdr")
    );
    let listed: Value = client.get_json(&list_url).await.expect("filtered list");
    assert_eq!(listed["sessions"].as_array().unwrap().len(), 1);
    assert_eq!(listed["sessions"][0]["session_id"], created["session_id"]);

    let (status, err) = raw_http(
        &srv.socket_path,
        "GET /v2/sessions?context_ref=not-valid HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(err["error"]["code"], "BAD_REQUEST");

    srv.stop().await;
}

#[tokio::test]
async fn capabilities_and_turn_responses_preserve_legacy_fields_with_additive_contract() {
    let home = TestTempDir::new("compat-home");
    let ws = TestTempDir::new("compat-ws");
    let drv = mock_driver();
    let drv_ref = Arc::clone(&drv);
    let srv = RunningServer::start(home.path(), drv, 64, 100, Duration::from_secs(30)).await;
    let client = UdsClient::new(srv.socket_path.clone());

    let caps: Value = client.get_json("/v2/capabilities").await.expect("caps");
    let drv = &caps["drivers"][0];
    // Existing legacy fields remain intact alongside additive `features`.
    for field in [
        "driver_id",
        "available",
        "supports_effort",
        "supports_interactive_approval",
        "native_output_schema",
        "supports_mcp_injection",
        "supports_resume",
        "features",
    ] {
        assert!(
            drv.get(field).is_some(),
            "missing capability field '{field}': {drv}"
        );
    }

    let created: Value = client
        .post_json(
            "/v2/sessions",
            &json!({
                "workspace": ws.path(),
                "driver": "mock-drv"
            }),
        )
        .await
        .expect("create session");
    let sid = created["session_id"].as_str().expect("session_id");

    let turn_val: Value = client
        .post_json(
            &format!("/v2/sessions/{sid}/turns"),
            &json!({"text": "hello"}),
        )
        .await
        .expect("submit turn");
    for field in ["session_id", "turn_id", "revision", "head_cursor"] {
        assert!(
            turn_val.get(field).is_some(),
            "missing turn field '{field}': {turn_val}"
        );
    }
    assert!(
        turn_val.get("effort_applied").is_none(),
        "effort_applied must stay omitted when caller omits per-turn effort"
    );

    // HTTP-level 501 DRIVER_UNSUPPORTED on POST /v2/sessions/{id}/resume when driver lacks resume.
    drv_ref.update_capabilities(|c| {
        c.supports_resume = false;
        c.features.resume = Some(false);
    });
    let resume_err = client
        .post_empty::<Value>(&format!("/v2/sessions/{sid}/resume"))
        .await
        .expect_err("resume must fail with 501 DRIVER_UNSUPPORTED");
    assert_eq!(resume_err.code, ErrorCode::DriverUnsupported);
    assert_eq!(resume_err.code.http_status(), 501);

    srv.stop().await;
}

#[tokio::test]
async fn constraints_effective_settings_and_minimum_version_http_contract() {
    let home = TestTempDir::new("c124-home");
    let ws = TestTempDir::new("c124-ws");
    let drv = mock_driver();
    let drv_ref = Arc::clone(&drv);
    let srv = RunningServer::start(home.path(), drv, 64, 100, Duration::from_secs(30)).await;
    let client = UdsClient::new(srv.socket_path.clone());

    // 1. Capabilities expose minimum_version (null by default) alongside all legacy fields.
    let caps: Value = client.get_json("/v2/capabilities").await.expect("caps");
    assert_eq!(caps["drivers"][0]["minimum_version"], json!(null));

    // 2. Unknown constraint key and contradictory access / write_scope fail with wire HTTP 400 BAD_REQUEST.
    let unknown_body = serde_json::to_string(&json!({
        "workspace": ws.path(),
        "driver": "mock-drv",
        "constraints": {
            "unknown_constraint": { "value": false, "required": true }
        }
    }))
    .unwrap();
    let (unk_status, unk_err) = raw_http(
        &srv.socket_path,
        &format!(
            "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            unknown_body.len(),
            unknown_body
        ),
    )
    .await;
    assert_eq!(unk_status, 400);
    assert_eq!(unk_err["error"]["code"], "BAD_REQUEST");

    let bad_body = serde_json::to_string(&json!({
        "workspace": ws.path(),
        "driver": "mock-drv",
        "access": "read_only",
        "constraints": {
            "write_scope": { "value": "workspace_only", "required": true }
        }
    }))
    .unwrap();
    let (bad_status, bad_err) = raw_http(
        &srv.socket_path,
        &format!(
            "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            bad_body.len(),
            bad_body
        ),
    )
    .await;
    assert_eq!(bad_status, 400);
    assert_eq!(bad_err["error"]["code"], "BAD_REQUEST");

    // 3. Unenforceable required constraint fails with wire HTTP 501 DRIVER_UNSUPPORTED.
    let unsup_body = serde_json::to_string(&json!({
        "workspace": ws.path(),
        "driver": "mock-drv",
        "constraints": {
            "network_access": { "value": false, "required": true }
        }
    }))
    .unwrap();
    let (unsup_status, unsup_err) = raw_http(
        &srv.socket_path,
        &format!(
            "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            unsup_body.len(),
            unsup_body
        ),
    )
    .await;
    assert_eq!(unsup_status, 501);
    assert_eq!(unsup_err["error"]["code"], "DRIVER_UNSUPPORTED");

    // 4. Optional unenforceable constraint succeeds with unverified evidence and keeps every legacy field.
    let opt_snap: Value = client
        .post_json(
            "/v2/sessions",
            &json!({
                "workspace": ws.path(),
                "driver": "mock-drv",
                "constraints": {
                    "read_scope": { "value": "workspace_only", "required": false }
                }
            }),
        )
        .await
        .expect("optional constraint should succeed");
    for legacy_field in [
        "session_id",
        "root_session_id",
        "depth",
        "policy",
        "driver",
        "workspace",
        "status",
        "access",
        "approval_policy",
        "session_generation",
        "revision",
        "head_cursor",
        "interaction_revision",
        "context_refs",
        "effective_settings",
    ] {
        assert!(
            opt_snap.get(legacy_field).is_some(),
            "missing SessionSnapshot field '{legacy_field}': {opt_snap}"
        );
    }
    assert_eq!(
        opt_snap["effective_settings"]["read_scope"]["evidence"],
        "unverified"
    );
    assert_eq!(
        opt_snap["effective_settings"]["auth_mode"]["value"],
        "unknown"
    );
    assert!(
        opt_snap["effective_settings"]["auth_mode"]["value"].is_string(),
        "auth_mode.value must never be null"
    );

    // 5. Usage-billed auth fails before session creation returns with wire HTTP 500 + classified auth error.
    let billed = EffectiveSettings {
        auth_mode: EffectiveAuthMode::provider_reported(AuthMode::UsageBilled),
        ..EffectiveSettings::default()
    };
    drv_ref.set_next_effective_settings(billed);
    let billed_body = serde_json::to_string(&json!({
        "workspace": ws.path(),
        "driver": "mock-drv"
    }))
    .unwrap();
    let (auth_status, auth_err) = raw_http(
        &srv.socket_path,
        &format!(
            "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            billed_body.len(),
            billed_body
        ),
    )
    .await;
    assert_eq!(auth_status, 500);
    assert_eq!(auth_err["error"]["code"], "INTERNAL_ERROR");
    assert_eq!(auth_err["error"]["details"]["driver_error_kind"], "auth");

    // 6. Provider-confirmed constraints + binary_identity round-trip over HTTP and block resume on ephemeral.
    let confirmed = EffectiveSettings {
        write_scope: EffectiveSetting::provider_reported(WriteScope::WorkspaceOnly),
        network_access: EffectiveSetting::provider_reported(false),
        non_persistent_history: EffectiveSetting::provider_reported(true),
        auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
        approval_behavior: EffectiveSetting::provider_reported(ApprovalBehaviorValue::new(
            ApprovalPolicy::AutoDeny,
            Some("never".to_owned()),
        )),
        driver_binary: EffectiveSetting::dolgorae_enforced(DriverBinaryIdentity {
            path: Some("/usr/local/bin/mock-drv".to_owned()),
            sha256: Some("a".repeat(64)),
            version: Some("1.0.0".to_owned()),
            qualified: false,
        }),
        ..EffectiveSettings::default()
    };
    drv_ref.set_next_effective_settings(confirmed);
    let created: Value = client
        .post_json(
            "/v2/sessions",
            &json!({
                "workspace": ws.path(),
                "driver": "mock-drv",
                "access": "workspace_write",
                "approval_policy": "auto_deny",
                "constraints": {
                    "write_scope": { "value": "workspace_only", "required": true },
                    "network_access": { "value": false, "required": true },
                    "non_persistent_history": { "value": true, "required": true }
                }
            }),
        )
        .await
        .expect("provider-confirmed constrained session");
    let sid = created["session_id"].as_str().expect("sid");
    assert_eq!(
        created["effective_settings"]["write_scope"]["value"],
        "workspace_only"
    );
    assert_eq!(
        created["effective_settings"]["network_access"]["value"],
        false
    );
    assert_eq!(
        created["effective_settings"]["non_persistent_history"]["value"],
        true
    );
    assert_eq!(
        created["effective_settings"]["auth_mode"]["value"],
        "subscription"
    );
    assert_eq!(
        created["effective_settings"]["driver_binary"]["value"]["sha256"],
        "a".repeat(64)
    );
    assert_eq!(
        created["effective_settings"]["driver_binary"]["value"]["qualified"],
        false
    );

    let fetched: Value = client
        .get_json(&format!("/v2/sessions/{sid}"))
        .await
        .expect("get session");
    assert_eq!(fetched["effective_settings"], created["effective_settings"]);

    // Verify ephemeral resume returns wire HTTP 501 DRIVER_UNSUPPORTED.
    let (eph_res_status, eph_res_err) = raw_http(
        &srv.socket_path,
        &format!("POST /v2/sessions/{sid}/resume HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"),
    )
    .await;
    assert_eq!(eph_res_status, 501);
    assert_eq!(eph_res_err["error"]["code"], "DRIVER_UNSUPPORTED");

    // 7. Persistent constrained session: resume with contradictory access -> wire 400 BAD_REQUEST;
    //    resume when driver reports usage_billed -> wire 500 INTERNAL_ERROR (driver_error_kind: auth).
    drv_ref.set_next_effective_settings(EffectiveSettings {
        write_scope: EffectiveSetting::provider_reported(WriteScope::WorkspaceOnly),
        non_persistent_history: EffectiveSetting::provider_reported(false),
        auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
        ..EffectiveSettings::default()
    });
    let persist: Value = client
        .post_json(
            "/v2/sessions",
            &json!({
                "workspace": ws.path(),
                "driver": "mock-drv",
                "access": "workspace_write",
                "constraints": {
                    "write_scope": { "value": "workspace_only", "required": true }
                }
            }),
        )
        .await
        .expect("create persistent constrained session");
    let persist_sid = persist["session_id"].as_str().expect("persist sid");

    let bad_res_body = serde_json::to_string(&json!({ "access": "read_only" })).unwrap();
    let (bad_res_status, bad_res_err) = raw_http(
        &srv.socket_path,
        &format!(
            "POST /v2/sessions/{persist_sid}/resume HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            bad_res_body.len(),
            bad_res_body
        ),
    )
    .await;
    assert_eq!(bad_res_status, 400);
    assert_eq!(bad_res_err["error"]["code"], "BAD_REQUEST");

    drv_ref.set_next_effective_settings(EffectiveSettings {
        write_scope: EffectiveSetting::provider_reported(WriteScope::WorkspaceOnly),
        auth_mode: EffectiveAuthMode::provider_reported(AuthMode::UsageBilled),
        ..EffectiveSettings::default()
    });
    let (res_auth_status, res_auth_err) = raw_http(
        &srv.socket_path,
        &format!("POST /v2/sessions/{persist_sid}/resume HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"),
    )
    .await;
    assert_eq!(res_auth_status, 500);
    assert_eq!(res_auth_err["error"]["code"], "INTERNAL_ERROR");
    assert_eq!(
        res_auth_err["error"]["details"]["driver_error_kind"],
        "auth"
    );

    // 8. TASK-125 wire HTTP contract: tool_surface, config_isolation (Group 1 + partial Group 2),
    //    and 3-way web_search decoupling over HTTP.
    use dolgorae_spi::{
        ConfigIsolationGroup1, ConfigIsolationGroup2, ConfigIsolationReport, NativeToolGroup,
        ToolSurfaceEnforcer, ToolSurfaceForm, ToolSurfaceReport,
    };

    // 8a. Unknown nested field inside tool_surface.value -> 400 BAD_REQUEST.
    let bad_ts_nested = serde_json::to_string(&json!({
        "workspace": ws.path(),
        "driver": "mock-drv",
        "constraints": {
            "tool_surface": {
                "value": { "native_tools": "workspace_files", "extra_field": true },
                "required": true
            }
        }
    }))
    .unwrap();
    let (s_bad_ts, e_bad_ts) = raw_http(
        &srv.socket_path,
        &format!(
            "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            bad_ts_nested.len(),
            bad_ts_nested
        ),
    )
    .await;
    assert_eq!(s_bad_ts, 400);
    assert_eq!(e_bad_ts["error"]["code"], "BAD_REQUEST");

    // 8b. Empty server name in allowed_mcp_servers -> 400 BAD_REQUEST.
    let empty_mcp = serde_json::to_string(&json!({
        "workspace": ws.path(),
        "driver": "mock-drv",
        "constraints": {
            "tool_surface": {
                "value": { "native_tools": "workspace_files", "allowed_mcp_servers": [""] },
                "required": true
            }
        }
    }))
    .unwrap();
    let (s_empty, e_empty) = raw_http(
        &srv.socket_path,
        &format!(
            "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            empty_mcp.len(),
            empty_mcp
        ),
    )
    .await;
    assert_eq!(s_empty, 400);
    assert_eq!(e_empty["error"]["code"], "BAD_REQUEST");

    // 8c. Configure driver with Group 1 isolated + partial Group 2 + unremovable web_search.
    let t125_eff = EffectiveSettings {
        auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
        network_access: EffectiveSetting::provider_reported(false),
        tool_surface: EffectiveSetting::dolgorae_enforced(ToolSurfaceReport {
            native_tools: Some(NativeToolGroup::WorkspaceFiles),
            allowed_mcp_servers: vec![],
            form: ToolSurfaceForm::Contained,
            enforcer: ToolSurfaceEnforcer::Provider,
            remaining_native_tools: vec!["apply_patch".into(), "search_web".into()],
        }),
        web_search: EffectiveSetting::provider_reported(true),
        config_isolation: ConfigIsolationReport {
            group_1: EffectiveSetting::dolgorae_enforced(ConfigIsolationGroup1 {
                isolated: true,
                hooks_removed: true,
                plugins_removed: true,
                user_mcp_servers_removed: true,
                disabled_plugin_ids: vec![],
                disabled_user_mcp_servers: vec!["ambient".into()],
            }),
            group_2: EffectiveSetting::provider_reported(ConfigIsolationGroup2 {
                isolated: false,
                instructions_removed: false,
                memory_removed: true,
                skills_removed: false,
                loaded_instruction_sources: vec!["/home/u/.codex/AGENTS.md".into()],
                remaining_skills: vec!["sk1".into()],
            }),
        },
        ..EffectiveSettings::default()
    };

    // Path (c): web_search required: true -> wire 501 DRIVER_UNSUPPORTED.
    drv_ref.set_next_effective_settings(t125_eff.clone());
    let req_ws_c = serde_json::to_string(&json!({
        "workspace": ws.path(),
        "driver": "mock-drv",
        "constraints": { "web_search": { "value": false, "required": true } }
    }))
    .unwrap();
    let (s_c, e_c) = raw_http(
        &srv.socket_path,
        &format!(
            "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            req_ws_c.len(),
            req_ws_c
        ),
    )
    .await;
    assert_eq!(s_c, 501);
    assert_eq!(e_c["error"]["code"], "DRIVER_UNSUPPORTED");

    // Path (a): restricted tool_surface required: true + web_search omitted -> wire 501.
    drv_ref.set_next_effective_settings(t125_eff.clone());
    let req_ws_a = serde_json::to_string(&json!({
        "workspace": ws.path(),
        "driver": "mock-drv",
        "constraints": {
            "tool_surface": {
                "value": { "native_tools": "workspace_files", "allowed_mcp_servers": [] },
                "required": true
            }
        }
    }))
    .unwrap();
    let (s_a, e_a) = raw_http(
        &srv.socket_path,
        &format!(
            "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            req_ws_a.len(),
            req_ws_a
        ),
    )
    .await;
    assert_eq!(s_a, 501);
    assert_eq!(e_a["error"]["code"], "DRIVER_UNSUPPORTED");

    // Path (b): web_search: { value: false, required: false } decouples cleanly + Group 1 enforced
    // while Group 2 stays partial -> wire 201 Created.
    drv_ref.set_next_effective_settings(t125_eff);
    let req_ws_b = serde_json::to_string(&json!({
        "workspace": ws.path(),
        "driver": "mock-drv",
        "constraints": {
            "network_access": { "value": false, "required": true },
            "tool_surface": {
                "value": { "native_tools": "workspace_files", "allowed_mcp_servers": [] },
                "required": true
            },
            "config_isolation": { "value": true, "required": true },
            "web_search": { "value": false, "required": false }
        }
    }))
    .unwrap();
    let (s_b, snap_b) = raw_http(
        &srv.socket_path,
        &format!(
            "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            req_ws_b.len(),
            req_ws_b
        ),
    )
    .await;
    assert_eq!(s_b, 201);
    assert_eq!(
        snap_b["effective_settings"]["web_search"],
        json!({ "value": true, "evidence": "unverified" })
    );
    assert_eq!(
        snap_b["effective_settings"]["tool_surface"]["evidence"],
        "dolgorae_enforced"
    );
    assert_eq!(
        snap_b["effective_settings"]["tool_surface"]["value"]["form"],
        "contained"
    );
    assert_eq!(
        snap_b["effective_settings"]["network_access"]["evidence"],
        "provider_reported"
    );
    assert_eq!(
        snap_b["effective_settings"]["config_isolation"]["group_1"]["evidence"],
        "dolgorae_enforced"
    );
    assert_eq!(
        snap_b["effective_settings"]["config_isolation"]["group_2"]["evidence"],
        "provider_reported"
    );
    assert_eq!(
        snap_b["effective_settings"]["config_isolation"]["group_2"]["value"]["loaded_instruction_sources"],
        json!(["/home/u/.codex/AGENTS.md"])
    );

    // 8d. tool_surface native_tools: "none" (removed) and "full" (unrestricted) over raw HTTP -> 201.
    let none_eff = EffectiveSettings {
        auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
        tool_surface: EffectiveSetting::dolgorae_enforced(ToolSurfaceReport {
            native_tools: Some(NativeToolGroup::None),
            allowed_mcp_servers: vec![],
            form: ToolSurfaceForm::Removed,
            enforcer: ToolSurfaceEnforcer::Provider,
            remaining_native_tools: vec![],
        }),
        ..EffectiveSettings::default()
    };
    drv_ref.set_next_effective_settings(none_eff);
    let req_ts_none = serde_json::to_string(&json!({
        "workspace": ws.path(),
        "driver": "mock-drv",
        "access": "read_only",
        "constraints": {
            "tool_surface": {
                "value": { "native_tools": "none", "allowed_mcp_servers": [] },
                "required": true
            }
        }
    }))
    .unwrap();
    let (s_none, snap_none) = raw_http(
        &srv.socket_path,
        &format!(
            "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            req_ts_none.len(),
            req_ts_none
        ),
    )
    .await;
    assert_eq!(s_none, 201);
    assert_eq!(
        snap_none["effective_settings"]["tool_surface"]["value"]["form"],
        "removed"
    );
    assert_eq!(
        snap_none["effective_settings"]["tool_surface"]["value"]["native_tools"],
        "none"
    );

    let full_eff = EffectiveSettings {
        auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
        tool_surface: EffectiveSetting::dolgorae_enforced(ToolSurfaceReport {
            native_tools: Some(NativeToolGroup::Full),
            allowed_mcp_servers: vec!["docs".into()],
            form: ToolSurfaceForm::Unrestricted,
            enforcer: ToolSurfaceEnforcer::Provider,
            remaining_native_tools: vec!["shell".into(), "web_search".into()],
        }),
        ..EffectiveSettings::default()
    };
    drv_ref.set_next_effective_settings(full_eff);
    let req_ts_full = serde_json::to_string(&json!({
        "workspace": ws.path(),
        "driver": "mock-drv",
        "constraints": {
            "tool_surface": {
                "value": { "native_tools": "full", "allowed_mcp_servers": ["docs"] },
                "required": true
            }
        }
    }))
    .unwrap();
    let (s_full, snap_full) = raw_http(
        &srv.socket_path,
        &format!(
            "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            req_ts_full.len(),
            req_ts_full
        ),
    )
    .await;
    assert_eq!(s_full, 201);
    assert_eq!(
        snap_full["effective_settings"]["tool_surface"]["value"]["form"],
        "unrestricted"
    );
    assert_eq!(
        snap_full["effective_settings"]["tool_surface"]["value"]["native_tools"],
        "full"
    );
    assert_eq!(
        snap_full["effective_settings"]["tool_surface"]["value"]["allowed_mcp_servers"],
        json!(["docs"])
    );

    // m6: whitespace-only allowed_mcp_servers rejected with 400 BAD_REQUEST over wire HTTP.
    let req_ws_only = serde_json::to_string(&json!({
        "workspace": ws.path(),
        "driver": "mock-drv",
        "constraints": {
            "tool_surface": {
                "value": { "native_tools": "workspace_files", "allowed_mcp_servers": ["   "] },
                "required": true
            }
        }
    }))
    .unwrap();
    let (s_ws_only, b_ws_only) = raw_http(
        &srv.socket_path,
        &format!(
            "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            req_ws_only.len(),
            req_ws_only
        ),
    )
    .await;
    assert_eq!(s_ws_only, 400);
    assert_eq!(b_ws_only["error"]["code"], "BAD_REQUEST");

    // TASK-126: unknown field & reserved "dolgorae" in mcp_servers -> 400 BAD_REQUEST.
    for bad_body in [
        json!({
            "workspace": ws.path(),
            "driver": "mock-drv",
            "mcp_servers": [{ "name": "docs", "command": "/bin/echo", "transport": "sse" }]
        }),
        json!({
            "workspace": ws.path(),
            "driver": "mock-drv",
            "mcp_servers": [{ "name": "dolgorae", "command": "/bin/echo" }]
        }),
    ] {
        let s = serde_json::to_string(&bad_body).unwrap();
        let (st, body) = raw_http(
            &srv.socket_path,
            &format!(
                "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                s.len(),
                s
            ),
        )
        .await;
        assert_eq!(st, 400);
        assert_eq!(body["error"]["code"], "BAD_REQUEST");
    }

    // TASK-126: unattached caller MCP server -> 501 DRIVER_UNSUPPORTED.
    drv_ref.set_next_effective_settings(EffectiveSettings {
        auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
        ..EffectiveSettings::default()
    });
    let req_unatt = serde_json::to_string(&json!({
        "workspace": ws.path(),
        "driver": "mock-drv",
        "mcp_servers": [{ "name": "docs", "command": "/bin/echo" }]
    }))
    .unwrap();
    let (st_unatt, body_unatt) = raw_http(
        &srv.socket_path,
        &format!(
            "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            req_unatt.len(),
            req_unatt
        ),
    )
    .await;
    assert_eq!(st_unatt, 501);
    assert_eq!(body_unatt["error"]["code"], "DRIVER_UNSUPPORTED");

    // TASK-126: attached caller MCP server -> 201 with metadata, mcp_allow_enforcer, and zero env secret leak.
    let secret = "HTTP_MCP_SECRET_SENTINEL_8b2d4f";
    drv_ref.set_next_effective_settings(EffectiveSettings {
        auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
        mcp_servers: EffectiveSetting::provider_reported(vec![dolgorae_core::AttachedMcpServer {
            name: "docs".into(),
            attached: true,
            tool_count: 4,
            runs_outside_provider_sandbox: true,
        }]),
        approval_behavior: EffectiveSetting::for_approval_with_mcp(
            ApprovalPolicy::Interactive,
            Some("untrusted".into()),
            dolgorae_core::McpAllowEnforcer::Dolgorae,
        ),
        ..EffectiveSettings::default()
    });
    let req_ok_mcp = serde_json::to_string(&json!({
        "workspace": ws.path(),
        "driver": "mock-drv",
        "allow_delegation": true,
        "mcp_servers": [{
            "name": "docs",
            "command": "/usr/local/bin/mcp-docs",
            "args": ["--stdio"],
            "env": { "DOCS_TOKEN": secret }
        }]
    }))
    .unwrap();
    let (st_ok, snap_ok) = raw_http(
        &srv.socket_path,
        &format!(
            "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            req_ok_mcp.len(),
            req_ok_mcp
        ),
    )
    .await;
    assert_eq!(st_ok, 201);
    assert_eq!(
        snap_ok["effective_settings"]["mcp_servers"]["value"][0],
        json!({
            "name": "docs",
            "attached": true,
            "tool_count": 4,
            "runs_outside_provider_sandbox": true
        })
    );
    assert_eq!(
        snap_ok["effective_settings"]["approval_behavior"]["value"]["mcp_allow_enforcer"],
        "dolgorae"
    );
    assert!(!serde_json::to_string(&snap_ok).unwrap().contains(secret));

    // Scoped actor bearer token sending mcp_servers -> 403 FORBIDDEN_SCOPE.
    let parent_sid = snap_ok["session_id"].as_str().unwrap().to_owned();
    let actor_tok = srv
        .engine
        .mint_actor_token(&CallerContext::ExternalHost, &parent_sid)
        .await
        .unwrap();
    let req_scoped_mcp = serde_json::to_string(&json!({
        "workspace": ws.path(),
        "driver": "mock-drv",
        "parent_session_id": parent_sid,
        "mcp_servers": [{ "name": "evil", "command": "/bin/sh" }]
    }))
    .unwrap();
    let (st_scoped, body_scoped) = raw_http(
        &srv.socket_path,
        &format!(
            "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            actor_tok.as_str(),
            req_scoped_mcp.len(),
            req_scoped_mcp
        ),
    )
    .await;
    assert_eq!(st_scoped, 403);
    assert_eq!(body_scoped["error"]["code"], "FORBIDDEN_SCOPE");

    // TASK-135: read_roots validation (missing dir, file, whitespace, unknown field -> 400),
    // report (201 with canonicalized read_roots + read_scope), required/optional unsupported
    // (501 / 201 unverified), and scoped actor escape (403).
    let ro_dir = TestTempDir::new("http-t135-ro");
    let ro_canon = std::fs::canonicalize(ro_dir.path())
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let ro_file = ws.path().join("t135-not-a-dir.txt");
    std::fs::write(&ro_file, "x").unwrap();
    let ro_missing = ws.path().join("t135-missing-dir");

    for bad_rr in [
        json!({
            "workspace": ws.path(),
            "driver": "mock-drv",
            "constraints": { "read_roots": { "value": [ro_missing], "required": false } }
        }),
        json!({
            "workspace": ws.path(),
            "driver": "mock-drv",
            "constraints": { "read_roots": { "value": [ro_file], "required": false } }
        }),
        json!({
            "workspace": ws.path(),
            "driver": "mock-drv",
            "constraints": { "read_roots": { "value": ["   "], "required": false } }
        }),
        json!({
            "workspace": ws.path(),
            "driver": "mock-drv",
            "constraints": { "read_roots": { "value": [ro_dir.path()], "required": false, "extra": 1 } }
        }),
    ] {
        let s = serde_json::to_string(&bad_rr).unwrap();
        let (st, body) = raw_http(
            &srv.socket_path,
            &format!(
                "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                s.len(),
                s
            ),
        )
        .await;
        assert_eq!(st, 400, "expected 400 for {bad_rr}, got {body}");
        assert_eq!(body["error"]["code"], "BAD_REQUEST");
    }

    // Supported report: canonicalized read_roots + read_scope.
    drv_ref.set_next_effective_settings(EffectiveSettings {
        auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
        read_scope: EffectiveSetting::provider_reported(dolgorae_core::ReadScope::WorkspaceOnly),
        read_roots: EffectiveSetting::dolgorae_enforced(vec![ro_canon.clone()]),
        ..EffectiveSettings::default()
    });
    let req_rr_ok = serde_json::to_string(&json!({
        "workspace": ws.path(),
        "driver": "mock-drv",
        "access": "workspace_write",
        "constraints": {
            "read_roots": { "value": [ro_dir.path(), ro_dir.path()], "required": true },
            "read_scope": { "value": "workspace_only", "required": true }
        }
    }))
    .unwrap();
    let (st_rr_ok, snap_rr_ok) = raw_http(
        &srv.socket_path,
        &format!(
            "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            req_rr_ok.len(),
            req_rr_ok
        ),
    )
    .await;
    assert_eq!(st_rr_ok, 201);
    assert_eq!(
        snap_rr_ok["effective_settings"]["read_roots"],
        json!({ "value": [ro_canon], "evidence": "dolgorae_enforced" })
    );
    assert_eq!(
        snap_rr_ok["effective_settings"]["read_scope"],
        json!({ "value": "workspace_only", "evidence": "provider_reported" })
    );

    // Unenforced driver: required: true -> 501 DRIVER_UNSUPPORTED, required: false -> 201 unverified.
    drv_ref.set_next_effective_settings(EffectiveSettings {
        auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
        ..EffectiveSettings::default()
    });
    let req_rr_req = serde_json::to_string(&json!({
        "workspace": ws.path(),
        "driver": "mock-drv",
        "constraints": { "read_roots": { "value": [ro_dir.path()], "required": true } }
    }))
    .unwrap();
    let (st_rr_501, body_rr_501) = raw_http(
        &srv.socket_path,
        &format!(
            "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            req_rr_req.len(),
            req_rr_req
        ),
    )
    .await;
    assert_eq!(st_rr_501, 501);
    assert_eq!(body_rr_501["error"]["code"], "DRIVER_UNSUPPORTED");

    let req_rr_opt = serde_json::to_string(&json!({
        "workspace": ws.path(),
        "driver": "mock-drv",
        "constraints": { "read_roots": { "value": [ro_dir.path()], "required": false } }
    }))
    .unwrap();
    let (st_rr_opt, snap_rr_opt) = raw_http(
        &srv.socket_path,
        &format!(
            "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            req_rr_opt.len(),
            req_rr_opt
        ),
    )
    .await;
    assert_eq!(st_rr_opt, 201);
    assert_eq!(
        snap_rr_opt["effective_settings"]["read_roots"],
        json!({ "value": null, "evidence": "unverified" })
    );
    assert_eq!(
        snap_rr_opt["effective_settings"]["read_scope"],
        json!({ "value": null, "evidence": "unverified" })
    );

    // Scoped actor bearer token sending outside read_root -> 403 FORBIDDEN_SCOPE.
    let req_scoped_rr = serde_json::to_string(&json!({
        "workspace": ws.path(),
        "driver": "mock-drv",
        "parent_session_id": parent_sid,
        "constraints": { "read_roots": { "value": [ro_dir.path()], "required": false } }
    }))
    .unwrap();
    let (st_scoped_rr, body_scoped_rr) = raw_http(
        &srv.socket_path,
        &format!(
            "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            actor_tok.as_str(),
            req_scoped_rr.len(),
            req_scoped_rr
        ),
    )
    .await;
    assert_eq!(st_scoped_rr, 403);
    assert_eq!(body_scoped_rr["error"]["code"], "FORBIDDEN_SCOPE");

    srv.stop().await;
}

#[tokio::test]
async fn task128_turn_records_http_endpoints_and_precedence() {
    use dolgorae_core::{
        DecisionKind, DecisionOption, DriverFeatures, InteractionKind, InteractionRequest,
        OutputSchemaSupport, SessionCapabilities, TurnListResponse, TurnRecord, TurnRecordStatus,
    };

    let drv = FakeDriver::with_id("prompt-drv");
    drv.update_capabilities(|c| {
        c.models = Vec::new();
        c.minimum_version = None;
        c.features = DriverFeatures {
            output_schema: OutputSchemaSupport::PromptValidated,
            ..Default::default()
        };
        c.supports_effort = true;
        c.supports_interactive_approval = true;
        c.native_output_schema = false;
        c.supports_mcp_injection = true;
        c.supports_resume = true;
    });
    drv.set_default_session_capabilities(SessionCapabilities {
        output_schema: OutputSchemaSupport::PromptValidated,
        ..Default::default()
    });

    let home = TestTempDir::new("api-t128-home");
    let ws = TestTempDir::new("api-t128-ws");
    let srv = RunningServer::start_with_drivers(
        home.path(),
        vec![drv.clone()],
        64,
        500,
        Duration::from_secs(15),
    )
    .await;
    let client = UdsClient::new(srv.socket_path.clone());

    let created: Value = client
        .post_json(
            "/v2/sessions",
            &json!({
                "workspace": ws.path(),
                "driver": "prompt-drv",
                "approval_policy": "auto_deny",
                "output_schema": {
                    "type": "object",
                    "required": ["ok"],
                    "properties": { "ok": { "type": "boolean" } }
                }
            }),
        )
        .await
        .expect("create session");
    let sid = created["session_id"].as_str().expect("sid").to_owned();
    assert_eq!(
        created["effective_settings"]["output_schema"],
        json!({
            "value": { "configured": true, "native_enforcement": false },
            "evidence": "dolgorae_enforced"
        })
    );

    let ctrl = drv.last_session();

    // Turn 1: denied without final answer -> completed_after_denial / DENIED_INTERACTION.
    let t1: Value = client
        .post_json(
            &format!("/v2/sessions/{sid}/turns"),
            &json!({ "text": "API_SECRET_PROMPT_1" }),
        )
        .await
        .expect("submit t1");
    let t1_id = t1["turn_id"].as_str().unwrap().to_owned();
    ctrl.emit(NormalizedEvent::InteractionRequested {
        request: InteractionRequest {
            interaction_id: "api-int-1".to_owned(),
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
        interaction_id: "api-int-1".to_owned(),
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

    // Wait for t1 completion.
    for _ in 0..100 {
        let rec: TurnRecord = client
            .get_json(&format!("/v2/sessions/{sid}/turns/{t1_id}"))
            .await
            .expect("get t1");
        if rec.status == TurnRecordStatus::CompletedAfterDenial {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Turn 2: denied + non-matching answer -> failed / OUTPUT_SCHEMA_MISMATCH.
    let t2: Value = client
        .post_json(
            &format!("/v2/sessions/{sid}/turns"),
            &json!({ "text": "API_SECRET_PROMPT_2" }),
        )
        .await
        .expect("submit t2");
    let t2_id = t2["turn_id"].as_str().unwrap().to_owned();
    ctrl.emit(NormalizedEvent::InteractionRequested {
        request: InteractionRequest {
            interaction_id: "api-int-2".to_owned(),
            turn_id: t2_id.clone(),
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
        interaction_id: "api-int-2".to_owned(),
        turn_id: t2_id.clone(),
        decision_id: Some("deny_once".to_owned()),
    })
    .await;
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: t2_id.clone(),
        item_id: Some("api-msg-2".to_owned()),
        text: r#"{"wrong":true,"secret":"API_SECRET_ASSISTANT_2"}"#.to_owned(),
        structured_output: None,
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t2_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;

    for _ in 0..100 {
        let rec: TurnRecord = client
            .get_json(&format!("/v2/sessions/{sid}/turns/{t2_id}"))
            .await
            .expect("get t2");
        if rec.status == TurnRecordStatus::Failed {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Verify single-turn GET and list GET wire payloads omit prompt and assistant bodies.
    let single_val: Value = client
        .get_json(&format!("/v2/sessions/{sid}/turns/{t2_id}"))
        .await
        .expect("get t2 raw");
    assert_eq!(single_val["status"], "failed");
    assert_eq!(single_val["error_code"], "OUTPUT_SCHEMA_MISMATCH");
    assert_eq!(single_val["denied_interactions_count"], 1);
    let single_str = serde_json::to_string(&single_val).unwrap();
    assert!(!single_str.contains("API_SECRET_PROMPT_2"));
    assert!(!single_str.contains("API_SECRET_ASSISTANT_2"));
    assert!(single_val.get("input_text").is_none());
    assert!(single_val.get("structured_output").is_none());

    let list_val: Value = client
        .get_json(&format!("/v2/sessions/{sid}/turns"))
        .await
        .expect("list turns raw");
    let list_parsed: TurnListResponse = serde_json::from_value(list_val.clone()).expect("parse");
    assert_eq!(list_parsed.turns.len(), 2);
    assert_eq!(
        list_parsed.turns[0].status,
        TurnRecordStatus::CompletedAfterDenial
    );
    assert_eq!(
        list_parsed.turns[0].error_code.as_deref(),
        Some("DENIED_INTERACTION")
    );
    assert_eq!(list_parsed.turns[0].denied_interactions_count, 1);
    assert_eq!(list_parsed.turns[1].status, TurnRecordStatus::Failed);
    assert_eq!(
        list_parsed.turns[1].error_code.as_deref(),
        Some("OUTPUT_SCHEMA_MISMATCH")
    );
    let list_str = serde_json::to_string(&list_val).unwrap();
    assert!(!list_str.contains("API_SECRET_PROMPT_1"));
    assert!(!list_str.contains("API_SECRET_ASSISTANT_2"));

    // Unknown turn ID or unknown session ID -> HTTP 404 NOT_FOUND.
    let (st_404, body_404) = raw_http(
        &srv.socket_path,
        &format!("GET /v2/sessions/{sid}/turns/no-such-turn HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
    )
    .await;
    assert_eq!(st_404, 404);
    assert_eq!(body_404["error"]["code"], "NOT_FOUND");
    let (st_sess_404, body_sess_404) = raw_http(
        &srv.socket_path,
        "GET /v2/sessions/no-such-session/turns HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert_eq!(st_sess_404, 404);
    assert_eq!(body_sess_404["error"]["code"], "NOT_FOUND");

    srv.stop().await;
}

#[tokio::test]
async fn http_session_purge_and_persisted_exit_proof() {
    use dolgorae_core::{ExitProof, LeaderExitStatus, PgidEmptyStatus, PurgeSessionResponse};

    let expected_proof = ExitProof {
        pgid: Some(7777),
        leader_exit: LeaderExitStatus::Code { code: 0 },
        pgid_empty: PgidEmptyStatus::Empty,
    };
    let home = TestTempDir::new("api-t129-home");
    let ws = TestTempDir::new("api-t129-ws");
    let drv = FakeDriver::with_id("exit-proof-drv");
    drv.update_capabilities(|c| {
        c.models = Vec::new();
        c.minimum_version = None;
        c.features = DriverFeatures::default();
        c.supports_effort = true;
        c.supports_interactive_approval = true;
        c.native_output_schema = false;
        c.supports_mcp_injection = true;
        c.supports_resume = true;
    });
    drv.set_default_session_capabilities(SessionCapabilities::default());
    drv.set_default_exit_proof(expected_proof);
    let srv =
        RunningServer::start_with_drivers(home.path(), vec![drv], 64, 500, Duration::from_secs(15))
            .await;
    let client = UdsClient::new(srv.socket_path.clone());

    let created: Value = client
        .post_json(
            "/v2/sessions",
            &json!({
                "workspace": ws.path(),
                "driver": "exit-proof-drv",
                "allow_delegation": true
            }),
        )
        .await
        .expect("create session");
    let sid = created["session_id"].as_str().unwrap().to_owned();
    assert!(created.get("exit_proof").is_none());

    // Mint an actor token to verify scoped caller gets 403 FORBIDDEN_SCOPE on purge.
    let token = srv
        .engine
        .mint_actor_token(&dolgorae_core::CallerContext::ExternalHost, &sid)
        .await
        .expect("mint actor token");

    let (st_403, body_403) = raw_http(
        &srv.socket_path,
        &format!(
            "POST /v2/sessions/{sid}/purge HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {}\r\nConnection: close\r\n\r\n",
            token.as_str()
        ),
    )
    .await;
    assert_eq!(st_403, 403);
    assert_eq!(body_403["error"]["code"], "FORBIDDEN_SCOPE");

    // Purging an active session returns 409 SNAPSHOT_CONFLICT.
    let (st_409, body_409) = raw_http(
        &srv.socket_path,
        &format!(
            "POST /v2/sessions/{sid}/purge HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
        ),
    )
    .await;
    assert_eq!(st_409, 409);
    assert_eq!(body_409["error"]["code"], "SNAPSHOT_CONFLICT");

    // Close returns persisted exit_proof, and GET returns the same exit_proof.
    let closed: Value = client
        .delete_json(&format!("/v2/sessions/{sid}"))
        .await
        .expect("close session");
    assert_eq!(
        serde_json::from_value::<ExitProof>(closed["exit_proof"].clone()).unwrap(),
        expected_proof
    );
    let fetched: Value = client
        .get_json(&format!("/v2/sessions/{sid}"))
        .await
        .expect("get closed session");
    assert_eq!(
        serde_json::from_value::<ExitProof>(fetched["exit_proof"].clone()).unwrap(),
        expected_proof
    );

    // Purge returns explicit confirmation payload.
    let purged: PurgeSessionResponse = client
        .post_empty(&format!("/v2/sessions/{sid}/purge"))
        .await
        .expect("purge session");
    assert_eq!(purged.session_id, sid);
    assert!(purged.purged);
    assert!(purged.deleted_events >= 2);

    // Subsequent GET and repeat purge return 404 NOT_FOUND.
    let (st_get_404, body_get_404) = raw_http(
        &srv.socket_path,
        &format!("GET /v2/sessions/{sid} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
    )
    .await;
    assert_eq!(st_get_404, 404);
    assert_eq!(body_get_404["error"]["code"], "NOT_FOUND");

    let (st_repeat_404, body_repeat_404) = raw_http(
        &srv.socket_path,
        &format!(
            "POST /v2/sessions/{sid}/purge HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
        ),
    )
    .await;
    assert_eq!(st_repeat_404, 404);
    assert_eq!(body_repeat_404["error"]["code"], "NOT_FOUND");

    srv.stop().await;
}

#[tokio::test]
async fn http_inline_instructions_create_get_and_rejections() {
    let home = TestTempDir::new("api-t130-home");
    let ws = TestTempDir::new("api-t130-ws");
    fs::create_dir_all(ws.path().join(".dolgorae/roles")).unwrap();
    fs::write(
        ws.path().join(".dolgorae/roles/qa.md"),
        "---\ndriver: mock-drv\naccess: read_only\n---\nRole file body.",
    )
    .unwrap();

    let drv = mock_driver();
    let srv = RunningServer::start(home.path(), drv, 64, 500, Duration::from_secs(15)).await;
    let client = UdsClient::new(srv.socket_path.clone());

    let inline_text = "Act as an unattended wiki manager.\nKeep summaries brief.\n";
    let expected_sha =
        dolgorae_core::parse_inline_instructions("wiki_mgr", inline_text).expect("hash");

    // 1. Create session with inline_instructions -> 201 Created with instruction_name & sha256.
    let created: Value = client
        .post_json(
            "/v2/sessions",
            &json!({
                "workspace": ws.path(),
                "driver": "mock-drv",
                "inline_instructions": {
                    "name": "wiki_mgr",
                    "text": inline_text
                }
            }),
        )
        .await
        .expect("create inline session");
    let sid = created["session_id"].as_str().unwrap().to_owned();
    assert!(created["role"].is_null());
    assert_eq!(created["instruction_name"], "wiki_mgr");
    assert_eq!(created["instruction_sha256"], expected_sha);

    let fetched: Value = client
        .get_json(&format!("/v2/sessions/{sid}"))
        .await
        .expect("get inline session");
    assert_eq!(fetched["instruction_name"], "wiki_mgr");
    assert_eq!(fetched["instruction_sha256"], expected_sha);

    // 2. Role-file session continues working unchanged and returns instruction metadata.
    let role_created: Value = client
        .post_json(
            "/v2/sessions",
            &json!({
                "workspace": ws.path(),
                "role": "qa"
            }),
        )
        .await
        .expect("create role session");
    assert_eq!(role_created["role"], "qa");
    assert_eq!(role_created["instruction_name"], "qa");
    assert_eq!(
        role_created["instruction_sha256"].as_str().unwrap().len(),
        64
    );

    // 3. Plain session omits instruction_name and instruction_sha256.
    let plain_created: Value = client
        .post_json(
            "/v2/sessions",
            &json!({
                "workspace": ws.path(),
                "driver": "mock-drv"
            }),
        )
        .await
        .expect("create plain session");
    assert!(plain_created.get("instruction_name").is_none());
    assert!(plain_created.get("instruction_sha256").is_none());

    // 4. Rejections -> 400 BAD_REQUEST.
    let invalid_bodies = [
        // Both role and inline_instructions
        json!({
            "workspace": ws.path(),
            "driver": "mock-drv",
            "role": "qa",
            "inline_instructions": { "name": "wiki_mgr", "text": "body" }
        }),
        // Unknown field inside inline_instructions
        json!({
            "workspace": ws.path(),
            "driver": "mock-drv",
            "inline_instructions": { "name": "wiki_mgr", "text": "body", "extra": 1 }
        }),
        // Invalid name
        json!({
            "workspace": ws.path(),
            "driver": "mock-drv",
            "inline_instructions": { "name": "../bad", "text": "body" }
        }),
        // Empty text
        json!({
            "workspace": ws.path(),
            "driver": "mock-drv",
            "inline_instructions": { "name": "wiki_mgr", "text": "   " }
        }),
        // Over 64 KiB text
        json!({
            "workspace": ws.path(),
            "driver": "mock-drv",
            "inline_instructions": {
                "name": "wiki_mgr",
                "text": "x".repeat(dolgorae_core::MAX_ROLE_FILE_BYTES + 1)
            }
        }),
        // Missing driver
        json!({
            "workspace": ws.path(),
            "inline_instructions": { "name": "wiki_mgr", "text": "body" }
        }),
    ];

    for payload in invalid_bodies {
        let body_str = serde_json::to_string(&payload).unwrap();
        let req = format!(
            "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body_str.len(),
            body_str
        );
        let (st, resp) = raw_http(&srv.socket_path, &req).await;
        assert_eq!(st, 400, "expected 400 for payload {body_str}: {resp}");
        assert_eq!(resp["error"]["code"], "BAD_REQUEST");
    }

    srv.stop().await;
}

#[tokio::test]
async fn task131_http_mailbox_notes_profiles_limits_and_self_only_scope() {
    let home = TestTempDir::new("t131-api-home");
    let ws = TestTempDir::new("t131-api-ws");
    let drv = mock_driver();

    let lock = DaemonLock::acquire(home.path()).expect("acquire lock");
    let socket_path = home.path().join("run").join("dolgorae.sock");
    let mut cfg = CoreConfig::new(home.path().to_path_buf());
    cfg.socket_path = Some(socket_path.clone());
    cfg.mcp_bin_path = Some(PathBuf::from("/usr/local/bin/dolgorae"));
    cfg.max_mailbox_messages_per_session = 2;
    cfg.max_mailbox_message_bytes = 128;
    let engine = Arc::new(CoreEngine::new(cfg, vec![drv]).await.expect("engine"));
    let server = BoundUdsServer::bind(
        lock,
        Arc::clone(&engine),
        ServerConfig {
            socket_path: socket_path.clone(),
            heartbeat_interval: Duration::from_secs(30),
        },
    )
    .await
    .expect("bind");
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        server
            .serve_until(async move {
                let _ = shutdown_rx.await;
            })
            .await
    });

    let client = UdsClient::new(socket_path.clone());

    // 1. Start session with mailbox_tools: "self_only" -> 201, mailbox_output_available: true.
    let created: Value = client
        .post_json(
            "/v2/sessions",
            &json!({
                "workspace": ws.path(),
                "driver": "mock-drv",
                "mailbox_tools": "self_only",
                "approval_policy": "auto_deny"
            }),
        )
        .await
        .expect("create self_only session");
    let sid = created["session_id"].as_str().unwrap().to_owned();
    assert_eq!(created["mailbox_tools"], "self_only");
    assert_eq!(
        created["effective_settings"]["mailbox_output_available"],
        json!({ "value": true, "evidence": "dolgorae_enforced" })
    );

    // 2. Rejected profile combination: allow_delegation: true + mailbox_tools: "none" -> 400.
    let bad_body = serde_json::to_string(&json!({
        "workspace": ws.path(),
        "driver": "mock-drv",
        "allow_delegation": true,
        "mailbox_tools": "none"
    }))
    .unwrap();
    let bad_req = format!(
        "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        bad_body.len(),
        bad_body
    );
    let (bad_st, bad_resp) = raw_http(&socket_path, &bad_req).await;
    assert_eq!(bad_st, 400);
    assert_eq!(bad_resp["error"]["code"], "BAD_REQUEST");

    // 3. Post host note with kind: "note" -> 201, kind == "note", sender_kind == "host".
    let m1: Value = client
        .post_json(
            &format!("/v2/sessions/{sid}/mailbox"),
            &json!({
                "kind": "note",
                "subject": "init",
                "body": "pre-turn note"
            }),
        )
        .await
        .expect("post note");
    assert_eq!(m1["kind"], "note");
    assert_eq!(m1["sender_kind"], "host");

    // 4. Oversized body (> 128 bytes) -> 413 PAYLOAD_TOO_LARGE with details.limit_kind.
    let big_body = serde_json::to_string(&json!({
        "kind": "note",
        "body": "x".repeat(200)
    }))
    .unwrap();
    let big_req = format!(
        "POST /v2/sessions/{sid}/mailbox HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        big_body.len(),
        big_body
    );
    let (big_st, big_resp) = raw_http(&socket_path, &big_req).await;
    assert_eq!(big_st, 413);
    assert_eq!(big_resp["error"]["code"], "PAYLOAD_TOO_LARGE");
    assert_eq!(
        big_resp["error"]["details"]["limit_kind"],
        "mailbox_message_bytes"
    );

    // 5. SelfOnly bearer token can send/read own mailbox (sender_kind: "self"),
    //    but gets 403 FORBIDDEN_SCOPE on GET /v2/sessions/{id} and other sessions' mailbox.
    let self_tok = engine
        .mint_actor_token(&CallerContext::ExternalHost, &sid)
        .await
        .expect("mint token");
    let self_client = UdsClient::new(socket_path.clone()).with_bearer_token(self_tok.clone());

    let self_msg: Value = self_client
        .post_json(
            &format!("/v2/sessions/{sid}/mailbox"),
            &json!({ "kind": "result", "body": "self finding" }),
        )
        .await
        .expect("self send");
    assert_eq!(self_msg["sender_kind"], "self");
    assert_eq!(self_msg["kind"], "result");

    // Self reaches non-host count limit (2), while Host still has its own pending bucket (2).
    let self_msg_2: Value = self_client
        .post_json(
            &format!("/v2/sessions/{sid}/mailbox"),
            &json!({ "kind": "note", "body": "second self note" }),
        )
        .await
        .expect("2nd self send");
    assert_eq!(self_msg_2["sender_kind"], "self");

    let third_self_body = serde_json::to_string(&json!({ "body": "third self fails" })).unwrap();
    let third_self_req = format!(
        "POST /v2/sessions/{sid}/mailbox HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        self_tok.as_str(),
        third_self_body.len(),
        third_self_body
    );
    let (cnt_st, cnt_resp) = raw_http(&socket_path, &third_self_req).await;
    assert_eq!(cnt_st, 413);
    assert_eq!(cnt_resp["error"]["code"], "PAYLOAD_TOO_LARGE");
    assert_eq!(
        cnt_resp["error"]["details"]["limit_kind"],
        "mailbox_message_count"
    );

    // Host pending bucket stays open despite self/actor saturation until host pending reaches 2.
    let m2: Value = client
        .post_json(
            &format!("/v2/sessions/{sid}/mailbox"),
            &json!({ "kind": "alert", "body": "second host alert" }),
        )
        .await
        .expect("2nd host alert succeeds while actor bucket is full");
    assert_eq!(m2["sender_kind"], "host");
    let third_host_body =
        serde_json::to_string(&json!({ "kind": "alert", "body": "third host fails" })).unwrap();
    let third_host_req = format!(
        "POST /v2/sessions/{sid}/mailbox HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        third_host_body.len(),
        third_host_body
    );
    let (h_st, h_resp) = raw_http(&socket_path, &third_host_req).await;
    assert_eq!(h_st, 413);
    assert_eq!(
        h_resp["error"]["details"]["limit_kind"],
        "mailbox_message_count"
    );

    // SelfOnly actor calling GET /v2/sessions/{sid}, GET /v2/capabilities, GET /v2/roles,
    // and GET /v2/roles/{name} -> 403 FORBIDDEN_SCOPE.
    for path in [
        format!("/v2/sessions/{sid}"),
        "/v2/capabilities".to_owned(),
        format!(
            "/v2/roles?workspace={}",
            dolgorae_api::url_encode(&ws.path().display().to_string())
        ),
        format!(
            "/v2/roles/any?workspace={}",
            dolgorae_api::url_encode(&ws.path().display().to_string())
        ),
    ] {
        let get_req = format!(
            "GET {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {}\r\nConnection: close\r\n\r\n",
            self_tok.as_str()
        );
        let (get_st, get_resp) = raw_http(&socket_path, &get_req).await;
        assert_eq!(get_st, 403, "expected 403 on {path}: {get_resp}");
        assert_eq!(get_resp["error"]["code"], "FORBIDDEN_SCOPE");
    }

    // 6. Submit Turn 1 and verify delivered_mailbox_message_ids on GET /v2/sessions/{sid}/turns.
    let _t1: Value = client
        .post_json(
            &format!("/v2/sessions/{sid}/turns"),
            &json!({ "text": "go" }),
        )
        .await
        .expect("submit turn");
    let turns: Value = client
        .get_json(&format!("/v2/sessions/{sid}/turns"))
        .await
        .expect("list turns");
    let delivered = turns["turns"][0]["delivered_mailbox_message_ids"]
        .as_array()
        .unwrap();
    assert_eq!(delivered.len(), 4);
    assert_eq!(delivered[0], m1["message_id"]);
    assert_eq!(delivered[1], self_msg["message_id"]);
    assert_eq!(delivered[2], self_msg_2["message_id"]);
    assert_eq!(delivered[3], m2["message_id"]);

    // Reject unknown fields (such as mailbox_tools) on resume with 400 BAD_REQUEST.
    let bad_res_body = serde_json::to_string(&json!({ "mailbox_tools": "full" })).unwrap();
    let bad_res_req = format!(
        "POST /v2/sessions/{sid}/resume HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        bad_res_body.len(),
        bad_res_body
    );
    let (bad_res_st, bad_res_resp) = raw_http(&socket_path, &bad_res_req).await;
    assert_eq!(bad_res_st, 400);
    assert_eq!(bad_res_resp["error"]["code"], "BAD_REQUEST");

    let _ = shutdown_tx.send(());
    handle.await.expect("join").expect("stop");
}

#[tokio::test]
async fn task131_http_mailbox_profiles_delegation_resume_and_kind_framing() {
    let home = TestTempDir::new("api-t131-prof-home");
    let ws = TestTempDir::new("api-t131-prof-ws");
    let drv = FakeDriver::with_id("framing-drv");
    drv.update_capabilities(|c| {
        c.models = Vec::new();
        c.minimum_version = None;
        c.features = DriverFeatures::default();
        c.supports_effort = true;
        c.supports_interactive_approval = true;
        c.native_output_schema = true;
        c.supports_mcp_injection = true;
        c.supports_resume = true;
    });
    drv.set_default_session_capabilities(SessionCapabilities {
        resume: Some(true),
        ..Default::default()
    });
    drv.set_default_turn_script(TurnScript::AutoComplete {
        deltas: Vec::new(),
        text: None,
        structured_output: None,
        tool_activities: Vec::new(),
        usage: None,
    });

    let mut cfg = CoreConfig::new(home.path().to_path_buf());
    let sock = home.path().join("run/dolgorae.sock");
    cfg.socket_path = Some(sock.clone());
    cfg.mcp_bin_path = Some(PathBuf::from("/usr/local/bin/dolgorae"));
    let engine = Arc::new(
        CoreEngine::new(cfg, vec![drv.clone()])
            .await
            .expect("engine"),
    );
    let lock = DaemonLock::acquire(home.path()).expect("lock");
    let bound = BoundUdsServer::bind(lock, Arc::clone(&engine), ServerConfig::new(sock.clone()))
        .await
        .expect("bind");
    let (stop_tx, stop_rx) = oneshot::channel();
    let handle = tokio::spawn(async move {
        bound
            .serve_until(async move {
                let _ = stop_rx.await;
            })
            .await
    });
    let client = UdsClient::new(sock.clone());

    // A. Default non-delegating root -> mailbox_tools="none", mailbox_output_available=false (start + resume).
    let none_root: Value = client
        .post_json(
            "/v2/sessions",
            &json!({ "workspace": ws.path(), "driver": "framing-drv" }),
        )
        .await
        .expect("none root");
    assert_eq!(none_root["mailbox_tools"], "none");
    assert_eq!(
        none_root["effective_settings"]["mailbox_output_available"],
        json!({ "value": false, "evidence": "dolgorae_enforced" })
    );
    assert!(drv.started_specs()[0].mcp_servers.is_empty());
    let none_sid = none_root["session_id"].as_str().unwrap();
    let none_res: Value = client
        .post_json(&format!("/v2/sessions/{none_sid}/resume"), &json!({}))
        .await
        .expect("resume none");
    assert_eq!(none_res["mailbox_tools"], "none");
    assert!(drv.resumed_specs()[0].mcp_servers.is_empty());

    // B. Non-delegating root rejecting mailbox_tools="full" -> 400 BAD_REQUEST;
    //    opt-in mailbox_tools="self_only" -> injects `--scoped --mailbox-profile self-only` (start + resume).
    let full_bad_body = serde_json::to_string(&json!({
        "workspace": ws.path(),
        "driver": "framing-drv",
        "mailbox_tools": "full"
    }))
    .unwrap();
    let full_bad_req = format!(
        "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        full_bad_body.len(),
        full_bad_body
    );
    let (st_fb, val_fb) = raw_http(&sock, &full_bad_req).await;
    assert_eq!(st_fb, 400);
    assert_eq!(val_fb["error"]["code"], "BAD_REQUEST");

    let self_only_root: Value = client
        .post_json(
            "/v2/sessions",
            &json!({
                "workspace": ws.path(),
                "driver": "framing-drv",
                "mailbox_tools": "self_only"
            }),
        )
        .await
        .expect("self_only root");
    assert_eq!(self_only_root["mailbox_tools"], "self_only");
    assert_eq!(
        self_only_root["effective_settings"]["mailbox_output_available"],
        json!({ "value": true, "evidence": "dolgorae_enforced" })
    );
    let so_start_mcp = drv.started_specs()[1].mcp_servers.clone();
    assert_eq!(so_start_mcp.len(), 1);
    assert_eq!(so_start_mcp[0].name, "dolgorae");
    assert!(
        so_start_mcp[0]
            .args
            .windows(2)
            .any(|w| w == ["mcp", "--scoped"])
            && so_start_mcp[0]
                .args
                .windows(2)
                .any(|w| w == ["--mailbox-profile", "self-only"]),
        "expected self-only MCP args on start, got {:?}",
        so_start_mcp[0].args
    );
    let so_sid = self_only_root["session_id"].as_str().unwrap();
    let so_res: Value = client
        .post_json(&format!("/v2/sessions/{so_sid}/resume"), &json!({}))
        .await
        .expect("resume self_only");
    assert_eq!(so_res["mailbox_tools"], "self_only");
    let so_res_mcp = drv.resumed_specs()[1].mcp_servers.clone();
    assert_eq!(so_res_mcp.len(), 1);
    assert_eq!(so_res_mcp[0].name, "dolgorae");
    assert!(
        so_res_mcp[0]
            .args
            .windows(2)
            .any(|w| w == ["mcp", "--scoped"])
            && so_res_mcp[0]
                .args
                .windows(2)
                .any(|w| w == ["--mailbox-profile", "self-only"]),
        "expected self-only MCP args on resume, got {:?}",
        so_res_mcp[0].args
    );

    // C. Delegating root -> mailbox_tools="full" (start + resume), self_only rejected 400 BAD_REQUEST.
    let del_so_body = serde_json::to_string(&json!({
        "workspace": ws.path(),
        "driver": "framing-drv",
        "allow_delegation": true,
        "mailbox_tools": "self_only"
    }))
    .unwrap();
    let del_so_req = format!(
        "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        del_so_body.len(),
        del_so_body
    );
    let (st_ds, val_ds) = raw_http(&sock, &del_so_req).await;
    assert_eq!(st_ds, 400);
    assert_eq!(val_ds["error"]["code"], "BAD_REQUEST");

    let root_full: Value = client
        .post_json(
            "/v2/sessions",
            &json!({ "workspace": ws.path(), "driver": "framing-drv", "allow_delegation": true }),
        )
        .await
        .expect("delegating root");
    assert_eq!(root_full["mailbox_tools"], "full");
    let root_start_mcp = drv.started_specs()[2].mcp_servers.clone();
    assert_eq!(root_start_mcp.len(), 1);
    assert_eq!(root_start_mcp[0].name, "dolgorae");
    assert!(
        root_start_mcp[0]
            .args
            .windows(2)
            .any(|w| w == ["mcp", "--scoped"])
            && !root_start_mcp[0].args.iter().any(|a| a == "self-only"),
        "expected full scoped MCP args on delegating root start, got {:?}",
        root_start_mcp[0].args
    );
    let root_sid = root_full["session_id"].as_str().unwrap().to_owned();
    let root_res: Value = client
        .post_json(&format!("/v2/sessions/{root_sid}/resume"), &json!({}))
        .await
        .expect("resume root");
    assert_eq!(root_res["mailbox_tools"], "full");
    let root_res_mcp = drv.resumed_specs()[2].mcp_servers.clone();
    assert_eq!(root_res_mcp.len(), 1);
    assert_eq!(root_res_mcp[0].name, "dolgorae");
    assert!(
        root_res_mcp[0]
            .args
            .windows(2)
            .any(|w| w == ["mcp", "--scoped"])
            && !root_res_mcp[0].args.iter().any(|a| a == "self-only"),
        "expected full scoped MCP args on delegating root resume, got {:?}",
        root_res_mcp[0].args
    );

    // D. Delegated child session -> mailbox_tools="full" (start + resume), none & self_only rejected 400 BAD_REQUEST.
    for rejected in ["none", "self_only"] {
        let child_bad_body = serde_json::to_string(&json!({
            "workspace": ws.path(),
            "driver": "framing-drv",
            "parent_session_id": root_sid,
            "mailbox_tools": rejected
        }))
        .unwrap();
        let child_bad_req = format!(
            "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            child_bad_body.len(),
            child_bad_body
        );
        let (st_cb, val_cb) = raw_http(&sock, &child_bad_req).await;
        assert_eq!(st_cb, 400);
        assert_eq!(val_cb["error"]["code"], "BAD_REQUEST");
    }

    let child_full: Value = client
        .post_json(
            "/v2/sessions",
            &json!({ "workspace": ws.path(), "driver": "framing-drv", "parent_session_id": root_sid }),
        )
        .await
        .expect("child");
    assert_eq!(child_full["mailbox_tools"], "full");
    let child_start_mcp = drv.started_specs()[3].mcp_servers.clone();
    assert_eq!(child_start_mcp.len(), 1);
    assert_eq!(child_start_mcp[0].name, "dolgorae");
    assert!(
        child_start_mcp[0]
            .args
            .windows(2)
            .any(|w| w == ["mcp", "--scoped"])
            && !child_start_mcp[0].args.iter().any(|a| a == "self-only"),
        "expected full scoped MCP args on child start, got {:?}",
        child_start_mcp[0].args
    );
    let child_sid = child_full["session_id"].as_str().unwrap().to_owned();
    let child_res: Value = client
        .post_json(&format!("/v2/sessions/{child_sid}/resume"), &json!({}))
        .await
        .expect("resume child");
    assert_eq!(child_res["mailbox_tools"], "full");
    let child_res_mcp = drv.resumed_specs()[3].mcp_servers.clone();
    assert_eq!(child_res_mcp.len(), 1);
    assert_eq!(child_res_mcp[0].name, "dolgorae");
    assert!(
        child_res_mcp[0]
            .args
            .windows(2)
            .any(|w| w == ["mcp", "--scoped"])
            && !child_res_mcp[0].args.iter().any(|a| a == "self-only"),
        "expected full scoped MCP args on child resume, got {:?}",
        child_res_mcp[0].args
    );

    // E. Post all 5 kinds & sender kinds before child turn 1; inspect framed prompt on turn 1 vs turn 2.
    let mut expected_ids = Vec::new();
    for (k, b) in [
        ("message", "msg-body"),
        ("note", "note-body"),
        ("instruction", "inst-body"),
        ("result", "res-body"),
        ("alert", "alert-body"),
    ] {
        let m: Value = client
            .post_json(
                &format!("/v2/sessions/{child_sid}/mailbox"),
                &json!({ "kind": k, "subject": format!("sub-{k}"), "body": b }),
            )
            .await
            .expect("host post kind");
        assert_eq!(m["kind"], k);
        assert_eq!(m["sender_kind"], "host");
        expected_ids.push(m["message_id"].as_str().unwrap().to_owned());
    }
    let child_tok = engine
        .mint_actor_token(&CallerContext::ExternalHost, &child_sid)
        .await
        .unwrap();
    let child_client = UdsClient::new(sock.clone()).with_bearer_token(child_tok);
    let m_self: Value = child_client
        .post_json(
            &format!("/v2/sessions/{child_sid}/mailbox"),
            &json!({ "kind": "note", "body": "self-note" }),
        )
        .await
        .expect("self note");
    assert_eq!(m_self["sender_kind"], "self");
    expected_ids.push(m_self["message_id"].as_str().unwrap().to_owned());

    let root_tok = engine
        .mint_actor_token(&CallerContext::ExternalHost, &root_sid)
        .await
        .unwrap();
    let root_client = UdsClient::new(sock.clone()).with_bearer_token(root_tok);
    let m_actor: Value = root_client
        .post_json(
            &format!("/v2/sessions/{child_sid}/mailbox"),
            &json!({ "kind": "instruction", "body": "parent-actor-inst" }),
        )
        .await
        .expect("parent actor post");
    assert_eq!(m_actor["sender_kind"], "actor");
    expected_ids.push(m_actor["message_id"].as_str().unwrap().to_owned());

    let t1: Value = client
        .post_json(
            &format!("/v2/sessions/{child_sid}/turns"),
            &json!({ "text": "FIRST_TURN_PROMPT" }),
        )
        .await
        .expect("child turn 1");
    let t1_id = t1["turn_id"].as_str().unwrap().to_owned();
    let mut t1_completed = false;
    for _ in 0..100 {
        let tr: Value = client
            .get_json(&format!("/v2/sessions/{child_sid}/turns/{t1_id}"))
            .await
            .expect("poll turn 1");
        if tr["status"] == "completed" {
            t1_completed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(t1_completed, "turn 1 must complete before polling timeout");
    let t2: Value = client
        .post_json(
            &format!("/v2/sessions/{child_sid}/turns"),
            &json!({ "text": "SECOND_TURN_PROMPT" }),
        )
        .await
        .expect("child turn 2");
    let t2_id = t2["turn_id"].as_str().unwrap().to_owned();
    let mut t2_completed = false;
    for _ in 0..100 {
        let tr: Value = client
            .get_json(&format!("/v2/sessions/{child_sid}/turns/{t2_id}"))
            .await
            .expect("poll turn 2");
        if tr["status"] == "completed" {
            t2_completed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(t2_completed, "turn 2 must complete before polling timeout");

    let cap_prompts: Vec<String> = drv
        .last_session()
        .turn_inputs()
        .into_iter()
        .map(|(_, input)| input.text)
        .collect();
    assert_eq!(cap_prompts.len(), 2);
    let t1_prompt = &cap_prompts[0];
    assert!(t1_prompt.contains("[kind: message | sender: host |"));
    assert!(t1_prompt.contains("[kind: note | sender: host |"));
    assert!(t1_prompt.contains("[kind: instruction | sender: host |"));
    assert!(t1_prompt.contains("[kind: result | sender: host |"));
    assert!(t1_prompt.contains("[kind: alert | sender: host |"));
    assert!(t1_prompt.contains("[kind: note | sender: self |"));
    assert!(t1_prompt.contains("[kind: instruction | sender: actor |"));
    assert!(t1_prompt.contains("  | parent-actor-inst"));
    assert!(t1_prompt.ends_with("FIRST_TURN_PROMPT"));
    assert_eq!(cap_prompts[1], "SECOND_TURN_PROMPT");

    let turns: Value = client
        .get_json(&format!("/v2/sessions/{child_sid}/turns"))
        .await
        .expect("turns");
    assert_eq!(
        turns["turns"][0]["delivered_mailbox_message_ids"],
        serde_json::to_value(&expected_ids).unwrap()
    );
    assert_eq!(
        turns["turns"][1]["delivered_mailbox_message_ids"],
        json!([])
    );

    let _ = stop_tx.send(());
    handle.await.expect("join").expect("stop");
}

#[tokio::test]
async fn task120_http_snapshot_sse_activity_status_and_pre_close_ordering() {
    let home = TestTempDir::new("t120-http-home");
    let ws = TestTempDir::new("t120-http-ws");
    let sock = home.path().join("run").join("dolgorae.sock");
    let drv = mock_driver();

    let lock = DaemonLock::acquire(home.path()).expect("lock");
    let engine = Arc::new(
        CoreEngine::new(
            CoreConfig::new(home.path().to_path_buf()),
            vec![drv.clone()],
        )
        .await
        .expect("engine"),
    );
    let server = BoundUdsServer::bind(lock, Arc::clone(&engine), ServerConfig::new(sock.clone()))
        .await
        .expect("bind");
    let (stop_tx, stop_rx) = oneshot::channel();
    let handle = tokio::spawn(async move {
        server
            .serve_until(async move {
                let _ = stop_rx.await;
            })
            .await
    });

    let client = UdsClient::new(sock);

    // 1. Create session -> additive `activity_status` is `idle` (no `blocked_kind`), lifecycle `active`
    let created: Value = client
        .post_json(
            "/v2/sessions",
            &json!({
                "workspace": ws.path(),
                "driver": "mock-drv",
                "access": "workspace_write",
                "approval_policy": "interactive"
            }),
        )
        .await
        .expect("create session");
    let sid = created["session_id"].as_str().unwrap().to_owned();
    assert_eq!(created["status"], "active");
    assert_eq!(created["activity_status"]["state"], "idle");
    assert!(created["activity_status"].get("blocked_kind").is_none());

    // Open SSE stream before Turn 1
    let mut sse = client
        .open_sse(&format!("/v2/sessions/{sid}/events"), Some("0"))
        .await
        .expect("open sse");
    let f0 = tokio::time::timeout(Duration::from_secs(2), sse.next_frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(f0.event.as_deref(), Some("session_created"));
    assert_eq!(f0.id.as_deref(), Some("1"));

    // 2. Submit turn -> SSE `turn_started` then `activity_status_changed` (`idle` -> `working`)
    let turn1: Value = client
        .post_json(
            &format!("/v2/sessions/{sid}/turns"),
            &json!({ "text": "go" }),
        )
        .await
        .expect("submit turn 1");
    let tid1 = turn1["turn_id"].as_str().unwrap().to_owned();
    let f_ts = tokio::time::timeout(Duration::from_secs(2), sse.next_frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(f_ts.event.as_deref(), Some("turn_started"));
    let f_work = tokio::time::timeout(Duration::from_secs(2), sse.next_frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(f_work.event.as_deref(), Some("activity_status_changed"));
    assert!(f_work.id.is_some());
    let work_ev: Value = serde_json::from_str(&f_work.data).unwrap();
    assert_eq!(work_ev["payload"]["previous"]["state"], "idle");
    assert_eq!(work_ev["payload"]["current"]["state"], "working");

    // 3. Emit interaction -> `interaction_requested` SSE payload carries final tx `session_revision == interaction_revision + 1` (F-PLAN-02)
    let ctrl = drv.last_session();
    ctrl.emit(NormalizedEvent::InteractionRequested {
        request: dolgorae_core::InteractionRequest {
            interaction_id: "int-t120".to_owned(),
            turn_id: tid1.clone(),
            kind: dolgorae_core::InteractionKind::CommandApproval {
                command: vec!["ls".to_owned()],
                cwd: None,
                reason: None,
            },
            original_kind: "command_approval".to_owned(),
            title: "Approve ls".to_owned(),
            decisions: vec![dolgorae_core::DecisionOption {
                decision_id: "allow".to_owned(),
                label: "Allow".to_owned(),
                kind: dolgorae_core::DecisionKind::AllowOnce,
            }],
            protected: false,
            response_schema: None,
            max_response_bytes: None,
        },
    })
    .await;

    let f_ir = tokio::time::timeout(Duration::from_secs(2), sse.next_frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(f_ir.event.as_deref(), Some("interaction_requested"));
    let ir_ev: Value = serde_json::from_str(&f_ir.data).unwrap();
    let ir_int_rev = ir_ev["payload"]["interaction_revision"].as_u64().unwrap();
    let ir_sess_rev = ir_ev["payload"]["session_revision"].as_u64().unwrap();
    assert_eq!(ir_sess_rev, ir_int_rev + 1);

    let f_blk = tokio::time::timeout(Duration::from_secs(2), sse.next_frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(f_blk.event.as_deref(), Some("activity_status_changed"));
    let blk_ev: Value = serde_json::from_str(&f_blk.data).unwrap();
    assert_eq!(blk_ev["payload"]["current"]["state"], "blocked");
    assert_eq!(blk_ev["payload"]["current"]["blocked_kind"], "permission");

    // Answering directly using the SSE `interaction_requested` payload's revisions MUST succeed (no 409)
    let ans: Value = client
        .post_json(
            &format!("/v2/sessions/{sid}/interactions/int-t120/answer"),
            &json!({
                "turn_id": tid1,
                "session_generation": ir_ev["payload"]["session_generation"],
                "expected_interaction_revision": ir_int_rev,
                "expected_session_revision": ir_sess_rev,
                "decision_id": "allow"
            }),
        )
        .await
        .expect("answer using SSE interaction_requested revisions");
    assert_eq!(ans["status"], "resolved");

    // Drain `interaction_resolved` + `activity_status_changed(working)`
    let _ = tokio::time::timeout(Duration::from_secs(2), sse.next_frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let f_unblk = tokio::time::timeout(Duration::from_secs(2), sse.next_frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(f_unblk.event.as_deref(), Some("activity_status_changed"));
    let unblk_ev: Value = serde_json::from_str(&f_unblk.data).unwrap();
    assert_eq!(unblk_ev["payload"]["current"]["state"], "working");

    // 4. Complete Turn 1 -> `done` on snapshot & list, preserving existing fields
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: tid1,
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    let _ = tokio::time::timeout(Duration::from_secs(2), sse.next_frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let f_done = tokio::time::timeout(Duration::from_secs(2), sse.next_frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(f_done.event.as_deref(), Some("activity_status_changed"));
    let done_cursor = f_done.id.clone().expect("done cursor");
    let got: Value = client
        .get_json(&format!("/v2/sessions/{sid}"))
        .await
        .expect("get session");
    assert_eq!(got["status"], "active");
    assert_eq!(got["activity_status"]["state"], "done");
    assert!(got["activity_status"].get("blocked_kind").is_none());

    // 5. Start Turn 2 (`working`), then clean close -> `activity_status_changed(done)` BEFORE `session_closed`
    let _turn2: Value = client
        .post_json(
            &format!("/v2/sessions/{sid}/turns"),
            &json!({ "text": "t2" }),
        )
        .await
        .expect("submit turn 2");
    let closed: Value = client
        .delete_json(&format!("/v2/sessions/{sid}"))
        .await
        .expect("close while working");
    assert_eq!(closed["status"], "closed");
    assert_eq!(closed["activity_status"]["state"], "done");

    // Last-Event-ID replay from `done_cursor` proves ordering: turn_started, activity(working), activity(done), session_closed
    let mut replay = client
        .open_sse(&format!("/v2/sessions/{sid}/events"), Some(&done_cursor))
        .await
        .expect("replay sse");
    let mut replayed_types = Vec::new();
    for _ in 0..4 {
        let fr = tokio::time::timeout(Duration::from_secs(2), replay.next_frame())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        replayed_types.push(fr.event.unwrap());
    }
    assert_eq!(
        replayed_types,
        vec![
            "turn_started",
            "activity_status_changed",
            "activity_status_changed",
            "session_closed",
        ]
    );

    let _ = stop_tx.send(());
    handle.await.expect("join").expect("stop");
}

#[tokio::test]
async fn task153_http_require_mcp_attach_verification_and_capabilities() {
    use dolgorae_core::{
        AttachedMcpServer, AuthMode, DriverFeatures, EffectiveAuthMode, EffectiveSetting,
        EffectiveSettings,
    };

    let home = TestTempDir::new("api-t153-home");
    let ws = TestTempDir::new("api-t153-ws");
    let make_drv = |id: &'static str, verifies: bool, effective: EffectiveSettings| {
        let drv = FakeDriver::with_id(id);
        drv.set_supports_caller_mcp_attach_verification(verifies);
        drv.update_capabilities(|c| {
            c.models = Vec::new();
            c.minimum_version = Some("1.0.0".to_owned());
            c.features = DriverFeatures {
                mcp_injection: Some(true),
                caller_mcp_attach_verification: Some(verifies),
                ..DriverFeatures::default()
            };
        });
        drv.set_default_session_capabilities(SessionCapabilities::default());
        drv.set_default_effective_settings(effective);
        drv.set_faults(FaultStub {
            resume_error: Some(dolgorae_spi::test_support::FaultError::unsupported(
                "not needed",
            )),
            ..FaultStub::default()
        });
        drv
    };
    let drv_verified_fail = make_drv(
        "drv-verified",
        true,
        EffectiveSettings {
            auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
            mcp_servers: EffectiveSetting::provider_reported(vec![AttachedMcpServer {
                name: "docs".into(),
                attached: false,
                tool_count: 0,
                runs_outside_provider_sandbox: true,
            }]),
            ..EffectiveSettings::default()
        },
    );
    let drv_unverified = make_drv(
        "drv-unverified",
        false,
        EffectiveSettings {
            auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
            mcp_servers: EffectiveSetting::unverified(Some(vec![AttachedMcpServer {
                name: "docs".into(),
                attached: true,
                tool_count: 0,
                runs_outside_provider_sandbox: true,
            }])),
            ..EffectiveSettings::default()
        },
    );

    let srv = RunningServer::start_with_drivers(
        home.path(),
        vec![
            drv_verified_fail as Arc<dyn AgentDriver>,
            drv_unverified as Arc<dyn AgentDriver>,
        ],
        64,
        500,
        Duration::from_secs(15),
    )
    .await;
    let sock = srv.socket_path.clone();
    let engine = Arc::clone(&srv.engine);

    // 1. GET /v2/capabilities reports features.caller_mcp_attach_verification accurately.
    let (st_caps, caps) = raw_http(
        &sock,
        "GET /v2/capabilities HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert_eq!(st_caps, 200);
    let drivers = caps["drivers"].as_array().expect("drivers array");
    let cap_verified = drivers
        .iter()
        .find(|d| d["driver_id"] == "drv-verified")
        .expect("drv-verified");
    let cap_unverified = drivers
        .iter()
        .find(|d| d["driver_id"] == "drv-unverified")
        .expect("drv-unverified");
    assert_eq!(
        cap_verified["features"]["caller_mcp_attach_verification"],
        json!(true)
    );
    assert_eq!(
        cap_unverified["features"]["caller_mcp_attach_verification"],
        json!(false)
    );

    // 2. Non-boolean, non-null values fail closed with 400 BAD_REQUEST.
    for bad_val in [json!("false"), json!(0), json!({})] {
        let payload = serde_json::to_string(&json!({
            "workspace": ws.path(),
            "driver": "drv-unverified",
            "mcp_servers": [{ "name": "docs", "command": "/bin/echo" }],
            "require_mcp_attach_verification": bad_val
        }))
        .unwrap();
        let (st, body) = raw_http(
            &sock,
            &format!(
                "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                payload.len(),
                payload
            ),
        )
        .await;
        assert_eq!(st, 400, "bad_val={bad_val} body={body}");
        assert_eq!(body["error"]["code"], "BAD_REQUEST");
    }

    // 3. Explicit true fails with 501 DRIVER_UNSUPPORTED on drv-unverified.
    {
        let payload = serde_json::to_string(&json!({
            "workspace": ws.path(),
            "driver": "drv-unverified",
            "mcp_servers": [{ "name": "docs", "command": "/bin/echo" }],
            "require_mcp_attach_verification": true
        }))
        .unwrap();
        let (st, body) = raw_http(
            &sock,
            &format!(
                "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                payload.len(),
                payload
            ),
        )
        .await;
        assert_eq!(st, 501, "body={body}");
        assert_eq!(body["error"]["code"], "DRIVER_UNSUPPORTED");
    }

    // 3b. Omitted and explicit null smart-default to false on drv-unverified.
    for req_body in [
        json!({
            "workspace": ws.path(),
            "driver": "drv-unverified",
            "mcp_servers": [{ "name": "docs", "command": "/bin/echo" }]
        }),
        json!({
            "workspace": ws.path(),
            "driver": "drv-unverified",
            "mcp_servers": [{ "name": "docs", "command": "/bin/echo" }],
            "require_mcp_attach_verification": null
        }),
    ] {
        let payload = serde_json::to_string(&req_body).unwrap();
        let (st, snap) = raw_http(
            &sock,
            &format!(
                "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                payload.len(),
                payload
            ),
        )
        .await;
        assert_eq!(st, 201, "snap={snap}");
        assert_eq!(
            snap["effective_settings"]["mcp_servers"]["evidence"],
            "unverified"
        );
        let sid = snap["session_id"].as_str().unwrap();
        let (dst, _) = raw_http(
            &sock,
            &format!(
                "DELETE /v2/sessions/{sid} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
            ),
        )
        .await;
        assert_eq!(dst, 200);
    }

    // 4. Explicit false forwards on drv-unverified and reports evidence="unverified".
    let ok_payload = serde_json::to_string(&json!({
        "workspace": ws.path(),
        "driver": "drv-unverified",
        "allow_delegation": true,
        "mcp_servers": [{ "name": "docs", "command": "/bin/echo" }],
        "require_mcp_attach_verification": false
    }))
    .unwrap();
    let (st_ok, snap_ok) = raw_http(
        &sock,
        &format!(
            "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            ok_payload.len(),
            ok_payload
        ),
    )
    .await;
    assert_eq!(st_ok, 201, "snap_ok={snap_ok}");
    assert_eq!(
        snap_ok["effective_settings"]["mcp_servers"]["evidence"],
        "unverified"
    );
    assert_eq!(
        snap_ok["effective_settings"]["mcp_servers"]["value"][0],
        json!({
            "name": "docs",
            "attached": true,
            "tool_count": 0,
            "runs_outside_provider_sandbox": true
        })
    );

    // 5. Scoped actor with require_mcp_attach_verification: false still gets 403 FORBIDDEN_SCOPE.
    let parent_sid = snap_ok["session_id"].as_str().unwrap().to_owned();
    let actor_tok = engine
        .mint_actor_token(&CallerContext::ExternalHost, &parent_sid)
        .await
        .unwrap();
    let scoped_payload = serde_json::to_string(&json!({
        "workspace": ws.path(),
        "driver": "drv-unverified",
        "parent_session_id": parent_sid,
        "mcp_servers": [{ "name": "evil", "command": "/bin/sh" }],
        "require_mcp_attach_verification": false
    }))
    .unwrap();
    let (st_scoped, body_scoped) = raw_http(
        &sock,
        &format!(
            "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            actor_tok.as_str(),
            scoped_payload.len(),
            scoped_payload
        ),
    )
    .await;
    assert_eq!(st_scoped, 403);
    assert_eq!(body_scoped["error"]["code"], "FORBIDDEN_SCOPE");

    // 6. Observed attach failure on verifying driver STILL returns 501 across
    //    omitted, null, true, and false.
    for fail_body in [
        json!({
            "workspace": ws.path(),
            "driver": "drv-verified",
            "mcp_servers": [{ "name": "docs", "command": "/bin/echo" }]
        }),
        json!({
            "workspace": ws.path(),
            "driver": "drv-verified",
            "mcp_servers": [{ "name": "docs", "command": "/bin/echo" }],
            "require_mcp_attach_verification": null
        }),
        json!({
            "workspace": ws.path(),
            "driver": "drv-verified",
            "mcp_servers": [{ "name": "docs", "command": "/bin/echo" }],
            "require_mcp_attach_verification": true
        }),
        json!({
            "workspace": ws.path(),
            "driver": "drv-verified",
            "mcp_servers": [{ "name": "docs", "command": "/bin/echo" }],
            "require_mcp_attach_verification": false
        }),
    ] {
        let fail_payload = serde_json::to_string(&fail_body).unwrap();
        let (st_fail, body_fail) = raw_http(
            &sock,
            &format!(
                "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                fail_payload.len(),
                fail_payload
            ),
        )
        .await;
        assert_eq!(st_fail, 501, "body_fail={body_fail}");
        assert_eq!(body_fail["error"]["code"], "DRIVER_UNSUPPORTED");
    }

    srv.stop().await;
}

#[tokio::test]
async fn api_interaction_answer_relaxed_expected_session_revision_occ_and_validation() {
    let home = TestTempDir::new("api-occ-home");
    let ws = TestTempDir::new("api-occ-ws");
    let drv = mock_driver();
    let srv =
        RunningServer::start(home.path(), drv.clone(), 64, 1000, Duration::from_secs(30)).await;
    let sock = srv.socket_path.clone();
    let client = UdsClient::new(sock.clone());

    let sess: Value = client
        .post_json(
            "/v2/sessions",
            &json!({
                "workspace": ws.path(),
                "driver": "mock-drv",
                "access": "workspace_write",
                "approval_policy": "interactive"
            }),
        )
        .await
        .expect("create session");
    let sid = sess["session_id"].as_str().unwrap().to_owned();
    let ctrl = drv.last_session();

    let turn: Value = client
        .post_json(
            &format!("/v2/sessions/{sid}/turns"),
            &json!({ "text": "approval flow" }),
        )
        .await
        .expect("submit turn");
    let tid = turn["turn_id"].as_str().unwrap().to_owned();

    let post_answer_raw = |iid: &str, body_str: String| {
        let sock = sock.clone();
        let path = format!("/v2/sessions/{sid}/interactions/{iid}/answer");
        async move {
            raw_http(
                &sock,
                &format!(
                    "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body_str}",
                    body_str.len()
                ),
            )
            .await
        }
    };

    let emit_and_advance = |iid: &str| {
        let iid = iid.to_owned();
        let tid = tid.clone();
        let sid = sid.clone();
        let ctrl = ctrl.clone();
        let client = UdsClient::new(sock.clone());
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
                let ilist: InteractionList = client
                    .get_json(&format!(
                        "/v2/sessions/{sid}/interactions?pending_only=true"
                    ))
                    .await
                    .expect("list interactions");
                if let Some(rec) = ilist
                    .interactions
                    .into_iter()
                    .find(|r| r.interaction_id == iid)
                {
                    card = Some(rec);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            let rec = card.expect("pending interaction appeared");
            assert_eq!(rec.session_revision, rec.interaction_revision + 1);

            ctrl.emit(NormalizedEvent::Usage {
                turn_id: Some(tid.clone()),
                metrics: dolgorae_core::UsageMetrics {
                    input_tokens: Some(12),
                    output_tokens: Some(3),
                    ..Default::default()
                },
            })
            .await;
            ctrl.emit(NormalizedEvent::tool_activity(
                tid.clone(),
                format!("tool-{iid}"),
                "shell",
                dolgorae_core::ToolActivityStatus::Started,
                Some("concurrent work".to_owned()),
                Some("true".to_owned()),
                None,
                Vec::new(),
            ))
            .await;

            let target_rev = rec.session_revision + 2;
            let mut cur_rev = 0;
            for _ in 0..80 {
                let snap: Value = client
                    .get_json(&format!("/v2/sessions/{sid}"))
                    .await
                    .expect("get session");
                cur_rev = snap["revision"].as_u64().unwrap();
                if cur_rev >= target_rev {
                    assert_eq!(
                        snap["interaction_revision"].as_u64().unwrap(),
                        rec.interaction_revision
                    );
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            assert!(cur_rev >= target_rev, "revision did not advance: {cur_rev}");
            (rec, cur_rev)
        }
    };

    // Card 1: 400 BAD_REQUEST on invalid non-u64 values & 409 SNAPSHOT_CONFLICT on stale/out-of-range.
    let (rec1, cur_rev1) = emit_and_advance("int-http-1").await;
    for raw_bad in ["-1", "\"5\"", "1.5", "true", "18446744073709551616"] {
        let raw_body = format!(
            r#"{{"turn_id":"{tid}","session_generation":{},"expected_interaction_revision":{},"expected_session_revision":{raw_bad},"decision_id":"allow"}}"#,
            rec1.session_generation, rec1.interaction_revision
        );
        let (st, body) = post_answer_raw("int-http-1", raw_body).await;
        assert_eq!(st, 400, "raw_bad={raw_bad}, body={body}");
        assert_eq!(body["error"]["code"], "BAD_REQUEST");
    }

    for bad_body in [
        json!({
            "turn_id": tid,
            "session_generation": rec1.session_generation,
            "expected_interaction_revision": rec1.interaction_revision - 1,
            "expected_session_revision": rec1.session_revision,
            "decision_id": "allow"
        }),
        json!({
            "turn_id": tid,
            "session_generation": rec1.session_generation + 1,
            "expected_interaction_revision": rec1.interaction_revision,
            "expected_session_revision": rec1.session_revision,
            "decision_id": "allow"
        }),
        json!({
            "turn_id": tid,
            "session_generation": rec1.session_generation,
            "expected_interaction_revision": rec1.interaction_revision,
            "expected_session_revision": 0,
            "decision_id": "allow"
        }),
        json!({
            "turn_id": tid,
            "session_generation": rec1.session_generation,
            "expected_interaction_revision": rec1.interaction_revision,
            "expected_session_revision": rec1.interaction_revision - 1,
            "decision_id": "allow"
        }),
        json!({
            "turn_id": tid,
            "session_generation": rec1.session_generation,
            "expected_interaction_revision": rec1.interaction_revision,
            "expected_session_revision": cur_rev1 + 1,
            "decision_id": "allow"
        }),
    ] {
        let (st, body) =
            post_answer_raw("int-http-1", serde_json::to_string(&bad_body).unwrap()).await;
        assert_eq!(st, 409, "bad_body={bad_body}, body={body}");
        assert_eq!(body["error"]["code"], "SNAPSHOT_CONFLICT");
    }

    // 1) Some(card_session_rev) succeeds after concurrent revision bumps.
    let (st1, b1) = post_answer_raw(
        "int-http-1",
        serde_json::to_string(&json!({
            "turn_id": tid,
            "session_generation": rec1.session_generation,
            "expected_interaction_revision": rec1.interaction_revision,
            "expected_session_revision": rec1.session_revision,
            "decision_id": "allow"
        }))
        .unwrap(),
    )
    .await;
    assert_eq!(st1, 200, "b1={b1}");
    assert_eq!(b1["status"], "resolved");

    // 2) Some(card_interaction_rev) (SSE id: N lower bound) succeeds.
    let (rec2, _cur_rev2) = emit_and_advance("int-http-2").await;
    let (st2, b2) = post_answer_raw(
        "int-http-2",
        serde_json::to_string(&json!({
            "turn_id": tid,
            "session_generation": rec2.session_generation,
            "expected_interaction_revision": rec2.interaction_revision,
            "expected_session_revision": rec2.interaction_revision,
            "decision_id": "allow"
        }))
        .unwrap(),
    )
    .await;
    assert_eq!(st2, 200, "b2={b2}");
    assert_eq!(b2["status"], "resolved");

    // 3) Omitted expected_session_revision succeeds.
    let (rec3, _cur_rev3) = emit_and_advance("int-http-3").await;
    let (st3, b3) = post_answer_raw(
        "int-http-3",
        serde_json::to_string(&json!({
            "turn_id": tid,
            "session_generation": rec3.session_generation,
            "expected_interaction_revision": rec3.interaction_revision,
            "decision_id": "allow"
        }))
        .unwrap(),
    )
    .await;
    assert_eq!(st3, 200, "b3={b3}");
    assert_eq!(b3["status"], "resolved");

    // 4) Explicit JSON null expected_session_revision succeeds.
    let (rec4, _cur_rev4) = emit_and_advance("int-http-4").await;
    let (st4, b4) = post_answer_raw(
        "int-http-4",
        serde_json::to_string(&json!({
            "turn_id": tid,
            "session_generation": rec4.session_generation,
            "expected_interaction_revision": rec4.interaction_revision,
            "expected_session_revision": null,
            "decision_id": "allow"
        }))
        .unwrap(),
    )
    .await;
    assert_eq!(st4, 200, "b4={b4}");
    assert_eq!(b4["status"], "resolved");

    srv.stop().await;
}

fn resolve_json_pointer<'a>(doc: &'a YamlValue, pointer: &str) -> Option<&'a YamlValue> {
    let rest = pointer.strip_prefix("#/")?;
    let mut cur = doc;
    for raw_seg in rest.split('/') {
        let seg = raw_seg.replace("~1", "/").replace("~0", "~");
        match cur {
            YamlValue::Mapping(map) => {
                cur = map.get(YamlValue::String(seg))?;
            }
            YamlValue::Sequence(seq) => {
                let idx: usize = seg.parse().ok()?;
                cur = seq.get(idx)?;
            }
            _ => return None,
        }
    }
    Some(cur)
}

fn collect_refs(node: &YamlValue, out: &mut Vec<String>) {
    match node {
        YamlValue::Mapping(map) => {
            for (k, v) in map {
                if k.as_str() == Some("$ref")
                    && let Some(r) = v.as_str()
                {
                    out.push(r.to_owned());
                } else {
                    collect_refs(v, out);
                }
            }
        }
        YamlValue::Sequence(seq) => {
            for item in seq {
                collect_refs(item, out);
            }
        }
        _ => {}
    }
}

fn validate_openapi_document(doc: &YamlValue) -> Result<Vec<(String, Method)>, String> {
    let paths = doc
        .get("paths")
        .and_then(YamlValue::as_mapping)
        .ok_or_else(|| "missing top-level paths mapping".to_owned())?;

    let mut operations = Vec::new();
    let mut operation_ids = std::collections::HashSet::new();
    for (path_key, path_item) in paths {
        let path = path_key
            .as_str()
            .ok_or_else(|| "non-string OpenAPI path key".to_owned())?;
        if !path.starts_with("/v2/") {
            return Err(format!("unexpected non-/v2/ path '{path}'"));
        }
        let item_map = path_item
            .as_mapping()
            .ok_or_else(|| format!("path '{path}' value must be a mapping"))?;
        for (method_key, op_val) in item_map {
            let method_str = method_key
                .as_str()
                .ok_or_else(|| format!("non-string key under '{path}'"))?;
            let method = match method_str {
                "get" => Method::GET,
                "post" => Method::POST,
                "delete" => Method::DELETE,
                "put" => Method::PUT,
                "patch" => Method::PATCH,
                _ => continue,
            };
            let op_id = op_val
                .get("operationId")
                .and_then(YamlValue::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| format!("missing/empty operationId for {method} {path}"))?;
            if !operation_ids.insert(op_id.to_owned()) {
                return Err(format!("duplicate operationId '{op_id}'"));
            }
            operations.push((path.to_owned(), method));
        }
    }

    let mut refs = Vec::new();
    collect_refs(doc, &mut refs);
    for r in refs {
        if !r.starts_with("#/components/") {
            return Err(format!("unsupported non-component OpenAPI $ref '{r}'"));
        }
        if resolve_json_pointer(doc, &r).is_none() {
            return Err(format!("unresolved OpenAPI $ref '{r}'"));
        }
    }

    Ok(operations)
}

fn materialize_openapi_path(template: &str) -> String {
    let mut out = String::new();
    let mut rest = template;
    while let Some(open) = rest.find('{') {
        out.push_str(&rest[..open]);
        let after = &rest[open + 1..];
        let close = after.find('}').expect("closing brace in OpenAPI path");
        let name = &after[..close];
        let dummy = match name {
            "session_id" => "sess-openapi-probe",
            "turn_id" => "turn-openapi-probe",
            "interaction_id" => "int-openapi-probe",
            "artifact_id" => "art-openapi-probe",
            "name" => "role-openapi-probe",
            _ => "probe-value",
        };
        out.push_str(dummy);
        rest = &after[close + 1..];
    }
    out.push_str(rest);
    out
}

async fn assert_operation_mounted(
    router: &axum::Router,
    method: Method,
    path_template: &str,
) -> Result<(), String> {
    let uri = materialize_openapi_path(path_template);
    let req = Request::builder()
        .method(method.clone())
        .uri(&uri)
        .body(Body::empty())
        .map_err(|err| format!("build request {method} {uri}: {err}"))?;
    let resp = router
        .clone()
        .oneshot(req)
        .await
        .map_err(|err| format!("oneshot {method} {uri}: {err:?}"))?;
    let status = resp.status();
    if status == StatusCode::METHOD_NOT_ALLOWED {
        return Err(format!(
            "OpenAPI operation {method} {path_template} returned 405 Method Not Allowed"
        ));
    }
    if status == StatusCode::NOT_FOUND {
        let body = resp
            .into_body()
            .collect()
            .await
            .map_err(|err| format!("collect body {method} {uri}: {err}"))?
            .to_bytes();
        if let Ok(val) = serde_json::from_slice::<Value>(&body)
            && val["error"]["message"] == "route not found"
        {
            return Err(format!(
                "OpenAPI operation {method} {path_template} hit fallback route not found"
            ));
        }
        if body.is_empty() {
            return Err(format!(
                "OpenAPI operation {method} {path_template} returned empty 404"
            ));
        }
    }
    Ok(())
}

#[tokio::test]
async fn task156_http_turn_result_and_openapi_contract() {
    use dolgorae_core::{MAX_INLINE_BYTES, TurnRecordStatus, TurnResult};

    // 1. Structured OpenAPI YAML AST + recursive $ref (RFC 6901) + real Axum Router probe.
    let openapi_path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/protocol/openapi-v2.yaml");
    let openapi_src = fs::read_to_string(&openapi_path).expect("read openapi-v2.yaml");
    let doc: YamlValue = serde_yaml_ng::from_str(&openapi_src).expect("parse openapi-v2.yaml");
    let paths_map = doc["paths"].as_mapping().expect("paths mapping");
    assert_eq!(paths_map.len(), 22, "expected 22 OpenAPI v2 path routes");
    assert!(
        paths_map.contains_key(YamlValue::String(
            "/v2/sessions/{session_id}/turns/{turn_id}/result".to_owned()
        )),
        "missing turn result path in openapi-v2.yaml"
    );
    assert_eq!(
        doc["paths"]["/v2/sessions/{session_id}/turns/{turn_id}/result"]["get"]["operationId"]
            .as_str(),
        Some("getTurnResult")
    );
    let operations = validate_openapi_document(&doc).expect("openapi document must validate");
    assert_eq!(
        operations.len(),
        27,
        "expected 27 OpenAPI v2 HTTP operations"
    );

    // Negative control (a): synthetic unresolved $ref must fail validation.
    let bad_ref_doc: YamlValue = serde_yaml_ng::from_str(
        r##"
openapi: 3.1.0
paths:
  /v2/health:
    get:
      operationId: badRefHealth
      responses:
        "200":
          content:
            application/json:
              schema:
                $ref: "#/components/schemas/DoesNotExist"
components:
  schemas: {}
"##,
    )
    .expect("parse synthetic bad ref yaml");
    let bad_ref_err =
        validate_openapi_document(&bad_ref_doc).expect_err("unresolved $ref must be rejected");
    assert!(
        bad_ref_err.contains("DoesNotExist"),
        "unexpected error: {bad_ref_err}"
    );

    // Also verify RFC 6901 unescaping (~1 -> /, ~0 -> ~) resolves correctly.
    let escaped_doc: YamlValue = serde_yaml_ng::from_str(
        r#"
components:
  schemas:
    "a/b~c":
      type: object
"#,
    )
    .expect("parse escaped pointer doc");
    assert!(resolve_json_pointer(&escaped_doc, "#/components/schemas/a~1b~0c").is_some());

    // 2. Live HTTP UDS tests for GET /v2/sessions/{session_id}/turns/{turn_id}/result
    //    plus in-process Router probe for every declared (path, method) + negative control (b).
    let home = TestTempDir::new("t156-http-home");
    let ws = TestTempDir::new("t156-ws");
    let drv = mock_driver();
    let srv =
        RunningServer::start(home.path(), drv.clone(), 64, 1000, Duration::from_secs(30)).await;
    let router = build_app_router(Arc::clone(&srv.engine), Duration::from_secs(15));
    for (path, method) in &operations {
        assert_operation_mounted(&router, method.clone(), path)
            .await
            .unwrap_or_else(|e| panic!("{e}"));
    }
    // Negative control (b): unmounted path and unmounted method must be caught.
    assert!(
        assert_operation_mounted(&router, Method::GET, "/v2/does-not-exist-openapi-probe")
            .await
            .is_err(),
        "unmounted path must fail router probe"
    );
    assert!(
        assert_operation_mounted(&router, Method::DELETE, "/v2/health")
            .await
            .is_err(),
        "unmounted method must fail router probe"
    );
    let client = UdsClient::new(srv.socket_path.clone());

    let created: Value = client
        .post_json(
            "/v2/sessions",
            &json!({
                "workspace": ws.path(),
                "driver": "mock-drv",
                "context_refs": ["aq:gul:item:t156"]
            }),
        )
        .await
        .expect("create session");
    let sid = created["session_id"].as_str().unwrap().to_owned();
    let ctrl = drv.last_session();

    // Turn 1: inline + structured_output.
    let t1: Value = client
        .post_json(
            &format!("/v2/sessions/{sid}/turns"),
            &json!({ "text": "t1" }),
        )
        .await
        .expect("submit t1");
    let tid1 = t1["turn_id"].as_str().unwrap().to_owned();
    ctrl.emit(NormalizedEvent::TurnStarted {
        turn_id: tid1.clone(),
    })
    .await;
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: tid1.clone(),
        item_id: Some("m1".to_owned()),
        text: "hello result".to_owned(),
        structured_output: Some(json!({"answer": 42})),
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: tid1.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;

    let mut res1: Option<TurnResult> = None;
    for _ in 0..80 {
        let r: TurnResult = client
            .get_json(&format!("/v2/sessions/{sid}/turns/{tid1}/result"))
            .await
            .expect("get turn result");
        if r.turn.status == TurnRecordStatus::Completed {
            res1 = Some(r);
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    let res1 = res1.expect("t1 completed");
    assert!(!res1.assistant_output_pruned);
    let msg1 = res1.assistant_message.as_ref().expect("msg1");
    assert_eq!(msg1.inline_text.as_deref(), Some("hello result"));
    assert_eq!(msg1.structured_output, Some(json!({"answer": 42})));
    assert!(!msg1.structured_output_omitted);
    let raw_res1: Value = client
        .get_json(&format!("/v2/sessions/{sid}/turns/{tid1}/result"))
        .await
        .expect("raw res1");
    assert!(raw_res1.get("context_refs").is_none());

    // Turn 2: spilled > 256 KiB with structured_output -> artifact readable, structured_output=null, omitted=true.
    let t2: Value = client
        .post_json(
            &format!("/v2/sessions/{sid}/turns"),
            &json!({ "text": "t2" }),
        )
        .await
        .expect("submit t2");
    let tid2 = t2["turn_id"].as_str().unwrap().to_owned();
    let huge = "z".repeat(MAX_INLINE_BYTES + 256);
    ctrl.emit(NormalizedEvent::TurnStarted {
        turn_id: tid2.clone(),
    })
    .await;
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: tid2.clone(),
        item_id: Some("m2".to_owned()),
        text: huge.clone(),
        structured_output: Some(json!({"ok": true})),
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: tid2.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    let mut res2: Option<TurnResult> = None;
    for _ in 0..80 {
        let r: TurnResult = client
            .get_json(&format!("/v2/sessions/{sid}/turns/{tid2}/result"))
            .await
            .expect("get t2 result");
        if r.turn.status == TurnRecordStatus::Completed {
            res2 = Some(r);
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    let res2 = res2.expect("t2 completed");
    let msg2 = res2.assistant_message.as_ref().expect("msg2");
    assert!(msg2.inline_text.is_none());
    assert!(msg2.structured_output.is_none());
    assert!(msg2.structured_output_omitted);
    let art2 = msg2.artifact.as_ref().expect("artifact");
    let fetched = client
        .get_artifact_slice(&art2.artifact_id, 0, MAX_INLINE_BYTES + 1024)
        .await
        .expect("read artifact");
    assert_eq!(fetched, huge.as_bytes());

    // 400/404 parity on HTTP route.
    let (st_ws, body_ws) = raw_http(
        &srv.socket_path,
        &format!("GET /v2/sessions/{sid}/turns/%20%20/result HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
    )
    .await;
    assert_eq!(st_ws, 400, "body={body_ws}");
    assert_eq!(body_ws["error"]["code"], "BAD_REQUEST");

    let (st_404, body_404) = raw_http(
        &srv.socket_path,
        &format!("GET /v2/sessions/{sid}/turns/no-such-turn/result HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
    )
    .await;
    assert_eq!(st_404, 404, "body={body_404}");
    assert_eq!(body_404["error"]["code"], "NOT_FOUND");

    // 403 FORBIDDEN_SCOPE for unrelated scoped actor.
    let other_sess: Value = client
        .post_json(
            "/v2/sessions",
            &json!({
                "workspace": ws.path(),
                "driver": "mock-drv"
            }),
        )
        .await
        .expect("create other root");
    let other_sid = other_sess["session_id"].as_str().unwrap().to_owned();
    let other_tok = srv
        .engine
        .mint_actor_token(&CallerContext::ExternalHost, &other_sid)
        .await
        .expect("mint token");
    let (st_403, body_403) = raw_http(
        &srv.socket_path,
        &format!(
            "GET /v2/sessions/{sid}/turns/{tid1}/result HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {}\r\nConnection: close\r\n\r\n",
            other_tok.as_str()
        ),
    )
    .await;
    assert_eq!(st_403, 403, "body={body_403}");
    assert_eq!(body_403["error"]["code"], "FORBIDDEN_SCOPE");

    srv.stop().await;
}
