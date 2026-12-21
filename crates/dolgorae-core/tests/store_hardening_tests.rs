//! Integration tests for TASK-118 (`DF-V2-004` & `DF-V2-005`) core store and
//! engine hardening: active-session resume failure rollback, concurrent close
//! during resume, and exact turn-placeholder clearing.

#![allow(deprecated)]

use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dolgorae_core::{
    AccessMode, AgentDriver, ApprovalPolicy, CallerContext, CoreConfig, CoreEngine,
    CreateSessionRequest, DecisionKind, DecisionOption, DriverCapabilities, DriverError,
    DriverFeatures, DriverSession, ErrorCode, ExitProof, InteractionAnswer, InteractionKind,
    InteractionRequest, InteractionStatus, NormalizedEvent, ResumeSessionRequest, ResumeSpec,
    SessionCapabilities, SessionSpec, SessionStatus, SubmitTurnRequest, TurnAck, TurnInput,
    TurnTerminalStatus,
};
use dolgorae_spi::{EventReceiver, EventSender, event_channel};
use serde_json::json;
use tokio::sync::Notify;
use uuid::Uuid;

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let dir =
            std::env::temp_dir().join(format!("dolgorae-hardening-{label}-{}", Uuid::now_v7()));
        fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

async fn poll_until<F, Fut>(label: &str, mut cond: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if cond().await {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for condition: {label}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

struct SessionHandle {
    event_tx: EventSender,
    closed: Arc<AtomicBool>,
}

impl SessionHandle {
    async fn emit(&self, ev: NormalizedEvent) {
        self.event_tx.send(ev).await.expect("emit event");
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TurnBehavior {
    Normal,
    EmitStartAndCompleteThenPauseBeforeAck,
    EmitCompleteOnlyBeforeAck,
    PauseBeforeAck,
}

struct ScriptedDriverSession {
    provider_session_id: String,
    event_rx: Mutex<Option<EventReceiver>>,
    event_tx: EventSender,
    closed: Arc<AtomicBool>,
    turn_seq: AtomicU64,
    next_turn_behavior: Arc<Mutex<TurnBehavior>>,
    send_turn_entered: Arc<Notify>,
    allow_send_turn_ack: Arc<Notify>,
}

impl DriverSession for ScriptedDriverSession {
    fn provider_session_id(&self) -> &str {
        &self.provider_session_id
    }

    fn session_capabilities(&self) -> SessionCapabilities {
        SessionCapabilities::default()
    }

    fn take_events(&mut self) -> Option<EventReceiver> {
        self.event_rx.lock().unwrap().take()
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
            let turn_id = format!("turn-{n}");
            let behavior = *self.next_turn_behavior.lock().unwrap();
            match behavior {
                TurnBehavior::Normal => {}
                TurnBehavior::EmitStartAndCompleteThenPauseBeforeAck => {
                    self.event_tx
                        .send(NormalizedEvent::TurnStarted {
                            turn_id: turn_id.clone(),
                        })
                        .await
                        .expect("emit start");
                    self.event_tx
                        .send(NormalizedEvent::TurnCompleted {
                            turn_id: turn_id.clone(),
                            status: TurnTerminalStatus::Completed,
                            error: None,
                        })
                        .await
                        .expect("emit complete");
                    // Pause before returning TurnAck so the test can deterministically
                    // wait for drain persistence and reserve Turn 3's `pending-*` slot.
                    self.send_turn_entered.notify_one();
                    self.allow_send_turn_ack.notified().await;
                }
                TurnBehavior::EmitCompleteOnlyBeforeAck => {
                    self.event_tx
                        .send(NormalizedEvent::TurnCompleted {
                            turn_id: turn_id.clone(),
                            status: TurnTerminalStatus::Completed,
                            error: None,
                        })
                        .await
                        .expect("emit complete only");
                    self.send_turn_entered.notify_one();
                    self.allow_send_turn_ack.notified().await;
                }
                TurnBehavior::PauseBeforeAck => {
                    self.send_turn_entered.notify_one();
                    self.allow_send_turn_ack.notified().await;
                }
            }
            Ok(TurnAck {
                turn_id,
                effort_applied: None,
            })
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
        _answer: InteractionAnswer,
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
        Box::pin(async move {
            self.closed.store(true, Ordering::SeqCst);
            Ok(ExitProof::default())
        })
    }
}

struct ScriptedDriver {
    id: String,
    fail_resume: Arc<AtomicBool>,
    pause_resume: Arc<AtomicBool>,
    resume_entered: Arc<Notify>,
    allow_resume_finish: Arc<Notify>,
    next_turn_behavior: Arc<Mutex<TurnBehavior>>,
    send_turn_entered: Arc<Notify>,
    allow_send_turn_ack: Arc<Notify>,
    handles: Arc<Mutex<Vec<SessionHandle>>>,
    seq: AtomicUsize,
}

impl ScriptedDriver {
    fn new(id: &str) -> Arc<Self> {
        Arc::new(Self {
            id: id.to_owned(),
            fail_resume: Arc::new(AtomicBool::new(false)),
            pause_resume: Arc::new(AtomicBool::new(false)),
            resume_entered: Arc::new(Notify::new()),
            allow_resume_finish: Arc::new(Notify::new()),
            next_turn_behavior: Arc::new(Mutex::new(TurnBehavior::Normal)),
            send_turn_entered: Arc::new(Notify::new()),
            allow_send_turn_ack: Arc::new(Notify::new()),
            handles: Arc::new(Mutex::new(Vec::new())),
            seq: AtomicUsize::new(0),
        })
    }

    fn make_session(&self, prefix: &str) -> Box<dyn DriverSession> {
        let n = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
        let (tx, rx) = event_channel(64);
        let closed = Arc::new(AtomicBool::new(false));
        self.handles.lock().unwrap().push(SessionHandle {
            event_tx: tx.clone(),
            closed: Arc::clone(&closed),
        });
        Box::new(ScriptedDriverSession {
            provider_session_id: format!("{prefix}-{n}"),
            event_rx: Mutex::new(Some(rx)),
            event_tx: tx,
            closed,
            turn_seq: AtomicU64::new(0),
            next_turn_behavior: Arc::clone(&self.next_turn_behavior),
            send_turn_entered: Arc::clone(&self.send_turn_entered),
            allow_send_turn_ack: Arc::clone(&self.allow_send_turn_ack),
        })
    }

    fn handle(&self, idx: usize) -> SessionHandle {
        let guard = self.handles.lock().unwrap();
        let h = &guard[idx];
        SessionHandle {
            event_tx: h.event_tx.clone(),
            closed: Arc::clone(&h.closed),
        }
    }
}

impl AgentDriver for ScriptedDriver {
    fn driver_id(&self) -> &'static str {
        Box::leak(self.id.clone().into_boxed_str())
    }

    fn probe<'life0, 'async_trait>(
        &'life0 self,
    ) -> Pin<Box<dyn Future<Output = Result<DriverCapabilities, DriverError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            Ok(DriverCapabilities {
                driver_id: self.id.clone(),
                cli_version: Some("1.0.0".to_owned()),
                available: true,
                unavailable_reason: None,
                models: Vec::new(),
                qualified_versions: Vec::new(),
                features: DriverFeatures::default(),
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
        Box<dyn Future<Output = Result<Box<dyn DriverSession>, DriverError>> + Send + 'async_trait>,
    >
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move { Ok(self.make_session("start")) })
    }

    fn resume_session<'life0, 'async_trait>(
        &'life0 self,
        _spec: ResumeSpec,
    ) -> Pin<
        Box<dyn Future<Output = Result<Box<dyn DriverSession>, DriverError>> + Send + 'async_trait>,
    >
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            if self.pause_resume.load(Ordering::SeqCst) {
                self.resume_entered.notify_one();
                self.allow_resume_finish.notified().await;
            }
            if self.fail_resume.load(Ordering::SeqCst) {
                return Err(DriverError::ProcessExited(
                    "simulated driver resume failure".to_owned(),
                ));
            }
            Ok(self.make_session("resumed"))
        })
    }
}

async fn new_engine(home: &Path, driver: Arc<ScriptedDriver>) -> CoreEngine {
    CoreEngine::new(CoreConfig::new(home.to_path_buf()), vec![driver])
        .await
        .expect("create engine")
}

#[tokio::test]
async fn active_session_resume_failure_rolls_back_to_idle_and_allows_retry() {
    let home = TempDir::new("resume-active-fail-home");
    let ws = TempDir::new("resume-active-fail-ws");
    let drv = ScriptedDriver::new("mock-resume");
    let engine = new_engine(home.path(), Arc::clone(&drv)).await;

    let snap = engine
        .create_session(
            &CallerContext::ExternalHost,
            CreateSessionRequest {
                driver: Some("mock-resume".to_owned()),
                role: None,
                inline_instructions: None,
                workspace: ws.path().to_path_buf(),
                parent_session_id: None,
                policy: None,
                allow_delegation: true,
                model: None,
                effort: None,
                access: Some(AccessMode::WorkspaceWrite),
                approval_policy: Some(ApprovalPolicy::Interactive),
                output_schema: None,
                context_refs: Vec::new(),
                constraints: Default::default(),
                mailbox_tools: None,
                mcp_servers: Vec::new(),
                require_mcp_attach_verification: true,
            },
        )
        .await
        .expect("create session");

    let token = engine
        .mint_actor_token(&CallerContext::ExternalHost, &snap.session_id)
        .await
        .expect("mint token");
    let _lease = engine
        .acquire_writer_lease(&CallerContext::ExternalHost, ws.path(), &snap.session_id)
        .await
        .expect("acquire lease");

    // Start a turn and emit a pending interaction on the live session.
    let turn = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "in flight".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit turn");

    let h0 = drv.handle(0);
    h0.emit(NormalizedEvent::InteractionRequested {
        request: InteractionRequest {
            interaction_id: "int-1".to_owned(),
            turn_id: turn.turn_id.clone(),
            kind: InteractionKind::CommandApproval {
                command: vec!["echo".to_owned(), "ok".to_owned()],
                cwd: None,
                reason: Some("test approval".to_owned()),
            },
            original_kind: "command".to_owned(),
            title: "Approve write?".to_owned(),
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
    poll_until("pending interaction persisted", || async {
        engine
            .get_session(&CallerContext::ExternalHost, &snap.session_id)
            .await
            .map(|s| s.pending_interaction_count == 1)
            .unwrap_or(false)
    })
    .await;

    // Subscribe to live events before triggering failed resume.
    let (_replay, mut live_rx) = engine
        .subscribe_events(&CallerContext::ExternalHost, &snap.session_id, None)
        .await
        .expect("subscribe");

    // Force driver resume to fail while session is currently Active.
    drv.fail_resume.store(true, Ordering::SeqCst);
    let err = engine
        .resume_session(
            &CallerContext::ExternalHost,
            &snap.session_id,
            ResumeSessionRequest::default(),
        )
        .await
        .expect_err("resume must fail");
    assert_eq!(err.code, ErrorCode::InternalError);
    assert!(
        h0.is_closed(),
        "previous live driver handle must be closed on resume"
    );

    // Session must be cleanly detached to Idle (NOT left stuck Active!),
    // with bumped generation, cleared active_turn_id, expired interaction,
    // revoked actor token, and released writer lease.
    let after_fail = engine
        .get_session(&CallerContext::ExternalHost, &snap.session_id)
        .await
        .expect("get session");
    assert_eq!(after_fail.status, SessionStatus::Idle);
    assert_eq!(after_fail.session_generation, 2);
    assert_eq!(after_fail.active_turn_id, None);
    assert_eq!(after_fail.pending_interaction_count, 0);

    // Live subscribers must receive both `interaction_expired` and `session_recovered`.
    let ev1 = tokio::time::timeout(Duration::from_secs(1), live_rx.recv())
        .await
        .expect("recv 1")
        .expect("ev1");
    let ev2 = tokio::time::timeout(Duration::from_secs(1), live_rx.recv())
        .await
        .expect("recv 2")
        .expect("ev2");
    assert_eq!(ev1.event_type, "interaction_expired");
    assert_eq!(ev1.payload["reason"], json!("resume_failed"));
    assert_eq!(ev2.event_type, "session_recovered");
    assert_eq!(ev2.payload["reason"], json!("resume_failed"));
    assert_eq!(ev2.payload["interrupted_turns"], json!(1));
    assert_eq!(ev2.payload["expired_interactions"], json!(1));

    // Actor token was revoked, writer lease was released, and interaction marked Expired.
    assert_eq!(
        engine
            .authenticate_actor_token(&token)
            .await
            .expect_err("token revoked")
            .code,
        ErrorCode::Unauthorized
    );
    assert!(
        !engine
            .release_writer_lease(&CallerContext::ExternalHost, ws.path(), &snap.session_id)
            .await
            .expect("release writer lease check"),
        "writer lease must already be released on resume failure rollback"
    );
    let ints = engine
        .list_interactions(&CallerContext::ExternalHost, &snap.session_id, None)
        .await
        .expect("list interactions");
    assert_eq!(ints.interactions[0].status, InteractionStatus::Expired);

    // Subsequent retry resume succeeds cleanly once driver recovers.
    drv.fail_resume.store(false, Ordering::SeqCst);
    let resumed = engine
        .resume_session(
            &CallerContext::ExternalHost,
            &snap.session_id,
            ResumeSessionRequest::default(),
        )
        .await
        .expect("retry resume must succeed");
    assert_eq!(resumed.status, SessionStatus::Active);
    assert_eq!(resumed.session_generation, 3);
}

#[tokio::test]
async fn idle_and_failed_session_resume_failure_preserves_status_without_spurious_recovery() {
    let home = TempDir::new("resume-idle-fail-home");
    let ws = TempDir::new("resume-idle-fail-ws");
    let drv = ScriptedDriver::new("mock-idle-fail");
    let engine = new_engine(home.path(), Arc::clone(&drv)).await;

    let idle_snap = engine
        .create_session(
            &CallerContext::ExternalHost,
            CreateSessionRequest {
                driver: Some("mock-idle-fail".to_owned()),
                role: None,
                inline_instructions: None,
                workspace: ws.path().to_path_buf(),
                parent_session_id: None,
                policy: None,
                allow_delegation: false,
                model: None,
                effort: None,
                access: Some(AccessMode::ReadOnly),
                approval_policy: Some(ApprovalPolicy::Interactive),
                output_schema: None,
                context_refs: Vec::new(),
                constraints: Default::default(),
                mailbox_tools: None,
                mcp_servers: Vec::new(),
                require_mcp_attach_verification: true,
            },
        )
        .await
        .expect("create idle candidate");

    // Detach cleanly to Idle via shutdown.
    engine.shutdown_all_sessions().await;
    let before_idle = engine
        .get_session(&CallerContext::ExternalHost, &idle_snap.session_id)
        .await
        .expect("get idle");
    assert_eq!(before_idle.status, SessionStatus::Idle);

    // Failed resume on an Idle session must preserve Idle, generation, and revision.
    drv.fail_resume.store(true, Ordering::SeqCst);
    let _ = engine
        .resume_session(
            &CallerContext::ExternalHost,
            &idle_snap.session_id,
            ResumeSessionRequest::default(),
        )
        .await
        .expect_err("idle resume fails");
    let after_idle = engine
        .get_session(&CallerContext::ExternalHost, &idle_snap.session_id)
        .await
        .expect("get idle after fail");
    assert_eq!(after_idle.status, SessionStatus::Idle);
    assert_eq!(
        after_idle.session_generation,
        before_idle.session_generation
    );
    assert_eq!(after_idle.revision, before_idle.revision);

    // Create a second session and fail it via driver SessionClosed.
    drv.fail_resume.store(false, Ordering::SeqCst);
    let fail_snap = engine
        .create_session(
            &CallerContext::ExternalHost,
            CreateSessionRequest {
                driver: Some("mock-idle-fail".to_owned()),
                role: None,
                inline_instructions: None,
                workspace: ws.path().to_path_buf(),
                parent_session_id: None,
                policy: None,
                allow_delegation: false,
                model: None,
                effort: None,
                access: Some(AccessMode::ReadOnly),
                approval_policy: Some(ApprovalPolicy::Interactive),
                output_schema: None,
                context_refs: Vec::new(),
                constraints: Default::default(),
                mailbox_tools: None,
                mcp_servers: Vec::new(),
                require_mcp_attach_verification: true,
            },
        )
        .await
        .expect("create failed candidate");
    drv.handle(1)
        .emit(NormalizedEvent::SessionClosed {
            reason: Some("crash".to_owned()),
        })
        .await;
    poll_until("session transitioned to Failed", || async {
        engine
            .get_session(&CallerContext::ExternalHost, &fail_snap.session_id)
            .await
            .map(|s| s.status == SessionStatus::Failed)
            .unwrap_or(false)
    })
    .await;
    let before_failed = engine
        .get_session(&CallerContext::ExternalHost, &fail_snap.session_id)
        .await
        .expect("get failed");
    assert_eq!(before_failed.status, SessionStatus::Failed);

    drv.fail_resume.store(true, Ordering::SeqCst);
    let _ = engine
        .resume_session(
            &CallerContext::ExternalHost,
            &fail_snap.session_id,
            ResumeSessionRequest::default(),
        )
        .await
        .expect_err("failed resume fails");
    let after_failed = engine
        .get_session(&CallerContext::ExternalHost, &fail_snap.session_id)
        .await
        .expect("get failed after fail");
    assert_eq!(after_failed.status, SessionStatus::Failed);
    assert_eq!(
        after_failed.session_generation,
        before_failed.session_generation
    );
    assert_eq!(after_failed.revision, before_failed.revision);
}

#[tokio::test]
async fn concurrent_close_during_resume_closes_new_driver_and_preserves_closed_status() {
    let home = TempDir::new("resume-close-race-home");
    let ws = TempDir::new("resume-close-race-ws");
    let drv = ScriptedDriver::new("mock-close-race");
    let engine = Arc::new(new_engine(home.path(), Arc::clone(&drv)).await);

    let snap = engine
        .create_session(
            &CallerContext::ExternalHost,
            CreateSessionRequest {
                driver: Some("mock-close-race".to_owned()),
                role: None,
                inline_instructions: None,
                workspace: ws.path().to_path_buf(),
                parent_session_id: None,
                policy: None,
                allow_delegation: false,
                model: None,
                effort: None,
                access: Some(AccessMode::ReadOnly),
                approval_policy: Some(ApprovalPolicy::Interactive),
                output_schema: None,
                context_refs: Vec::new(),
                constraints: Default::default(),
                mailbox_tools: None,
                mcp_servers: Vec::new(),
                require_mcp_attach_verification: true,
            },
        )
        .await
        .expect("create session");

    drv.pause_resume.store(true, Ordering::SeqCst);
    let engine_bg = Arc::clone(&engine);
    let sid = snap.session_id.clone();
    let resume_task = tokio::spawn(async move {
        engine_bg
            .resume_session(
                &CallerContext::ExternalHost,
                &sid,
                ResumeSessionRequest::default(),
            )
            .await
    });

    drv.resume_entered.notified().await;

    // Close the session while `driver.resume_session` is in flight.
    let closed = engine
        .close_session(&CallerContext::ExternalHost, &snap.session_id)
        .await
        .expect("close session");
    assert_eq!(closed.status, SessionStatus::Closed);

    // Let `driver.resume_session` finish -> `update_session_resumed` sees Closed and fails 409.
    drv.allow_resume_finish.notify_one();
    let err = resume_task
        .await
        .expect("join resume")
        .expect_err("resume must fail after close");
    assert_eq!(err.code, ErrorCode::SnapshotConflict);

    // Newly created driver session (index 1) must be closed (no subprocess leak),
    // and durable status must remain Closed.
    assert!(
        drv.handle(1).is_closed(),
        "newly resumed driver handle must be closed on update_session_resumed failure"
    );
    let final_snap = engine
        .get_session(&CallerContext::ExternalHost, &snap.session_id)
        .await
        .expect("get final session");
    assert_eq!(final_snap.status, SessionStatus::Closed);
}

#[tokio::test]
async fn turn_placeholder_clearing_is_exact_across_fast_complete_and_duplicate_events() {
    let home = TempDir::new("placeholder-exact-home");
    let ws = TempDir::new("placeholder-exact-ws");
    let drv = ScriptedDriver::new("mock-placeholder");
    let engine = Arc::new(new_engine(home.path(), Arc::clone(&drv)).await);

    let snap = engine
        .create_session(
            &CallerContext::ExternalHost,
            CreateSessionRequest {
                driver: Some("mock-placeholder".to_owned()),
                role: None,
                inline_instructions: None,
                workspace: ws.path().to_path_buf(),
                parent_session_id: None,
                policy: None,
                allow_delegation: false,
                model: None,
                effort: None,
                access: Some(AccessMode::ReadOnly),
                approval_policy: Some(ApprovalPolicy::Interactive),
                output_schema: None,
                context_refs: Vec::new(),
                constraints: Default::default(),
                mailbox_tools: None,
                mcp_servers: Vec::new(),
                require_mcp_attach_verification: true,
            },
        )
        .await
        .expect("create session");

    // 1. Direct TurnCompleted without prior TurnStarted clears its exact placeholder cleanly
    // BEFORE `send_turn` returns `TurnAck`.
    *drv.next_turn_behavior.lock().unwrap() = TurnBehavior::EmitCompleteOnlyBeforeAck;
    let engine_t1 = Arc::clone(&engine);
    let sid_t1 = snap.session_id.clone();
    let t1_task = tokio::spawn(async move {
        engine_t1
            .submit_turn(
                &CallerContext::ExternalHost,
                &sid_t1,
                SubmitTurnRequest {
                    text: "direct complete".to_owned(),
                    effort: None,
                    attachments: Vec::new(),
                    output_schema_override: None,
                },
            )
            .await
    });
    drv.send_turn_entered.notified().await;
    poll_until("direct TurnCompleted persisted before ack", || async {
        let cleared = engine
            .get_session(&CallerContext::ExternalHost, &snap.session_id)
            .await
            .map(|s| s.active_turn_id.is_none())
            .unwrap_or(false);
        let has_tc = engine
            .get_timeline(&CallerContext::ExternalHost, &snap.session_id, None, 50)
            .await
            .map(|tl| {
                tl.items.iter().any(|it| {
                    it.kind == "turn_completed" && it.turn_id.as_deref() == Some("turn-1")
                })
            })
            .unwrap_or(false);
        cleared && has_tc
    })
    .await;
    drv.allow_send_turn_ack.notify_one();
    let direct_turn = t1_task
        .await
        .expect("join direct turn")
        .expect("direct complete turn");
    let after_direct = engine
        .get_session(&CallerContext::ExternalHost, &snap.session_id)
        .await
        .expect("get session");
    assert_eq!(after_direct.active_turn_id, None);

    // 2. Fast-complete Turn 2 pauses before TurnAck; while Turn 2 is paused, Turn 3 reserves
    // its own `pending-*` placeholder and pauses inside `send_turn`.
    *drv.next_turn_behavior.lock().unwrap() = TurnBehavior::EmitStartAndCompleteThenPauseBeforeAck;
    let engine_t2 = Arc::clone(&engine);
    let sid_t2 = snap.session_id.clone();
    let t2_task = tokio::spawn(async move {
        engine_t2
            .submit_turn(
                &CallerContext::ExternalHost,
                &sid_t2,
                SubmitTurnRequest {
                    text: "fast turn 2".to_owned(),
                    effort: None,
                    attachments: Vec::new(),
                    output_schema_override: None,
                },
            )
            .await
    });
    drv.send_turn_entered.notified().await;
    poll_until("turn 2 fast-completed via drain", || async {
        let cleared = engine
            .get_session(&CallerContext::ExternalHost, &snap.session_id)
            .await
            .map(|s| s.active_turn_id.is_none())
            .unwrap_or(false);
        let has_tc = engine
            .get_timeline(&CallerContext::ExternalHost, &snap.session_id, None, 50)
            .await
            .map(|tl| {
                tl.items.iter().any(|it| {
                    it.kind == "turn_completed" && it.turn_id.as_deref() == Some("turn-2")
                })
            })
            .unwrap_or(false);
        cleared && has_tc
    })
    .await;

    // Turn 2 already finished via drain so active_turn_id is None; now start Turn 3 (paused).
    *drv.next_turn_behavior.lock().unwrap() = TurnBehavior::PauseBeforeAck;
    let engine_t3 = Arc::clone(&engine);
    let sid_t3 = snap.session_id.clone();
    let t3_task = tokio::spawn(async move {
        engine_t3
            .submit_turn(
                &CallerContext::ExternalHost,
                &sid_t3,
                SubmitTurnRequest {
                    text: "turn 3".to_owned(),
                    effort: None,
                    attachments: Vec::new(),
                    output_schema_override: None,
                },
            )
            .await
    });
    drv.send_turn_entered.notified().await;

    let snap_with_t3_placeholder = engine
        .get_session(&CallerContext::ExternalHost, &snap.session_id)
        .await
        .expect("get session during t3 reservation");
    let t3_placeholder = snap_with_t3_placeholder
        .active_turn_id
        .clone()
        .expect("turn 3 placeholder must be reserved");
    assert!(t3_placeholder.starts_with("pending-"));

    // Emit duplicate TurnStarted and duplicate TurnCompleted for Turn 1 while Turn 3 is reserved.
    let h0 = drv.handle(0);
    h0.emit(NormalizedEvent::TurnStarted {
        turn_id: direct_turn.turn_id.clone(),
    })
    .await;
    h0.emit(NormalizedEvent::TurnCompleted {
        turn_id: direct_turn.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    poll_until("duplicate TurnCompleted processed by drain", || async {
        engine
            .get_timeline(&CallerContext::ExternalHost, &snap.session_id, None, 50)
            .await
            .map(|tl| {
                tl.items
                    .iter()
                    .filter(|it| {
                        it.kind == "turn_completed"
                            && it.turn_id.as_deref() == Some(direct_turn.turn_id.as_str())
                    })
                    .count()
                    >= 2
            })
            .unwrap_or(false)
    })
    .await;

    let after_dup_events = engine
        .get_session(&CallerContext::ExternalHost, &snap.session_id)
        .await
        .expect("get session after dup events");
    assert_eq!(
        after_dup_events.active_turn_id.as_deref(),
        Some(t3_placeholder.as_str()),
        "duplicate TurnStarted/TurnCompleted for earlier turn must not clear Turn 3 placeholder"
    );

    // Release Turn 2's delayed TurnAck -> Turn 2's `finalize_turn_start` + `PendingPlaceholderGuard`
    // drop must NOT clear Turn 3's active reservation or `pending_placeholder`!
    drv.allow_send_turn_ack.notify_one();
    let _t2 = t2_task.await.expect("join t2").expect("t2 succeeds");

    let after_t2_ack = engine
        .get_session(&CallerContext::ExternalHost, &snap.session_id)
        .await
        .expect("get session after delayed t2 ack");
    assert_eq!(
        after_t2_ack.active_turn_id.as_deref(),
        Some(t3_placeholder.as_str()),
        "delayed Turn 2 finalize must not clobber Turn 3 placeholder"
    );

    // Verify `PendingPlaceholderGuard` conditional drop preserved Turn 3's live
    // `pending_placeholder` slot: a direct `TurnCompleted("turn-3")` without
    // prior `TurnStarted` must clear Turn 3's exact placeholder before Turn 3's ack.
    h0.emit(NormalizedEvent::TurnCompleted {
        turn_id: "turn-3".to_owned(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    poll_until(
        "direct TurnCompleted cleared Turn 3 placeholder",
        || async {
            engine
                .get_session(&CallerContext::ExternalHost, &snap.session_id)
                .await
                .map(|s| s.active_turn_id.is_none())
                .unwrap_or(false)
        },
    )
    .await;
    let after_t3_direct_complete = engine
        .get_session(&CallerContext::ExternalHost, &snap.session_id)
        .await
        .expect("get session after direct t3 complete");
    assert_eq!(
        after_t3_direct_complete.active_turn_id, None,
        "direct TurnCompleted for Turn 3 must clear Turn 3's exact placeholder preserved across Turn 2 drop"
    );

    // Release Turn 3's TurnAck -> idempotent finalize leaves active_turn_id cleared.
    drv.allow_send_turn_ack.notify_one();
    let t3 = t3_task.await.expect("join t3").expect("t3 succeeds");
    assert_eq!(t3.turn_id, "turn-3");
    let after_t3_ack = engine
        .get_session(&CallerContext::ExternalHost, &snap.session_id)
        .await
        .expect("get session after t3 ack");
    assert_eq!(after_t3_ack.active_turn_id, None);
}

#[tokio::test]
async fn finalize_turn_start_error_releases_placeholder_and_unblocks_next_turn() {
    let home = TempDir::new("finalize-err-release-home");
    let ws = TempDir::new("finalize-err-release-ws");
    let drv = ScriptedDriver::new("mock-finalize-err");
    let engine = Arc::new(new_engine(home.path(), Arc::clone(&drv)).await);

    let snap = engine
        .create_session(
            &CallerContext::ExternalHost,
            CreateSessionRequest {
                driver: Some("mock-finalize-err".to_owned()),
                role: None,
                inline_instructions: None,
                workspace: ws.path().to_path_buf(),
                parent_session_id: None,
                policy: None,
                allow_delegation: false,
                model: None,
                effort: None,
                access: Some(AccessMode::ReadOnly),
                approval_policy: Some(ApprovalPolicy::Interactive),
                output_schema: None,
                context_refs: Vec::new(),
                constraints: Default::default(),
                mailbox_tools: None,
                mcp_servers: Vec::new(),
                require_mcp_attach_verification: true,
            },
        )
        .await
        .expect("create session");

    // Pause Turn 1 inside `send_turn` while `sessions.active_turn_id` holds its `pending-*` placeholder.
    *drv.next_turn_behavior.lock().unwrap() = TurnBehavior::PauseBeforeAck;
    let engine_t1 = Arc::clone(&engine);
    let sid_t1 = snap.session_id.clone();
    let t1_task = tokio::spawn(async move {
        engine_t1
            .submit_turn(
                &CallerContext::ExternalHost,
                &sid_t1,
                SubmitTurnRequest {
                    text: "turn 1".to_owned(),
                    effort: None,
                    attachments: Vec::new(),
                    output_schema_override: None,
                },
            )
            .await
    });
    drv.send_turn_entered.notified().await;

    let reserved_snap = engine
        .get_session(&CallerContext::ExternalHost, &snap.session_id)
        .await
        .expect("get reserved snap");
    let placeholder = reserved_snap
        .active_turn_id
        .clone()
        .expect("placeholder must be set");
    assert!(placeholder.starts_with("pending-"));

    // Remove the `reserved` turn row while leaving `sessions.active_turn_id = placeholder`
    // so `finalize_turn_start` deterministically returns `SnapshotConflict` without clearing
    // `sessions.active_turn_id`; `submit_turn` must release the stranded placeholder on error.
    {
        let conn = rusqlite::Connection::open(home.path().join("state.db")).expect("open state.db");
        let deleted = conn
            .execute(
                "DELETE FROM turns WHERE session_id = ?1 AND turn_id = ?2 AND status = 'reserved'",
                rusqlite::params![snap.session_id, placeholder],
            )
            .expect("delete reserved row");
        assert_eq!(deleted, 1);
    }

    drv.allow_send_turn_ack.notify_one();
    let err = t1_task
        .await
        .expect("join t1")
        .expect_err("finalize_turn_start must fail when reservation was revoked");
    assert_eq!(err.code, ErrorCode::SnapshotConflict);

    // `submit_turn` must have released `active_turn_id` so the session is NOT stranded!
    let after_err = engine
        .get_session(&CallerContext::ExternalHost, &snap.session_id)
        .await
        .expect("get session after finalize err");
    assert_eq!(
        after_err.active_turn_id, None,
        "failed finalize_turn_start must release stranded placeholder reservation"
    );

    // Subsequent turn submission succeeds cleanly (unblocked).
    *drv.next_turn_behavior.lock().unwrap() = TurnBehavior::Normal;
    let t2 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "turn 2 after recovery".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("subsequent turn must succeed after placeholder release");
    assert_eq!(
        engine
            .get_session(&CallerContext::ExternalHost, &snap.session_id)
            .await
            .expect("get session")
            .active_turn_id
            .as_deref(),
        Some(t2.turn_id.as_str())
    );
}
