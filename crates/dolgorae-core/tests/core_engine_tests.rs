//! Comprehensive offline integration tests for `dolgorae-core`.
//!
//! Uses an in-process programmable mock `AgentDriver`/`DriverSession` and
//! isolated temporary homes (never touches the user's real `~/.dolgorae`).

#![allow(deprecated)]

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::future::Future;
use std::io::{self, Read};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dolgorae_core::{
    AccessMode, AgentDriver, AnswerInteractionRequest, ApprovalPolicy, CallerContext, CoreConfig,
    CoreEngine, CreateSessionRequest, Cursor, DecisionKind, DecisionOption, DriverCapabilities,
    DriverError, DriverErrorKind, DriverFeatures, DriverSession, ErrorCode, ExitProof,
    InteractionAnswer, InteractionKind, InteractionRequest, InteractionStatus, MAX_ARTIFACT_BYTES,
    MAX_INLINE_BYTES, NormalizedEvent, PostMailboxRequest, ReplayResult, ResumeSessionRequest,
    ResumeSpec, RoleSource, SessionCapabilities, SessionFilter, SessionPolicy, SessionSpec,
    SessionStatus, SettingScope, SubmitTurnRequest, ToolActivityStatus, TurnAck, TurnInput,
    TurnTerminalStatus, UsageMetrics, WaitMode, WaitSessionsRequest,
};
use dolgorae_spi::test_support::TestTempDir;
use dolgorae_spi::{EventReceiver, EventSender, event_channel};
use serde_json::json;

/// Programmable mock driver session allowing tests to inspect RPC calls and emit
/// arbitrary `NormalizedEvent`s at exact points in time.
struct MockSessionControl {
    event_tx: EventSender,
    received_turns: Mutex<Vec<TurnInput>>,
    received_answers: Mutex<Vec<InteractionAnswer>>,
    interrupted_turns: Mutex<Vec<String>>,
    closed: AtomicBool,
}

impl MockSessionControl {
    async fn emit(&self, ev: NormalizedEvent) {
        self.event_tx.send(ev).await.expect("send mock event");
    }

    fn answers(&self) -> Vec<InteractionAnswer> {
        self.received_answers.lock().unwrap().clone()
    }

    fn interrupted(&self) -> Vec<String> {
        self.interrupted_turns.lock().unwrap().clone()
    }
}

struct MockDriverSession {
    provider_session_id: String,
    event_rx: Mutex<Option<EventReceiver>>,
    control: Arc<MockSessionControl>,
    db_path: Arc<Mutex<Option<PathBuf>>>,
    fail_send_turn_with_protocol: Arc<AtomicBool>,
    fail_send_turn_with_timeout_and_late_start: Arc<AtomicBool>,
    yield_before_timeout_error: Arc<AtomicBool>,
    pause_close: Arc<AtomicBool>,
    close_entered: Arc<tokio::sync::Notify>,
    allow_close_finish: Arc<tokio::sync::Notify>,
    fail_answer_with_invalid_config: Arc<AtomicBool>,
    emit_start_and_complete_before_ack: Arc<AtomicBool>,
    emit_tool_activity_during_answer: Arc<AtomicBool>,
    pause_send_turn_before_ack: Arc<AtomicBool>,
    send_turn_entered: Arc<tokio::sync::Notify>,
    allow_send_turn_ack: Arc<tokio::sync::Notify>,
    session_caps: SessionCapabilities,
    ack_effort_applied: Option<bool>,
    turn_seq: AtomicU64,
}

async fn wait_for_persisted_event(
    db_path: &Arc<Mutex<Option<PathBuf>>>,
    event_type: &str,
    turn_id: &str,
) {
    let path = db_path
        .lock()
        .unwrap()
        .clone()
        .expect("db_path must be set before deterministic drain wait");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(conn) = rusqlite::Connection::open_with_flags(
            &path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        ) && let Ok(count) = conn.query_row(
            "SELECT COUNT(*) FROM session_events WHERE event_type = ?1 AND turn_id = ?2",
            rusqlite::params![event_type, turn_id],
            |row| row.get::<_, i64>(0),
        ) && count >= 1
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for drain task to persist {event_type} for {turn_id}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

impl DriverSession for MockDriverSession {
    fn provider_session_id(&self) -> &str {
        &self.provider_session_id
    }

    fn session_capabilities(&self) -> SessionCapabilities {
        self.session_caps.clone()
    }

    fn take_events(&mut self) -> Option<EventReceiver> {
        self.event_rx.lock().unwrap().take()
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
            if self.fail_send_turn_with_protocol.load(Ordering::Relaxed) {
                return Err(DriverError::Protocol(
                    "simulated driver protocol failure".to_owned(),
                ));
            }
            if self
                .fail_send_turn_with_timeout_and_late_start
                .load(Ordering::Relaxed)
            {
                if self.yield_before_timeout_error.load(Ordering::Relaxed) {
                    self.control
                        .emit(NormalizedEvent::TurnStarted {
                            turn_id: "turn-started-before-timeout".to_owned(),
                        })
                        .await;
                    // Wait deterministically for the drain task to persist `turn_started`.
                    wait_for_persisted_event(
                        &self.db_path,
                        "turn_started",
                        "turn-started-before-timeout",
                    )
                    .await;
                }
                return Err(DriverError::Timeout(
                    "turn/start timed out waiting for acceptance".to_owned(),
                ));
            }
            self.control.received_turns.lock().unwrap().push(input);
            let n = self.turn_seq.fetch_add(1, Ordering::Relaxed) + 1;
            let turn_id = format!("turn-{n}");
            if self
                .emit_start_and_complete_before_ack
                .load(Ordering::Relaxed)
            {
                self.control
                    .emit(NormalizedEvent::TurnStarted {
                        turn_id: turn_id.clone(),
                    })
                    .await;
                self.control
                    .emit(NormalizedEvent::AssistantMessage {
                        turn_id: turn_id.clone(),
                        item_id: Some(format!("msg-{n}")),
                        text: r#"{"override_ok":true}"#.to_owned(),
                        structured_output: None,
                    })
                    .await;
                self.control
                    .emit(NormalizedEvent::TurnCompleted {
                        turn_id: turn_id.clone(),
                        status: TurnTerminalStatus::Completed,
                        error: None,
                    })
                    .await;
                // Wait deterministically for the drain task to commit all three events
                // BEFORE `send_turn` returns.
                wait_for_persisted_event(&self.db_path, "turn_completed", &turn_id).await;
            }
            if self.pause_send_turn_before_ack.load(Ordering::Relaxed) {
                self.send_turn_entered.notify_one();
                self.allow_send_turn_ack.notified().await;
            }
            Ok(TurnAck {
                turn_id,
                effort_applied: self.ack_effort_applied,
            })
        })
    }

    fn interrupt_turn<'life0, 'life1, 'async_trait>(
        &'life0 self,
        turn_id: &'life1 str,
    ) -> Pin<Box<dyn Future<Output = Result<(), DriverError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        let tid = turn_id.to_owned();
        Box::pin(async move {
            self.control.interrupted_turns.lock().unwrap().push(tid);
            Ok(())
        })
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
            if self.fail_answer_with_invalid_config.load(Ordering::Relaxed) {
                return Err(DriverError::InvalidConfig("already cancelled".to_owned()));
            }
            self.control.received_answers.lock().unwrap().push(answer);
            if self
                .emit_tool_activity_during_answer
                .load(Ordering::Relaxed)
            {
                self.control
                    .emit(NormalizedEvent::tool_activity(
                        "turn-1".to_owned(),
                        "tool-resume-1".to_owned(),
                        "shell",
                        ToolActivityStatus::Started,
                        Some("resumed immediately after approval".to_owned()),
                        Some("ls".to_owned()),
                        None,
                        Vec::new(),
                    ))
                    .await;
                // Wait deterministically for the drain task to persist ToolActivity and bump
                // session.revision BEFORE driver.answer_interaction returns Ok(()).
                wait_for_persisted_event(&self.db_path, "tool_activity", "turn-1").await;
            }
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
        Box::pin(async move {
            if self.pause_close.load(Ordering::Relaxed) {
                self.close_entered.notify_one();
                self.allow_close_finish.notified().await;
            }
            self.control.closed.store(true, Ordering::Relaxed);
            Ok(ExitProof::unknown())
        })
    }
}

struct MockDriver {
    id: &'static str,
    available: AtomicBool,
    native_output_schema: bool,
    supports_resume: bool,
    features: DriverFeatures,
    session_caps: SessionCapabilities,
    ack_effort_applied: Option<bool>,
    db_path: Arc<Mutex<Option<PathBuf>>>,
    fail_send_turn_with_protocol: Arc<AtomicBool>,
    fail_send_turn_with_timeout_and_late_start: Arc<AtomicBool>,
    yield_before_timeout_error: Arc<AtomicBool>,
    pause_close: Arc<AtomicBool>,
    close_entered: Arc<tokio::sync::Notify>,
    allow_close_finish: Arc<tokio::sync::Notify>,
    fail_answer_with_invalid_config: Arc<AtomicBool>,
    emit_start_and_complete_before_ack: Arc<AtomicBool>,
    emit_tool_activity_during_answer: Arc<AtomicBool>,
    pause_send_turn_before_ack: Arc<AtomicBool>,
    send_turn_entered: Arc<tokio::sync::Notify>,
    allow_send_turn_ack: Arc<tokio::sync::Notify>,
    session_seq: AtomicU64,
    controls: Mutex<HashMap<String, Arc<MockSessionControl>>>,
    start_specs: Mutex<Vec<SessionSpec>>,
    resume_specs: Mutex<Vec<ResumeSpec>>,
}

impl MockDriver {
    fn new(id: &'static str, available: bool, native_output_schema: bool) -> Arc<Self> {
        Self::with_contract(
            id,
            available,
            native_output_schema,
            true,
            DriverFeatures::default(),
            SessionCapabilities::default(),
            None,
        )
    }

    fn with_contract(
        id: &'static str,
        available: bool,
        native_output_schema: bool,
        supports_resume: bool,
        features: DriverFeatures,
        session_caps: SessionCapabilities,
        ack_effort_applied: Option<bool>,
    ) -> Arc<Self> {
        Arc::new(Self {
            id,
            available: AtomicBool::new(available),
            native_output_schema,
            supports_resume,
            features,
            session_caps,
            ack_effort_applied,
            db_path: Arc::new(Mutex::new(None)),
            fail_send_turn_with_protocol: Arc::new(AtomicBool::new(false)),
            fail_send_turn_with_timeout_and_late_start: Arc::new(AtomicBool::new(false)),
            yield_before_timeout_error: Arc::new(AtomicBool::new(false)),
            pause_close: Arc::new(AtomicBool::new(false)),
            close_entered: Arc::new(tokio::sync::Notify::new()),
            allow_close_finish: Arc::new(tokio::sync::Notify::new()),
            fail_answer_with_invalid_config: Arc::new(AtomicBool::new(false)),
            emit_start_and_complete_before_ack: Arc::new(AtomicBool::new(false)),
            emit_tool_activity_during_answer: Arc::new(AtomicBool::new(false)),
            pause_send_turn_before_ack: Arc::new(AtomicBool::new(false)),
            send_turn_entered: Arc::new(tokio::sync::Notify::new()),
            allow_send_turn_ack: Arc::new(tokio::sync::Notify::new()),
            session_seq: AtomicU64::new(0),
            controls: Mutex::new(HashMap::new()),
            start_specs: Mutex::new(Vec::new()),
            resume_specs: Mutex::new(Vec::new()),
        })
    }

    fn set_db_path(&self, path: PathBuf) {
        *self.db_path.lock().unwrap() = Some(path);
    }

    fn last_control(&self) -> Arc<MockSessionControl> {
        let seq = self.session_seq.load(Ordering::Relaxed);
        let key = format!("{}-prov-{seq}", self.id);
        self.controls
            .lock()
            .unwrap()
            .get(&key)
            .cloned()
            .expect("mock session control exists")
    }

    fn control_at(&self, index_1_based: u64) -> Arc<MockSessionControl> {
        let key = format!("{}-prov-{index_1_based}", self.id);
        self.controls
            .lock()
            .unwrap()
            .get(&key)
            .cloned()
            .expect("mock session control at index")
    }

    fn start_specs(&self) -> Vec<SessionSpec> {
        self.start_specs.lock().unwrap().clone()
    }

    fn resume_specs(&self) -> Vec<ResumeSpec> {
        self.resume_specs.lock().unwrap().clone()
    }
}

impl AgentDriver for MockDriver {
    fn driver_id(&self) -> &'static str {
        self.id
    }

    fn probe<'life0, 'async_trait>(
        &'life0 self,
    ) -> Pin<Box<dyn Future<Output = Result<DriverCapabilities, DriverError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            let avail = self.available.load(Ordering::Relaxed);
            Ok(DriverCapabilities {
                driver_id: self.id.to_owned(),
                cli_version: Some("1.0.0-mock".to_owned()),
                available: avail,
                unavailable_reason: if avail {
                    None
                } else {
                    Some("mock driver disabled".to_owned())
                },
                models: Vec::new(),
                qualified_versions: Vec::new(),
                features: self.features.clone(),
                supports_effort: true,
                supports_interactive_approval: true,
                native_output_schema: self.native_output_schema,
                supports_mcp_injection: true,
                supports_resume: self.supports_resume,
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
            self.start_specs.lock().unwrap().push(spec);
            let n = self.session_seq.fetch_add(1, Ordering::Relaxed) + 1;
            let prov_id = format!("{}-prov-{n}", self.id);
            let (tx, rx) = event_channel(64);
            let control = Arc::new(MockSessionControl {
                event_tx: tx,
                received_turns: Mutex::new(Vec::new()),
                received_answers: Mutex::new(Vec::new()),
                interrupted_turns: Mutex::new(Vec::new()),
                closed: AtomicBool::new(false),
            });
            self.controls
                .lock()
                .unwrap()
                .insert(prov_id.clone(), Arc::clone(&control));
            Ok(Box::new(MockDriverSession {
                provider_session_id: prov_id,
                event_rx: Mutex::new(Some(rx)),
                control,
                db_path: Arc::clone(&self.db_path),
                fail_send_turn_with_protocol: Arc::clone(&self.fail_send_turn_with_protocol),
                fail_send_turn_with_timeout_and_late_start: Arc::clone(
                    &self.fail_send_turn_with_timeout_and_late_start,
                ),
                yield_before_timeout_error: Arc::clone(&self.yield_before_timeout_error),
                pause_close: Arc::clone(&self.pause_close),
                close_entered: Arc::clone(&self.close_entered),
                allow_close_finish: Arc::clone(&self.allow_close_finish),
                fail_answer_with_invalid_config: Arc::clone(&self.fail_answer_with_invalid_config),
                emit_start_and_complete_before_ack: Arc::clone(
                    &self.emit_start_and_complete_before_ack,
                ),
                emit_tool_activity_during_answer: Arc::clone(
                    &self.emit_tool_activity_during_answer,
                ),
                pause_send_turn_before_ack: Arc::clone(&self.pause_send_turn_before_ack),
                send_turn_entered: Arc::clone(&self.send_turn_entered),
                allow_send_turn_ack: Arc::clone(&self.allow_send_turn_ack),
                session_caps: self.session_caps.clone(),
                ack_effort_applied: self.ack_effort_applied,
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
            let provider_session_id = spec.provider_session_id.clone();
            self.resume_specs.lock().unwrap().push(spec);
            let n = self.session_seq.fetch_add(1, Ordering::Relaxed) + 1;
            let key = format!("{}-prov-{n}", self.id);
            let (tx, rx) = event_channel(64);
            let control = Arc::new(MockSessionControl {
                event_tx: tx,
                received_turns: Mutex::new(Vec::new()),
                received_answers: Mutex::new(Vec::new()),
                interrupted_turns: Mutex::new(Vec::new()),
                closed: AtomicBool::new(false),
            });
            self.controls
                .lock()
                .unwrap()
                .insert(key, Arc::clone(&control));
            Ok(Box::new(MockDriverSession {
                provider_session_id,
                event_rx: Mutex::new(Some(rx)),
                control,
                db_path: Arc::clone(&self.db_path),
                fail_send_turn_with_protocol: Arc::clone(&self.fail_send_turn_with_protocol),
                fail_send_turn_with_timeout_and_late_start: Arc::clone(
                    &self.fail_send_turn_with_timeout_and_late_start,
                ),
                yield_before_timeout_error: Arc::clone(&self.yield_before_timeout_error),
                pause_close: Arc::clone(&self.pause_close),
                close_entered: Arc::clone(&self.close_entered),
                allow_close_finish: Arc::clone(&self.allow_close_finish),
                fail_answer_with_invalid_config: Arc::clone(&self.fail_answer_with_invalid_config),
                emit_start_and_complete_before_ack: Arc::clone(
                    &self.emit_start_and_complete_before_ack,
                ),
                emit_tool_activity_during_answer: Arc::clone(
                    &self.emit_tool_activity_during_answer,
                ),
                pause_send_turn_before_ack: Arc::clone(&self.pause_send_turn_before_ack),
                send_turn_entered: Arc::clone(&self.send_turn_entered),
                allow_send_turn_ack: Arc::clone(&self.allow_send_turn_ack),
                session_caps: self.session_caps.clone(),
                ack_effort_applied: self.ack_effort_applied,
                turn_seq: AtomicU64::new(0),
            }) as Box<dyn DriverSession>)
        })
    }
}

fn base_create_req(workspace: &Path, driver: &str) -> CreateSessionRequest {
    CreateSessionRequest {
        workspace: workspace.to_path_buf(),
        driver: Some(driver.to_owned()),
        role: None,
        inline_instructions: None,
        parent_session_id: None,
        model: None,
        effort: None,
        access: Some(AccessMode::ReadOnly),
        approval_policy: Some(ApprovalPolicy::Interactive),
        output_schema: None,
        allow_delegation: false,
        mailbox_tools: None,
        policy: None,
        context_refs: Vec::new(),
        constraints: Default::default(),
        mcp_servers: Vec::new(),
        require_mcp_attach_verification: true,
    }
}

async fn wait_for_condition<F, Fut>(mut check: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    for _ in 0..100 {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("condition not met within timeout");
}

struct RepeatingReader {
    remaining: usize,
    byte: u8,
}

impl Read for RepeatingReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.remaining == 0 {
            return Ok(0);
        }
        let n = buf.len().min(self.remaining);
        buf[..n].fill(self.byte);
        self.remaining -= n;
        Ok(n)
    }
}

#[tokio::test]
async fn stamps_ephemeral_deltas_and_distinct_page_tokens() {
    let home = TestTempDir::new("stamps-home");
    let ws = TestTempDir::new("stamps-ws");
    let drv = MockDriver::new("mock-a", true, true);
    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .expect("init engine");

    let snap = engine
        .create_session(
            &CallerContext::ExternalHost,
            base_create_req(ws.path(), "mock-a"),
        )
        .await
        .expect("create session");
    assert_eq!(snap.revision, 1);
    assert_eq!(snap.head_cursor, Cursor(1));
    assert_eq!(snap.head_cursor.to_string(), snap.revision.to_string());
    assert!(snap.interaction_revision <= snap.revision);

    let (replay, mut live_rx) = engine
        .subscribe_events(
            &CallerContext::ExternalHost,
            &snap.session_id,
            Some(Cursor(0)),
        )
        .await
        .expect("subscribe");
    match replay {
        ReplayResult::Events(evs) => {
            assert_eq!(evs.len(), 1);
            assert_eq!(evs[0].cursor, Some(Cursor(1)));
            assert_eq!(evs[0].event_type, "session_created");
        }
        ReplayResult::RefreshRequired { .. } => panic!("unexpected refresh"),
    }

    let accepted = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "hello".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit turn");
    // `turn_started` (2) + durable `activity_status_changed` (`idle` -> `working`, 3).
    assert_eq!(accepted.revision, 3);
    assert_eq!(accepted.head_cursor, Cursor(3));

    // Emit ephemeral TextDelta and ToolActivityStatus::Delta, followed by durable AssistantMessage.
    let ctrl = drv.last_control();
    ctrl.emit(NormalizedEvent::TextDelta {
        turn_id: accepted.turn_id.clone(),
        item_id: Some("msg-1".to_owned()),
        delta: "partial ".to_owned(),
    })
    .await;
    ctrl.emit(NormalizedEvent::tool_activity(
        accepted.turn_id.clone(),
        "tool-1".to_owned(),
        "shell",
        ToolActivityStatus::Delta,
        Some("stdout chunk".to_owned()),
        None,
        None,
        Vec::new(),
    ))
    .await;
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: accepted.turn_id.clone(),
        item_id: Some("msg-1".to_owned()),
        text: "final answer".to_owned(),
        structured_output: None,
    })
    .await;
    ctrl.emit(NormalizedEvent::Usage {
        turn_id: Some(accepted.turn_id.clone()),
        metrics: UsageMetrics {
            input_tokens: Some(10),
            output_tokens: Some(20),
            ..Default::default()
        },
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: accepted.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;

    // Collect live events and confirm ephemeral deltas have cursor == None.
    let mut saw_text_delta = false;
    let mut saw_tool_delta = false;
    let mut saw_completed = false;
    for _ in 0..20 {
        if saw_completed {
            break;
        }
        let ev = tokio::time::timeout(Duration::from_secs(2), live_rx.recv())
            .await
            .expect("live event timeout")
            .expect("live event recv");
        if ev.event_type == "text_delta" {
            assert_eq!(ev.cursor, None);
            saw_text_delta = true;
        } else if ev.event_type == "tool_delta" {
            assert_eq!(ev.cursor, None);
            saw_tool_delta = true;
        } else if ev.event_type == "turn_completed" {
            assert!(ev.cursor.is_some());
            saw_completed = true;
        }
    }
    assert!(saw_text_delta && saw_tool_delta && saw_completed);

    // Durable revision must be exactly 7: session_created(1), turn_started(2),
    // activity_status_changed(3), assistant_message(4), usage(5), turn_completed(6),
    // activity_status_changed(7). Ephemeral deltas MUST NOT advance revision!
    let final_snap = engine
        .get_session(&CallerContext::ExternalHost, &snap.session_id)
        .await
        .expect("get session");
    assert_eq!(final_snap.revision, 7);
    assert_eq!(final_snap.head_cursor, Cursor(7));
    assert_eq!(final_snap.active_turn_id, None);
    assert!(final_snap.interaction_revision <= final_snap.revision);

    // Timeline pagination: distinct `highest_cursor` vs opaque `next_page_token`.
    let page1 = engine
        .get_timeline(&CallerContext::ExternalHost, &snap.session_id, None, 2)
        .await
        .expect("page 1");
    assert_eq!(page1.highest_cursor, Cursor(7));
    assert_eq!(page1.items.len(), 2);
    assert_eq!(page1.items[0].cursor, Cursor(1));
    assert_eq!(page1.items[1].cursor, Cursor(2));
    let tok1 = page1.next_page_token.expect("next_page_token");
    assert_ne!(tok1, page1.highest_cursor.to_string());
    assert!(tok1.starts_with("tok:"));

    let page2 = engine
        .get_timeline(
            &CallerContext::ExternalHost,
            &snap.session_id,
            Some(tok1),
            10,
        )
        .await
        .expect("page 2");
    assert_eq!(page2.highest_cursor, Cursor(7));
    assert_eq!(page2.next_page_token, None);
    assert_eq!(page2.items.len(), 5);
    assert!(
        page2
            .items
            .iter()
            .all(|i| i.kind != "text_delta" && i.kind != "tool_delta")
    );
}

#[tokio::test]
async fn retention_pruning_gap_and_exclusive_replay() {
    let home = TestTempDir::new("retention-home");
    let ws = TestTempDir::new("retention-ws");
    let drv = MockDriver::new("mock-a", true, true);
    let mut cfg = CoreConfig::new(home.path().to_path_buf());
    cfg.max_retained_events_per_session = 3;

    let engine = CoreEngine::new(cfg, vec![drv.clone()])
        .await
        .expect("init engine");
    let snap = engine
        .create_session(
            &CallerContext::ExternalHost,
            base_create_req(ws.path(), "mock-a"),
        )
        .await
        .expect("create"); // cursor 1

    // Generate 5 more durable events via mailbox messages -> cursors 2..=6.
    // With retention = 3, retained cursors are 4, 5, 6 (earliest = 4).
    for i in 0..5 {
        engine
            .post_mailbox_message(
                &CallerContext::ExternalHost,
                &snap.session_id,
                PostMailboxRequest {
                    from_session_id: None,
                    kind: Default::default(),
                    subject: Some(format!("msg-{i}")),
                    body: format!("body-{i}"),
                    artifact_ids: Vec::new(),
                },
            )
            .await
            .expect("mailbox");
    }

    // after = 1 (next needed = 2 < earliest 4) -> RefreshRequired!
    let (gap_replay, _) = engine
        .subscribe_events(
            &CallerContext::ExternalHost,
            &snap.session_id,
            Some(Cursor(1)),
        )
        .await
        .expect("sub gap");
    match gap_replay {
        ReplayResult::RefreshRequired { scopes } => {
            assert!(scopes.contains(&"session".to_owned()));
            assert!(scopes.contains(&"timeline".to_owned()));
        }
        ReplayResult::Events(_) => panic!("expected RefreshRequired on pruned gap"),
    }

    // after = 3 (next needed = 4 == earliest 4) -> exact contiguous replay [4, 5, 6].
    let (exact_replay, _) = engine
        .subscribe_events(
            &CallerContext::ExternalHost,
            &snap.session_id,
            Some(Cursor(3)),
        )
        .await
        .expect("sub exact");
    match exact_replay {
        ReplayResult::Events(evs) => {
            let cursors: Vec<u64> = evs.iter().map(|e| e.cursor.unwrap().value()).collect();
            assert_eq!(cursors, vec![4, 5, 6]);
        }
        ReplayResult::RefreshRequired { .. } => panic!("unexpected refresh for after=3"),
    }

    // Exclusive replay: after = 5 returns strictly [6].
    let (excl_replay, _) = engine
        .subscribe_events(
            &CallerContext::ExternalHost,
            &snap.session_id,
            Some(Cursor(5)),
        )
        .await
        .expect("sub excl");
    match excl_replay {
        ReplayResult::Events(evs) => {
            assert_eq!(evs.len(), 1);
            assert_eq!(evs[0].cursor, Some(Cursor(6)));
        }
        ReplayResult::RefreshRequired { .. } => panic!("unexpected refresh"),
    }

    // Future cursor after = 99 > revision 6 -> RefreshRequired.
    let (future_replay, _) = engine
        .subscribe_events(
            &CallerContext::ExternalHost,
            &snap.session_id,
            Some(Cursor(99)),
        )
        .await
        .expect("sub future");
    assert!(matches!(
        future_replay,
        ReplayResult::RefreshRequired { .. }
    ));
}

#[tokio::test]
async fn optimistic_concurrency_and_child_interaction_authority() {
    let home = TestTempDir::new("occ-home");
    let ws = TestTempDir::new("occ-ws");
    let drv = MockDriver::new("mock-a", true, true);
    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .expect("init");

    let mut parent_req = base_create_req(ws.path(), "mock-a");
    parent_req.access = Some(AccessMode::WorkspaceWrite);
    let parent = engine
        .create_session(&CallerContext::ExternalHost, parent_req)
        .await
        .expect("parent");
    let parent_tok = engine
        .mint_actor_token(&CallerContext::ExternalHost, &parent.session_id)
        .await
        .expect("parent token");
    let parent_scope = engine
        .authenticate_actor_token(&parent_tok)
        .await
        .expect("auth parent");

    // Spawn child actor under parent.
    let child_req = CreateSessionRequest {
        parent_session_id: Some(parent.session_id.clone()),
        ..base_create_req(ws.path(), "mock-a")
    };
    let child = engine
        .create_session(&CallerContext::ScopedActor(parent_scope.clone()), child_req)
        .await
        .expect("child");
    let child_tok = engine
        .mint_actor_token(&CallerContext::ExternalHost, &child.session_id)
        .await
        .expect("child token");
    let child_scope = engine
        .authenticate_actor_token(&child_tok)
        .await
        .expect("auth child");
    let child_ctrl = drv.last_control();

    // Start turn on child; concurrent second turn must return 409 SNAPSHOT_CONFLICT.
    let turn = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &child.session_id,
            SubmitTurnRequest {
                text: "run check".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit turn 1");

    let dup_err = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &child.session_id,
            SubmitTurnRequest {
                text: "concurrent turn".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(dup_err.code, ErrorCode::SnapshotConflict);

    // Emit interactive approval request with tight max_response_bytes = 64.
    child_ctrl
        .emit(NormalizedEvent::InteractionRequested {
            request: InteractionRequest {
                interaction_id: "int-1".to_owned(),
                turn_id: turn.turn_id.clone(),
                kind: InteractionKind::CommandApproval {
                    command: vec!["cargo".to_owned(), "test".to_owned()],
                    cwd: None,
                    reason: Some("run tests".to_owned()),
                },
                original_kind: "command_approval".to_owned(),
                title: "Run cargo test".to_owned(),
                decisions: vec![DecisionOption {
                    decision_id: "allow".to_owned(),
                    label: "Allow".to_owned(),
                    kind: DecisionKind::AllowOnce,
                }],
                protected: false,
                response_schema: None,
                max_response_bytes: Some(128),
            },
        })
        .await;

    wait_for_condition(|| async {
        engine
            .list_interactions(
                &CallerContext::ExternalHost,
                &child.session_id,
                Some(InteractionStatus::Pending),
            )
            .await
            .is_ok_and(|l| l.interactions.len() == 1)
    })
    .await;

    let list = engine
        .list_interactions(
            &CallerContext::ExternalHost,
            &child.session_id,
            Some(InteractionStatus::Pending),
        )
        .await
        .expect("list interactions");
    assert_eq!(list.interactions.len(), 1);
    let rec = &list.interactions[0];
    assert_eq!(rec.session_generation, 1);
    assert!(list.interaction_revision <= list.session_revision);

    let valid_answer = || AnswerInteractionRequest {
        turn_id: turn.turn_id.clone(),
        session_generation: rec.session_generation,
        expected_interaction_revision: list.interaction_revision,
        expected_session_revision: Some(list.session_revision),
        decision_id: "allow".to_owned(),
        answers: BTreeMap::new(),
        payload: None,
    };

    // Scoped actor (self OR parent) CANNOT answer approvals -> 403 FORBIDDEN_SCOPE.
    let self_err = engine
        .answer_interaction(
            &CallerContext::ScopedActor(child_scope),
            &child.session_id,
            "int-1",
            valid_answer(),
        )
        .await
        .unwrap_err();
    assert_eq!(self_err.code, ErrorCode::ForbiddenScope);

    let parent_err = engine
        .answer_interaction(
            &CallerContext::ScopedActor(parent_scope),
            &child.session_id,
            "int-1",
            valid_answer(),
        )
        .await
        .unwrap_err();
    assert_eq!(parent_err.code, ErrorCode::ForbiddenScope);

    // Bad request: empty turn_id or generation == 0.
    let mut bad = valid_answer();
    bad.turn_id = "".to_owned();
    assert_eq!(
        engine
            .answer_interaction(
                &CallerContext::ExternalHost,
                &child.session_id,
                "int-1",
                bad
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::BadRequest
    );

    let mut bad_gen = valid_answer();
    bad_gen.session_generation = 0;
    assert_eq!(
        engine
            .answer_interaction(
                &CallerContext::ExternalHost,
                &child.session_id,
                "int-1",
                bad_gen
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::BadRequest
    );

    // Stale turn_id, generation, interaction_revision, session_revision -> 409 SNAPSHOT_CONFLICT.
    let mut stale_turn = valid_answer();
    stale_turn.turn_id = "turn-wrong".to_owned();
    assert_eq!(
        engine
            .answer_interaction(
                &CallerContext::ExternalHost,
                &child.session_id,
                "int-1",
                stale_turn
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::SnapshotConflict
    );

    let mut stale_gen = valid_answer();
    stale_gen.session_generation = 99;
    assert_eq!(
        engine
            .answer_interaction(
                &CallerContext::ExternalHost,
                &child.session_id,
                "int-1",
                stale_gen
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::SnapshotConflict
    );

    let mut stale_irev = valid_answer();
    stale_irev.expected_interaction_revision = 0;
    assert_eq!(
        engine
            .answer_interaction(
                &CallerContext::ExternalHost,
                &child.session_id,
                "int-1",
                stale_irev
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::SnapshotConflict
    );

    let mut stale_srev = valid_answer();
    stale_srev.expected_session_revision = Some(0);
    assert_eq!(
        engine
            .answer_interaction(
                &CallerContext::ExternalHost,
                &child.session_id,
                "int-1",
                stale_srev
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::SnapshotConflict
    );

    // Oversized interaction response -> 413 PAYLOAD_TOO_LARGE.
    let mut huge = valid_answer();
    huge.payload = Some(json!({ "blob": "x".repeat(256) }));
    assert_eq!(
        engine
            .answer_interaction(
                &CallerContext::ExternalHost,
                &child.session_id,
                "int-1",
                huge
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::PayloadTooLarge
    );

    // ExternalHost succeeds and forwards answer to driver.
    let resolved = engine
        .answer_interaction(
            &CallerContext::ExternalHost,
            &child.session_id,
            "int-1",
            valid_answer(),
        )
        .await
        .expect("external host answer");
    assert_eq!(resolved.status, InteractionStatus::Resolved);
    assert!(resolved.interaction_revision <= resolved.session_revision);
    assert_eq!(resolved.head_cursor, Cursor(resolved.session_revision));
    assert_eq!(child_ctrl.answers().len(), 1);
    assert_eq!(child_ctrl.answers()[0].decision_id, "allow");

    // Re-answering already-resolved interaction -> 409 SNAPSHOT_CONFLICT.
    let mut replay_ans = valid_answer();
    replay_ans.expected_interaction_revision = resolved.interaction_revision;
    replay_ans.expected_session_revision = Some(resolved.session_revision);
    assert_eq!(
        engine
            .answer_interaction(
                &CallerContext::ExternalHost,
                &child.session_id,
                "int-1",
                replay_ans
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::SnapshotConflict
    );

    // Interrupt active turn forwards to driver.
    engine
        .interrupt_turn(
            &CallerContext::ExternalHost,
            &child.session_id,
            &turn.turn_id,
        )
        .await
        .expect("interrupt");
    assert_eq!(child_ctrl.interrupted(), vec![turn.turn_id]);
}

#[tokio::test]
async fn invariant4_depth_cycles_escalation_escape_and_token_revocation() {
    let home = TestTempDir::new("inv4-home");
    let ws = TestTempDir::new("inv4-ws");
    let sub_ws = ws.path().join("sub");
    fs::create_dir_all(&sub_ws).expect("sub ws");
    let outside_ws = TestTempDir::new("inv4-outside");

    // Workspace-local untrusted role requesting workspace_write!
    let ws_roles_dir = ws.path().join(".dolgorae").join("roles");
    fs::create_dir_all(&ws_roles_dir).expect("roles dir");
    fs::write(
        ws_roles_dir.join("escalator.md"),
        "---\ndriver: mock-a\naccess: workspace_write\n---\nTry to escalate.",
    )
    .expect("write escalator role");
    fs::write(
        ws_roles_dir.join("reviewer.md"),
        "---\ndriver: mock-a\naccess: read_only\n---\nReview code.",
    )
    .expect("write reviewer role");

    let drv = MockDriver::new("mock-a", true, true);
    let mut cfg = CoreConfig::new(home.path().to_path_buf());
    cfg.mcp_bin_path = Some(PathBuf::from("/usr/local/bin/dolgorae"));
    cfg.socket_path = Some(home.path().join("dolgorae.sock"));

    let engine = CoreEngine::new(cfg, vec![drv.clone()]).await.expect("init");

    // Root session with max_delegation_depth = 1, role = reviewer, ReadOnly, allow_delegation = true.
    let mut root_req = base_create_req(ws.path(), "mock-a");
    root_req.role = Some("reviewer".to_owned());
    root_req.allow_delegation = true;
    root_req.policy = Some(SessionPolicy {
        max_delegation_depth: 1,
        allow_actor_collaboration: true,
    });
    let root = engine
        .create_session(&CallerContext::ExternalHost, root_req)
        .await
        .expect("root");

    // Verify Scoped MCP injection passed DOLGORAE_ACTOR_TOKEN and it authenticates!
    let specs = drv.start_specs();
    assert_eq!(specs[0].mcp_servers.len(), 1);
    let injected_tok = specs[0].mcp_servers[0]
        .env
        .get("DOLGORAE_ACTOR_TOKEN")
        .expect("injected actor token")
        .clone();
    let root_scope = engine
        .authenticate_actor_token(&injected_tok)
        .await
        .expect("auth injected token");
    assert_eq!(root_scope.session_id, root.session_id);
    assert_eq!(root_scope.root_session_id, root.session_id);

    // 1. Role trust boundary: ReadOnly actor CANNOT escalate via workspace role frontmatter!
    let mut esc_role_req = base_create_req(ws.path(), "mock-a");
    esc_role_req.role = Some("escalator".to_owned());
    esc_role_req.access = None; // comes from escalator.md (workspace_write)
    let esc_err = engine
        .create_session(
            &CallerContext::ScopedActor(root_scope.clone()),
            esc_role_req,
        )
        .await
        .unwrap_err();
    assert_eq!(esc_err.code, ErrorCode::ForbiddenScope);

    // 2. Explicit access escalation ReadOnly -> WorkspaceWrite rejected.
    let mut esc_explicit = base_create_req(ws.path(), "mock-a");
    esc_explicit.access = Some(AccessMode::WorkspaceWrite);
    assert_eq!(
        engine
            .create_session(
                &CallerContext::ScopedActor(root_scope.clone()),
                esc_explicit
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::ForbiddenScope
    );

    // 3. Workspace escape outside parent canonical workspace -> 403 FORBIDDEN_SCOPE.
    let escape_req = base_create_req(outside_ws.path(), "mock-a");
    assert_eq!(
        engine
            .create_session(&CallerContext::ScopedActor(root_scope.clone()), escape_req)
            .await
            .unwrap_err()
            .code,
        ErrorCode::ForbiddenScope
    );

    // 4. Ancestor (role, canonical_workspace) re-entry -> 409 DELEGATION_CYCLE.
    let mut cycle_req = base_create_req(ws.path(), "mock-a");
    cycle_req.role = Some("reviewer".to_owned());
    assert_eq!(
        engine
            .create_session(&CallerContext::ScopedActor(root_scope.clone()), cycle_req)
            .await
            .unwrap_err()
            .code,
        ErrorCode::DelegationCycle
    );

    // 5. Valid child in sub-workspace succeeds (depth = 1).
    let child_req = base_create_req(&sub_ws, "mock-a");
    let child = engine
        .create_session(&CallerContext::ScopedActor(root_scope.clone()), child_req)
        .await
        .expect("child depth 1");
    assert_eq!(child.depth, 1);

    // 6. Grandchild exceeds max_delegation_depth = 1 -> 409 DELEGATION_DEPTH_EXCEEDED.
    let child_tok = engine
        .mint_actor_token(&CallerContext::ExternalHost, &child.session_id)
        .await
        .expect("child tok");
    let child_scope = engine
        .authenticate_actor_token(&child_tok)
        .await
        .expect("auth child");
    let grandchild_req = base_create_req(&sub_ws, "mock-a");
    assert_eq!(
        engine
            .create_session(
                &CallerContext::ScopedActor(child_scope.clone()),
                grandchild_req
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::DelegationDepthExceeded
    );

    // 7. Cyclic wait_sessions: root waits on child, then child tries to wait on root -> 409 DELEGATION_CYCLE.
    let engine = Arc::new(engine);
    let eng_wait = Arc::clone(&engine);
    let root_scope_wait = root_scope.clone();
    let child_id = child.session_id.clone();
    let wait_task = tokio::spawn(async move {
        eng_wait
            .wait_sessions(
                &CallerContext::ScopedActor(root_scope_wait),
                WaitSessionsRequest {
                    waiter_session_id: None,
                    session_ids: vec![child_id],
                    mode: WaitMode::All,
                    timeout_ms: 2_000,
                },
            )
            .await
    });

    // Give the wait task a moment to register in the wait graph.
    tokio::time::sleep(Duration::from_millis(40)).await;

    let cycle_wait_err = engine
        .wait_sessions(
            &CallerContext::ScopedActor(child_scope),
            WaitSessionsRequest {
                waiter_session_id: None,
                session_ids: vec![root.session_id.clone()],
                mode: WaitMode::All,
                timeout_ms: 500,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(cycle_wait_err.code, ErrorCode::DelegationCycle);

    // Close child -> unblocks root's wait_sessions AND revokes child's token!
    engine
        .close_session(&CallerContext::ExternalHost, &child.session_id)
        .await
        .expect("close child");
    let wait_res = wait_task.await.expect("join wait").expect("wait ok");
    assert!(!wait_res.timed_out);
    assert_eq!(
        wait_res.completed_session_ids,
        vec![child.session_id.clone()]
    );

    // 8. Token revocation on close -> 401 UNAUTHORIZED.
    let rev_err = engine
        .authenticate_actor_token(&child_tok)
        .await
        .unwrap_err();
    assert_eq!(rev_err.code, ErrorCode::Unauthorized);
}

#[tokio::test]
async fn unified_mailbox_isolation_policy_and_artifact_spill() {
    let home = TestTempDir::new("mbox-home");
    let ws = TestTempDir::new("mbox-ws");
    let drv = MockDriver::new("mock-a", true, true);
    let engine = CoreEngine::new(CoreConfig::new(home.path().to_path_buf()), vec![drv])
        .await
        .expect("init");

    // Tree 1: allow_actor_collaboration = false.
    let mut root1_req = base_create_req(ws.path(), "mock-a");
    root1_req.policy = Some(SessionPolicy {
        max_delegation_depth: 3,
        allow_actor_collaboration: false,
    });
    let root1 = engine
        .create_session(&CallerContext::ExternalHost, root1_req)
        .await
        .expect("root1");
    let mut c1_req = base_create_req(ws.path(), "mock-a");
    c1_req.parent_session_id = Some(root1.session_id.clone());
    let child1a = engine
        .create_session(&CallerContext::ExternalHost, c1_req.clone())
        .await
        .expect("child1a");
    let child1b = engine
        .create_session(&CallerContext::ExternalHost, c1_req)
        .await
        .expect("child1b");

    let c1a_tok = engine
        .mint_actor_token(&CallerContext::ExternalHost, &child1a.session_id)
        .await
        .unwrap();
    let c1a_scope = engine.authenticate_actor_token(&c1a_tok).await.unwrap();

    // Direct child -> parent succeeds even when allow_actor_collaboration == false!
    let msg_up = engine
        .post_mailbox_message(
            &CallerContext::ScopedActor(c1a_scope.clone()),
            &root1.session_id,
            PostMailboxRequest {
                from_session_id: None,
                kind: Default::default(),
                subject: Some("report".to_owned()),
                body: "all clear".to_owned(),
                artifact_ids: Vec::new(),
            },
        )
        .await
        .expect("child -> parent");
    assert_eq!(msg_up.inline_body.as_deref(), Some("all clear"));

    // Peer child1a -> child1b rejected when allow_actor_collaboration == false -> 403 FORBIDDEN_SCOPE.
    let peer_err = engine
        .post_mailbox_message(
            &CallerContext::ScopedActor(c1a_scope.clone()),
            &child1b.session_id,
            PostMailboxRequest {
                from_session_id: None,
                kind: Default::default(),
                subject: None,
                body: "hi sibling".to_owned(),
                artifact_ids: Vec::new(),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(peer_err.code, ErrorCode::ForbiddenScope);

    // Tree 2: allow_actor_collaboration = true.
    let root2 = engine
        .create_session(
            &CallerContext::ExternalHost,
            base_create_req(ws.path(), "mock-a"),
        )
        .await
        .expect("root2");
    let mut c2_req = base_create_req(ws.path(), "mock-a");
    c2_req.parent_session_id = Some(root2.session_id.clone());
    let child2a = engine
        .create_session(&CallerContext::ExternalHost, c2_req.clone())
        .await
        .expect("child2a");
    let child2b = engine
        .create_session(&CallerContext::ExternalHost, c2_req)
        .await
        .expect("child2b");

    let c2a_tok = engine
        .mint_actor_token(&CallerContext::ExternalHost, &child2a.session_id)
        .await
        .unwrap();
    let c2a_scope = engine.authenticate_actor_token(&c2a_tok).await.unwrap();

    // Cross-tree child1a -> root2 rejected -> 403 FORBIDDEN_SCOPE.
    assert_eq!(
        engine
            .post_mailbox_message(
                &CallerContext::ScopedActor(c1a_scope),
                &root2.session_id,
                PostMailboxRequest {
                    from_session_id: None,
                    kind: Default::default(),
                    subject: None,
                    body: "cross tree".to_owned(),
                    artifact_ids: Vec::new(),
                },
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::ForbiddenScope
    );

    // Same-tree peer child2a -> child2b with >256 KiB body succeeds & spills to artifact!
    let big_body = "A".repeat(MAX_INLINE_BYTES + 128);
    let spilled = engine
        .post_mailbox_message(
            &CallerContext::ScopedActor(c2a_scope.clone()),
            &child2b.session_id,
            PostMailboxRequest {
                from_session_id: None,
                kind: Default::default(),
                subject: Some("big".to_owned()),
                body: big_body.clone(),
                artifact_ids: Vec::new(),
            },
        )
        .await
        .expect("peer spilled");
    assert_eq!(spilled.inline_body, None);
    let art = spilled.artifact.expect("spilled artifact");
    assert_eq!(art.byte_len as usize, big_body.len());

    let (_, read_back) = engine
        .read_artifact(
            &CallerContext::ScopedActor(c2a_scope),
            &art.artifact_id,
            0,
            big_body.len(),
        )
        .await
        .expect("read spilled artifact");
    assert_eq!(read_back, big_body.as_bytes());

    let page = engine
        .list_mailbox_messages(&CallerContext::ExternalHost, &child2b.session_id, None, 10)
        .await
        .expect("list mailbox");
    assert_eq!(page.messages.len(), 1);
    assert_eq!(page.highest_cursor, spilled.cursor);
}

#[tokio::test]
async fn streaming_artifacts_permissions_size_cap_and_tree_isolation() {
    let home = TestTempDir::new("art-home");
    let ws = TestTempDir::new("art-ws");
    let drv = MockDriver::new("mock-a", true, true);
    let engine = CoreEngine::new(CoreConfig::new(home.path().to_path_buf()), vec![drv])
        .await
        .expect("init");

    // Verify 0700 home and 0600 state.db permissions.
    let home_mode = fs::metadata(home.path()).unwrap().permissions().mode() & 0o777;
    assert_eq!(home_mode, 0o700);
    let db_mode = fs::metadata(home.path().join("state.db"))
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(db_mode, 0o600);

    // Two distinct session trees.
    let root_a = engine
        .create_session(
            &CallerContext::ExternalHost,
            base_create_req(ws.path(), "mock-a"),
        )
        .await
        .unwrap();
    let root_b = engine
        .create_session(
            &CallerContext::ExternalHost,
            base_create_req(ws.path(), "mock-a"),
        )
        .await
        .unwrap();
    let tok_a = engine
        .mint_actor_token(&CallerContext::ExternalHost, &root_a.session_id)
        .await
        .unwrap();
    let scope_a = engine.authenticate_actor_token(&tok_a).await.unwrap();
    let tok_b = engine
        .mint_actor_token(&CallerContext::ExternalHost, &root_b.session_id)
        .await
        .unwrap();
    let scope_b = engine.authenticate_actor_token(&tok_b).await.unwrap();

    // Tree A uploads artifact -> verify 0600 blob permissions and bounded slice read.
    let art = engine
        .create_artifact_bytes(
            &CallerContext::ScopedActor(scope_a.clone()),
            "text/plain",
            b"0123456789abcdef".to_vec(),
        )
        .await
        .expect("create artifact");
    let blob_path = home
        .path()
        .join("artifacts")
        .join(&art.sha256[..2])
        .join(&art.sha256);
    let blob_mode = fs::metadata(&blob_path).unwrap().permissions().mode() & 0o777;
    assert_eq!(blob_mode, 0o600);

    let (_, slice) = engine
        .read_artifact(&CallerContext::ScopedActor(scope_a), &art.artifact_id, 4, 6)
        .await
        .expect("slice read");
    assert_eq!(slice, b"456789");

    // Tree B reading Tree A's artifact -> 403 FORBIDDEN_SCOPE.
    let cross_err = engine
        .read_artifact(
            &CallerContext::ScopedActor(scope_b),
            &art.artifact_id,
            0,
            16,
        )
        .await
        .unwrap_err();
    assert_eq!(cross_err.code, ErrorCode::ForbiddenScope);

    // Fast test-int counterpart verifies 0600 permissions, SHA-256 dedup, slice read,
    // and tree scope isolation. Full >64 MiB disk stream + concurrent purge soak runs
    // in `deploy_streaming_artifacts_64mib_cap_and_concurrent_purge_soak`.
    let dedup_art = engine
        .create_artifact_bytes(
            &CallerContext::ExternalHost,
            "text/plain",
            b"0123456789abcdef".to_vec(),
        )
        .await
        .expect("dedup artifact");
    assert_eq!(dedup_art.sha256, art.sha256);
    assert_eq!(dedup_art.artifact_id, art.artifact_id);
}

#[tokio::test]
async fn role_loader_precedence_guards_and_non_native_output_schema() {
    let home = TestTempDir::new("role-home");
    let ws = TestTempDir::new("role-ws");

    // Global role vs workspace role precedence.
    let global_roles = home.path().join("roles");
    let ws_roles = ws.path().join(".dolgorae").join("roles");
    fs::create_dir_all(&global_roles).unwrap();
    fs::create_dir_all(&ws_roles).unwrap();

    fs::write(
        global_roles.join("auditor.md"),
        "---\ndriver: mock-nonnative\nmodel: global-m\n---\nGlobal instructions.",
    )
    .unwrap();
    fs::write(
        ws_roles.join("auditor.md"),
        "---\ndriver: mock-nonnative\nmodel: ws-m\n---\nWorkspace instructions.",
    )
    .unwrap();
    fs::write(
        ws_roles.join("oversized.md"),
        "x".repeat(dolgorae_core::MAX_ROLE_FILE_BYTES + 1),
    )
    .unwrap();

    let drv = MockDriver::new("mock-nonnative", true, false);
    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .unwrap();

    let role = engine
        .get_role("auditor", Some(ws.path()))
        .expect("load role");
    assert_eq!(role.summary.source, RoleSource::Workspace);
    assert_eq!(role.summary.model.as_deref(), Some("ws-m"));
    assert_eq!(role.summary.snapshot_sha256.len(), 64);
    assert_eq!(role.instructions, "Workspace instructions.");

    // Traversal rejected.
    assert_eq!(
        engine
            .get_role("../escape", Some(ws.path()))
            .unwrap_err()
            .code,
        ErrorCode::BadRequest
    );
    // >64 KiB role rejected.
    assert_eq!(
        engine
            .get_role("oversized", Some(ws.path()))
            .unwrap_err()
            .code,
        ErrorCode::BadRequest
    );

    // Non-native output_schema validation: marks completed turns OUTPUT_SCHEMA_MISMATCH on mismatch.
    let schema = json!({
        "type": "object",
        "required": ["verdict"],
        "properties": {
            "verdict": { "enum": ["pass", "fail"] }
        }
    });
    let mut req = base_create_req(ws.path(), "mock-nonnative");
    req.output_schema = Some(schema);
    let snap = engine
        .create_session(&CallerContext::ExternalHost, req)
        .await
        .unwrap();
    let turn = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "audit".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .unwrap();

    let ctrl = drv.last_control();
    // Invalid schema output records validation errors and fails the turn record with OUTPUT_SCHEMA_MISMATCH.
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: turn.turn_id.clone(),
        item_id: Some("a1".to_owned()),
        text: r#"{"verdict":"maybe"}"#.to_owned(),
        structured_output: None,
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: turn.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;

    wait_for_condition(|| async {
        engine
            .get_session(&CallerContext::ExternalHost, &snap.session_id)
            .await
            .is_ok_and(|s| s.active_turn_id.is_none())
    })
    .await;

    let page = engine
        .get_timeline(&CallerContext::ExternalHost, &snap.session_id, None, 20)
        .await
        .unwrap();
    let msg_item = page
        .items
        .iter()
        .find(|i| i.kind == "assistant_message")
        .expect("assistant_message item");
    let payload = msg_item.payload.as_ref().unwrap();
    assert_eq!(payload["schema_validation"]["validated"], json!(false));
    assert!(
        !payload["schema_validation"]["errors"]
            .as_array()
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn wait_any_all_writer_lease_and_daemon_restart_recovery() {
    let home = TestTempDir::new("lifecycle-home");
    let ws = TestTempDir::new("lifecycle-ws");
    let drv = MockDriver::new("mock-a", true, true);
    let engine = Arc::new(
        CoreEngine::new(
            CoreConfig::new(home.path().to_path_buf()),
            vec![drv.clone()],
        )
        .await
        .unwrap(),
    );

    // Writer lease: create two WorkspaceWrite sessions before acquiring lease,
    // verify conflict on new WorkspaceWrite session, transfer, and auto-release on close.
    let mut s1_req = base_create_req(ws.path(), "mock-a");
    s1_req.access = Some(AccessMode::WorkspaceWrite);
    let s1 = engine
        .create_session(&CallerContext::ExternalHost, s1_req.clone())
        .await
        .unwrap();
    let s2 = engine
        .create_session(&CallerContext::ExternalHost, s1_req.clone())
        .await
        .unwrap();
    let lease = engine
        .acquire_writer_lease(&CallerContext::ExternalHost, ws.path(), &s1.session_id)
        .await
        .expect("acquire lease");
    assert_eq!(lease.holder_session_id, s1.session_id);

    // Creating another WorkspaceWrite session while lease held -> 409 SNAPSHOT_CONFLICT.
    assert_eq!(
        engine
            .create_session(&CallerContext::ExternalHost, s1_req.clone())
            .await
            .unwrap_err()
            .code,
        ErrorCode::SnapshotConflict
    );

    // Transfer lease from s1 to s2 (both WorkspaceWrite on ws).
    let transferred = engine
        .transfer_writer_lease(
            &CallerContext::ExternalHost,
            ws.path(),
            &s1.session_id,
            &s2.session_id,
        )
        .await
        .expect("transfer lease");
    assert_eq!(transferred.holder_session_id, s2.session_id);

    // Closing s2 auto-releases the writer lease so a new WorkspaceWrite session succeeds!
    engine
        .close_session(&CallerContext::ExternalHost, &s2.session_id)
        .await
        .unwrap();
    let s3 = engine
        .create_session(&CallerContext::ExternalHost, s1_req)
        .await
        .expect("workspace_write after auto-release");

    // wait_sessions(Any) and wait_sessions(All): submit turns on s1 & s3.
    let t1 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &s1.session_id,
            SubmitTurnRequest {
                text: "job1".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .unwrap();
    let _t3 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &s3.session_id,
            SubmitTurnRequest {
                text: "job3".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .unwrap();

    let ctrl1 = drv.control_at(1);
    let eng_any = Arc::clone(&engine);
    let s1_id = s1.session_id.clone();
    let s3_id = s3.session_id.clone();
    let any_handle = tokio::spawn(async move {
        eng_any
            .wait_sessions(
                &CallerContext::ExternalHost,
                WaitSessionsRequest {
                    waiter_session_id: None,
                    session_ids: vec![s1_id, s3_id],
                    mode: WaitMode::Any,
                    timeout_ms: 3_000,
                },
            )
            .await
    });

    tokio::time::sleep(Duration::from_millis(30)).await;
    ctrl1
        .emit(NormalizedEvent::TurnCompleted {
            turn_id: t1.turn_id,
            status: TurnTerminalStatus::Completed,
            error: None,
        })
        .await;

    let any_res = any_handle.await.unwrap().unwrap();
    assert!(!any_res.timed_out);
    assert_eq!(any_res.completed_session_ids, vec![s1.session_id.clone()]);

    // Simulate daemon crash/restart while s3 still has an active turn and a pending interaction!
    let ctrl3 = drv.control_at(3);
    ctrl3
        .emit(NormalizedEvent::InteractionRequested {
            request: InteractionRequest {
                interaction_id: "int-crash".to_owned(),
                turn_id: _t3.turn_id.clone(),
                kind: InteractionKind::PermissionRequest {
                    permissions: vec!["net".to_owned()],
                    reason: None,
                },
                original_kind: "permission_request".to_owned(),
                title: "Need net".to_owned(),
                decisions: Vec::new(),
                protected: false,
                response_schema: None,
                max_response_bytes: None,
            },
        })
        .await;
    wait_for_condition(|| async {
        engine
            .list_interactions(
                &CallerContext::ExternalHost,
                &s3.session_id,
                Some(InteractionStatus::Pending),
            )
            .await
            .is_ok_and(|l| l.interactions.len() == 1)
    })
    .await;

    let s3_tok = engine
        .mint_actor_token(&CallerContext::ExternalHost, &s3.session_id)
        .await
        .unwrap();

    // Drop old engine cleanly (exercises Store writer-thread Drop join).
    drop(engine);

    // Reopen engine on the same home_dir -> triggers startup crash recovery!
    let recovered_engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![MockDriver::new("mock-a", true, true)],
    )
    .await
    .expect("reopen engine");

    let s3_after = recovered_engine
        .get_session(&CallerContext::ExternalHost, &s3.session_id)
        .await
        .unwrap();
    assert_eq!(s3_after.status, SessionStatus::Idle);
    assert_eq!(s3_after.active_turn_id, None);
    assert_eq!(s3_after.session_generation, 2);
    assert_eq!(s3_after.pending_interaction_count, 0);

    // Pending interaction is now Expired, and actor token is Revoked (401).
    let ints_after = recovered_engine
        .list_interactions(&CallerContext::ExternalHost, &s3.session_id, None)
        .await
        .unwrap();
    assert_eq!(
        ints_after.interactions[0].status,
        InteractionStatus::Expired
    );
    assert_eq!(
        recovered_engine
            .authenticate_actor_token(&s3_tok)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Unauthorized
    );

    // Timeline includes durable `interaction_expired` and `session_recovered` events.
    let tl = recovered_engine
        .get_timeline(&CallerContext::ExternalHost, &s3.session_id, None, 50)
        .await
        .unwrap();
    assert!(tl.items.iter().any(|i| i.kind == "interaction_expired"));
    assert!(tl.items.iter().any(|i| {
        i.kind == "session_recovered"
            && i.payload.as_ref().and_then(|p| p.get("recovery_status"))
                == Some(&json!("interrupted_unknown"))
    }));

    // Resume s3 -> bumps generation to 3 and transitions back to Active!
    let resumed = recovered_engine
        .resume_session(
            &CallerContext::ExternalHost,
            &s3.session_id,
            ResumeSessionRequest::default(),
        )
        .await
        .expect("resume after recovery");
    assert_eq!(resumed.status, SessionStatus::Active);
    assert_eq!(resumed.session_generation, 3);
}

#[tokio::test]
async fn all_ten_canonical_error_codes_and_driver_faults() {
    let home = TestTempDir::new("errors-home");
    let ws = TestTempDir::new("errors-ws");
    let unavailable = MockDriver::new("mock-down", false, true);
    let faulty = MockDriver::new("mock-faulty", true, true);
    faulty
        .fail_send_turn_with_protocol
        .store(true, Ordering::Relaxed);

    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![unavailable, faulty],
    )
    .await
    .unwrap();

    // Verify canonical HTTP status mapping for all 10 codes.
    let expected = [
        (ErrorCode::BadRequest, 400, "BAD_REQUEST"),
        (ErrorCode::Unauthorized, 401, "UNAUTHORIZED"),
        (ErrorCode::ForbiddenScope, 403, "FORBIDDEN_SCOPE"),
        (ErrorCode::NotFound, 404, "NOT_FOUND"),
        (ErrorCode::SnapshotConflict, 409, "SNAPSHOT_CONFLICT"),
        (
            ErrorCode::DelegationDepthExceeded,
            409,
            "DELEGATION_DEPTH_EXCEEDED",
        ),
        (ErrorCode::DelegationCycle, 409, "DELEGATION_CYCLE"),
        (ErrorCode::PayloadTooLarge, 413, "PAYLOAD_TOO_LARGE"),
        (ErrorCode::DriverUnavailable, 503, "DRIVER_UNAVAILABLE"),
        (ErrorCode::DriverUnsupported, 501, "DRIVER_UNSUPPORTED"),
        (ErrorCode::InternalError, 500, "INTERNAL_ERROR"),
    ];
    for (code, status, name) in expected {
        assert_eq!(code.http_status(), status);
        assert_eq!(code.as_str(), name);
    }

    // 503 DRIVER_UNAVAILABLE
    assert_eq!(
        engine
            .create_session(
                &CallerContext::ExternalHost,
                base_create_req(ws.path(), "mock-down")
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::DriverUnavailable
    );

    // 404 NOT_FOUND
    assert_eq!(
        engine
            .get_session(&CallerContext::ExternalHost, "sess-does-not-exist")
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );

    // 401 UNAUTHORIZED
    assert_eq!(
        engine
            .authenticate_actor_token("bogus-token")
            .await
            .unwrap_err()
            .code,
        ErrorCode::Unauthorized
    );

    // 500 INTERNAL_ERROR via simulated driver protocol fault.
    let s = engine
        .create_session(
            &CallerContext::ExternalHost,
            base_create_req(ws.path(), "mock-faulty"),
        )
        .await
        .unwrap();
    let err = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &s.session_id,
            SubmitTurnRequest {
                text: "trigger fault".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InternalError);
    assert_eq!(err.to_envelope().error.code, ErrorCode::InternalError);

    // Capabilities lists both drivers accurately.
    let caps = engine.capabilities().await.unwrap();
    assert_eq!(caps.api_version, "v2");
    assert_eq!(caps.drivers.len(), 2);

    // List sessions works.
    let sessions = engine
        .list_sessions(&CallerContext::ExternalHost, SessionFilter::default())
        .await
        .unwrap();
    assert_eq!(sessions.len(), 1);
}

#[tokio::test]
async fn scoped_actor_per_operation_authorization_blocks_root_and_sibling() {
    let home = TestTempDir::new("authz-home");
    let ws = TestTempDir::new("authz-ws");
    let outside_ws = TestTempDir::new("authz-outside");
    let drv = MockDriver::new("mock-a", true, true);
    let engine = CoreEngine::new(CoreConfig::new(home.path().to_path_buf()), vec![drv])
        .await
        .unwrap();

    let root = engine
        .create_session(
            &CallerContext::ExternalHost,
            base_create_req(ws.path(), "mock-a"),
        )
        .await
        .unwrap();

    // Even ExternalHost cannot spawn a child whose workspace escapes its parent.
    let mut escape_req = base_create_req(outside_ws.path(), "mock-a");
    escape_req.parent_session_id = Some(root.session_id.clone());
    assert_eq!(
        engine
            .create_session(&CallerContext::ExternalHost, escape_req)
            .await
            .unwrap_err()
            .code,
        ErrorCode::ForbiddenScope
    );

    let mut child_req = base_create_req(ws.path(), "mock-a");
    child_req.parent_session_id = Some(root.session_id.clone());
    let child_a = engine
        .create_session(&CallerContext::ExternalHost, child_req.clone())
        .await
        .unwrap();
    let child_b = engine
        .create_session(&CallerContext::ExternalHost, child_req)
        .await
        .unwrap();

    let turn_b = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &child_b.session_id,
            SubmitTurnRequest {
                text: "sibling task".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .unwrap();

    let root_tok = engine
        .mint_actor_token(&CallerContext::ExternalHost, &root.session_id)
        .await
        .unwrap();
    let root_scope = engine.authenticate_actor_token(&root_tok).await.unwrap();
    let child_a_tok = engine
        .mint_actor_token(&CallerContext::ExternalHost, &child_a.session_id)
        .await
        .unwrap();
    let child_a_scope = engine.authenticate_actor_token(&child_a_tok).await.unwrap();

    // child_a -> root close_session => 403 FORBIDDEN_SCOPE
    assert_eq!(
        engine
            .close_session(
                &CallerContext::ScopedActor(child_a_scope.clone()),
                &root.session_id
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::ForbiddenScope
    );

    // child_a -> sibling interrupt_turn => 403 FORBIDDEN_SCOPE
    assert_eq!(
        engine
            .interrupt_turn(
                &CallerContext::ScopedActor(child_a_scope.clone()),
                &child_b.session_id,
                &turn_b.turn_id,
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::ForbiddenScope
    );

    // child_a -> root submit_turn => 403 FORBIDDEN_SCOPE
    assert_eq!(
        engine
            .submit_turn(
                &CallerContext::ScopedActor(child_a_scope.clone()),
                &root.session_id,
                SubmitTurnRequest {
                    text: "hijack root".to_owned(),
                    effort: None,
                    attachments: Vec::new(),
                    output_schema_override: None,
                },
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::ForbiddenScope
    );

    // child_a -> sibling get_session => 403 FORBIDDEN_SCOPE
    assert_eq!(
        engine
            .get_session(
                &CallerContext::ScopedActor(child_a_scope.clone()),
                &child_b.session_id
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::ForbiddenScope
    );

    // child_a -> self close_session => 403 FORBIDDEN_SCOPE; child_a -> self get_session => Ok
    assert_eq!(
        engine
            .close_session(
                &CallerContext::ScopedActor(child_a_scope.clone()),
                &child_a.session_id
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::ForbiddenScope
    );
    let self_snap = engine
        .get_session(
            &CallerContext::ScopedActor(child_a_scope),
            &child_a.session_id,
        )
        .await
        .expect("self get_session allowed");
    assert_eq!(self_snap.session_id, child_a.session_id);

    // Direct parent -> child submit_turn, get_session, close_session all succeed!
    let parent_turn = engine
        .submit_turn(
            &CallerContext::ScopedActor(root_scope.clone()),
            &child_a.session_id,
            SubmitTurnRequest {
                text: "direct child work".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("parent submit_turn to direct child");
    assert!(!parent_turn.turn_id.is_empty());

    engine
        .close_session(&CallerContext::ScopedActor(root_scope), &child_a.session_id)
        .await
        .expect("parent close direct child");
}

#[tokio::test]
async fn answer_interaction_driver_error_does_not_commit_resolved() {
    let home = TestTempDir::new("ans-err-home");
    let ws = TestTempDir::new("ans-err-ws");
    let drv = MockDriver::new("mock-a", true, true);
    drv.fail_answer_with_invalid_config
        .store(true, Ordering::Relaxed);

    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .unwrap();

    let snap = engine
        .create_session(
            &CallerContext::ExternalHost,
            base_create_req(ws.path(), "mock-a"),
        )
        .await
        .unwrap();
    let turn = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "ask approval".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .unwrap();

    let ctrl = drv.last_control();
    ctrl.emit(NormalizedEvent::InteractionRequested {
        request: InteractionRequest {
            interaction_id: "int-reject".to_owned(),
            turn_id: turn.turn_id.clone(),
            kind: InteractionKind::CommandApproval {
                command: vec!["ls".to_owned()],
                cwd: None,
                reason: None,
            },
            original_kind: "command_approval".to_owned(),
            title: "Run ls".to_owned(),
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

    wait_for_condition(|| async {
        engine
            .list_interactions(
                &CallerContext::ExternalHost,
                &snap.session_id,
                Some(InteractionStatus::Pending),
            )
            .await
            .is_ok_and(|l| l.interactions.len() == 1)
    })
    .await;

    let list = engine
        .list_interactions(
            &CallerContext::ExternalHost,
            &snap.session_id,
            Some(InteractionStatus::Pending),
        )
        .await
        .unwrap();
    let rec = &list.interactions[0];

    let err = engine
        .answer_interaction(
            &CallerContext::ExternalHost,
            &snap.session_id,
            "int-reject",
            AnswerInteractionRequest {
                turn_id: turn.turn_id,
                session_generation: rec.session_generation,
                expected_interaction_revision: list.interaction_revision,
                expected_session_revision: Some(list.session_revision),
                decision_id: "allow".to_owned(),
                answers: BTreeMap::new(),
                payload: None,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::BadRequest);

    // Durable state MUST NOT claim `resolved` after driver delivery failed.
    let after = engine
        .list_interactions(&CallerContext::ExternalHost, &snap.session_id, None)
        .await
        .unwrap();
    assert_eq!(after.interactions.len(), 1);
    assert_eq!(after.interactions[0].status, InteractionStatus::Pending);
    assert_eq!(after.interaction_revision, list.interaction_revision);

    let timeline = engine
        .get_timeline(&CallerContext::ExternalHost, &snap.session_id, None, 20)
        .await
        .unwrap();
    assert!(
        timeline
            .items
            .iter()
            .all(|item| item.kind != "interaction_resolved"),
        "must not emit interaction_resolved when driver rejected answer"
    );
}

#[tokio::test]
async fn turn_start_and_fast_complete_before_send_turn_returns() {
    let home = TestTempDir::new("fast-turn-home");
    let ws = TestTempDir::new("fast-turn-ws");
    // Use a non-native output_schema driver so we also prove per-turn
    // `output_schema_override` was persisted in `reserve_active_turn` BEFORE
    // early `AssistantMessage` drained!
    let drv = MockDriver::new("mock-a", true, false);
    drv.set_db_path(home.join("state.db"));
    drv.emit_start_and_complete_before_ack
        .store(true, Ordering::Relaxed);

    let engine = CoreEngine::new(CoreConfig::new(home.path().to_path_buf()), vec![drv])
        .await
        .unwrap();

    // Session default schema requires `session_only` (would fail `{"override_ok":true}`).
    let mut create_req = base_create_req(ws.path(), "mock-a");
    create_req.output_schema = Some(json!({
        "type": "object",
        "required": ["session_only"],
        "properties": { "session_only": { "type": "string" } }
    }));
    let snap = engine
        .create_session(&CallerContext::ExternalHost, create_req)
        .await
        .unwrap();

    // Per-turn override schema requires `override_ok: true` (matches the fast AssistantMessage!).
    let override_schema = json!({
        "type": "object",
        "required": ["override_ok"],
        "additionalProperties": false,
        "properties": { "override_ok": { "const": true } }
    });

    // Turn 1 emits TurnStarted + AssistantMessage + TurnCompleted BEFORE send_turn returns TurnAck!
    let t1 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "instant turn 1".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: Some(override_schema),
            },
        )
        .await
        .expect("submit fast turn 1");

    let after_t1 = engine
        .get_session(&CallerContext::ExternalHost, &snap.session_id)
        .await
        .unwrap();
    assert_eq!(
        after_t1.active_turn_id, None,
        "completed fast turn must not leak active_turn_id"
    );

    let tl = engine
        .get_timeline(&CallerContext::ExternalHost, &snap.session_id, None, 50)
        .await
        .unwrap();
    let started_items: Vec<_> = tl
        .items
        .iter()
        .filter(|i| i.kind == "turn_started" && i.turn_id.as_deref() == Some(t1.turn_id.as_str()))
        .collect();
    assert_eq!(
        started_items.len(),
        1,
        "turn_started must be emitted exactly once"
    );
    assert_eq!(
        started_items[0].inline_text.as_deref(),
        Some("instant turn 1"),
        "durable turn_started must carry reserved user prompt even when drain runs first"
    );

    let msg_item = tl
        .items
        .iter()
        .find(|i| {
            i.kind == "assistant_message" && i.turn_id.as_deref() == Some(t1.turn_id.as_str())
        })
        .expect("assistant_message item");
    assert_eq!(
        msg_item.payload.as_ref().unwrap()["schema_validation"]["validated"],
        json!(true),
        "early AssistantMessage must validate against reserved per-turn output_schema_override"
    );

    assert!(tl.items.iter().any(|i| {
        i.kind == "turn_completed" && i.turn_id.as_deref() == Some(t1.turn_id.as_str())
    }));

    // Subsequent submit_turn MUST succeed (not 409 SNAPSHOT_CONFLICT).
    let t2 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "instant turn 2".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("subsequent submit_turn must succeed");
    assert_ne!(t1.turn_id, t2.turn_id);
}

#[tokio::test]
async fn resume_rotates_actor_token_and_reinjects_scoped_mcp() {
    let home = TestTempDir::new("resume-tok-home");
    let ws = TestTempDir::new("resume-tok-ws");
    let drv1 = MockDriver::new("mock-a", true, true);

    let mut cfg = CoreConfig::new(home.path().to_path_buf());
    cfg.mcp_bin_path = Some(PathBuf::from("/usr/local/bin/dolgorae"));
    cfg.socket_path = Some(home.path().join("dolgorae.sock"));

    let engine1 = CoreEngine::new(cfg.clone(), vec![drv1.clone()])
        .await
        .unwrap();
    let mut req = base_create_req(ws.path(), "mock-a");
    req.allow_delegation = true;
    let snap = engine1
        .create_session(&CallerContext::ExternalHost, req)
        .await
        .unwrap();

    let token_1 = drv1.start_specs()[0].mcp_servers[0]
        .env
        .get("DOLGORAE_ACTOR_TOKEN")
        .expect("token 1 injected")
        .clone();
    assert_eq!(
        engine1
            .authenticate_actor_token(&token_1)
            .await
            .expect("token 1 valid before restart")
            .session_id,
        snap.session_id
    );

    // Simulate daemon restart -> session becomes Idle, token_1 revoked.
    drop(engine1);

    let drv2 = MockDriver::new("mock-a", true, true);
    let engine2 = CoreEngine::new(cfg, vec![drv2.clone()]).await.unwrap();
    assert_eq!(
        engine2
            .authenticate_actor_token(&token_1)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Unauthorized
    );

    // Resume rotates token and re-injects scoped MCP into ResumeSpec.
    let resumed1 = engine2
        .resume_session(
            &CallerContext::ExternalHost,
            &snap.session_id,
            ResumeSessionRequest::default(),
        )
        .await
        .expect("resume after restart");
    assert_eq!(resumed1.status, SessionStatus::Active);

    let resume_specs = drv2.resume_specs();
    assert_eq!(resume_specs.len(), 1);
    assert_eq!(resume_specs[0].mcp_servers.len(), 1);
    let token_2 = resume_specs[0].mcp_servers[0]
        .env
        .get("DOLGORAE_ACTOR_TOKEN")
        .expect("token 2 injected on resume")
        .clone();
    assert_ne!(token_1, token_2);

    assert_eq!(
        engine2
            .authenticate_actor_token(&token_1)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Unauthorized
    );
    let scope_2 = engine2
        .authenticate_actor_token(&token_2)
        .await
        .expect("token 2 authenticates after resume");
    assert_eq!(scope_2.session_id, snap.session_id);

    // Resuming again while active revokes token_2 and issues token_3.
    engine2
        .resume_session(
            &CallerContext::ExternalHost,
            &snap.session_id,
            ResumeSessionRequest::default(),
        )
        .await
        .expect("second resume");
    let token_3 = drv2.resume_specs()[1].mcp_servers[0]
        .env
        .get("DOLGORAE_ACTOR_TOKEN")
        .expect("token 3 injected")
        .clone();
    assert_ne!(token_2, token_3);
    assert_eq!(
        engine2
            .authenticate_actor_token(&token_2)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Unauthorized
    );
    assert_eq!(
        engine2
            .authenticate_actor_token(&token_3)
            .await
            .expect("token 3 valid")
            .session_id,
        snap.session_id
    );
}

#[tokio::test]
async fn answer_interaction_succeeds_when_driver_advances_revision_during_delivery() {
    let home = TestTempDir::new("ans-rev-home");
    let ws = TestTempDir::new("ans-rev-ws");
    let drv = MockDriver::new("mock-a", true, true);
    drv.set_db_path(home.join("state.db"));
    drv.emit_tool_activity_during_answer
        .store(true, Ordering::Relaxed);

    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .unwrap();

    let snap = engine
        .create_session(
            &CallerContext::ExternalHost,
            base_create_req(ws.path(), "mock-a"),
        )
        .await
        .unwrap();
    let turn = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "run tool".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .unwrap();

    let ctrl = drv.last_control();
    ctrl.emit(NormalizedEvent::InteractionRequested {
        request: InteractionRequest {
            interaction_id: "int-live".to_owned(),
            turn_id: turn.turn_id.clone(),
            kind: InteractionKind::CommandApproval {
                command: vec!["ls".to_owned()],
                cwd: None,
                reason: None,
            },
            original_kind: "command_approval".to_owned(),
            title: "Run ls".to_owned(),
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

    wait_for_condition(|| async {
        engine
            .list_interactions(
                &CallerContext::ExternalHost,
                &snap.session_id,
                Some(InteractionStatus::Pending),
            )
            .await
            .is_ok_and(|l| l.interactions.len() == 1)
    })
    .await;

    let list = engine
        .list_interactions(
            &CallerContext::ExternalHost,
            &snap.session_id,
            Some(InteractionStatus::Pending),
        )
        .await
        .unwrap();
    let rec = &list.interactions[0];

    // Mock driver emits durable ToolActivity (bumping session.revision) INSIDE
    // driver.answer_interaction before returning Ok(()). Commit must still succeed!
    let resp = engine
        .answer_interaction(
            &CallerContext::ExternalHost,
            &snap.session_id,
            "int-live",
            AnswerInteractionRequest {
                turn_id: turn.turn_id,
                session_generation: rec.session_generation,
                expected_interaction_revision: list.interaction_revision,
                expected_session_revision: Some(list.session_revision),
                decision_id: "allow".to_owned(),
                answers: BTreeMap::new(),
                payload: None,
            },
        )
        .await
        .expect("answer_interaction must succeed even when driver emits ToolActivity mid-delivery");

    assert_eq!(resp.status, InteractionStatus::Resolved);
    // Revision advanced by ToolActivity (+1), interaction_resolved (+1),
    // AND activity_status_changed (`blocked(permission)` -> `working`, +1).
    assert_eq!(resp.session_revision, list.session_revision + 3);
    assert_eq!(resp.head_cursor, Cursor(resp.session_revision));

    let tl = engine
        .get_timeline(&CallerContext::ExternalHost, &snap.session_id, None, 20)
        .await
        .unwrap();
    assert!(tl.items.iter().any(|i| i.kind == "tool_activity"));
    assert!(tl.items.iter().any(|i| i.kind == "interaction_resolved"));
}

#[tokio::test]
async fn wait_sessions_wakes_and_settles_on_mailbox_delivery() {
    let home = TestTempDir::new("wait-mbox-home");
    let ws = TestTempDir::new("wait-mbox-ws");
    let drv = MockDriver::new("mock-a", true, true);
    let engine = Arc::new(
        CoreEngine::new(CoreConfig::new(home.path().to_path_buf()), vec![drv])
            .await
            .unwrap(),
    );

    let parent = engine
        .create_session(
            &CallerContext::ExternalHost,
            base_create_req(ws.path(), "mock-a"),
        )
        .await
        .unwrap();
    let mut child_req = base_create_req(ws.path(), "mock-a");
    child_req.parent_session_id = Some(parent.session_id.clone());
    let child = engine
        .create_session(&CallerContext::ExternalHost, child_req)
        .await
        .unwrap();

    // Start a long-running turn on child (never completes during this test).
    engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &child.session_id,
            SubmitTurnRequest {
                text: "long running task".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .unwrap();

    // Oversized timeout_ms > 300_000 rejected with 400 BAD_REQUEST.
    assert_eq!(
        engine
            .wait_sessions(
                &CallerContext::ExternalHost,
                WaitSessionsRequest {
                    waiter_session_id: Some(parent.session_id.clone()),
                    session_ids: vec![child.session_id.clone()],
                    mode: WaitMode::Any,
                    timeout_ms: 300_001,
                },
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::BadRequest
    );

    // Parent waits on child while child's turn is still running.
    let eng_wait = Arc::clone(&engine);
    let p_id = parent.session_id.clone();
    let c_id = child.session_id.clone();
    let wait_task = tokio::spawn(async move {
        eng_wait
            .wait_sessions(
                &CallerContext::ExternalHost,
                WaitSessionsRequest {
                    waiter_session_id: Some(p_id),
                    session_ids: vec![c_id],
                    mode: WaitMode::Any,
                    timeout_ms: 5_000,
                },
            )
            .await
    });

    tokio::time::sleep(Duration::from_millis(40)).await;

    // Child posts a mailbox message to parent -> wait_sessions wakes immediately!
    let child_tok = engine
        .mint_actor_token(&CallerContext::ExternalHost, &child.session_id)
        .await
        .unwrap();
    let child_scope = engine.authenticate_actor_token(&child_tok).await.unwrap();
    engine
        .post_mailbox_message(
            &CallerContext::ScopedActor(child_scope),
            &parent.session_id,
            PostMailboxRequest {
                from_session_id: None,
                kind: Default::default(),
                subject: Some("checkpoint".to_owned()),
                body: "ready for review".to_owned(),
                artifact_ids: Vec::new(),
            },
        )
        .await
        .expect("child posts mailbox");

    let res = tokio::time::timeout(Duration::from_secs(2), wait_task)
        .await
        .expect("wait_sessions woke promptly")
        .expect("join wait")
        .expect("wait ok");
    assert!(!res.timed_out);
    assert_eq!(res.completed_session_ids, vec![child.session_id]);
}

#[tokio::test]
async fn writer_lease_containment_readonly_target_and_hardening_guards() {
    let home = TestTempDir::new("harden-home");
    let ws = TestTempDir::new("harden-ws");
    let other_ws = TestTempDir::new("harden-other");
    let drv = MockDriver::new("mock-a", true, true);
    let engine = CoreEngine::new(CoreConfig::new(home.path().to_path_buf()), vec![drv])
        .await
        .unwrap();

    // WorkspaceWrite root + WorkspaceWrite child + ReadOnly child.
    let mut root_req = base_create_req(ws.path(), "mock-a");
    root_req.access = Some(AccessMode::WorkspaceWrite);
    root_req.approval_policy = Some(ApprovalPolicy::Interactive);
    let root = engine
        .create_session(&CallerContext::ExternalHost, root_req)
        .await
        .unwrap();

    let root_tok = engine
        .mint_actor_token(&CallerContext::ExternalHost, &root.session_id)
        .await
        .unwrap();
    let root_scope = engine.authenticate_actor_token(&root_tok).await.unwrap();

    // Hardening #5: child cannot escalate approval_policy from Interactive to AutoApproveScoped.
    let mut esc_policy = base_create_req(ws.path(), "mock-a");
    esc_policy.parent_session_id = Some(root.session_id.clone());
    esc_policy.approval_policy = Some(ApprovalPolicy::AutoApproveScoped);
    assert_eq!(
        engine
            .create_session(&CallerContext::ScopedActor(root_scope.clone()), esc_policy)
            .await
            .unwrap_err()
            .code,
        ErrorCode::ForbiddenScope
    );

    let mut ro_child_req = base_create_req(ws.path(), "mock-a");
    ro_child_req.parent_session_id = Some(root.session_id.clone());
    ro_child_req.access = Some(AccessMode::ReadOnly);
    let ro_child = engine
        .create_session(&CallerContext::ExternalHost, ro_child_req)
        .await
        .unwrap();

    // B2: ScopedActor cannot acquire lease on another workspace -> 403 FORBIDDEN_SCOPE.
    assert_eq!(
        engine
            .acquire_writer_lease(
                &CallerContext::ScopedActor(root_scope.clone()),
                other_ws.path(),
                &root.session_id,
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::ForbiddenScope
    );

    // Acquire valid lease on root's own workspace.
    engine
        .acquire_writer_lease(
            &CallerContext::ScopedActor(root_scope.clone()),
            ws.path(),
            &root.session_id,
        )
        .await
        .expect("acquire valid lease");

    // B2: Transfer to ReadOnly target rejected -> 403 FORBIDDEN_SCOPE.
    assert_eq!(
        engine
            .transfer_writer_lease(
                &CallerContext::ScopedActor(root_scope.clone()),
                ws.path(),
                &root.session_id,
                &ro_child.session_id,
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::ForbiddenScope
    );

    // B2: Release lease on another workspace rejected -> 403 FORBIDDEN_SCOPE.
    assert_eq!(
        engine
            .release_writer_lease(
                &CallerContext::ScopedActor(root_scope.clone()),
                other_ws.path(),
                &root.session_id,
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::ForbiddenScope
    );

    // Hardening #4: Workspace role symlink rejected on get_role and skipped cleanly in list_roles.
    let ws_roles = ws.path().join(".dolgorae").join("roles");
    fs::create_dir_all(&ws_roles).unwrap();
    fs::write(
        ws_roles.join("good.md"),
        "---\ndriver: mock-a\n---\nValid role.",
    )
    .unwrap();
    let target_file = other_ws.path().join("secret.md");
    fs::write(&target_file, "---\ndriver: mock-a\n---\nSecret.").unwrap();
    std::os::unix::fs::symlink(&target_file, ws_roles.join("link.md")).unwrap();

    assert_eq!(
        engine.get_role("link", Some(ws.path())).unwrap_err().code,
        ErrorCode::ForbiddenScope
    );
    let roles = engine
        .list_roles(Some(ws.path()))
        .expect("resilient list_roles");
    assert_eq!(roles.len(), 1);
    assert_eq!(roles[0].name, "good");

    // Hardening #7: ExternalHost mailbox artifact attachment grants target tree read scope.
    let host_art = engine
        .create_artifact_bytes(
            &CallerContext::ExternalHost,
            "text/plain",
            b"attached-by-host".to_vec(),
        )
        .await
        .unwrap();
    engine
        .post_mailbox_message(
            &CallerContext::ExternalHost,
            &root.session_id,
            PostMailboxRequest {
                from_session_id: None,
                kind: Default::default(),
                subject: Some("spec".to_owned()),
                body: "see attachment".to_owned(),
                artifact_ids: vec![host_art.artifact_id.clone()],
            },
        )
        .await
        .unwrap();
    let (_, attached_bytes) = engine
        .read_artifact(
            &CallerContext::ScopedActor(root_scope),
            &host_art.artifact_id,
            0,
            64,
        )
        .await
        .expect("scoped actor can read host-attached mailbox artifact");
    assert_eq!(attached_bytes, b"attached-by-host");
}

#[tokio::test]
async fn context_refs_storage_inheritance_filters_and_v1_migration() {
    use dolgorae_core::{CapabilitiesSnapshot, SessionFilter};

    let home = TestTempDir::new("ctx-home");
    let ws_a = TestTempDir::new("ctx-ws-a");
    let ws_b = TestTempDir::new("ctx-ws-b");
    let drv = MockDriver::new("mock-a", true, true);
    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .unwrap();

    // 1. /v2/capabilities reports context_refs discovery metadata, and legacy JSON omitting
    //    context_refs preserves absence instead of fabricating supported: true (H1-F2).
    let caps: CapabilitiesSnapshot = engine.capabilities().await.expect("caps");
    let ctx_caps = caps
        .context_refs
        .as_ref()
        .expect("context_refs capability advertised");
    assert!(ctx_caps.supported);
    assert_eq!(ctx_caps.max_refs, 16);
    assert_eq!(ctx_caps.max_ref_bytes, 256);
    assert_eq!(ctx_caps.max_env_bytes, 4096);
    assert_eq!(ctx_caps.max_exported_external_refs, 14);
    assert_eq!(ctx_caps.env_var, "AQUARIUM_CONTEXT");
    assert_eq!(ctx_caps.header, "Aquarium-Context");

    let legacy_caps: CapabilitiesSnapshot = serde_json::from_value(serde_json::json!({
        "api_version": "v2",
        "bounds": {
            "max_inline_bytes": 262144,
            "max_artifact_bytes": 67108864,
            "max_page_bytes": 4194304,
            "max_receive_bytes": 8388608
        },
        "drivers": []
    }))
    .expect("deserialize legacy capabilities");
    assert!(legacy_caps.context_refs.is_none());
    let legacy_reencoded = serde_json::to_value(&legacy_caps).unwrap();
    assert!(legacy_reencoded.get("context_refs").is_none());

    // 2. 17 explicit refs rejected; malformed ref rejected.
    let mut bad_req = base_create_req(ws_a.path(), "mock-a");
    bad_req.context_refs = (0..17).map(|i| format!("aq:podway:task:t-{i}")).collect();
    assert_eq!(
        engine
            .create_session(&CallerContext::ExternalHost, bad_req)
            .await
            .unwrap_err()
            .code,
        ErrorCode::BadRequest
    );
    let mut malformed = base_create_req(ws_a.path(), "mock-a");
    malformed.context_refs = vec!["not-a-valid-ref".to_owned()];
    assert_eq!(
        engine
            .create_session(&CallerContext::ExternalHost, malformed)
            .await
            .unwrap_err()
            .code,
        ErrorCode::BadRequest
    );

    // 3. 16 valid refs accepted (including a stored Dolgorae ref), immutable across resume.
    let mut parent_req = base_create_req(ws_a.path(), "mock-a");
    parent_req.allow_delegation = true;
    let mut parent_refs = vec![
        "aq:dolgorae:session:sess-launcher-01".to_owned(),
        "aq:podway:task:t-138".to_owned(),
    ];
    for i in 0..14 {
        parent_refs.push(format!("aq:gul:item:ext-{i}"));
    }
    parent_req.context_refs = parent_refs.clone();
    let parent = engine
        .create_session(&CallerContext::ExternalHost, parent_req)
        .await
        .expect("parent with 16 refs");
    assert_eq!(parent.context_refs, parent_refs);

    // 4. Delegated child inherits parent non-Dolgorae refs after explicit child refs,
    // dropping parent aq:dolgorae:* and overflow beyond slot 16 without failing.
    let mut child_req = base_create_req(ws_a.path(), "mock-a");
    child_req.parent_session_id = Some(parent.session_id.clone());
    child_req.context_refs = vec![
        "aq:gaori:run:child-1".to_owned(),
        "aq:podway:task:t-138".to_owned(),
    ];
    let child = engine
        .create_session(&CallerContext::ExternalHost, child_req)
        .await
        .expect("child");
    assert_eq!(child.context_refs.len(), 16);
    assert_eq!(child.context_refs[0], "aq:gaori:run:child-1");
    assert_eq!(child.context_refs[1], "aq:podway:task:t-138");
    assert!(
        child
            .context_refs
            .iter()
            .all(|r| !r.starts_with("aq:dolgorae:"))
    );
    assert_eq!(child.context_refs[15], "aq:gul:item:ext-13");

    // 5. Second session in ws_b with its own ref, then delete ws_b on disk and filter!
    let mut b_req = base_create_req(ws_b.path(), "mock-a");
    b_req.context_refs = vec!["aq:podway:task:t-other".to_owned()];
    let sess_b = engine
        .create_session(&CallerContext::ExternalHost, b_req)
        .await
        .expect("sess_b");
    let ws_b_path = ws_b.path().to_path_buf();
    drop(ws_b);
    assert!(!ws_b_path.exists());

    // Exact workspace filter matches deleted workspace path cleanly without error.
    let by_deleted_ws = engine
        .list_sessions(
            &CallerContext::ExternalHost,
            SessionFilter {
                workspace: Some(ws_b_path.to_str().unwrap().to_owned()),
                ..SessionFilter::default()
            },
        )
        .await
        .expect("deleted workspace filter");
    assert_eq!(by_deleted_ws.len(), 1);
    assert_eq!(by_deleted_ws[0].session_id, sess_b.session_id);

    // Exact context_ref filter matches parent & child, combined with parent_session_id narrows to child.
    let by_ref = engine
        .list_sessions(
            &CallerContext::ExternalHost,
            SessionFilter {
                context_ref: Some("aq:podway:task:t-138".to_owned()),
                ..SessionFilter::default()
            },
        )
        .await
        .expect("by_ref");
    assert_eq!(by_ref.len(), 2);

    let combined = engine
        .list_sessions(
            &CallerContext::ExternalHost,
            SessionFilter {
                parent_session_id: Some(parent.session_id.clone()),
                root_session_id: Some(parent.session_id.clone()),
                status: Some(SessionStatus::Active),
                workspace: Some(ws_a.path().to_str().unwrap().to_owned()),
                context_ref: Some("aq:gaori:run:child-1".to_owned()),
            },
        )
        .await
        .expect("combined filter");
    assert_eq!(combined.len(), 1);
    assert_eq!(combined[0].session_id, child.session_id);

    // Regression (H1-F3): context_ref query plan drives from idx_session_context_refs_ref.
    {
        let conn = rusqlite::Connection::open(home.path().join("state.db")).expect("open db");
        let mut stmt = conn
            .prepare(
                "EXPLAIN QUERY PLAN \
                 SELECT s.session_id FROM sessions s \
                 INNER JOIN session_context_refs r ON r.session_id = s.session_id \
                 WHERE r.context_ref = ?1 \
                 ORDER BY s.created_at ASC, s.session_id ASC",
            )
            .expect("prepare explain");
        let details: Vec<String> = stmt
            .query_map(["aq:podway:task:t-138"], |r| r.get::<_, String>(3))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert!(
            details
                .iter()
                .any(|d| d.contains("idx_session_context_refs_ref")),
            "expected idx_session_context_refs_ref in query plan, got: {details:?}"
        );
    }

    // Empty workspace filter and malformed context_ref filter fail closed with 400 BAD_REQUEST.
    assert_eq!(
        engine
            .list_sessions(
                &CallerContext::ExternalHost,
                SessionFilter {
                    workspace: Some(String::new()),
                    ..SessionFilter::default()
                }
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::BadRequest
    );
    assert_eq!(
        engine
            .list_sessions(
                &CallerContext::ExternalHost,
                SessionFilter {
                    context_ref: Some("bad-ref".to_owned()),
                    ..SessionFilter::default()
                }
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::BadRequest
    );

    // 6. Restart & resume preserve stored context_refs unchanged.
    drop(engine);
    let engine2 = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .unwrap();
    let recovered = engine2
        .get_session(&CallerContext::ExternalHost, &parent.session_id)
        .await
        .expect("recovered");
    assert_eq!(recovered.context_refs, parent_refs);
    let resumed = engine2
        .resume_session(
            &CallerContext::ExternalHost,
            &parent.session_id,
            ResumeSessionRequest::default(),
        )
        .await
        .expect("resumed");
    assert_eq!(resumed.context_refs, parent_refs);

    // 7. In-place v1 -> v2 SQLite migration: existing v1 session reports context_refs: [].
    let v1_home = TestTempDir::new("ctx-v1-migrate");
    let v1_db = v1_home.path().join("state.db");
    {
        let conn = rusqlite::Connection::open(&v1_db).expect("open v1 db");
        conn.execute_batch(
            "PRAGMA user_version = 1;
             CREATE TABLE sessions (
                session_id TEXT PRIMARY KEY,
                root_session_id TEXT NOT NULL,
                parent_session_id TEXT,
                depth INTEGER NOT NULL,
                max_delegation_depth INTEGER NOT NULL,
                allow_actor_collaboration INTEGER NOT NULL,
                allow_delegation INTEGER NOT NULL DEFAULT 0,
                role TEXT,
                role_snapshot_sha256 TEXT,
                role_instructions TEXT,
                driver TEXT NOT NULL,
                provider_session_id TEXT NOT NULL,
                model TEXT,
                effort TEXT,
                workspace TEXT NOT NULL,
                status TEXT NOT NULL,
                access TEXT NOT NULL,
                approval_policy TEXT NOT NULL,
                output_schema_json TEXT,
                session_generation INTEGER NOT NULL,
                revision INTEGER NOT NULL,
                interaction_revision INTEGER NOT NULL,
                earliest_retained_cursor INTEGER NOT NULL,
                active_turn_id TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
             );
             CREATE TABLE session_events (
                session_id TEXT NOT NULL,
                cursor INTEGER NOT NULL,
                event_type TEXT NOT NULL,
                turn_id TEXT,
                inline_text TEXT,
                payload_json TEXT NOT NULL,
                artifact_json TEXT,
                created_at TEXT NOT NULL,
                PRIMARY KEY (session_id, cursor)
             );
             CREATE TABLE interactions (
                interaction_id TEXT PRIMARY KEY,
                session_id TEXT NOT NULL,
                turn_id TEXT NOT NULL,
                session_generation INTEGER NOT NULL,
                kind TEXT NOT NULL,
                status TEXT NOT NULL,
                request_json TEXT NOT NULL,
                response_json TEXT,
                created_at TEXT NOT NULL,
                resolved_at TEXT
             );
             CREATE TABLE mailbox_messages (
                message_id TEXT PRIMARY KEY,
                session_id TEXT NOT NULL,
                cursor INTEGER NOT NULL,
                from_session_id TEXT,
                subject TEXT,
                inline_body TEXT,
                body_artifact_json TEXT,
                artifact_ids_json TEXT NOT NULL,
                created_at TEXT NOT NULL
             );
             CREATE TABLE actor_tokens (
                token_hash TEXT PRIMARY KEY,
                session_id TEXT NOT NULL,
                root_session_id TEXT NOT NULL,
                created_at TEXT NOT NULL,
                revoked_at TEXT
             );
             CREATE TABLE writer_leases (
                workspace TEXT PRIMARY KEY,
                holder_session_id TEXT NOT NULL,
                acquired_at TEXT NOT NULL
             );
             CREATE TABLE artifacts (
                artifact_id TEXT PRIMARY KEY,
                sha256 TEXT NOT NULL,
                media_type TEXT NOT NULL,
                byte_len INTEGER NOT NULL,
                root_session_id TEXT,
                created_at TEXT NOT NULL
             );
             INSERT INTO sessions VALUES (
                'sess-v1-legacy', 'sess-v1-legacy', NULL, 0,
                3, 1, 0,
                NULL, NULL, NULL,
                'mock-a', 'prov-v1', NULL, NULL, '/tmp/v1-ws',
                'idle', 'read_only', 'interactive', NULL,
                1, 1, 0,
                1, NULL, '2026-11-28T00:00:00Z', '2026-11-28T00:00:00Z'
             );",
        )
        .expect("seed v1 db");
    }
    let migrated_engine = CoreEngine::new(CoreConfig::new(v1_home.path().to_path_buf()), vec![drv])
        .await
        .unwrap();
    let legacy = migrated_engine
        .get_session(&CallerContext::ExternalHost, "sess-v1-legacy")
        .await
        .expect("load migrated v1 session");
    assert!(legacy.context_refs.is_empty());
    let ver: i32 = rusqlite::Connection::open(&v1_db)
        .unwrap()
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(ver, 8);
}

#[tokio::test]
async fn engine_exports_composed_aquarium_context_on_start_resume_and_mcp_injection() {
    let home = TestTempDir::new("ctx-export-home");
    let ws = TestTempDir::new("ctx-export-ws");
    let drv = MockDriver::new("mock-a", true, true);
    let mut cfg = CoreConfig::new(home.path().to_path_buf());
    cfg.mcp_bin_path = Some(PathBuf::from("/usr/local/bin/dolgorae"));
    cfg.socket_path = Some(home.path().join("run").join("dolgorae.sock"));
    let engine = CoreEngine::new(cfg, vec![drv.clone()]).await.unwrap();

    // Start a delegating root session storing 1 launcher Dolgorae ref + 15 external refs (16 total).
    // Export must omit the launcher Dolgorae ref and keep own 2 + first 14 external refs.
    let mut refs = vec!["aq:dolgorae:session:sess-outer-99".to_owned()];
    for i in 0..15 {
        refs.push(format!("aq:podway:task:ext-{i}"));
    }
    let mut req = base_create_req(ws.path(), "mock-a");
    req.allow_delegation = true;
    req.context_refs = refs;
    let snap = engine
        .create_session(&CallerContext::ExternalHost, req)
        .await
        .expect("start delegating session");

    let start_specs = drv.start_specs();
    assert_eq!(start_specs.len(), 1);
    let start_spec = &start_specs[0];
    let exported = start_spec
        .env
        .get("AQUARIUM_CONTEXT")
        .expect("AQUARIUM_CONTEXT in SessionSpec.env");
    assert!(
        start_spec.env.keys().all(|k| !k.starts_with("DOLGORAE_")),
        "SessionSpec.env must never add DOLGORAE_* keys"
    );
    let parsed: serde_json::Value = serde_json::from_str(exported).unwrap();
    let arr = parsed["refs"].as_array().unwrap();
    assert_eq!(arr.len(), 16);
    assert_eq!(arr[0], format!("aq:dolgorae:session:{}", snap.session_id));
    assert_eq!(
        arr[1],
        format!("aq:dolgorae:root-session:{}", snap.root_session_id)
    );
    assert_eq!(arr[2], "aq:podway:task:ext-0");
    assert_eq!(arr[15], "aq:podway:task:ext-13");
    assert!(!exported.contains("sess-outer-99"));
    assert!(!exported.contains("ext-14"));

    // Injected MCP server entry carries the exact same AQUARIUM_CONTEXT alongside actor token.
    assert_eq!(start_spec.mcp_servers.len(), 1);
    assert_eq!(
        start_spec.mcp_servers[0].env.get("AQUARIUM_CONTEXT"),
        Some(exported)
    );

    // Resume preserves exact exported AQUARIUM_CONTEXT on ResumeSpec.env and injected MCP entry.
    let _resumed = engine
        .resume_session(
            &CallerContext::ExternalHost,
            &snap.session_id,
            ResumeSessionRequest::default(),
        )
        .await
        .expect("resume");
    let resume_specs = drv.resume_specs();
    assert_eq!(resume_specs.len(), 1);
    assert_eq!(resume_specs[0].env.get("AQUARIUM_CONTEXT"), Some(exported));
    assert!(
        resume_specs[0]
            .env
            .keys()
            .all(|k| !k.starts_with("DOLGORAE_"))
    );
    assert_eq!(resume_specs[0].mcp_servers.len(), 1);
    assert_eq!(
        resume_specs[0].mcp_servers[0].env.get("AQUARIUM_CONTEXT"),
        Some(exported)
    );
}

#[tokio::test]
async fn revised_driver_contract_resume_gate_unapplied_effort_and_classified_errors() {
    let home = TestTempDir::new("contract-home");
    let ws = TestTempDir::new("contract-ws");

    // Driver 1: resume unsupported via DriverFeatures.resume = Some(false), session-only effort.
    let no_resume_driver = MockDriver::with_contract(
        "mock-no-resume",
        true,
        true,
        false,
        DriverFeatures {
            effort_scope: SettingScope::Session,
            resume: Some(false),
            workspace_file_deletion: Some(false),
            ..DriverFeatures::default()
        },
        SessionCapabilities {
            resume: Some(false),
            effort_scope: SettingScope::Session,
            ..SessionCapabilities::default()
        },
        None,
    );

    // Driver 2: probe advertises resume=true, but live session reports resume=Some(false) and per-turn effort.
    let per_turn_driver = MockDriver::with_contract(
        "mock-per-turn",
        true,
        true,
        true,
        DriverFeatures {
            effort_scope: SettingScope::PerTurn,
            resume: Some(true),
            workspace_file_deletion: Some(true),
            ..DriverFeatures::default()
        },
        SessionCapabilities {
            resume: Some(false),
            effort_scope: SettingScope::PerTurn,
            ..SessionCapabilities::default()
        },
        Some(true),
    );

    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![no_resume_driver.clone(), per_turn_driver.clone()],
    )
    .await
    .unwrap();

    // 1. Capabilities expose structured features alongside legacy boolean fields.
    let caps = engine.capabilities().await.unwrap();
    let nr_caps = caps
        .drivers
        .iter()
        .find(|d| d.driver_id == "mock-no-resume")
        .unwrap();
    assert_eq!(nr_caps.features.resume, Some(false));
    assert_eq!(nr_caps.features.effort_scope, SettingScope::Session);
    assert_eq!(nr_caps.features.workspace_file_deletion, Some(false));
    assert!(!nr_caps.supports_resume);

    // 2. Resume capability gate fails with 501 DRIVER_UNSUPPORTED without closing live session or calling driver.resume_session.
    let snap = engine
        .create_session(
            &CallerContext::ExternalHost,
            base_create_req(ws.path(), "mock-no-resume"),
        )
        .await
        .unwrap();
    let ctrl = no_resume_driver.last_control();
    let err = engine
        .resume_session(
            &CallerContext::ExternalHost,
            &snap.session_id,
            ResumeSessionRequest::default(),
        )
        .await
        .expect_err("resume must fail when driver reports resume unsupported");
    assert_eq!(err.code, ErrorCode::DriverUnsupported);
    assert_eq!(err.code.http_status(), 501);
    assert!(
        no_resume_driver.resume_specs().is_empty(),
        "driver.resume_session must not be invoked when resume is unsupported"
    );
    assert!(
        !ctrl.closed.load(Ordering::Relaxed),
        "live driver session must remain open when resume gate rejects early"
    );

    // 3. Per-turn effort that driver cannot apply reports effort_applied=false without failing the turn or dropping it silently.
    let turn_unapplied = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "run with unsupported per-turn effort".to_owned(),
                effort: Some("high".to_owned()),
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("unapplied effort must not fail the turn");
    assert_eq!(turn_unapplied.effort_applied, Some(false));

    let tl = engine
        .get_timeline(&CallerContext::ExternalHost, &snap.session_id, None, 50)
        .await
        .unwrap();
    let started_item = tl
        .items
        .iter()
        .find(|i| i.kind == "turn_started" && i.turn_id.as_deref() == Some(&turn_unapplied.turn_id))
        .expect("turn_started item persisted");
    let started_payload = started_item.payload.as_ref().expect("turn_started payload");
    assert_eq!(started_payload["requested_effort"], "high");
    assert_eq!(started_payload["effort_applied"], false);

    // 4. Classified NormalizedEvent::Error preserves error_kind and native_code durably.
    ctrl.emit(NormalizedEvent::Error {
        turn_id: Some(turn_unapplied.turn_id.clone()),
        message: "rate limited".to_owned(),
        will_retry: true,
        error_kind: DriverErrorKind::RateLimit,
        native_code: Some("rateLimitExceeded".to_owned()),
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: turn_unapplied.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    wait_for_condition(|| async {
        let tl = engine
            .get_timeline(&CallerContext::ExternalHost, &snap.session_id, None, 50)
            .await
            .unwrap();
        tl.items.iter().any(|i| i.kind == "error")
    })
    .await;

    let tl2 = engine
        .get_timeline(&CallerContext::ExternalHost, &snap.session_id, None, 50)
        .await
        .unwrap();
    let err_item = tl2
        .items
        .iter()
        .find(|i| i.kind == "error")
        .expect("error timeline item persisted");
    let err_payload = err_item.payload.as_ref().expect("error payload");
    assert_eq!(err_payload["error_kind"], "rate_limit");
    assert_eq!(err_payload["native_code"], "rateLimitExceeded");

    // 5. Omitting per-turn effort leaves effort_applied=None (omitted in JSON); per-turn driver reports Some(true).
    let snap2 = engine
        .create_session(
            &CallerContext::ExternalHost,
            base_create_req(ws.path(), "mock-per-turn"),
        )
        .await
        .unwrap();
    // Session-level resume=Some(false) also gates resume cleanly with DRIVER_UNSUPPORTED.
    let sess_resume_err = engine
        .resume_session(
            &CallerContext::ExternalHost,
            &snap2.session_id,
            ResumeSessionRequest::default(),
        )
        .await
        .expect_err("live session_capabilities.resume=false must fail with DriverUnsupported");
    assert_eq!(sess_resume_err.code, ErrorCode::DriverUnsupported);

    let turn_applied = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap2.session_id,
            SubmitTurnRequest {
                text: "apply effort".to_owned(),
                effort: Some("xhigh".to_owned()),
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(turn_applied.effort_applied, Some(true));
    let ctrl2 = per_turn_driver.last_control();
    let tid_applied = turn_applied.turn_id.clone();
    ctrl2
        .emit(NormalizedEvent::TurnCompleted {
            turn_id: turn_applied.turn_id,
            status: TurnTerminalStatus::Completed,
            error: None,
        })
        .await;
    wait_for_condition(|| async {
        engine
            .get_turn(
                &CallerContext::ExternalHost,
                &snap2.session_id,
                &tid_applied,
            )
            .await
            .map(|t| t.status == dolgorae_core::TurnRecordStatus::Completed)
            .unwrap_or(false)
    })
    .await;

    let turn_no_effort = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap2.session_id,
            SubmitTurnRequest {
                text: "no effort".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(turn_no_effort.effort_applied, None);
    let encoded_ack = serde_json::to_value(&turn_no_effort).unwrap();
    assert!(encoded_ack.get("effort_applied").is_none());

    // 6. CoreError::from(DriverError::Classified) preserves driver_error_kind and native_code in details.
    let core_err: dolgorae_core::CoreError = DriverError::classified(
        DriverErrorKind::ProviderErrorUnknown,
        "unseen upstream code",
        Some("vendorMystery42".to_owned()),
    )
    .into();
    assert_eq!(core_err.code, ErrorCode::InternalError);
    let details = core_err.details.expect("classified details");
    assert_eq!(details["driver_error_kind"], "provider_error_unknown");
    assert_eq!(details["native_code"], "vendorMystery42");
}

#[tokio::test]
async fn effort_applied_survives_both_drain_after_ack_and_early_drain_reconciliation() {
    let home = TestTempDir::new("effort-race-home");
    let ws = TestTempDir::new("effort-race-ws");

    // Driver A: effort_scope=PerTurn (predicted=true), emits TurnStarted + TurnCompleted BEFORE ack,
    // while ack explicitly reports effort_applied=Some(false) (disagreeing with prediction!).
    let early_mismatch_drv = MockDriver::with_contract(
        "mock-early-mismatch",
        true,
        true,
        true,
        DriverFeatures {
            effort_scope: SettingScope::PerTurn,
            ..DriverFeatures::default()
        },
        SessionCapabilities {
            effort_scope: SettingScope::PerTurn,
            ..SessionCapabilities::default()
        },
        Some(false),
    );
    early_mismatch_drv.set_db_path(home.join("state.db"));
    early_mismatch_drv
        .emit_start_and_complete_before_ack
        .store(true, Ordering::Relaxed);

    // Driver B: effort_scope=Session (predicted=false), normal drain-after-ack ordering.
    let drain_after_drv = MockDriver::with_contract(
        "mock-drain-after",
        true,
        true,
        true,
        DriverFeatures {
            effort_scope: SettingScope::Session,
            ..DriverFeatures::default()
        },
        SessionCapabilities {
            effort_scope: SettingScope::Session,
            ..SessionCapabilities::default()
        },
        None,
    );

    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![early_mismatch_drv.clone(), drain_after_drv.clone()],
    )
    .await
    .unwrap();

    // 1. Early drain before ack: durable turn_started event must reconcile to ack.effort_applied (false).
    let snap_a = engine
        .create_session(
            &CallerContext::ExternalHost,
            base_create_req(ws.path(), "mock-early-mismatch"),
        )
        .await
        .unwrap();
    let acc_a = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap_a.session_id,
            SubmitTurnRequest {
                text: "early drain effort mismatch".to_owned(),
                effort: Some("high".to_owned()),
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(acc_a.effort_applied, Some(false));
    let tl_a = engine
        .get_timeline(&CallerContext::ExternalHost, &snap_a.session_id, None, 50)
        .await
        .unwrap();
    let started_a = tl_a
        .items
        .iter()
        .find(|i| i.kind == "turn_started" && i.turn_id.as_deref() == Some(&acc_a.turn_id))
        .expect("early-drain turn_started event");
    let completed_a = tl_a
        .items
        .iter()
        .find(|i| i.kind == "turn_completed" && i.turn_id.as_deref() == Some(&acc_a.turn_id))
        .expect("early-drain turn_completed event");
    assert!(
        completed_a.cursor <= acc_a.head_cursor,
        "early drain must have committed turn_completed before submit_turn finalized"
    );
    let payload_a = started_a.payload.as_ref().unwrap();
    assert_eq!(payload_a["requested_effort"], "high");
    assert_eq!(payload_a["effort_applied"], false);

    // 2. submit_turn persists effort when drain finishes later.
    let snap_b = engine
        .create_session(
            &CallerContext::ExternalHost,
            base_create_req(ws.path(), "mock-drain-after"),
        )
        .await
        .unwrap();
    let ctrl_b = drain_after_drv.last_control();
    let acc_b = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap_b.session_id,
            SubmitTurnRequest {
                text: "drain after ack".to_owned(),
                effort: Some("xhigh".to_owned()),
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(acc_b.effort_applied, Some(false));
    ctrl_b
        .emit(NormalizedEvent::TurnStarted {
            turn_id: acc_b.turn_id.clone(),
        })
        .await;
    ctrl_b
        .emit(NormalizedEvent::TurnCompleted {
            turn_id: acc_b.turn_id.clone(),
            status: TurnTerminalStatus::Completed,
            error: None,
        })
        .await;
    wait_for_condition(|| async {
        let tl = engine
            .get_timeline(&CallerContext::ExternalHost, &snap_b.session_id, None, 50)
            .await
            .unwrap();
        tl.items
            .iter()
            .any(|i| i.kind == "turn_completed" && i.turn_id.as_deref() == Some(&acc_b.turn_id))
    })
    .await;
    let tl_b = engine
        .get_timeline(&CallerContext::ExternalHost, &snap_b.session_id, None, 50)
        .await
        .unwrap();
    let started_b = tl_b
        .items
        .iter()
        .find(|i| i.kind == "turn_started" && i.turn_id.as_deref() == Some(&acc_b.turn_id))
        .expect("turn_started event");
    let payload_b = started_b.payload.as_ref().unwrap();
    assert_eq!(payload_b["requested_effort"], "xhigh");
    assert_eq!(payload_b["effort_applied"], false);

    // 3. N2 / F1 store guard: SessionClosed marks session Failed while send_turn is in flight;
    // when ack arrives late, finalize_turn_start rejects with 409 SnapshotConflict and leaves no running turn.
    let engine = Arc::new(engine);
    drain_after_drv
        .pause_send_turn_before_ack
        .store(true, Ordering::Relaxed);
    let eng_clone = Arc::clone(&engine);
    let sid_b = snap_b.session_id.clone();
    let in_flight = tokio::spawn(async move {
        eng_clone
            .submit_turn(
                &CallerContext::ExternalHost,
                &sid_b,
                SubmitTurnRequest {
                    text: "in-flight when crash hits".to_owned(),
                    effort: None,
                    attachments: Vec::new(),
                    output_schema_override: None,
                },
            )
            .await
    });
    tokio::time::timeout(
        Duration::from_secs(3),
        drain_after_drv.send_turn_entered.notified(),
    )
    .await
    .expect("submit_turn entered send_turn");

    ctrl_b
        .emit(NormalizedEvent::SessionClosed {
            reason: Some("unexpected eof mid-submit".to_owned()),
        })
        .await;
    let mut failed = false;
    for _ in 0..40 {
        let s = engine
            .get_session(&CallerContext::ExternalHost, &snap_b.session_id)
            .await
            .unwrap();
        if s.status == SessionStatus::Failed {
            failed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert!(
        failed,
        "session must transition to Failed before releasing ack"
    );

    // Release ack now so submit_turn directly hits Store::finalize_turn_start on the Failed session.
    drain_after_drv.allow_send_turn_ack.notify_one();
    let late_err = in_flight
        .await
        .unwrap()
        .expect_err("finalize_turn_start on Failed session must fail with 409");
    assert_eq!(late_err.code, ErrorCode::SnapshotConflict);
    let final_snap = engine
        .get_session(&CallerContext::ExternalHost, &snap_b.session_id)
        .await
        .unwrap();
    assert_eq!(final_snap.status, SessionStatus::Failed);
    assert_eq!(final_snap.active_turn_id, None);
    let tl_final = engine
        .get_timeline(&CallerContext::ExternalHost, &snap_b.session_id, None, 50)
        .await
        .unwrap();
    assert!(
        !tl_final
            .items
            .iter()
            .any(|i| i.kind == "turn_started" && i.turn_id.as_deref() == Some("turn-2")),
        "no turn_started event may be persisted for turn-2 on a Failed session"
    );
}

#[tokio::test]
async fn ambiguous_submission_timeout_surfaces_classified_error_and_fails_session_without_turn_completed()
 {
    let home = TestTempDir::new("amb-to-home");
    let ws = TestTempDir::new("ambiguous-timeout-ws");
    let drv = MockDriver::new("mock-timeout", true, true);
    drv.fail_send_turn_with_timeout_and_late_start
        .store(true, Ordering::Relaxed);
    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![Arc::clone(&drv) as Arc<dyn AgentDriver>],
    )
    .await
    .unwrap();

    let snap = engine
        .create_session(
            &CallerContext::ExternalHost,
            base_create_req(ws.path(), "mock-timeout"),
        )
        .await
        .unwrap();
    let ctrl = drv.last_control();

    let err = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "ambiguous turn".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect_err("ambiguous submission timeout must return error");
    assert_eq!(err.code, ErrorCode::InternalError);
    assert_eq!(
        err.details
            .as_ref()
            .and_then(|d| d.get("driver_error_kind")),
        Some(&json!("timeout"))
    );
    assert!(
        ctrl.closed.load(Ordering::Relaxed),
        "ambiguous timeout must close the live driver session"
    );

    let after = engine
        .get_session(&CallerContext::ExternalHost, &snap.session_id)
        .await
        .unwrap();
    assert_eq!(after.status, SessionStatus::Failed);
    assert_eq!(after.active_turn_id, None);

    let tl = engine
        .get_timeline(&CallerContext::ExternalHost, &snap.session_id, None, 50)
        .await
        .unwrap();
    let err_pos = tl
        .items
        .iter()
        .position(|i| {
            i.kind == "error"
                && i.turn_id.is_none()
                && i.payload.as_ref().and_then(|p| p.get("error_kind")) == Some(&json!("timeout"))
        })
        .expect("classified timeout error event with turn_id=None must be persisted");
    let closed_pos = tl
        .items
        .iter()
        .position(|i| i.kind == "session_closed")
        .expect("session_closed event must be persisted on failure");
    assert!(
        err_pos < closed_pos,
        "error event must precede session_closed"
    );
    assert!(
        !tl.items.iter().any(|i| i.kind == "turn_started"),
        "ambiguous timeout must not persist late turn_started"
    );
    assert!(
        !tl.items.iter().any(|i| i.kind == "turn_completed"),
        "ambiguous timeout must not fabricate turn_completed"
    );

    // Submitting another turn afterwards must be rejected cleanly with SnapshotConflict.
    let second_err = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "should fail".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect_err("submitting on failed session must fail");
    assert_eq!(second_err.code, ErrorCode::SnapshotConflict);
}

#[tokio::test]
async fn post_start_submission_timeout_closes_started_turn_as_failed_before_session_closed() {
    let home = TestTempDir::new("post-to-home");
    let ws = TestTempDir::new("post-to-ws");
    let drv = MockDriver::new("mock-post-timeout", true, true);
    drv.set_db_path(home.join("state.db"));
    drv.fail_send_turn_with_timeout_and_late_start
        .store(true, Ordering::Relaxed);
    drv.yield_before_timeout_error
        .store(true, Ordering::Relaxed);
    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![Arc::clone(&drv) as Arc<dyn AgentDriver>],
    )
    .await
    .unwrap();

    let snap = engine
        .create_session(
            &CallerContext::ExternalHost,
            base_create_req(ws.path(), "mock-post-timeout"),
        )
        .await
        .unwrap();
    let ctrl = drv.last_control();

    let err = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "turn accepted before rpc timeout".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect_err("post-start timeout must still return classified timeout error");
    assert_eq!(err.code, ErrorCode::InternalError);
    assert_eq!(
        err.details
            .as_ref()
            .and_then(|d| d.get("driver_error_kind")),
        Some(&json!("timeout"))
    );
    assert!(
        ctrl.closed.load(Ordering::Relaxed),
        "driver session must be closed on post-start timeout"
    );

    let after = engine
        .get_session(&CallerContext::ExternalHost, &snap.session_id)
        .await
        .unwrap();
    assert_eq!(after.status, SessionStatus::Failed);
    assert_eq!(after.active_turn_id, None);

    let tl = engine
        .get_timeline(&CallerContext::ExternalHost, &snap.session_id, None, 50)
        .await
        .unwrap();
    let started_pos = tl
        .items
        .iter()
        .position(|i| {
            i.kind == "turn_started" && i.turn_id.as_deref() == Some("turn-started-before-timeout")
        })
        .expect("turn_started persisted before timeout");
    let error_pos = tl
        .items
        .iter()
        .position(|i| {
            i.kind == "error"
                && i.payload.as_ref().and_then(|p| p.get("error_kind")) == Some(&json!("timeout"))
                && i.turn_id.as_deref() == Some("turn-started-before-timeout")
        })
        .expect("classified timeout error event persisted with turn_id");
    let completed_pos = tl
        .items
        .iter()
        .position(|i| {
            i.kind == "turn_completed"
                && i.turn_id.as_deref() == Some("turn-started-before-timeout")
                && i.payload.as_ref().and_then(|p| p.get("status")) == Some(&json!("failed"))
        })
        .expect("post-start timeout must close started turn as failed");
    let closed_pos = tl
        .items
        .iter()
        .position(|i| i.kind == "session_closed")
        .expect("session_closed persisted after turn_completed");
    assert!(started_pos < error_pos && error_pos < completed_pos && completed_pos < closed_pos);
}

#[tokio::test]
async fn stale_generation_timeout_does_not_clobber_resumed_generation() {
    let home = TestTempDir::new("stale-to-home");
    let ws = TestTempDir::new("stale-gen-timeout-ws");
    let drv = MockDriver::new("mock-stale-gen", true, true);
    drv.fail_send_turn_with_timeout_and_late_start
        .store(true, Ordering::Relaxed);
    drv.pause_close.store(true, Ordering::Relaxed);
    let engine = Arc::new(
        CoreEngine::new(
            CoreConfig::new(home.path().to_path_buf()),
            vec![Arc::clone(&drv) as Arc<dyn AgentDriver>],
        )
        .await
        .unwrap(),
    );

    let snap = engine
        .create_session(
            &CallerContext::ExternalHost,
            base_create_req(ws.path(), "mock-stale-gen"),
        )
        .await
        .unwrap();
    let gen_n = snap.session_generation;

    let eng_clone = Arc::clone(&engine);
    let sid_clone = snap.session_id.clone();
    let submit_handle = tokio::spawn(async move {
        eng_clone
            .submit_turn(
                &CallerContext::ExternalHost,
                &sid_clone,
                SubmitTurnRequest {
                    text: "timeout while close pauses".to_owned(),
                    effort: None,
                    attachments: Vec::new(),
                    output_schema_override: None,
                },
            )
            .await
    });

    tokio::time::timeout(Duration::from_secs(3), drv.close_entered.notified())
        .await
        .expect("timeout handler entered driver_session.close()");

    // Concurrent resume advances session_generation to gen_n + 1 while old generation N is closing.
    drv.fail_send_turn_with_timeout_and_late_start
        .store(false, Ordering::Relaxed);
    drv.pause_close.store(false, Ordering::Relaxed);
    let resumed = engine
        .resume_session(
            &CallerContext::ExternalHost,
            &snap.session_id,
            ResumeSessionRequest::default(),
        )
        .await
        .expect("concurrent resume while old generation closes must succeed");
    assert_eq!(resumed.session_generation, gen_n + 1);
    assert_eq!(resumed.status, SessionStatus::Active);

    // Let generation N finish close(); its timeout handler must NOT clobber resumed generation N+1.
    drv.allow_close_finish.notify_one();
    let err = submit_handle
        .await
        .unwrap()
        .expect_err("timed-out submission still returns timeout error");
    assert_eq!(
        err.details
            .as_ref()
            .and_then(|d| d.get("driver_error_kind")),
        Some(&json!("timeout"))
    );

    let after = engine
        .get_session(&CallerContext::ExternalHost, &snap.session_id)
        .await
        .unwrap();
    assert_eq!(after.status, SessionStatus::Active);
    assert_eq!(after.session_generation, gen_n + 1);

    // New turn on resumed generation N+1 succeeds cleanly.
    let accepted = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "healthy turn on resumed generation".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("resumed session must accept new turn");
    assert_eq!(accepted.turn_id, "turn-1");
}

#[tokio::test]
async fn native_session_only_output_schema_override_truth_table() {
    let home = TestTempDir::new("schema-override-home");
    let ws = TestTempDir::new("schema-override-ws");
    let features = DriverFeatures {
        output_schema: dolgorae_spi::OutputSchemaSupport::NativeSessionOnly,
        ..DriverFeatures::default()
    };
    let session_caps = SessionCapabilities {
        resume: Some(true),
        output_schema: dolgorae_spi::OutputSchemaSupport::NativeSessionOnly,
        ..SessionCapabilities::default()
    };
    let drv = MockDriver::with_contract(
        "mock-claude-like",
        true,
        true,
        true,
        features,
        session_caps,
        Some(false),
    );
    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .unwrap();

    let schema_a = json!({
        "type": "object",
        "required": ["ok"],
        "properties": { "ok": { "type": "boolean" } }
    });
    let schema_b = json!({
        "type": "object",
        "required": ["verdict"],
        "properties": { "verdict": { "enum": ["pass", "fail"] } }
    });

    // === Part 1: Session WITH bound output_schema = Some(schema_a) ===
    let mut bound_req = base_create_req(ws.path(), "mock-claude-like");
    bound_req.output_schema = Some(schema_a.clone());
    let bound_snap = engine
        .create_session(&CallerContext::ExternalHost, bound_req)
        .await
        .unwrap();
    let bound_ctrl = drv.last_control();

    // Row 4: Conflicting override (Some(schema_a) + Some(schema_b)) fails closed with 400 BAD_REQUEST
    // BEFORE turn reservation, leaving active_turn_id == None and sending 0 turns to driver.
    let err = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &bound_snap.session_id,
            SubmitTurnRequest {
                text: "conflict".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: Some(schema_b.clone()),
            },
        )
        .await
        .expect_err("conflicting output_schema_override must return 400 BAD_REQUEST");
    assert_eq!(err.code, ErrorCode::BadRequest);
    assert!(bound_ctrl.received_turns.lock().unwrap().is_empty());
    let after_conflict = engine
        .get_session(&CallerContext::ExternalHost, &bound_snap.session_id)
        .await
        .unwrap();
    assert!(after_conflict.active_turn_id.is_none());

    // Row 2: Bound schema + no override succeeds; Core skips prompt-validated schema_validation.
    let t_no_override = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &bound_snap.session_id,
            SubmitTurnRequest {
                text: "native bound".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .unwrap();
    bound_ctrl
        .emit(NormalizedEvent::AssistantMessage {
            turn_id: t_no_override.turn_id.clone(),
            item_id: Some("a-bound-1".to_owned()),
            text: "non-json prose accompanied by structured_output".to_owned(),
            structured_output: Some(json!({"ok": true})),
        })
        .await;
    bound_ctrl
        .emit(NormalizedEvent::TurnCompleted {
            turn_id: t_no_override.turn_id.clone(),
            status: TurnTerminalStatus::Completed,
            error: None,
        })
        .await;
    wait_for_condition(|| async {
        engine
            .get_session(&CallerContext::ExternalHost, &bound_snap.session_id)
            .await
            .is_ok_and(|s| s.active_turn_id.is_none())
    })
    .await;

    // Row 3: Identical override (Some(schema_a) + Some(schema_a)) succeeds without Core re-validation.
    let t_identical = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &bound_snap.session_id,
            SubmitTurnRequest {
                text: "identical override".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: Some(schema_a.clone()),
            },
        )
        .await
        .unwrap();
    bound_ctrl
        .emit(NormalizedEvent::AssistantMessage {
            turn_id: t_identical.turn_id.clone(),
            item_id: Some("a-bound-2".to_owned()),
            text: "prose".to_owned(),
            structured_output: Some(json!({"ok": true})),
        })
        .await;
    bound_ctrl
        .emit(NormalizedEvent::TurnCompleted {
            turn_id: t_identical.turn_id.clone(),
            status: TurnTerminalStatus::Completed,
            error: None,
        })
        .await;
    wait_for_condition(|| async {
        engine
            .get_session(&CallerContext::ExternalHost, &bound_snap.session_id)
            .await
            .is_ok_and(|s| s.active_turn_id.is_none())
    })
    .await;

    let bound_page = engine
        .get_timeline(
            &CallerContext::ExternalHost,
            &bound_snap.session_id,
            None,
            20,
        )
        .await
        .unwrap();
    let bound_msgs: Vec<_> = bound_page
        .items
        .iter()
        .filter(|i| i.kind == "assistant_message")
        .collect();
    assert_eq!(bound_msgs.len(), 2);
    for msg in bound_msgs {
        assert!(
            msg.payload.as_ref().unwrap()["schema_validation"].is_null(),
            "bound NativeSessionOnly turns must not run Core prompt-validated schema_validation"
        );
    }

    // === Part 2: Session WITHOUT bound output_schema (None) ===
    let unbound_req = base_create_req(ws.path(), "mock-claude-like");
    let unbound_snap = engine
        .create_session(&CallerContext::ExternalHost, unbound_req)
        .await
        .unwrap();
    let unbound_ctrl = drv.last_control();

    // Row 1: (None, None) -> normal turn, no Core schema validation.
    let t_plain = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &unbound_snap.session_id,
            SubmitTurnRequest {
                text: "plain".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .unwrap();
    unbound_ctrl
        .emit(NormalizedEvent::AssistantMessage {
            turn_id: t_plain.turn_id.clone(),
            item_id: Some("a-plain".to_owned()),
            text: "just prose".to_owned(),
            structured_output: None,
        })
        .await;
    unbound_ctrl
        .emit(NormalizedEvent::TurnCompleted {
            turn_id: t_plain.turn_id.clone(),
            status: TurnTerminalStatus::Completed,
            error: None,
        })
        .await;
    wait_for_condition(|| async {
        engine
            .get_session(&CallerContext::ExternalHost, &unbound_snap.session_id)
            .await
            .is_ok_and(|s| s.active_turn_id.is_none())
    })
    .await;

    // Row 5a: (None, Some(schema_b)) with invalid JSON -> Core validation catches it!
    let t_bad_json = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &unbound_snap.session_id,
            SubmitTurnRequest {
                text: "bad json".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: Some(schema_b.clone()),
            },
        )
        .await
        .unwrap();
    unbound_ctrl
        .emit(NormalizedEvent::AssistantMessage {
            turn_id: t_bad_json.turn_id.clone(),
            item_id: Some("a-bad-json".to_owned()),
            text: "not valid json".to_owned(),
            structured_output: None,
        })
        .await;
    unbound_ctrl
        .emit(NormalizedEvent::TurnCompleted {
            turn_id: t_bad_json.turn_id.clone(),
            status: TurnTerminalStatus::Completed,
            error: None,
        })
        .await;
    wait_for_condition(|| async {
        engine
            .get_session(&CallerContext::ExternalHost, &unbound_snap.session_id)
            .await
            .is_ok_and(|s| s.active_turn_id.is_none())
    })
    .await;

    // Row 5b: (None, Some(schema_b)) with schema mismatch -> Core validation catches it!
    let t_mismatch = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &unbound_snap.session_id,
            SubmitTurnRequest {
                text: "mismatch".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: Some(schema_b.clone()),
            },
        )
        .await
        .unwrap();
    unbound_ctrl
        .emit(NormalizedEvent::AssistantMessage {
            turn_id: t_mismatch.turn_id.clone(),
            item_id: Some("a-mismatch".to_owned()),
            text: r#"{"verdict":"maybe"}"#.to_owned(),
            structured_output: None,
        })
        .await;
    unbound_ctrl
        .emit(NormalizedEvent::TurnCompleted {
            turn_id: t_mismatch.turn_id.clone(),
            status: TurnTerminalStatus::Completed,
            error: None,
        })
        .await;
    wait_for_condition(|| async {
        engine
            .get_session(&CallerContext::ExternalHost, &unbound_snap.session_id)
            .await
            .is_ok_and(|s| s.active_turn_id.is_none())
    })
    .await;

    // Row 5c: (None, Some(schema_b)) with valid JSON matching schema -> validated: true!
    let t_valid = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &unbound_snap.session_id,
            SubmitTurnRequest {
                text: "valid".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: Some(schema_b.clone()),
            },
        )
        .await
        .unwrap();
    unbound_ctrl
        .emit(NormalizedEvent::AssistantMessage {
            turn_id: t_valid.turn_id.clone(),
            item_id: Some("a-valid".to_owned()),
            text: r#"{"verdict":"pass"}"#.to_owned(),
            structured_output: None,
        })
        .await;
    unbound_ctrl
        .emit(NormalizedEvent::TurnCompleted {
            turn_id: t_valid.turn_id.clone(),
            status: TurnTerminalStatus::Completed,
            error: None,
        })
        .await;
    wait_for_condition(|| async {
        engine
            .get_session(&CallerContext::ExternalHost, &unbound_snap.session_id)
            .await
            .is_ok_and(|s| s.active_turn_id.is_none())
    })
    .await;

    let unbound_page = engine
        .get_timeline(
            &CallerContext::ExternalHost,
            &unbound_snap.session_id,
            None,
            20,
        )
        .await
        .unwrap();
    let msg_for = |tid: &str| {
        unbound_page
            .items
            .iter()
            .find(|i| i.kind == "assistant_message" && i.turn_id.as_deref() == Some(tid))
            .expect("assistant_message")
            .payload
            .as_ref()
            .unwrap()
    };
    assert!(msg_for(&t_plain.turn_id)["schema_validation"].is_null());
    assert_eq!(
        msg_for(&t_bad_json.turn_id)["schema_validation"]["validated"],
        json!(false)
    );
    assert_eq!(
        msg_for(&t_mismatch.turn_id)["schema_validation"]["validated"],
        json!(false)
    );
    assert_eq!(
        msg_for(&t_valid.turn_id)["schema_validation"]["validated"],
        json!(true)
    );
    assert_eq!(
        msg_for(&t_valid.turn_id)["structured_output"],
        json!({"verdict": "pass"})
    );

    // 3. Resume retains NativeSessionOnly conflict guard (F13).
    drop(engine);
    let engine_resumed = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .unwrap();
    let resumed = engine_resumed
        .resume_session(
            &CallerContext::ExternalHost,
            &bound_snap.session_id,
            ResumeSessionRequest::default(),
        )
        .await
        .expect("resume bound session");
    let err_after_resume = engine_resumed
        .submit_turn(
            &CallerContext::ExternalHost,
            &resumed.session_id,
            SubmitTurnRequest {
                text: "conflict after resume".into(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: Some(schema_b.clone()),
            },
        )
        .await
        .expect_err("resumed NativeSessionOnly session must still reject conflicting override");
    assert_eq!(err_after_resume.code, ErrorCode::BadRequest);

    // 4. NativePerTurn driver (e.g. Codex) still accepts a different output_schema_override (F13).
    let pt_features = DriverFeatures {
        output_schema: dolgorae_spi::OutputSchemaSupport::NativePerTurn,
        ..DriverFeatures::default()
    };
    let pt_session_caps = SessionCapabilities {
        resume: Some(true),
        output_schema: dolgorae_spi::OutputSchemaSupport::NativePerTurn,
        ..SessionCapabilities::default()
    };
    let pt_drv = MockDriver::with_contract(
        "mock-per-turn",
        true,
        true,
        true,
        pt_features,
        pt_session_caps,
        Some(true),
    );
    let pt_home = TestTempDir::new("sch-ov-pt-h");
    let engine_pt = CoreEngine::new(
        CoreConfig::new(pt_home.path().to_path_buf()),
        vec![pt_drv.clone()],
    )
    .await
    .unwrap();
    let mut pt_req = base_create_req(ws.path(), "mock-per-turn");
    pt_req.output_schema = Some(schema_a);
    let pt_snap = engine_pt
        .create_session(&CallerContext::ExternalHost, pt_req)
        .await
        .expect("create NativePerTurn session");
    let pt_turn = engine_pt
        .submit_turn(
            &CallerContext::ExternalHost,
            &pt_snap.session_id,
            SubmitTurnRequest {
                text: "per-turn different override".into(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: Some(schema_b),
            },
        )
        .await
        .expect("NativePerTurn must accept differing per-turn output_schema_override");
    assert!(!pt_turn.turn_id.is_empty());
}

#[tokio::test]
async fn interaction_answer_relaxed_expected_session_revision_occ() {
    let home = TestTempDir::new("occ-home");
    let ws = TestTempDir::new("occ-ws");
    let drv = MockDriver::new("mock-occ", true, true);
    let engine = Arc::new(
        CoreEngine::new(
            CoreConfig::new(home.path().to_path_buf()),
            vec![drv.clone()],
        )
        .await
        .unwrap(),
    );

    let snap = engine
        .create_session(
            &CallerContext::ExternalHost,
            base_create_req(ws.path(), "mock-occ"),
        )
        .await
        .expect("create session");
    let ctrl = drv.last_control();
    let turn = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "run interactive step".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit turn");

    // Verify invalid non-u64 JSON values fail deserialization for AnswerInteractionRequest.
    for raw_bad in ["-1", "\"5\"", "1.5", "true", "18446744073709551616"] {
        let raw_json = format!(
            r#"{{"turn_id":"{}","session_generation":1,"expected_interaction_revision":1,"expected_session_revision":{raw_bad},"decision_id":"allow"}}"#,
            turn.turn_id
        );
        assert!(
            serde_json::from_str::<AnswerInteractionRequest>(&raw_json).is_err(),
            "expected deserialization error for expected_session_revision={raw_bad}"
        );
    }
    // Verify omitted and explicit null both deserialize to None.
    let omitted_req: AnswerInteractionRequest = serde_json::from_value(json!({
        "turn_id": turn.turn_id,
        "session_generation": 1,
        "expected_interaction_revision": 1,
        "decision_id": "allow"
    }))
    .expect("omitted expected_session_revision");
    assert_eq!(omitted_req.expected_session_revision, None);
    let null_req: AnswerInteractionRequest = serde_json::from_value(json!({
        "turn_id": turn.turn_id,
        "session_generation": 1,
        "expected_interaction_revision": 1,
        "expected_session_revision": null,
        "decision_id": "allow"
    }))
    .expect("null expected_session_revision");
    assert_eq!(null_req.expected_session_revision, None);

    let emit_card_and_bump_rev = |iid: &str| {
        let iid = iid.to_owned();
        let tid = turn.turn_id.clone();
        let ctrl = Arc::clone(&ctrl);
        let engine = Arc::clone(&engine);
        let sid = snap.session_id.clone();
        async move {
            ctrl.emit(NormalizedEvent::InteractionRequested {
                request: InteractionRequest {
                    interaction_id: iid.clone(),
                    turn_id: tid.clone(),
                    kind: InteractionKind::CommandApproval {
                        command: vec!["echo".to_owned(), iid.clone()],
                        cwd: None,
                        reason: Some("approval".to_owned()),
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

            wait_for_condition(|| async {
                engine
                    .list_interactions(
                        &CallerContext::ExternalHost,
                        &sid,
                        Some(InteractionStatus::Pending),
                    )
                    .await
                    .is_ok_and(|l| l.interactions.iter().any(|r| r.interaction_id == iid))
            })
            .await;

            let list = engine
                .list_interactions(
                    &CallerContext::ExternalHost,
                    &sid,
                    Some(InteractionStatus::Pending),
                )
                .await
                .unwrap();
            let rec = list
                .interactions
                .into_iter()
                .find(|r| r.interaction_id == iid)
                .expect("pending record");
            // `activity_status_changed` co-fires in the same tx (`working -> blocked(permission)`),
            // so `rec.session_revision == rec.interaction_revision + 1`.
            assert_eq!(rec.session_revision, rec.interaction_revision + 1);

            // Advance session.revision concurrently with Usage + ToolActivity without changing interaction_revision.
            ctrl.emit(NormalizedEvent::Usage {
                turn_id: Some(tid.clone()),
                metrics: UsageMetrics {
                    input_tokens: Some(42),
                    output_tokens: Some(7),
                    ..Default::default()
                },
            })
            .await;
            ctrl.emit(NormalizedEvent::tool_activity(
                tid.clone(),
                format!("tool-{iid}"),
                "shell",
                ToolActivityStatus::Started,
                Some("concurrent background tool".to_owned()),
                Some("pwd".to_owned()),
                None,
                Vec::new(),
            ))
            .await;

            let target_rev = rec.session_revision + 2;
            wait_for_condition(|| async {
                engine
                    .get_session(&CallerContext::ExternalHost, &sid)
                    .await
                    .is_ok_and(|s| s.revision >= target_rev)
            })
            .await;

            let cur = engine
                .get_session(&CallerContext::ExternalHost, &sid)
                .await
                .unwrap();
            assert_eq!(cur.interaction_revision, rec.interaction_revision);
            assert!(cur.revision >= rec.session_revision + 2);
            (rec, cur.revision)
        }
    };

    // Card 1: test all 409 SNAPSHOT_CONFLICT guards, then succeed with Some(card_session_rev).
    let (rec1, cur_rev1) = emit_card_and_bump_rev("int-occ-1").await;
    for bad_req in [
        // Stale expected_interaction_revision
        AnswerInteractionRequest {
            turn_id: turn.turn_id.clone(),
            session_generation: rec1.session_generation,
            expected_interaction_revision: rec1.interaction_revision - 1,
            expected_session_revision: Some(rec1.session_revision),
            decision_id: "allow".to_owned(),
            answers: BTreeMap::new(),
            payload: None,
        },
        // Stale session_generation
        AnswerInteractionRequest {
            turn_id: turn.turn_id.clone(),
            session_generation: rec1.session_generation + 1,
            expected_interaction_revision: rec1.interaction_revision,
            expected_session_revision: Some(rec1.session_revision),
            decision_id: "allow".to_owned(),
            answers: BTreeMap::new(),
            payload: None,
        },
        // expected_session_revision = 0 (< stored_interaction_rev)
        AnswerInteractionRequest {
            turn_id: turn.turn_id.clone(),
            session_generation: rec1.session_generation,
            expected_interaction_revision: rec1.interaction_revision,
            expected_session_revision: Some(0),
            decision_id: "allow".to_owned(),
            answers: BTreeMap::new(),
            payload: None,
        },
        // expected_session_revision = stored_interaction_rev - 1
        AnswerInteractionRequest {
            turn_id: turn.turn_id.clone(),
            session_generation: rec1.session_generation,
            expected_interaction_revision: rec1.interaction_revision,
            expected_session_revision: Some(rec1.interaction_revision - 1),
            decision_id: "allow".to_owned(),
            answers: BTreeMap::new(),
            payload: None,
        },
        // expected_session_revision > session.snapshot.revision
        AnswerInteractionRequest {
            turn_id: turn.turn_id.clone(),
            session_generation: rec1.session_generation,
            expected_interaction_revision: rec1.interaction_revision,
            expected_session_revision: Some(cur_rev1 + 1),
            decision_id: "allow".to_owned(),
            answers: BTreeMap::new(),
            payload: None,
        },
    ] {
        let err = engine
            .answer_interaction(
                &CallerContext::ExternalHost,
                &snap.session_id,
                "int-occ-1",
                bad_req,
            )
            .await
            .expect_err("must reject stale/out-of-range OCC with SNAPSHOT_CONFLICT");
        assert_eq!(err.code, ErrorCode::SnapshotConflict);
    }

    let ok1 = engine
        .answer_interaction(
            &CallerContext::ExternalHost,
            &snap.session_id,
            "int-occ-1",
            AnswerInteractionRequest {
                turn_id: turn.turn_id.clone(),
                session_generation: rec1.session_generation,
                expected_interaction_revision: rec1.interaction_revision,
                expected_session_revision: Some(rec1.session_revision),
                decision_id: "allow".to_owned(),
                answers: BTreeMap::new(),
                payload: None,
            },
        )
        .await
        .expect("Some(card_session_rev) succeeds after concurrent revision bumps");
    assert_eq!(ok1.status, InteractionStatus::Resolved);

    // Card 2: Some(card_interaction_rev) (co-fired activity_status_changed SSE id: N).
    let (rec2, _cur_rev2) = emit_card_and_bump_rev("int-occ-2").await;
    let ok2 = engine
        .answer_interaction(
            &CallerContext::ExternalHost,
            &snap.session_id,
            "int-occ-2",
            AnswerInteractionRequest {
                turn_id: turn.turn_id.clone(),
                session_generation: rec2.session_generation,
                expected_interaction_revision: rec2.interaction_revision,
                expected_session_revision: Some(rec2.interaction_revision),
                decision_id: "allow".to_owned(),
                answers: BTreeMap::new(),
                payload: None,
            },
        )
        .await
        .expect("Some(card_interaction_rev) succeeds after concurrent revision bumps");
    assert_eq!(ok2.status, InteractionStatus::Resolved);

    // Card 3: omitted (None).
    let (rec3, _cur_rev3) = emit_card_and_bump_rev("int-occ-3").await;
    let ok3 = engine
        .answer_interaction(
            &CallerContext::ExternalHost,
            &snap.session_id,
            "int-occ-3",
            AnswerInteractionRequest {
                turn_id: turn.turn_id.clone(),
                session_generation: rec3.session_generation,
                expected_interaction_revision: rec3.interaction_revision,
                expected_session_revision: None,
                decision_id: "allow".to_owned(),
                answers: BTreeMap::new(),
                payload: None,
            },
        )
        .await
        .expect("None (omitted) succeeds after concurrent revision bumps");
    assert_eq!(ok3.status, InteractionStatus::Resolved);

    // Card 4: explicit JSON null deserialized -> None.
    let (rec4, _cur_rev4) = emit_card_and_bump_rev("int-occ-4").await;
    let req4: AnswerInteractionRequest = serde_json::from_value(json!({
        "turn_id": turn.turn_id,
        "session_generation": rec4.session_generation,
        "expected_interaction_revision": rec4.interaction_revision,
        "expected_session_revision": null,
        "decision_id": "allow"
    }))
    .expect("deserialize explicit null");
    assert_eq!(req4.expected_session_revision, None);
    let ok4 = engine
        .answer_interaction(
            &CallerContext::ExternalHost,
            &snap.session_id,
            "int-occ-4",
            req4,
        )
        .await
        .expect("explicit JSON null succeeds after concurrent revision bumps");
    assert_eq!(ok4.status, InteractionStatus::Resolved);
    assert_eq!(ctrl.answers().len(), 4);
}

/// Behavioral `CoreConfig.home_dir` isolation check (TASK-160 / Dossier §3.3 #1):
/// role lookup, `Store::open` (`state.db`), and `ArtifactStore` operate strictly
/// under `CoreConfig.home_dir` inside `TestTempDir`.
#[tokio::test]
async fn core_config_home_dir_isolates_roles_store_and_artifacts() {
    let home_a = TestTempDir::new("iso-home-a");
    let home_b = TestTempDir::new("iso-home-b");
    let ws = TestTempDir::new("iso-ws");

    let roles_a = home_a.join("roles");
    let roles_b = home_b.join("roles");
    fs::create_dir_all(&roles_a).expect("mkdir roles a");
    fs::create_dir_all(&roles_b).expect("mkdir roles b");
    fs::write(
        roles_a.join("iso-role.md"),
        "---\ndriver: mock-iso\n---\nInstructions from home A",
    )
    .expect("write role a");
    fs::write(
        roles_b.join("iso-role.md"),
        "---\ndriver: mock-iso\n---\nInstructions from home B",
    )
    .expect("write role b");

    let drv_a = MockDriver::new("mock-iso", true, true);
    let eng_a = CoreEngine::new(
        CoreConfig::new(home_a.path().to_path_buf()),
        vec![drv_a.clone()],
    )
    .await
    .expect("engine a");
    assert!(home_a.join("state.db").is_file());
    assert!(!home_b.join("state.db").exists());

    let roles_list_a = eng_a
        .list_roles(Some(ws.path()))
        .expect("list roles from home a");
    let role_a = roles_list_a
        .iter()
        .find(|r| r.name == "iso-role")
        .expect("iso-role in home a");
    let detail_a = eng_a
        .get_role(&role_a.name, Some(ws.path()))
        .expect("get role from home a");
    assert!(detail_a.instructions.contains("home A"));

    let art_a = eng_a
        .create_artifact_bytes(
            &CallerContext::ExternalHost,
            "text/plain",
            b"isolated-home-a-artifact".to_vec(),
        )
        .await
        .expect("artifact in home a");
    let blob_a = home_a
        .join("artifacts")
        .join(&art_a.sha256[..2])
        .join(&art_a.sha256);
    let blob_b = home_b
        .join("artifacts")
        .join(&art_a.sha256[..2])
        .join(&art_a.sha256);
    assert!(blob_a.is_file());
    assert!(!blob_b.exists());

    // Opening engine B with its own `home_dir` sees neither A's sessions/artifacts nor A's role.
    let drv_b = MockDriver::new("mock-iso", true, true);
    let eng_b = CoreEngine::new(CoreConfig::new(home_b.path().to_path_buf()), vec![drv_b])
        .await
        .expect("engine b");
    let detail_b = eng_b
        .get_role("iso-role", Some(ws.path()))
        .expect("get role from home b");
    assert!(detail_b.instructions.contains("home B"));
    assert_eq!(
        eng_b
            .read_artifact(&CallerContext::ExternalHost, &art_a.artifact_id, 0, 64)
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
}

#[tokio::test]
#[ignore = "deploy-tier"]
async fn deploy_streaming_artifacts_64mib_cap_and_concurrent_purge_soak() {
    let home = TestTempDir::new("art-soak-h");
    let ws = TestTempDir::new("art-soak-w");
    let drv = MockDriver::new("mock-a", true, true);
    let engine = Arc::new(
        CoreEngine::new(CoreConfig::new(home.path().to_path_buf()), vec![drv])
            .await
            .expect("init"),
    );

    // Streaming >64 MiB upload -> 413 PAYLOAD_TOO_LARGE without OOM.
    let oversized_reader = RepeatingReader {
        remaining: MAX_ARTIFACT_BYTES + 1,
        byte: b'z',
    };
    let big_err = engine
        .create_artifact(
            &CallerContext::ExternalHost,
            "application/octet-stream".to_owned(),
            oversized_reader,
        )
        .await
        .unwrap_err();
    assert_eq!(big_err.code, ErrorCode::PayloadTooLarge);

    // Concurrent purge + identical artifact write soak preserves surviving blob.
    let s1 = engine
        .create_session(
            &CallerContext::ExternalHost,
            base_create_req(ws.path(), "mock-a"),
        )
        .await
        .expect("s1");
    let s2 = engine
        .create_session(
            &CallerContext::ExternalHost,
            base_create_req(ws.path(), "mock-a"),
        )
        .await
        .expect("s2");
    let payload = vec![b's'; MAX_INLINE_BYTES + 128];
    let _ = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &s1.session_id,
            SubmitTurnRequest {
                text: String::from_utf8(payload.clone()).unwrap(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("spill turn on s1");
    let _ = engine
        .close_session(&CallerContext::ExternalHost, &s1.session_id)
        .await
        .expect("close s1");

    let eng_p = Arc::clone(&engine);
    let s1_id = s1.session_id.clone();
    let purge_task = tokio::spawn(async move {
        eng_p
            .purge_session(&CallerContext::ExternalHost, &s1_id)
            .await
    });
    let s2_art = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &s2.session_id,
            SubmitTurnRequest {
                text: String::from_utf8(payload.clone()).unwrap(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("spill turn on s2");
    assert!(!s2_art.turn_id.is_empty());
    let _ = purge_task.await.unwrap().expect("purge s1");
    let s2_art_id: String = {
        let conn = rusqlite::Connection::open(home.path().join("state.db")).expect("open db");
        conn.query_row(
            "SELECT artifact_id FROM session_artifacts WHERE session_id = ?1 LIMIT 1",
            [&s2.session_id],
            |r| r.get(0),
        )
        .expect("s2 surviving artifact link")
    };
    let (_, read_back) = engine
        .read_artifact(&CallerContext::ExternalHost, &s2_art_id, 0, payload.len())
        .await
        .expect("read surviving blob on s2");
    assert_eq!(read_back, payload);
}
