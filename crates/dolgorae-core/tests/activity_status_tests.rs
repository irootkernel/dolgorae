//! Focused integration tests for `dolgorae-core` session activity status derivation,
//! concurrent blocker precedence, delegation isolation, daemon restart recovery,
//! resume rollback, and SQLite v7 -> v8 migration backfill (`TASK-119`).

#![allow(deprecated)]

use std::collections::BTreeMap;
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dolgorae_core::{
    AccessMode, ActivityBlockedKind, ActivityStatus, AgentDriver, AnswerInteractionRequest,
    ApprovalPolicy, CallerContext, CoreConfig, CoreEngine, CreateSessionRequest, DecisionKind,
    DecisionOption, DriverCapabilities, DriverError, DriverErrorKind, DriverFeatures,
    DriverSession, ExitProof, InteractionAnswer, InteractionKind, InteractionRequest,
    InteractionStatus, NormalizedEvent, ResumeSessionRequest, ResumeSpec, SessionCapabilities,
    SessionConstraints, SessionPolicy, SessionSpec, SessionStatus, Store, SubmitTurnRequest,
    TurnAck, TurnInput, TurnTerminalStatus,
};
use dolgorae_spi::{EventReceiver, EventSender, UserQuestionItem, event_channel};
use rusqlite::Connection;
use serde_json::json;
use uuid::Uuid;

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let dir =
            std::env::temp_dir().join(format!("dolgorae-activity-test-{label}-{}", Uuid::now_v7()));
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

struct MockControl {
    tx: Mutex<Option<EventSender>>,
}

impl MockControl {
    async fn emit(&self, ev: NormalizedEvent) {
        let tx = self.tx.lock().unwrap().clone().expect("channel open");
        tx.send(ev).await.expect("send mock event");
    }

    fn drop_channel(&self) {
        let _ = self.tx.lock().unwrap().take();
    }
}

struct MockSession {
    provider_session_id: String,
    rx: Mutex<Option<EventReceiver>>,
    fail_send_turn: Arc<AtomicBool>,
    turn_seq: AtomicU64,
}

impl DriverSession for MockSession {
    fn provider_session_id(&self) -> &str {
        &self.provider_session_id
    }

    fn session_capabilities(&self) -> SessionCapabilities {
        SessionCapabilities::default()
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
            if self.fail_send_turn.load(Ordering::SeqCst) {
                return Err(DriverError::Protocol(
                    "simulated send_turn failure".to_owned(),
                ));
            }
            let n = self.turn_seq.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(TurnAck {
                turn_id: format!("t-{n}"),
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
        Box::pin(async { Ok(ExitProof::unknown()) })
    }
}

struct MockDriver {
    id: &'static str,
    controls: Mutex<Vec<Arc<MockControl>>>,
    fail_send_turn: Arc<AtomicBool>,
    fail_resume: Arc<AtomicBool>,
    seq: AtomicU64,
}

impl MockDriver {
    fn new(id: &'static str) -> Arc<Self> {
        Arc::new(Self {
            id,
            controls: Mutex::new(Vec::new()),
            fail_send_turn: Arc::new(AtomicBool::new(false)),
            fail_resume: Arc::new(AtomicBool::new(false)),
            seq: AtomicU64::new(0),
        })
    }

    fn control(&self, idx: usize) -> Arc<MockControl> {
        self.controls.lock().unwrap()[idx].clone()
    }

    fn last_control(&self) -> Arc<MockControl> {
        self.controls.lock().unwrap().last().unwrap().clone()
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
            Ok(DriverCapabilities {
                driver_id: self.id.to_owned(),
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
        Box::pin(async move {
            let id = self.seq.fetch_add(1, Ordering::SeqCst) + 1;
            let (tx, rx) = event_channel(64);
            self.controls.lock().unwrap().push(Arc::new(MockControl {
                tx: Mutex::new(Some(tx)),
            }));
            Ok(Box::new(MockSession {
                provider_session_id: format!("prov-{id}"),
                rx: Mutex::new(Some(rx)),
                fail_send_turn: Arc::clone(&self.fail_send_turn),
                turn_seq: AtomicU64::new(0),
            }) as Box<dyn DriverSession>)
        })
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
            if self.fail_resume.load(Ordering::SeqCst) {
                return Err(DriverError::Protocol("simulated resume failure".to_owned()));
            }
            let id = self.seq.fetch_add(1, Ordering::SeqCst) + 1;
            let (tx, rx) = event_channel(64);
            self.controls.lock().unwrap().push(Arc::new(MockControl {
                tx: Mutex::new(Some(tx)),
            }));
            Ok(Box::new(MockSession {
                provider_session_id: format!("prov-resumed-{id}"),
                rx: Mutex::new(Some(rx)),
                fail_send_turn: Arc::clone(&self.fail_send_turn),
                turn_seq: AtomicU64::new(0),
            }) as Box<dyn DriverSession>)
        })
    }
}

fn create_req(ws: &Path, driver: &str) -> CreateSessionRequest {
    CreateSessionRequest {
        workspace: ws.to_path_buf(),
        driver: Some(driver.to_owned()),
        role: None,
        inline_instructions: None,
        parent_session_id: None,
        model: None,
        effort: None,
        access: Some(AccessMode::WorkspaceWrite),
        approval_policy: Some(ApprovalPolicy::Interactive),
        output_schema: None,
        mcp_servers: Vec::new(),
        require_mcp_attach_verification: true,
        allow_delegation: false,
        mailbox_tools: None,
        policy: None,
        context_refs: Vec::new(),
        constraints: SessionConstraints::default(),
    }
}

async fn wait_for_activity(
    engine: &CoreEngine,
    session_id: &str,
    expected: ActivityStatus,
) -> ActivityStatus {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let current = engine
            .get_activity_status(&CallerContext::ExternalHost, session_id)
            .await
            .expect("get_activity_status");
        if current == expected {
            return current;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for activity_status {expected}, last observed {current}"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}

fn perm_interaction(id: &str, turn_id: &str) -> InteractionRequest {
    InteractionRequest {
        interaction_id: id.to_owned(),
        turn_id: turn_id.to_owned(),
        kind: InteractionKind::CommandApproval {
            command: vec!["echo".to_owned(), "hi".to_owned()],
            cwd: None,
            reason: None,
        },
        original_kind: "command_approval".to_owned(),
        title: "Run command".to_owned(),
        decisions: vec![
            DecisionOption {
                decision_id: "allow".to_owned(),
                label: "Allow".to_owned(),
                kind: DecisionKind::AllowOnce,
            },
            DecisionOption {
                decision_id: "deny".to_owned(),
                label: "Deny".to_owned(),
                kind: DecisionKind::DenyOnce,
            },
        ],
        protected: false,
        response_schema: None,
        max_response_bytes: None,
    }
}

fn question_interaction(id: &str, turn_id: &str) -> InteractionRequest {
    InteractionRequest {
        interaction_id: id.to_owned(),
        turn_id: turn_id.to_owned(),
        kind: InteractionKind::UserQuestion {
            questions: vec![UserQuestionItem {
                id: "q1".to_owned(),
                header: None,
                question: "Continue?".to_owned(),
                options: Vec::new(),
                allows_other: true,
                is_secret: false,
            }],
        },
        original_kind: "user_question".to_owned(),
        title: "Question".to_owned(),
        decisions: vec![DecisionOption {
            decision_id: "submit".to_owned(),
            label: "Submit".to_owned(),
            kind: DecisionKind::Submit,
        }],
        protected: false,
        response_schema: None,
        max_response_bytes: None,
    }
}

#[tokio::test]
async fn lifecycle_precedence_done_persistence_denial_and_schema_error() {
    let home = TempDir::new("lifecycle");
    let ws = TempDir::new("ws");
    let drv = MockDriver::new("mock-act");
    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .expect("engine");

    // 1. Fresh session -> idle
    let snap = engine
        .create_session(
            &CallerContext::ExternalHost,
            create_req(ws.path(), "mock-act"),
        )
        .await
        .expect("create");
    assert_eq!(
        engine
            .get_activity_status(&CallerContext::ExternalHost, &snap.session_id)
            .await
            .unwrap(),
        ActivityStatus::idle()
    );

    // 2. Failed turn submission before turn_started leaves activity_status idle (§11.2 #3)
    drv.fail_send_turn.store(true, Ordering::SeqCst);
    let _ = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "fail".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect_err("expected send_turn error");
    drv.fail_send_turn.store(false, Ordering::SeqCst);
    assert_eq!(
        engine
            .get_activity_status(&CallerContext::ExternalHost, &snap.session_id)
            .await
            .unwrap(),
        ActivityStatus::idle()
    );

    // 3. Turn 1: working -> permission -> question -> rate_limit -> quota -> auth -> unwind -> done
    let t1 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "work".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit t1");
    assert_eq!(
        engine
            .get_activity_status(&CallerContext::ExternalHost, &snap.session_id)
            .await
            .unwrap(),
        ActivityStatus::working()
    );

    let ctrl = drv.last_control();
    // Retried error does NOT block
    ctrl.emit(NormalizedEvent::Error {
        turn_id: Some(t1.turn_id.clone()),
        message: "transient".to_owned(),
        will_retry: true,
        error_kind: DriverErrorKind::RateLimit,
        native_code: Some("429".to_owned()),
    })
    .await;
    // Permission interaction -> blocked(permission)
    ctrl.emit(NormalizedEvent::InteractionRequested {
        request: perm_interaction("i-perm", &t1.turn_id),
    })
    .await;
    wait_for_activity(
        &engine,
        &snap.session_id,
        ActivityStatus::blocked(ActivityBlockedKind::Permission),
    )
    .await;

    // Concurrent question -> blocked(question) (question > permission)
    ctrl.emit(NormalizedEvent::InteractionRequested {
        request: question_interaction("i-q", &t1.turn_id),
    })
    .await;
    wait_for_activity(
        &engine,
        &snap.session_id,
        ActivityStatus::blocked(ActivityBlockedKind::Question),
    )
    .await;

    // Concurrent rate_limit -> quota -> auth
    ctrl.emit(NormalizedEvent::Error {
        turn_id: Some(t1.turn_id.clone()),
        message: "slow down".to_owned(),
        will_retry: false,
        error_kind: DriverErrorKind::RateLimit,
        native_code: Some("429".to_owned()),
    })
    .await;
    wait_for_activity(
        &engine,
        &snap.session_id,
        ActivityStatus::blocked(ActivityBlockedKind::RateLimit),
    )
    .await;

    ctrl.emit(NormalizedEvent::Error {
        turn_id: Some(t1.turn_id.clone()),
        message: "quota".to_owned(),
        will_retry: false,
        error_kind: DriverErrorKind::Quota,
        native_code: None,
    })
    .await;
    wait_for_activity(
        &engine,
        &snap.session_id,
        ActivityStatus::blocked(ActivityBlockedKind::Quota),
    )
    .await;

    ctrl.emit(NormalizedEvent::Error {
        turn_id: Some(t1.turn_id.clone()),
        message: "login".to_owned(),
        will_retry: false,
        error_kind: DriverErrorKind::Auth,
        native_code: None,
    })
    .await;
    wait_for_activity(
        &engine,
        &snap.session_id,
        ActivityStatus::blocked(ActivityBlockedKind::Auth),
    )
    .await;

    // Answer both interactions (deny permission so Turn 1 becomes completed_after_denial!)
    for (iid, dec) in [("i-q", "submit"), ("i-perm", "deny")] {
        let list = engine
            .list_interactions(
                &CallerContext::ExternalHost,
                &snap.session_id,
                Some(InteractionStatus::Pending),
            )
            .await
            .unwrap();
        let rec = list
            .interactions
            .iter()
            .find(|i| i.interaction_id == iid)
            .unwrap();
        engine
            .answer_interaction(
                &CallerContext::ExternalHost,
                &snap.session_id,
                iid,
                AnswerInteractionRequest {
                    turn_id: t1.turn_id.clone(),
                    session_generation: rec.session_generation,
                    expected_interaction_revision: list.interaction_revision,
                    expected_session_revision: Some(list.session_revision),
                    decision_id: dec.to_owned(),
                    answers: BTreeMap::new(),
                    payload: None,
                },
            )
            .await
            .expect("answer");
    }

    // Complete Turn 1 with no assistant message after denial -> completed_after_denial still -> done!
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t1.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    wait_for_activity(&engine, &snap.session_id, ActivityStatus::done()).await;
    // Reading status never clears `done`
    for _ in 0..3 {
        assert_eq!(
            engine
                .get_activity_status(&CallerContext::ExternalHost, &snap.session_id)
                .await
                .unwrap(),
            ActivityStatus::done()
        );
    }

    // 4. Turn 2 with output_schema_override producing invalid JSON -> OUTPUT_SCHEMA_MISMATCH -> error
    let t2 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "schema".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: Some(json!({"type": "object", "required": ["ok"]})),
            },
        )
        .await
        .expect("submit t2");
    assert_eq!(
        engine
            .get_activity_status(&CallerContext::ExternalHost, &snap.session_id)
            .await
            .unwrap(),
        ActivityStatus::working()
    );
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: t2.turn_id.clone(),
        item_id: None,
        text: "not-json".to_owned(),
        structured_output: None,
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t2.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    wait_for_activity(&engine, &snap.session_id, ActivityStatus::error()).await;

    // 5. Next turn clears `error` -> `working`, then clean close while working -> `done`
    let _t3 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "recover".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit t3");
    assert_eq!(
        engine
            .get_activity_status(&CallerContext::ExternalHost, &snap.session_id)
            .await
            .unwrap(),
        ActivityStatus::working()
    );
    let closed = engine
        .close_session(&CallerContext::ExternalHost, &snap.session_id)
        .await
        .expect("close");
    assert_eq!(closed.status, SessionStatus::Closed);
    assert_eq!(
        engine
            .get_activity_status(&CallerContext::ExternalHost, &snap.session_id)
            .await
            .unwrap(),
        ActivityStatus::done()
    );
}

#[tokio::test]
async fn delegation_isolation_clean_close_retention_and_unexpected_exit() {
    let home = TempDir::new("delegation");
    let ws = TempDir::new("ws");
    let drv = MockDriver::new("mock-del");
    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .expect("engine");

    let mut parent_req = create_req(ws.path(), "mock-del");
    parent_req.allow_delegation = true;
    parent_req.policy = Some(SessionPolicy {
        max_delegation_depth: 2,
        allow_actor_collaboration: true,
    });
    let parent = engine
        .create_session(&CallerContext::ExternalHost, parent_req)
        .await
        .expect("parent");
    let mut child_req = create_req(ws.path(), "mock-del");
    child_req.parent_session_id = Some(parent.session_id.clone());
    let child = engine
        .create_session(&CallerContext::ExternalHost, child_req)
        .await
        .expect("child");

    // Child enters working -> blocked(permission) -> unexpected exit (error); parent stays idle!
    let ct = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &child.session_id,
            SubmitTurnRequest {
                text: "child work".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("child turn");
    let child_ctrl = drv.control(1);
    child_ctrl
        .emit(NormalizedEvent::InteractionRequested {
            request: perm_interaction("ci-1", &ct.turn_id),
        })
        .await;
    wait_for_activity(
        &engine,
        &child.session_id,
        ActivityStatus::blocked(ActivityBlockedKind::Permission),
    )
    .await;
    assert_eq!(
        engine
            .get_activity_status(&CallerContext::ExternalHost, &parent.session_id)
            .await
            .unwrap(),
        ActivityStatus::idle()
    );

    // Unexpected driver exit on child -> child becomes error, parent still idle
    child_ctrl.drop_channel();
    wait_for_activity(&engine, &child.session_id, ActivityStatus::error()).await;
    assert_eq!(
        engine
            .get_activity_status(&CallerContext::ExternalHost, &parent.session_id)
            .await
            .unwrap(),
        ActivityStatus::idle()
    );

    // Clean close of idle parent retains `idle`
    let closed_parent = engine
        .close_session(&CallerContext::ExternalHost, &parent.session_id)
        .await
        .expect("close parent");
    assert_eq!(closed_parent.status, SessionStatus::Closed);
    assert_eq!(
        engine
            .get_activity_status(&CallerContext::ExternalHost, &parent.session_id)
            .await
            .unwrap(),
        ActivityStatus::idle()
    );
}

#[tokio::test]
async fn daemon_restart_recovery_and_failed_resume_rollback_clear_blocked() {
    let home = TempDir::new("recovery");
    let ws = TempDir::new("ws");

    // First daemon instance: create two sessions, leave s1 blocked(permission) and s2 in error
    let (s1_id, s2_id) = {
        let drv = MockDriver::new("mock-rec");
        let engine = CoreEngine::new(
            CoreConfig::new(home.path().to_path_buf()),
            vec![drv.clone()],
        )
        .await
        .expect("engine1");
        let s1 = engine
            .create_session(
                &CallerContext::ExternalHost,
                create_req(ws.path(), "mock-rec"),
            )
            .await
            .expect("s1");
        let t1 = engine
            .submit_turn(
                &CallerContext::ExternalHost,
                &s1.session_id,
                SubmitTurnRequest {
                    text: "block".to_owned(),
                    effort: None,
                    attachments: Vec::new(),
                    output_schema_override: None,
                },
            )
            .await
            .expect("t1");
        drv.control(0)
            .emit(NormalizedEvent::InteractionRequested {
                request: perm_interaction("rec-p1", &t1.turn_id),
            })
            .await;
        wait_for_activity(
            &engine,
            &s1.session_id,
            ActivityStatus::blocked(ActivityBlockedKind::Permission),
        )
        .await;

        let s2 = engine
            .create_session(
                &CallerContext::ExternalHost,
                create_req(ws.path(), "mock-rec"),
            )
            .await
            .expect("s2");
        let t2 = engine
            .submit_turn(
                &CallerContext::ExternalHost,
                &s2.session_id,
                SubmitTurnRequest {
                    text: "fail".to_owned(),
                    effort: None,
                    attachments: Vec::new(),
                    output_schema_override: None,
                },
            )
            .await
            .expect("t2");
        drv.control(1)
            .emit(NormalizedEvent::TurnCompleted {
                turn_id: t2.turn_id,
                status: TurnTerminalStatus::Failed,
                error: Some("boom".to_owned()),
            })
            .await;
        wait_for_activity(&engine, &s2.session_id, ActivityStatus::error()).await;
        (s1.session_id, s2.session_id)
    };

    // Simulated daemon restart: recover_on_startup runs in CoreEngine::new
    let drv2 = MockDriver::new("mock-rec");
    let engine2 = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv2.clone()],
    )
    .await
    .expect("engine2");

    // s1 had no unrecovered failure -> idle (stale blocked cleared!)
    assert_eq!(
        engine2
            .get_activity_status(&CallerContext::ExternalHost, &s1_id)
            .await
            .unwrap(),
        ActivityStatus::idle()
    );
    // s2 had unrecovered failure -> error preserved across restart recovery
    assert_eq!(
        engine2
            .get_activity_status(&CallerContext::ExternalHost, &s2_id)
            .await
            .unwrap(),
        ActivityStatus::error()
    );

    // Resuming s2 starts cleanly at `idle`
    let resumed = engine2
        .resume_session(
            &CallerContext::ExternalHost,
            &s2_id,
            ResumeSessionRequest::default(),
        )
        .await
        .expect("resume s2");
    assert_eq!(resumed.status, SessionStatus::Active);
    assert_eq!(
        engine2
            .get_activity_status(&CallerContext::ExternalHost, &s2_id)
            .await
            .unwrap(),
        ActivityStatus::idle()
    );

    // Put resumed s2 into blocked(question), then trigger failed active-session resume rollback!
    let t3 = engine2
        .submit_turn(
            &CallerContext::ExternalHost,
            &s2_id,
            SubmitTurnRequest {
                text: "q".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("t3");
    drv2.last_control()
        .emit(NormalizedEvent::InteractionRequested {
            request: question_interaction("rb-q1", &t3.turn_id),
        })
        .await;
    wait_for_activity(
        &engine2,
        &s2_id,
        ActivityStatus::blocked(ActivityBlockedKind::Question),
    )
    .await;

    drv2.fail_resume.store(true, Ordering::SeqCst);
    let _ = engine2
        .resume_session(
            &CallerContext::ExternalHost,
            &s2_id,
            ResumeSessionRequest::default(),
        )
        .await
        .expect_err("expected resume failure");
    assert_eq!(
        engine2
            .get_activity_status(&CallerContext::ExternalHost, &s2_id)
            .await
            .unwrap(),
        ActivityStatus::idle()
    );
}

#[tokio::test]
async fn sqlite_v7_to_v8_migration_backfills_activity_status() {
    let home = TempDir::new("mig-v7-v8");
    let db_path = home.path().join("state.db");
    {
        let conn = Connection::open(&db_path).expect("open raw sqlite");
        conn.execute_batch(
            "CREATE TABLE sessions (
                session_id TEXT PRIMARY KEY,
                root_session_id TEXT NOT NULL,
                parent_session_id TEXT,
                depth INTEGER NOT NULL,
                max_delegation_depth INTEGER NOT NULL,
                allow_actor_collaboration INTEGER NOT NULL,
                allow_delegation INTEGER NOT NULL DEFAULT 0,
                mailbox_tool_profile TEXT NOT NULL DEFAULT 'none',
                role TEXT,
                instruction_name TEXT,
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
                constraints_json TEXT,
                effective_settings_json TEXT,
                exit_proof_json TEXT,
                session_generation INTEGER NOT NULL,
                revision INTEGER NOT NULL,
                interaction_revision INTEGER NOT NULL,
                earliest_retained_cursor INTEGER NOT NULL,
                active_turn_id TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE turns (
                turn_id TEXT NOT NULL,
                session_id TEXT NOT NULL,
                session_generation INTEGER NOT NULL,
                status TEXT NOT NULL,
                input_text TEXT,
                input_artifact_json TEXT,
                output_schema_json TEXT,
                error_code TEXT,
                error_message TEXT,
                error_details_json TEXT,
                delivered_mailbox_message_ids_json TEXT NOT NULL DEFAULT '[]',
                created_at TEXT NOT NULL,
                completed_at TEXT,
                PRIMARY KEY (session_id, turn_id)
            );
            CREATE TABLE interactions (
                session_id TEXT NOT NULL,
                interaction_id TEXT NOT NULL,
                turn_id TEXT NOT NULL,
                session_generation INTEGER NOT NULL,
                interaction_revision INTEGER NOT NULL,
                session_revision INTEGER NOT NULL,
                kind_json TEXT NOT NULL,
                original_kind TEXT NOT NULL,
                title TEXT NOT NULL,
                decisions_json TEXT NOT NULL,
                protected INTEGER NOT NULL,
                response_schema_json TEXT,
                max_response_bytes INTEGER,
                status TEXT NOT NULL,
                decision_id TEXT,
                is_denied INTEGER NOT NULL DEFAULT 0,
                answer_json TEXT,
                created_at TEXT NOT NULL,
                resolved_at TEXT,
                PRIMARY KEY (session_id, interaction_id)
            );
            CREATE TABLE session_context_refs (
                session_id TEXT NOT NULL,
                position INTEGER NOT NULL,
                context_ref TEXT NOT NULL,
                PRIMARY KEY (session_id, position)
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
            PRAGMA user_version = 7;",
        )
        .expect("init v7 schema");

        let insert_sess = |sid: &str, status: &str, sess_gen: i64, active_turn: Option<&str>| {
            conn.execute(
                "INSERT INTO sessions (
                    session_id, root_session_id, depth, max_delegation_depth,
                    allow_actor_collaboration, driver, provider_session_id, workspace,
                    status, access, approval_policy, session_generation, revision,
                    interaction_revision, earliest_retained_cursor, active_turn_id,
                    created_at, updated_at
                 ) VALUES (?1, ?1, 0, 2, 0, 'mock', 'p1', '/tmp', ?2, 'read_only', 'interactive',
                           ?3, 1, 0, 1, ?4, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
                rusqlite::params![sid, status, sess_gen, active_turn],
            )
            .expect("insert session");
        };

        insert_sess("s-idle", "active", 1, None);
        insert_sess("s-working", "active", 1, Some("t1"));
        insert_sess("s-blocked", "active", 1, Some("t1"));
        insert_sess("s-done", "closed", 1, None);
        insert_sess("s-failed", "failed", 1, None);
        // Failed in gen 1, then resumed cleanly into gen 2 with no turns yet -> must backfill `idle`!
        insert_sess("s-resumed-after-fail", "active", 2, None);
        // Active with unrecovered durable classified `auth` error and no failed turn row -> `blocked/auth`!
        insert_sess("s-err-auth", "active", 1, Some("t1"));
        // Active with unrecovered durable non-blocking `protocol` error -> `error`!
        insert_sess("s-err-proto", "active", 1, Some("t1"));
        // Real v7 clean close mid-turn: close bumped session_generation 1->2 while
        // gen-1 turn became `interrupted` -> MUST backfill `done` (not `idle`).
        insert_sess("s-closed-mid-turn", "closed", 2, None);

        conn.execute(
            "INSERT INTO turns (turn_id, session_id, session_generation, status, created_at, completed_at)
             VALUES ('t1', 's-closed-mid-turn', 1, 'interrupted', '2026-01-01T00:00:01Z', '2026-01-01T00:00:02Z')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO session_events (session_id, cursor, event_type, turn_id, payload_json, created_at)
             VALUES ('s-closed-mid-turn', 2, 'turn_started', 't1', '{\"turn_id\":\"t1\"}', '2026-01-01T00:00:01Z')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO session_events (session_id, cursor, event_type, payload_json, created_at)
             VALUES ('s-closed-mid-turn', 3, 'session_closed', '{\"status\":\"closed\"}', '2026-01-01T00:00:02Z')",
            [],
        )
        .unwrap();

        conn.execute(
            "INSERT INTO turns (turn_id, session_id, session_generation, status, created_at, completed_at)
             VALUES ('t1', 's-resumed-after-fail', 1, 'failed', '2026-01-01T00:00:01Z', '2026-01-01T00:00:02Z')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO session_events (session_id, cursor, event_type, payload_json, created_at)
             VALUES ('s-resumed-after-fail', 2, 'session_resumed', '{\"session_generation\":2}', '2026-01-01T00:00:03Z')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO turns (turn_id, session_id, session_generation, status, created_at)
             VALUES ('t1', 's-err-auth', 1, 'running', '2026-01-01T00:00:01Z')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO session_events (session_id, cursor, event_type, turn_id, payload_json, created_at)
             VALUES ('s-err-auth', 2, 'error', 't1', '{\"error_kind\":\"auth\",\"will_retry\":false,\"message\":\"expired\"}', '2026-01-01T00:00:02Z')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO turns (turn_id, session_id, session_generation, status, created_at)
             VALUES ('t1', 's-err-proto', 1, 'running', '2026-01-01T00:00:01Z')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO session_events (session_id, cursor, event_type, turn_id, payload_json, created_at)
             VALUES ('s-err-proto', 2, 'error', 't1', '{\"error_kind\":\"protocol\",\"will_retry\":false,\"message\":\"corrupt\"}', '2026-01-01T00:00:02Z')",
            [],
        )
        .unwrap();

        conn.execute(
            "INSERT INTO turns (turn_id, session_id, session_generation, status, created_at)
             VALUES ('t1', 's-working', 1, 'running', '2026-01-01T00:00:01Z')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO turns (turn_id, session_id, session_generation, status, created_at)
             VALUES ('t1', 's-blocked', 1, 'running', '2026-01-01T00:00:01Z')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO interactions (
                session_id, interaction_id, turn_id, session_generation,
                interaction_revision, session_revision, kind_json, original_kind,
                title, decisions_json, protected, status, created_at
             ) VALUES ('s-blocked', 'i1', 't1', 1, 2, 2,
                       '{\"kind\":\"user_question\",\"questions\":[]}', 'user_question',
                       'Q', '[]', 0, 'pending', '2026-01-01T00:00:02Z')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO turns (turn_id, session_id, session_generation, status, created_at, completed_at)
             VALUES ('t1', 's-done', 1, 'completed', '2026-01-01T00:00:01Z', '2026-01-01T00:00:02Z')",
            [],
        )
        .unwrap();
    }

    // Opening Store upgrades v7 -> v8 atomically and backfills every row.
    let _store = Store::open(home.path(), 100).expect("open migrated store");
    let conn = Connection::open(&db_path).expect("reopen");
    let ver: i32 = conn
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(ver, 8);

    let read = |sid: &str| -> (String, Option<String>) {
        conn.query_row(
            "SELECT activity_state, activity_blocked_kind FROM sessions WHERE session_id = ?1",
            rusqlite::params![sid],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
    };
    assert_eq!(read("s-idle"), ("idle".to_owned(), None));
    assert_eq!(read("s-working"), ("working".to_owned(), None));
    assert_eq!(
        read("s-blocked"),
        ("blocked".to_owned(), Some("question".to_owned()))
    );
    assert_eq!(read("s-done"), ("done".to_owned(), None));
    assert_eq!(read("s-failed"), ("error".to_owned(), None));
    assert_eq!(read("s-resumed-after-fail"), ("idle".to_owned(), None));
    assert_eq!(
        read("s-err-auth"),
        ("blocked".to_owned(), Some("auth".to_owned()))
    );
    assert_eq!(read("s-err-proto"), ("error".to_owned(), None));
    assert_eq!(read("s-closed-mid-turn"), ("done".to_owned(), None));
}

#[tokio::test]
async fn unrecovered_error_survives_interrupted_completion_and_duplicate_turn_completed_is_ignored()
{
    let home = TempDir::new("reg-err-dup");
    let ws = TempDir::new("ws");
    let drv = MockDriver::new("mock-reg");
    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .expect("engine");

    let snap = engine
        .create_session(
            &CallerContext::ExternalHost,
            create_req(ws.path(), "mock-reg"),
        )
        .await
        .expect("create");
    let ctrl = drv.last_control();

    // 1. Non-blocking unrecovered error followed by Interrupted completion MUST remain `error`
    let t1 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "t1".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("t1");
    ctrl.emit(NormalizedEvent::Error {
        turn_id: Some(t1.turn_id.clone()),
        message: "fatal protocol error".to_owned(),
        will_retry: false,
        error_kind: DriverErrorKind::Protocol,
        native_code: None,
    })
    .await;
    wait_for_activity(&engine, &snap.session_id, ActivityStatus::error()).await;

    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t1.turn_id.clone(),
        status: TurnTerminalStatus::Interrupted,
        error: None,
    })
    .await;
    // Wait until active_turn_id clears, then confirm activity_status stayed `error` (NOT `done`).
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let s = engine
            .get_session(&CallerContext::ExternalHost, &snap.session_id)
            .await
            .unwrap();
        if s.active_turn_id.is_none() {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert_eq!(
        engine
            .get_activity_status(&CallerContext::ExternalHost, &snap.session_id)
            .await
            .unwrap(),
        ActivityStatus::error()
    );

    // 2. Start Turn 2 (`working`), hit Auth block (`blocked/auth`), then receive duplicate
    //    TurnCompleted for old Turn 1 -> MUST NOT clear Turn 2's `blocked/auth`!
    let t2 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "t2".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("t2");
    ctrl.emit(NormalizedEvent::Error {
        turn_id: Some(t2.turn_id.clone()),
        message: "auth expired".to_owned(),
        will_retry: false,
        error_kind: DriverErrorKind::Auth,
        native_code: None,
    })
    .await;
    wait_for_activity(
        &engine,
        &snap.session_id,
        ActivityStatus::blocked(ActivityBlockedKind::Auth),
    )
    .await;

    // Duplicate completion for already-terminal Turn 1
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t1.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        engine
            .get_activity_status(&CallerContext::ExternalHost, &snap.session_id)
            .await
            .unwrap(),
        ActivityStatus::blocked(ActivityBlockedKind::Auth)
    );
}
