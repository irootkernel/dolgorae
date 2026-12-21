//! Comprehensive core tests for `TASK-129`:
//! - Persisted `exit_proof` on `SessionSnapshot` across `Code`, `Signal`,
//!   `Unknown`, unexpected driver exit (`SessionClosed`), submission timeout,
//!   idempotent close, daemon recovery (`Idle` -> `Closed`), and resume-from-`Failed`.
//! - Session purge (`CoreEngine::purge_session`): atomic removal of session rows,
//!   events, turns, interactions, mailbox messages, context refs, actor tokens,
//!   writer leases, and unshared artifact rows/blobs while preserving shared
//!   artifacts; `403 FORBIDDEN_SCOPE` for scoped actors, `409 SNAPSHOT_CONFLICT`
//!   for non-closed sessions or unpurged children, and `404 NOT_FOUND` on repeat.
//! - Atomic, idempotent SQLite `v4 -> v5` migration (`sessions.exit_proof_json`
//!   backfill and `session_artifacts` ownership backfill).

use std::collections::VecDeque;
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dolgorae_core::{
    AccessMode, ActorScope, AgentDriver, ApprovalPolicy, ArtifactStore, AttachmentRef,
    CallerContext, CoreConfig, CoreEngine, CreateSessionRequest, DecisionKind, DecisionOption,
    DriverCapabilities, DriverError, DriverFeatures, DriverSession, ErrorCode, ExitProof,
    InteractionAnswer, InteractionKind, InteractionRequest, LeaderExitStatus, MAX_INLINE_BYTES,
    NormalizedEvent, PgidEmptyStatus, PostMailboxRequest, ResumeSessionRequest, ResumeSpec,
    SessionCapabilities, SessionConstraints, SessionSpec, SessionStatus, SubmitTurnRequest,
    TurnAck, TurnInput, TurnTerminalStatus,
};
use dolgorae_spi::{EventReceiver, EventSender, event_channel};
use uuid::Uuid;

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("dolgorae-t129-{label}-{}", Uuid::now_v7()));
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
    for _ in 0..200 {
        if cond().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for {label}");
}

#[derive(Clone)]
enum CloseBehavior {
    Proof(ExitProof),
    Err(String),
}

struct SessionCtrl {
    tx: EventSender,
    close_calls: AtomicU64,
    timeout_next_turn: Mutex<bool>,
}

impl SessionCtrl {
    async fn emit(&self, ev: NormalizedEvent) {
        let _ = self.tx.send(ev).await;
    }

    fn set_timeout_next_turn(&self, yes: bool) {
        *self.timeout_next_turn.lock().unwrap() = yes;
    }

    fn close_calls(&self) -> u64 {
        self.close_calls.load(Ordering::SeqCst)
    }
}

struct ProofMockSession {
    prov_id: String,
    rx: Mutex<Option<EventReceiver>>,
    ctrl: Arc<SessionCtrl>,
    close_behavior: CloseBehavior,
    turn_seq: AtomicU64,
}

impl DriverSession for ProofMockSession {
    fn provider_session_id(&self) -> &str {
        &self.prov_id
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
            let should_timeout = {
                let mut guard = self.ctrl.timeout_next_turn.lock().unwrap();
                let v = *guard;
                *guard = false;
                v
            };
            if should_timeout {
                return Err(DriverError::Timeout(
                    "simulated submission timeout".to_owned(),
                ));
            }
            let n = self.turn_seq.fetch_add(1, Ordering::Relaxed) + 1;
            Ok(TurnAck {
                turn_id: format!("t129-turn-{n}"),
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
            self.ctrl.close_calls.fetch_add(1, Ordering::SeqCst);
            match &self.close_behavior {
                CloseBehavior::Proof(p) => Ok(*p),
                CloseBehavior::Err(msg) => Err(DriverError::Protocol(msg.clone())),
            }
        })
    }
}

struct ProofMockDriver {
    next_close: Mutex<VecDeque<CloseBehavior>>,
    ctrls: Mutex<Vec<Arc<SessionCtrl>>>,
    seq: AtomicU64,
}

impl ProofMockDriver {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            next_close: Mutex::new(VecDeque::new()),
            ctrls: Mutex::new(Vec::new()),
            seq: AtomicU64::new(0),
        })
    }

    fn push_close(&self, behavior: CloseBehavior) {
        self.next_close.lock().unwrap().push_back(behavior);
    }

    fn last_ctrl(&self) -> Arc<SessionCtrl> {
        self.ctrls.lock().unwrap().last().cloned().expect("ctrl")
    }

    fn pop_close(&self) -> CloseBehavior {
        self.next_close
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(CloseBehavior::Proof(ExitProof::unknown()))
    }
}

impl AgentDriver for ProofMockDriver {
    fn driver_id(&self) -> &'static str {
        "proof-drv"
    }

    fn probe<'life0, 'async_trait>(
        &'life0 self,
    ) -> Pin<Box<dyn Future<Output = Result<DriverCapabilities, DriverError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        #[allow(deprecated)]
        {
            Box::pin(async {
                Ok(DriverCapabilities {
                    driver_id: "proof-drv".to_owned(),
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
            let n = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
            let (tx, rx) = event_channel(64);
            let ctrl = Arc::new(SessionCtrl {
                tx,
                close_calls: AtomicU64::new(0),
                timeout_next_turn: Mutex::new(false),
            });
            self.ctrls.lock().unwrap().push(Arc::clone(&ctrl));
            Ok(Box::new(ProofMockSession {
                prov_id: format!("proof-prov-{n}"),
                rx: Mutex::new(Some(rx)),
                ctrl,
                close_behavior: self.pop_close(),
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
            let (tx, rx) = event_channel(64);
            let ctrl = Arc::new(SessionCtrl {
                tx,
                close_calls: AtomicU64::new(0),
                timeout_next_turn: Mutex::new(false),
            });
            self.ctrls.lock().unwrap().push(Arc::clone(&ctrl));
            Ok(Box::new(ProofMockSession {
                prov_id: spec.provider_session_id,
                rx: Mutex::new(Some(rx)),
                ctrl,
                close_behavior: self.pop_close(),
                turn_seq: AtomicU64::new(0),
            }) as Box<dyn DriverSession>)
        })
    }
}

fn create_req(ws: &Path, parent: Option<String>) -> CreateSessionRequest {
    CreateSessionRequest {
        workspace: ws.to_path_buf(),
        driver: Some("proof-drv".to_owned()),
        role: None,
        inline_instructions: None,
        parent_session_id: parent,
        model: None,
        effort: None,
        access: Some(AccessMode::WorkspaceWrite),
        approval_policy: Some(ApprovalPolicy::Interactive),
        output_schema: None,
        allow_delegation: true,
        mailbox_tools: None,
        policy: None,
        context_refs: vec!["aq:podway:task:t129".to_owned()],
        constraints: SessionConstraints::default(),
        mcp_servers: Vec::new(),
        require_mcp_attach_verification: true,
    }
}

#[tokio::test]
async fn exit_proof_persists_across_code_signal_unknown_crash_timeout_idempotent_close_recovery_and_resume()
 {
    let home = TempDir::new("exit-proof-home");
    let ws = TempDir::new("exit-proof-ws");
    let drv = ProofMockDriver::new();
    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .expect("create engine");

    // 1. Graceful close with LeaderExitStatus::Code + PgidEmptyStatus::Empty.
    let code_proof = ExitProof {
        pgid: Some(42001),
        leader_exit: LeaderExitStatus::Code { code: 0 },
        pgid_empty: PgidEmptyStatus::Empty,
    };
    drv.push_close(CloseBehavior::Proof(code_proof));
    let s1 = engine
        .create_session(&CallerContext::ExternalHost, create_req(ws.path(), None))
        .await
        .expect("start s1");
    assert_eq!(s1.exit_proof, None);
    let active_json = serde_json::to_value(&s1).unwrap();
    assert!(
        active_json.get("exit_proof").is_none(),
        "active session must omit exit_proof: {active_json}"
    );

    let closed1 = engine
        .close_session(&CallerContext::ExternalHost, &s1.session_id)
        .await
        .expect("close s1");
    assert_eq!(closed1.status, SessionStatus::Closed);
    assert_eq!(closed1.exit_proof, Some(code_proof));

    // Persisted on GET /v2/sessions/{id}.
    let fetched1 = engine
        .get_session(&CallerContext::ExternalHost, &s1.session_id)
        .await
        .expect("get s1");
    assert_eq!(fetched1.exit_proof, Some(code_proof));

    // Included on session_closed durable timeline event.
    let tl1 = engine
        .get_timeline(&CallerContext::ExternalHost, &s1.session_id, None, 50)
        .await
        .expect("timeline s1");
    let closed_ev = tl1
        .items
        .iter()
        .find(|i| i.kind == "session_closed")
        .expect("session_closed event");
    let ev_proof: ExitProof =
        serde_json::from_value(closed_ev.payload.as_ref().unwrap()["exit_proof"].clone())
            .expect("parse event exit_proof");
    assert_eq!(ev_proof, code_proof);

    // Idempotent second close MUST preserve persisted exit_proof (never overwrite with unknown).
    let reclosed1 = engine
        .close_session(&CallerContext::ExternalHost, &s1.session_id)
        .await
        .expect("idempotent close s1");
    assert_eq!(reclosed1.exit_proof, Some(code_proof));

    // 2. Graceful close with LeaderExitStatus::Signal + PgidEmptyStatus::NotEmpty.
    let sig_proof = ExitProof {
        pgid: Some(42002),
        leader_exit: LeaderExitStatus::Signal { signal: 15 },
        pgid_empty: PgidEmptyStatus::NotEmpty,
    };
    drv.push_close(CloseBehavior::Proof(sig_proof));
    let s2 = engine
        .create_session(&CallerContext::ExternalHost, create_req(ws.path(), None))
        .await
        .expect("start s2");
    let closed2 = engine
        .close_session(&CallerContext::ExternalHost, &s2.session_id)
        .await
        .expect("close s2");
    assert_eq!(closed2.exit_proof, Some(sig_proof));
    assert_eq!(
        engine
            .get_session(&CallerContext::ExternalHost, &s2.session_id)
            .await
            .unwrap()
            .exit_proof,
        Some(sig_proof)
    );

    // 3. Driver close() error -> persists ExitProof::unknown().
    drv.push_close(CloseBehavior::Err("close failed".to_owned()));
    let s3 = engine
        .create_session(&CallerContext::ExternalHost, create_req(ws.path(), None))
        .await
        .expect("start s3");
    let closed3 = engine
        .close_session(&CallerContext::ExternalHost, &s3.session_id)
        .await
        .expect("close s3");
    assert_eq!(closed3.exit_proof, Some(ExitProof::unknown()));

    // 4. Unexpected driver exit (`NormalizedEvent::SessionClosed`) invokes `close()` and persists proof.
    let crash_proof = ExitProof {
        pgid: Some(42004),
        leader_exit: LeaderExitStatus::Signal { signal: 9 },
        pgid_empty: PgidEmptyStatus::Empty,
    };
    drv.push_close(CloseBehavior::Proof(crash_proof));
    let s4 = engine
        .create_session(&CallerContext::ExternalHost, create_req(ws.path(), None))
        .await
        .expect("start s4");
    let ctrl4 = drv.last_ctrl();
    ctrl4
        .emit(NormalizedEvent::SessionClosed {
            reason: Some("unexpected exit".to_owned()),
        })
        .await;
    poll_until("s4 failed", || async {
        engine
            .get_session(&CallerContext::ExternalHost, &s4.session_id)
            .await
            .is_ok_and(|s| s.status == SessionStatus::Failed)
    })
    .await;
    assert_eq!(ctrl4.close_calls(), 1);
    let failed4 = engine
        .get_session(&CallerContext::ExternalHost, &s4.session_id)
        .await
        .unwrap();
    assert_eq!(failed4.exit_proof, Some(crash_proof));

    // 4b. Resuming a Failed session clears exit_proof until closed again.
    let resumed_proof = ExitProof {
        pgid: Some(42044),
        leader_exit: LeaderExitStatus::Code { code: 0 },
        pgid_empty: PgidEmptyStatus::Empty,
    };
    drv.push_close(CloseBehavior::Proof(resumed_proof));
    let resumed4 = engine
        .resume_session(
            &CallerContext::ExternalHost,
            &s4.session_id,
            ResumeSessionRequest::default(),
        )
        .await
        .expect("resume failed s4");
    assert_eq!(resumed4.status, SessionStatus::Active);
    assert_eq!(resumed4.exit_proof, None);
    let closed4 = engine
        .close_session(&CallerContext::ExternalHost, &s4.session_id)
        .await
        .expect("close resumed s4");
    assert_eq!(closed4.exit_proof, Some(resumed_proof));

    // 5. Turn submission timeout calls driver.close() and persists proof on Failed snapshot.
    let timeout_proof = ExitProof {
        pgid: Some(42005),
        leader_exit: LeaderExitStatus::Signal { signal: 15 },
        pgid_empty: PgidEmptyStatus::Empty,
    };
    drv.push_close(CloseBehavior::Proof(timeout_proof));
    let s5 = engine
        .create_session(&CallerContext::ExternalHost, create_req(ws.path(), None))
        .await
        .expect("start s5");
    let ctrl5 = drv.last_ctrl();
    ctrl5.set_timeout_next_turn(true);
    let _ = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &s5.session_id,
            SubmitTurnRequest {
                text: "will timeout".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect_err("expected timeout error");
    assert_eq!(ctrl5.close_calls(), 1);
    let failed5 = engine
        .get_session(&CallerContext::ExternalHost, &s5.session_id)
        .await
        .unwrap();
    assert_eq!(failed5.status, SessionStatus::Failed);
    assert_eq!(failed5.exit_proof, Some(timeout_proof));

    // 6. Active session recovered on daemon restart becomes Idle (no exit_proof),
    //    and closing the recovered Idle session persists ExitProof::unknown().
    drv.push_close(CloseBehavior::Proof(code_proof));
    let s6 = engine
        .create_session(&CallerContext::ExternalHost, create_req(ws.path(), None))
        .await
        .expect("start s6");
    drop(engine);

    let engine2 = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .expect("reopen engine");

    // Previously closed s1 still retains its persisted proof across daemon restart.
    assert_eq!(
        engine2
            .get_session(&CallerContext::ExternalHost, &s1.session_id)
            .await
            .unwrap()
            .exit_proof,
        Some(code_proof)
    );

    // Recovered s6 is Idle with no exit_proof; closing it persists ExitProof::unknown().
    let idle6 = engine2
        .get_session(&CallerContext::ExternalHost, &s6.session_id)
        .await
        .unwrap();
    assert_eq!(idle6.status, SessionStatus::Idle);
    assert_eq!(idle6.exit_proof, None);

    let closed6 = engine2
        .close_session(&CallerContext::ExternalHost, &s6.session_id)
        .await
        .expect("close recovered idle s6");
    assert_eq!(closed6.status, SessionStatus::Closed);
    assert_eq!(closed6.exit_proof, Some(ExitProof::unknown()));
    assert_eq!(
        engine2
            .get_session(&CallerContext::ExternalHost, &s6.session_id)
            .await
            .unwrap()
            .exit_proof,
        Some(ExitProof::unknown())
    );
}

#[tokio::test]
async fn purge_session_removes_all_records_and_unshared_blobs_while_preserving_shared_artifacts() {
    let home = TempDir::new("purge-home");
    let ws = TempDir::new("purge-ws");
    let drv = ProofMockDriver::new();
    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .expect("create engine");
    let art_store = ArtifactStore::open(home.path()).expect("open art store");

    // Start root S1, child C1 under S1, and independent root S2.
    let s1 = engine
        .create_session(&CallerContext::ExternalHost, create_req(ws.path(), None))
        .await
        .expect("start s1");
    let ctrl_s1 = drv.last_ctrl();

    let c1 = engine
        .create_session(
            &CallerContext::ExternalHost,
            create_req(ws.path(), Some(s1.session_id.clone())),
        )
        .await
        .expect("start c1");

    let s2 = engine
        .create_session(&CallerContext::ExternalHost, create_req(ws.path(), None))
        .await
        .expect("start s2");
    let ctrl_s2 = drv.last_ctrl();

    // Scoped actor cannot purge (403 FORBIDDEN_SCOPE).
    let scoped_c1 = CallerContext::ScopedActor(ActorScope {
        session_id: c1.session_id.clone(),
        root_session_id: s1.session_id.clone(),
        workspace: fs::canonicalize(ws.path()).unwrap(),
        access: AccessMode::WorkspaceWrite,
        mailbox_tool_profile: dolgorae_core::MailboxToolProfile::Full,
    });
    let err_403 = engine
        .purge_session(&scoped_c1, &s1.session_id)
        .await
        .expect_err("scoped purge must fail 403");
    assert_eq!(err_403.code, ErrorCode::ForbiddenScope);

    // Active session cannot be purged (409 SNAPSHOT_CONFLICT).
    let err_active = engine
        .purge_session(&CallerContext::ExternalHost, &s1.session_id)
        .await
        .expect_err("active purge must fail 409");
    assert_eq!(err_active.code, ErrorCode::SnapshotConflict);

    // Upload a private attachment artifact and a shared mailbox artifact as ExternalHost.
    let art_att = engine
        .create_artifact_bytes(
            &CallerContext::ExternalHost,
            "text/plain",
            b"private-turn-attachment-s1".to_vec(),
        )
        .await
        .expect("create art_att");
    let art_att_path = art_store.blob_path(&art_att.sha256).unwrap();

    let art_shared_mb = engine
        .create_artifact_bytes(
            &CallerContext::ExternalHost,
            "text/plain",
            b"shared-mailbox-attachment-s1-s2".to_vec(),
        )
        .await
        .expect("create art_shared_mb");

    // Upload an artifact as scoped actor C1 (recorded under root S1 + session C1).
    let art_child = engine
        .create_artifact_bytes(&scoped_c1, "text/plain", b"child-c1-artifact".to_vec())
        .await
        .expect("create art_child");

    // Submit a spilled turn (>256 KiB) on S1 with the private attachment.
    let big_prompt_s1 = "P".repeat(MAX_INLINE_BYTES + 1024);
    let t1 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &s1.session_id,
            SubmitTurnRequest {
                text: big_prompt_s1,
                effort: None,
                attachments: vec![AttachmentRef {
                    path: art_att_path.clone(),
                    media_type: Some("text/plain".to_owned()),
                }],
                output_schema_override: None,
            },
        )
        .await
        .expect("submit spilled turn on s1");

    // Emit an interaction + identical spilled assistant message (>256 KiB) on S1 and S2.
    let shared_assistant_body = "S".repeat(MAX_INLINE_BYTES + 2048);
    ctrl_s1
        .emit(NormalizedEvent::InteractionRequested {
            request: InteractionRequest {
                interaction_id: "int-s1".to_owned(),
                turn_id: t1.turn_id.clone(),
                kind: InteractionKind::CommandApproval {
                    command: vec!["echo".to_owned()],
                    cwd: None,
                    reason: None,
                },
                original_kind: "command".to_owned(),
                title: "Approve".to_owned(),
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
    ctrl_s1
        .emit(NormalizedEvent::InteractionResolved {
            interaction_id: "int-s1".to_owned(),
            turn_id: t1.turn_id.clone(),
            decision_id: Some("allow".to_owned()),
        })
        .await;
    ctrl_s1
        .emit(NormalizedEvent::AssistantMessage {
            turn_id: t1.turn_id.clone(),
            item_id: Some("msg-s1".to_owned()),
            text: shared_assistant_body.clone(),
            structured_output: None,
        })
        .await;
    ctrl_s1
        .emit(NormalizedEvent::TurnCompleted {
            turn_id: t1.turn_id.clone(),
            status: TurnTerminalStatus::Completed,
            error: None,
        })
        .await;
    poll_until("s1 turn completed", || async {
        engine
            .get_session(&CallerContext::ExternalHost, &s1.session_id)
            .await
            .is_ok_and(|s| s.active_turn_id.is_none())
    })
    .await;

    let t2 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &s2.session_id,
            SubmitTurnRequest {
                text: "short prompt s2".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit turn on s2");
    ctrl_s2
        .emit(NormalizedEvent::AssistantMessage {
            turn_id: t2.turn_id.clone(),
            item_id: Some("msg-s2".to_owned()),
            text: shared_assistant_body,
            structured_output: None,
        })
        .await;
    ctrl_s2
        .emit(NormalizedEvent::TurnCompleted {
            turn_id: t2.turn_id.clone(),
            status: TurnTerminalStatus::Completed,
            error: None,
        })
        .await;
    poll_until("s2 turn completed", || async {
        engine
            .get_session(&CallerContext::ExternalHost, &s2.session_id)
            .await
            .is_ok_and(|s| s.active_turn_id.is_none())
    })
    .await;

    // Post spilled mailbox message to S1 (with shared mailbox attachment) and attach same artifact to S2.
    let mb_s1 = engine
        .post_mailbox_message(
            &CallerContext::ExternalHost,
            &s1.session_id,
            PostMailboxRequest {
                from_session_id: None,
                kind: Default::default(),
                subject: Some("big note".to_owned()),
                body: "M".repeat(MAX_INLINE_BYTES + 512),
                artifact_ids: vec![art_shared_mb.artifact_id.clone()],
            },
        )
        .await
        .expect("post mailbox s1");
    let art_mb_s1 = mb_s1.artifact.expect("spilled mailbox artifact on s1");
    let _ = engine
        .post_mailbox_message(
            &CallerContext::ExternalHost,
            &s2.session_id,
            PostMailboxRequest {
                from_session_id: None,
                kind: Default::default(),
                subject: Some("shared ref".to_owned()),
                body: "small".to_owned(),
                artifact_ids: vec![art_shared_mb.artifact_id.clone()],
            },
        )
        .await
        .expect("post mailbox s2");

    // Capture the spilled prompt and shared assistant artifacts from S1's timeline.
    let tl_s1 = engine
        .get_timeline(&CallerContext::ExternalHost, &s1.session_id, None, 100)
        .await
        .expect("timeline s1");
    let art_prompt_s1 = tl_s1
        .items
        .iter()
        .find(|i| i.kind == "turn_started")
        .and_then(|i| i.artifact.clone())
        .expect("turn_started spilled artifact");
    let art_shared_asst = tl_s1
        .items
        .iter()
        .find(|i| i.kind == "assistant_message")
        .and_then(|i| i.artifact.clone())
        .expect("assistant_message shared artifact");

    // Close S1 while C1 still exists -> purging S1 MUST fail with 409 SNAPSHOT_CONFLICT.
    let _ = engine
        .close_session(&CallerContext::ExternalHost, &s1.session_id)
        .await
        .expect("close s1");
    let err_children = engine
        .purge_session(&CallerContext::ExternalHost, &s1.session_id)
        .await
        .expect_err("purge with unpurged child must fail 409");
    assert_eq!(err_children.code, ErrorCode::SnapshotConflict);

    // Close and purge C1 first.
    let _ = engine
        .close_session(&CallerContext::ExternalHost, &c1.session_id)
        .await
        .expect("close c1");
    let purge_c1 = engine
        .purge_session(&CallerContext::ExternalHost, &c1.session_id)
        .await
        .expect("purge c1");
    assert!(purge_c1.purged);
    assert_eq!(purge_c1.session_id, c1.session_id);
    // art_child is referenced only by C1, so purging C1 immediately reclaims its blob.
    assert_eq!(purge_c1.deleted_artifacts, 1);
    assert_eq!(purge_c1.preserved_shared_artifacts, 0);
    assert!(!art_store.blob_path(&art_child.sha256).unwrap().exists());

    // Repeat purge of C1 -> 404 NOT_FOUND.
    let err_c1_repeat = engine
        .purge_session(&CallerContext::ExternalHost, &c1.session_id)
        .await
        .expect_err("repeat purge c1 must be 404");
    assert_eq!(err_c1_repeat.code, ErrorCode::NotFound);

    // Now purge S1 (last session in root tree S1).
    let purge_s1 = engine
        .purge_session(&CallerContext::ExternalHost, &s1.session_id)
        .await
        .expect("purge s1");
    assert_eq!(purge_s1.session_id, s1.session_id);
    assert!(purge_s1.purged);
    assert!(!purge_s1.purged_at.is_empty());
    assert!(purge_s1.deleted_events > 0);
    assert_eq!(purge_s1.deleted_turns, 1);
    assert_eq!(purge_s1.deleted_interactions, 1);
    assert_eq!(purge_s1.deleted_mailbox_messages, 1);
    // Deleted: art_prompt_s1, art_att, art_mb_s1 (3).
    assert_eq!(purge_s1.deleted_artifacts, 3);
    // Preserved: art_shared_asst, art_shared_mb (2).
    assert_eq!(purge_s1.preserved_shared_artifacts, 2);

    // Verify zero rows remain in SQLite for S1 across every session-owned table.
    let conn = rusqlite::Connection::open(home.path().join("state.db")).expect("open sqlite");
    for (table, col) in [
        ("sessions", "session_id"),
        ("session_events", "session_id"),
        ("turns", "session_id"),
        ("interactions", "session_id"),
        ("mailbox_messages", "session_id"),
        ("session_context_refs", "session_id"),
        ("actor_tokens", "session_id"),
        ("writer_leases", "holder_session_id"),
        ("session_artifacts", "session_id"),
        ("artifact_scopes", "root_session_id"),
    ] {
        let count: i64 = conn
            .query_row(
                &format!("SELECT COUNT(*) FROM {table} WHERE {col} = ?1"),
                rusqlite::params![s1.session_id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(count, 0, "expected 0 rows in {table} for purged S1");
    }

    // Unshared blobs are gone on disk and return 404 on read_artifact.
    for gone in [&art_prompt_s1, &art_att, &art_mb_s1, &art_child] {
        assert!(
            !art_store.blob_path(&gone.sha256).unwrap().exists(),
            "expected unshared blob {} to be deleted",
            gone.artifact_id
        );
        let err = engine
            .read_artifact(&CallerContext::ExternalHost, &gone.artifact_id, 0, 64)
            .await
            .expect_err("purged artifact must return 404");
        assert_eq!(err.code, ErrorCode::NotFound);
    }

    // Shared artifacts survive on disk and remain readable.
    for kept in [&art_shared_asst, &art_shared_mb] {
        assert!(
            art_store.blob_path(&kept.sha256).unwrap().is_file(),
            "expected shared blob {} to survive",
            kept.artifact_id
        );
        let (_, bytes) = engine
            .read_artifact(&CallerContext::ExternalHost, &kept.artifact_id, 0, 64)
            .await
            .expect("shared artifact must remain readable");
        assert!(!bytes.is_empty());
    }

    // GET and repeat purge on S1 return 404 NOT_FOUND.
    assert_eq!(
        engine
            .get_session(&CallerContext::ExternalHost, &s1.session_id)
            .await
            .expect_err("get purged s1")
            .code,
        ErrorCode::NotFound
    );
    assert_eq!(
        engine
            .purge_session(&CallerContext::ExternalHost, &s1.session_id)
            .await
            .expect_err("repeat purge s1")
            .code,
        ErrorCode::NotFound
    );

    // Now close and purge S2 -> previously shared artifacts are finally reclaimed!
    let _ = engine
        .close_session(&CallerContext::ExternalHost, &s2.session_id)
        .await
        .expect("close s2");
    let purge_s2 = engine
        .purge_session(&CallerContext::ExternalHost, &s2.session_id)
        .await
        .expect("purge s2");
    assert_eq!(purge_s2.deleted_artifacts, 2);
    assert_eq!(purge_s2.preserved_shared_artifacts, 0);
    for reclaimed in [&art_shared_asst, &art_shared_mb] {
        assert!(
            !art_store.blob_path(&reclaimed.sha256).unwrap().exists(),
            "expected shared blob {} to be removed after last owner purged",
            reclaimed.artifact_id
        );
    }

    // Idle (recovered) session cannot be purged (409 SNAPSHOT_CONFLICT).
    let s3 = engine
        .create_session(&CallerContext::ExternalHost, create_req(ws.path(), None))
        .await
        .expect("start s3");
    drop(engine);
    let engine_reopen = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .expect("reopen engine");
    let err_idle = engine_reopen
        .purge_session(&CallerContext::ExternalHost, &s3.session_id)
        .await
        .expect_err("purging idle session must fail 409");
    assert_eq!(err_idle.code, ErrorCode::SnapshotConflict);
}

const V4_FIXTURE_SQL: &str = "
PRAGMA foreign_keys = ON;
PRAGMA user_version = 4;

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
    constraints_json TEXT,
    effective_settings_json TEXT,
    session_generation INTEGER NOT NULL,
    revision INTEGER NOT NULL,
    interaction_revision INTEGER NOT NULL,
    earliest_retained_cursor INTEGER NOT NULL,
    active_turn_id TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE session_context_refs (
    session_id TEXT NOT NULL,
    position INTEGER NOT NULL,
    context_ref TEXT NOT NULL,
    PRIMARY KEY (session_id, position),
    UNIQUE (session_id, context_ref),
    FOREIGN KEY (session_id) REFERENCES sessions(session_id) ON DELETE CASCADE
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
    PRIMARY KEY (session_id, cursor),
    FOREIGN KEY (session_id) REFERENCES sessions(session_id) ON DELETE CASCADE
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
    PRIMARY KEY (session_id, turn_id),
    FOREIGN KEY (session_id) REFERENCES sessions(session_id) ON DELETE CASCADE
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
    PRIMARY KEY (session_id, interaction_id),
    FOREIGN KEY (session_id) REFERENCES sessions(session_id) ON DELETE CASCADE
);

CREATE TABLE mailbox_messages (
    message_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    cursor INTEGER NOT NULL,
    from_session_id TEXT,
    subject TEXT,
    inline_body TEXT,
    artifact_json TEXT,
    artifact_ids_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY (session_id) REFERENCES sessions(session_id) ON DELETE CASCADE
);

CREATE TABLE artifacts (
    artifact_id TEXT PRIMARY KEY,
    sha256 TEXT NOT NULL,
    media_type TEXT NOT NULL,
    byte_len INTEGER NOT NULL,
    root_session_id TEXT,
    created_at TEXT NOT NULL
);

CREATE TABLE artifact_scopes (
    artifact_id TEXT NOT NULL,
    root_session_id TEXT NOT NULL,
    PRIMARY KEY (artifact_id, root_session_id),
    FOREIGN KEY (artifact_id) REFERENCES artifacts(artifact_id) ON DELETE CASCADE
);

CREATE TABLE actor_tokens (
    token_hash TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    root_session_id TEXT NOT NULL,
    created_at TEXT NOT NULL,
    revoked_at TEXT,
    FOREIGN KEY (session_id) REFERENCES sessions(session_id) ON DELETE CASCADE
);

CREATE TABLE writer_leases (
    workspace TEXT PRIMARY KEY,
    holder_session_id TEXT NOT NULL,
    acquired_at TEXT NOT NULL,
    FOREIGN KEY (holder_session_id) REFERENCES sessions(session_id) ON DELETE CASCADE
);
";

fn seed_v4_db(home: &Path) -> (String, String, String, String, String) {
    let art_store = ArtifactStore::open(home).expect("open art store");
    let a_ev = art_store
        .put_bytes("text/plain", b"v4-event-exclusive")
        .unwrap();
    let a_turn = art_store
        .put_bytes("text/plain", b"v4-turn-exclusive")
        .unwrap();
    let a_mb = art_store
        .put_bytes("text/plain", b"v4-mailbox-exclusive")
        .unwrap();
    let a_scope = art_store
        .put_bytes("text/plain", b"v4-scope-only-exclusive")
        .unwrap();
    let a_shared = art_store
        .put_bytes("text/plain", b"v4-shared-between-sessions")
        .unwrap();

    let db_path = home.join("state.db");
    let conn = rusqlite::Connection::open(&db_path).expect("open v4 db");
    conn.execute_batch(V4_FIXTURE_SQL).expect("seed v4 schema");

    for (sid, status) in [
        ("sess-v4-closed", "closed"),
        ("sess-v4-failed", "failed"),
        ("sess-v4-idle", "idle"),
    ] {
        conn.execute(
            "INSERT INTO sessions (
                session_id, root_session_id, parent_session_id, depth,
                max_delegation_depth, allow_actor_collaboration, allow_delegation,
                driver, provider_session_id, workspace, status, access, approval_policy,
                session_generation, revision, interaction_revision, earliest_retained_cursor,
                created_at, updated_at
             ) VALUES (
                ?1, ?1, NULL, 0,
                3, 1, 0,
                'proof-drv', 'prov', '/tmp/ws', ?2, 'workspace_write', 'interactive',
                1, 2, 0, 1,
                '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
             )",
            rusqlite::params![sid, status],
        )
        .unwrap();
    }

    for (art, root) in [
        (&a_ev, "sess-v4-closed"),
        (&a_turn, "sess-v4-closed"),
        (&a_mb, "sess-v4-closed"),
        (&a_scope, "sess-v4-closed"),
        (&a_shared, "sess-v4-closed"),
    ] {
        conn.execute(
            "INSERT INTO artifacts (artifact_id, sha256, media_type, byte_len, root_session_id, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, '2026-01-01T00:00:00Z')",
            rusqlite::params![
                art.artifact_id,
                art.sha256,
                art.media_type,
                art.byte_len as i64,
                root
            ],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO artifact_scopes (artifact_id, root_session_id) VALUES (?1, ?2)",
            rusqlite::params![art.artifact_id, root],
        )
        .unwrap();
    }
    // Also scope `a_shared` to `sess-v4-failed`.
    conn.execute(
        "INSERT INTO artifact_scopes (artifact_id, root_session_id) VALUES (?1, 'sess-v4-failed')",
        rusqlite::params![a_shared.artifact_id],
    )
    .unwrap();

    // Wire event, turn, and mailbox references on `sess-v4-closed`, and shared ref on `sess-v4-failed`.
    conn.execute(
        "INSERT INTO session_events (session_id, cursor, event_type, payload_json, artifact_json, created_at)
         VALUES ('sess-v4-closed', 1, 'assistant_message', '{}', ?1, '2026-01-01T00:00:00Z')",
        rusqlite::params![serde_json::to_string(&a_ev).unwrap()],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO turns (turn_id, session_id, session_generation, status, input_artifact_json, created_at)
         VALUES ('turn-v4', 'sess-v4-closed', 1, 'completed', ?1, '2026-01-01T00:00:00Z')",
        rusqlite::params![serde_json::to_string(&a_turn).unwrap()],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO mailbox_messages (message_id, session_id, cursor, artifact_json, artifact_ids_json, created_at)
         VALUES ('msg-v4-1', 'sess-v4-closed', 2, ?1, ?2, '2026-01-01T00:00:00Z')",
        rusqlite::params![
            serde_json::to_string(&a_mb).unwrap(),
            serde_json::to_string(&vec![&a_shared.artifact_id]).unwrap()
        ],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO mailbox_messages (message_id, session_id, cursor, artifact_json, artifact_ids_json, created_at)
         VALUES ('msg-v4-2', 'sess-v4-failed', 1, NULL, ?1, '2026-01-01T00:00:00Z')",
        rusqlite::params![serde_json::to_string(&vec![&a_shared.artifact_id]).unwrap()],
    )
    .unwrap();

    (
        a_ev.sha256,
        a_turn.sha256,
        a_mb.sha256,
        a_scope.sha256,
        a_shared.sha256,
    )
}

#[tokio::test]
async fn sqlite_v4_to_v5_migration_backfills_exit_proof_and_session_artifacts_idempotently() {
    let home = TempDir::new("v4-to-v5");
    let (sha_ev, sha_turn, sha_mb, sha_scope, sha_shared) = seed_v4_db(home.path());
    let drv = ProofMockDriver::new();

    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .expect("migrate v4 -> v5");

    let ver: i32 = rusqlite::Connection::open(home.path().join("state.db"))
        .unwrap()
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(ver, 8);

    // Closed & failed sessions receive ExitProof::unknown(); idle session keeps None.
    assert_eq!(
        engine
            .get_session(&CallerContext::ExternalHost, "sess-v4-closed")
            .await
            .unwrap()
            .exit_proof,
        Some(ExitProof::unknown())
    );
    assert_eq!(
        engine
            .get_session(&CallerContext::ExternalHost, "sess-v4-failed")
            .await
            .unwrap()
            .exit_proof,
        Some(ExitProof::unknown())
    );
    assert_eq!(
        engine
            .get_session(&CallerContext::ExternalHost, "sess-v4-idle")
            .await
            .unwrap()
            .exit_proof,
        None
    );

    // Purging migrated closed session removes all 4 exclusive artifacts and preserves shared artifact.
    let purge = engine
        .purge_session(&CallerContext::ExternalHost, "sess-v4-closed")
        .await
        .expect("purge migrated closed session");
    assert_eq!(purge.deleted_artifacts, 4);
    assert_eq!(purge.preserved_shared_artifacts, 1);

    let art_store = ArtifactStore::open(home.path()).unwrap();
    for sha in [&sha_ev, &sha_turn, &sha_mb, &sha_scope] {
        assert!(!art_store.blob_path(sha).unwrap().exists());
    }
    assert!(art_store.blob_path(&sha_shared).unwrap().is_file());

    // Partial-migration idempotency: pre-existing column + table with user_version = 4.
    let partial_home = TempDir::new("v4-partial");
    let _ = seed_v4_db(partial_home.path());
    {
        let conn = rusqlite::Connection::open(partial_home.path().join("state.db")).unwrap();
        conn.execute_batch(
            "ALTER TABLE sessions ADD COLUMN exit_proof_json TEXT;
             CREATE TABLE session_artifacts (
                 session_id TEXT NOT NULL,
                 artifact_id TEXT NOT NULL,
                 PRIMARY KEY (session_id, artifact_id),
                 FOREIGN KEY (session_id) REFERENCES sessions(session_id) ON DELETE CASCADE
             );",
        )
        .unwrap();
    }
    let partial_engine = CoreEngine::new(
        CoreConfig::new(partial_home.path().to_path_buf()),
        vec![drv],
    )
    .await
    .expect("idempotent partial v4 -> v5 migration");
    let partial_ver: i32 = rusqlite::Connection::open(partial_home.path().join("state.db"))
        .unwrap()
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(partial_ver, 8);
    assert_eq!(
        partial_engine
            .get_session(&CallerContext::ExternalHost, "sess-v4-closed")
            .await
            .unwrap()
            .exit_proof,
        Some(ExitProof::unknown())
    );
}

#[tokio::test]
async fn purge_session_succeeds_for_failed_session_and_removes_unshared_blob() {
    let home = TempDir::new("purge-failed");
    let ws = TempDir::new("purge-failed-ws");
    let drv = ProofMockDriver::new();
    let proof = ExitProof {
        pgid: Some(7100),
        leader_exit: LeaderExitStatus::Signal { signal: 9 },
        pgid_empty: PgidEmptyStatus::Empty,
    };
    drv.push_close(CloseBehavior::Proof(proof));

    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .expect("create engine");

    let s1 = engine
        .create_session(&CallerContext::ExternalHost, create_req(ws.path(), None))
        .await
        .expect("start failed target");
    let ctrl = drv.last_ctrl();

    // Create a large spilled turn so an unshared session artifact exists.
    let big_prompt = "F".repeat(MAX_INLINE_BYTES + 128);
    let _ = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &s1.session_id,
            SubmitTurnRequest {
                text: big_prompt,
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit big turn");

    // Crash the session via SessionClosed -> Failed with persisted exit_proof.
    ctrl.emit(NormalizedEvent::SessionClosed {
        reason: Some("worker terminated".to_owned()),
    })
    .await;
    poll_until("s1 failed", || async {
        engine
            .get_session(&CallerContext::ExternalHost, &s1.session_id)
            .await
            .map(|s| s.status == SessionStatus::Failed)
            .unwrap_or(false)
    })
    .await;

    let failed = engine
        .get_session(&CallerContext::ExternalHost, &s1.session_id)
        .await
        .unwrap();
    assert_eq!(failed.exit_proof, Some(proof));

    let purge = engine
        .purge_session(&CallerContext::ExternalHost, &s1.session_id)
        .await
        .expect("purge failed session");
    assert!(purge.purged);
    assert_eq!(purge.session_id, s1.session_id);
    assert_eq!(purge.deleted_turns, 1);
    assert_eq!(purge.deleted_artifacts, 1);
    assert_eq!(purge.preserved_shared_artifacts, 0);

    let repeat = engine
        .purge_session(&CallerContext::ExternalHost, &s1.session_id)
        .await
        .expect_err("repeat purge fails 404");
    assert_eq!(repeat.code, ErrorCode::NotFound);
}

#[tokio::test]
async fn session_closed_race_with_close_and_resume_preserves_exit_proof_and_resumed_generation() {
    let home = TempDir::new("teardown-race");
    let ws = TempDir::new("teardown-race-ws");
    let drv = ProofMockDriver::new();
    let code_proof = ExitProof {
        pgid: Some(8801),
        leader_exit: LeaderExitStatus::Code { code: 0 },
        pgid_empty: PgidEmptyStatus::Empty,
    };
    let crash_proof = ExitProof {
        pgid: Some(8802),
        leader_exit: LeaderExitStatus::Signal { signal: 15 },
        pgid_empty: PgidEmptyStatus::Empty,
    };
    drv.push_close(CloseBehavior::Proof(code_proof));
    drv.push_close(CloseBehavior::Proof(crash_proof));

    let engine = Arc::new(
        CoreEngine::new(
            CoreConfig::new(home.path().to_path_buf()),
            vec![drv.clone()],
        )
        .await
        .expect("create engine"),
    );

    // 1. Concurrent SessionClosed and close_session call close() exactly once and preserve proof.
    let s1 = engine
        .create_session(&CallerContext::ExternalHost, create_req(ws.path(), None))
        .await
        .expect("start s1");
    let ctrl1 = drv.last_ctrl();
    let ((), close_res) = tokio::join!(
        ctrl1.emit(NormalizedEvent::SessionClosed {
            reason: Some("eof".to_owned()),
        }),
        engine.close_session(&CallerContext::ExternalHost, &s1.session_id),
    );
    let snap1 = close_res.expect("close_session succeeds cleanly");
    assert!(matches!(
        snap1.status,
        SessionStatus::Closed | SessionStatus::Failed
    ));
    assert_eq!(ctrl1.close_calls(), 1);
    assert_eq!(snap1.exit_proof, Some(code_proof));

    // 2. Race SessionClosed emitted during resume_session: resumed gen-2 stays Active.
    let s2 = engine
        .create_session(&CallerContext::ExternalHost, create_req(ws.path(), None))
        .await
        .expect("start s2");
    let ctrl_gen1 = drv.last_ctrl();
    let ((), resumed_res) = tokio::join!(
        async {
            ctrl_gen1
                .emit(NormalizedEvent::SessionClosed {
                    reason: Some("stale gen-1 close".to_owned()),
                })
                .await;
        },
        engine.resume_session(
            &CallerContext::ExternalHost,
            &s2.session_id,
            ResumeSessionRequest::default(),
        ),
    );
    let resumed = resumed_res.expect("resume_session completes cleanly");
    assert!(matches!(resumed.session_generation, 2 | 3));
    // Late send on stale gen-1 channel must never close the resumed generation.
    ctrl_gen1
        .emit(NormalizedEvent::SessionClosed {
            reason: Some("very late gen-1 close".to_owned()),
        })
        .await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    let live2 = engine
        .get_session(&CallerContext::ExternalHost, &s2.session_id)
        .await
        .unwrap();
    assert_eq!(live2.status, SessionStatus::Active);
    assert_eq!(live2.session_generation, resumed.session_generation);
    assert_eq!(live2.exit_proof, None);
    assert_eq!(ctrl_gen1.close_calls(), 1);
}

#[tokio::test]
async fn concurrent_purge_and_identical_artifact_write_preserves_surviving_blob() {
    let home = TempDir::new("gc-race");
    let ws = TempDir::new("gc-race-ws");
    let drv = ProofMockDriver::new();
    let engine = Arc::new(
        CoreEngine::new(
            CoreConfig::new(home.path().to_path_buf()),
            vec![drv.clone()],
        )
        .await
        .expect("create engine"),
    );

    for round in 0..12_u8 {
        let payload = format!(
            "shared-payload-round-{round}-{}",
            "X".repeat(MAX_INLINE_BYTES + 64)
        );

        // S1 creates identical content via spilled turn, closes, and prepares to purge.
        let s1 = engine
            .create_session(&CallerContext::ExternalHost, create_req(ws.path(), None))
            .await
            .expect("start s1");
        let _ = engine
            .submit_turn(
                &CallerContext::ExternalHost,
                &s1.session_id,
                SubmitTurnRequest {
                    text: payload.clone(),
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

        // Concurrently purge S1 while S2 writes identical content via create_artifact_bytes.
        let s2 = engine
            .create_session(&CallerContext::ExternalHost, create_req(ws.path(), None))
            .await
            .expect("start s2");
        let scoped_s2 = CallerContext::ScopedActor(ActorScope {
            session_id: s2.session_id.clone(),
            root_session_id: s2.session_id.clone(),
            workspace: fs::canonicalize(ws.path()).unwrap(),
            access: AccessMode::WorkspaceWrite,
            mailbox_tool_profile: dolgorae_core::MailboxToolProfile::Full,
        });

        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let b1 = Arc::clone(&barrier);
        let b2 = Arc::clone(&barrier);
        let e1 = Arc::clone(&engine);
        let e2 = Arc::clone(&engine);
        let sid1 = s1.session_id.clone();
        let bytes = payload.clone().into_bytes();

        let (purge_res, create_res) = tokio::join!(
            async move {
                b1.wait().await;
                e1.purge_session(&CallerContext::ExternalHost, &sid1).await
            },
            async move {
                b2.wait().await;
                e2.create_artifact_bytes(&scoped_s2, "text/plain; charset=utf-8", bytes)
                    .await
            },
        );
        let _ = purge_res.expect("purge succeeds");
        let art = create_res.expect("concurrent artifact write succeeds");

        // Surviving session S2 must still be able to read its on-disk blob without 404.
        let read_back = engine
            .read_artifact(
                &CallerContext::ExternalHost,
                &art.artifact_id,
                0,
                payload.len() + 16,
            )
            .await
            .expect("surviving artifact blob must remain readable");
        assert_eq!(read_back.1.as_slice(), payload.as_bytes());
    }
}

#[tokio::test]
async fn slow_upload_stream_does_not_block_concurrent_purge_or_turn_spill() {
    use std::io::Read;

    struct GatedReader {
        started: Arc<std::sync::atomic::AtomicBool>,
        release: Arc<Mutex<Option<std::sync::mpsc::Receiver<()>>>>,
        chunk: Vec<u8>,
        pos: usize,
    }

    impl Read for GatedReader {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            self.started.store(true, Ordering::SeqCst);
            if let Some(rx) = self.release.lock().unwrap().take() {
                let _ = rx.recv();
            }
            if self.pos >= self.chunk.len() {
                return Ok(0);
            }
            let n = (self.chunk.len() - self.pos).min(buf.len());
            buf[..n].copy_from_slice(&self.chunk[self.pos..self.pos + n]);
            self.pos += n;
            Ok(n)
        }
    }

    let home = TempDir::new("slow-upload");
    let ws = TempDir::new("slow-upload-ws");
    let drv = ProofMockDriver::new();
    let engine = Arc::new(
        CoreEngine::new(
            CoreConfig::new(home.path().to_path_buf()),
            vec![drv.clone()],
        )
        .await
        .expect("create engine"),
    );

    let s1 = engine
        .create_session(&CallerContext::ExternalHost, create_req(ws.path(), None))
        .await
        .expect("start s1");
    let _ = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &s1.session_id,
            SubmitTurnRequest {
                text: "U".repeat(MAX_INLINE_BYTES + 32),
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

    let s2 = engine
        .create_session(&CallerContext::ExternalHost, create_req(ws.path(), None))
        .await
        .expect("start s2");

    let (tx, rx) = std::sync::mpsc::channel();
    let started = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reader = GatedReader {
        started: Arc::clone(&started),
        release: Arc::new(Mutex::new(Some(rx))),
        chunk: b"slow-stream-payload".to_vec(),
        pos: 0,
    };

    let eng_upload = Arc::clone(&engine);
    let upload_handle = tokio::spawn(async move {
        eng_upload
            .create_artifact(
                &CallerContext::ExternalHost,
                "text/plain".to_owned(),
                reader,
            )
            .await
    });
    poll_until("slow upload entered Read", || async {
        started.load(Ordering::SeqCst)
    })
    .await;

    let purge_res = tokio::time::timeout(
        Duration::from_secs(2),
        engine.purge_session(&CallerContext::ExternalHost, &s1.session_id),
    )
    .await
    .expect("purge_session must not block behind stalled upload stream")
    .expect("purge_session succeeds");
    assert_eq!(purge_res.deleted_artifacts, 1);

    let spill_res = tokio::time::timeout(
        Duration::from_secs(2),
        engine.submit_turn(
            &CallerContext::ExternalHost,
            &s2.session_id,
            SubmitTurnRequest {
                text: "V".repeat(MAX_INLINE_BYTES + 32),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        ),
    )
    .await
    .expect("spilled turn must not block behind stalled upload stream");
    assert!(spill_res.is_ok());

    let _ = tx.send(());
    let art = upload_handle.await.unwrap().expect("upload completes");
    let read_back = engine
        .read_artifact(&CallerContext::ExternalHost, &art.artifact_id, 0, 128)
        .await
        .expect("uploaded blob readable");
    assert_eq!(read_back.1.as_slice(), b"slow-stream-payload");
}

#[tokio::test]
async fn child_artifact_shared_with_parent_is_preserved_until_parent_purges() {
    let home = TempDir::new("child-parent-shared");
    let ws = TempDir::new("child-parent-shared-ws");
    let drv = ProofMockDriver::new();
    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .expect("create engine");
    let art_store = ArtifactStore::open(home.path()).expect("open art store");

    let s1 = engine
        .create_session(&CallerContext::ExternalHost, create_req(ws.path(), None))
        .await
        .expect("start s1");
    let c1 = engine
        .create_session(
            &CallerContext::ExternalHost,
            create_req(ws.path(), Some(s1.session_id.clone())),
        )
        .await
        .expect("start c1");
    let scoped_c1 = CallerContext::ScopedActor(ActorScope {
        session_id: c1.session_id.clone(),
        root_session_id: s1.session_id.clone(),
        workspace: fs::canonicalize(ws.path()).unwrap(),
        access: AccessMode::WorkspaceWrite,
        mailbox_tool_profile: dolgorae_core::MailboxToolProfile::Full,
    });

    let art_priv = engine
        .create_artifact_bytes(&scoped_c1, "text/plain", b"child-only-blob".to_vec())
        .await
        .expect("child private artifact");
    let art_shared = engine
        .create_artifact_bytes(&scoped_c1, "text/plain", b"child-to-parent-blob".to_vec())
        .await
        .expect("child shared artifact");
    let _ = engine
        .post_mailbox_message(
            &scoped_c1,
            &s1.session_id,
            PostMailboxRequest {
                from_session_id: None,
                kind: Default::default(),
                subject: Some("handoff".to_owned()),
                body: "see attached".to_owned(),
                artifact_ids: vec![art_shared.artifact_id.clone()],
            },
        )
        .await
        .expect("mailbox from c1 to s1");

    let _ = engine
        .close_session(&CallerContext::ExternalHost, &c1.session_id)
        .await
        .expect("close c1");
    let purge_c1 = engine
        .purge_session(&CallerContext::ExternalHost, &c1.session_id)
        .await
        .expect("purge c1");
    assert_eq!(purge_c1.deleted_artifacts, 1);
    assert_eq!(purge_c1.preserved_shared_artifacts, 1);
    assert!(!art_store.blob_path(&art_priv.sha256).unwrap().exists());
    assert!(art_store.blob_path(&art_shared.sha256).unwrap().is_file());

    let _ = engine
        .close_session(&CallerContext::ExternalHost, &s1.session_id)
        .await
        .expect("close s1");
    let purge_s1 = engine
        .purge_session(&CallerContext::ExternalHost, &s1.session_id)
        .await
        .expect("purge s1");
    assert_eq!(purge_s1.deleted_artifacts, 1);
    assert_eq!(purge_s1.preserved_shared_artifacts, 0);
    assert!(!art_store.blob_path(&art_shared.sha256).unwrap().exists());
}
