//! Integration tests for TASK-128: status-only turn records, denial-ended
//! derivation, core `output_schema` validation precedence, `effective_settings`
//! `output_schema` reporting, and SQLite `v3 -> v4` migration.

#![allow(deprecated)]

use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dolgorae_core::{
    AccessMode, AgentDriver, AnswerInteractionRequest, ApprovalPolicy, CallerContext, CoreConfig,
    CoreEngine, CreateSessionRequest, DecisionKind, DecisionOption, DeniedToolRequest,
    DriverCapabilities, DriverError, DriverFeatures, DriverSession, EffectiveSetting, ErrorCode,
    ExitProof, InteractionAnswer, InteractionKind, InteractionRequest, NormalizedEvent,
    OutputSchemaReport, OutputSchemaSupport, ResumeSpec, SessionCapabilities, SessionSpec,
    SubmitTurnRequest, ToolActivityDetails, ToolActivityOutcome, ToolActivityStatus, TurnAck,
    TurnInput, TurnRecordStatus, TurnTerminalStatus,
};
use dolgorae_spi::{EventReceiver, EventSender, event_channel};
use serde_json::{Value, json};
use uuid::Uuid;

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("dolgorae-t128-{label}-{}", Uuid::now_v7()));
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
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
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

struct Ctrl {
    tx: EventSender,
    sent_inputs: Mutex<Vec<TurnInput>>,
    on_answer_events: Mutex<Vec<NormalizedEvent>>,
}

impl Ctrl {
    async fn emit(&self, ev: NormalizedEvent) {
        self.tx.send(ev).await.expect("emit event");
    }

    fn take_inputs(&self) -> Vec<TurnInput> {
        std::mem::take(&mut *self.sent_inputs.lock().unwrap())
    }

    fn queue_on_answer(&self, events: Vec<NormalizedEvent>) {
        self.on_answer_events.lock().unwrap().extend(events);
    }
}

struct TurnTestSession {
    provider_session_id: String,
    session_caps: SessionCapabilities,
    rx: Mutex<Option<EventReceiver>>,
    turn_seq: AtomicU64,
    ctrl: Arc<Ctrl>,
}

impl DriverSession for TurnTestSession {
    fn provider_session_id(&self) -> &str {
        &self.provider_session_id
    }

    fn session_capabilities(&self) -> SessionCapabilities {
        self.session_caps.clone()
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
            self.ctrl.sent_inputs.lock().unwrap().push(input);
            let n = self.turn_seq.fetch_add(1, Ordering::Relaxed) + 1;
            Ok(TurnAck {
                turn_id: format!("turn-{n}"),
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
        Box::pin(async move {
            let queued = std::mem::take(&mut *self.ctrl.on_answer_events.lock().unwrap());
            let had_queued = !queued.is_empty();
            for ev in queued {
                let _ = self.ctrl.tx.send(ev).await;
            }
            if had_queued {
                tokio::time::sleep(Duration::from_millis(25)).await;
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
        Box::pin(async { Ok(ExitProof::unknown()) })
    }
}

struct TurnTestDriver {
    id: &'static str,
    legacy_native_output_schema: bool,
    feature_output_schema: OutputSchemaSupport,
    session_output_schema: OutputSchemaSupport,
    ctrls: Mutex<Vec<Arc<Ctrl>>>,
    start_specs: Mutex<Vec<SessionSpec>>,
    resume_specs: Mutex<Vec<ResumeSpec>>,
    seq: AtomicU64,
}

impl TurnTestDriver {
    fn new(
        id: &'static str,
        legacy_native_output_schema: bool,
        feature_output_schema: OutputSchemaSupport,
        session_output_schema: OutputSchemaSupport,
    ) -> Arc<Self> {
        Arc::new(Self {
            id,
            legacy_native_output_schema,
            feature_output_schema,
            session_output_schema,
            ctrls: Mutex::new(Vec::new()),
            start_specs: Mutex::new(Vec::new()),
            resume_specs: Mutex::new(Vec::new()),
            seq: AtomicU64::new(0),
        })
    }

    fn last_ctrl(&self) -> Arc<Ctrl> {
        self.ctrls
            .lock()
            .unwrap()
            .last()
            .cloned()
            .expect("session ctrl")
    }
}

impl AgentDriver for TurnTestDriver {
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
        let features = DriverFeatures {
            output_schema: self.feature_output_schema,
            ..Default::default()
        };
        let native = self.legacy_native_output_schema;
        let id = self.id.to_owned();
        Box::pin(async move {
            Ok(DriverCapabilities {
                driver_id: id,
                cli_version: Some("1.0.0".to_owned()),
                available: true,
                unavailable_reason: None,
                models: Vec::new(),
                qualified_versions: Vec::new(),
                features,
                supports_effort: true,
                supports_interactive_approval: true,
                native_output_schema: native,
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
            self.start_specs.lock().unwrap().push(spec);
            let n = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
            let (tx, rx) = event_channel(64);
            let ctrl = Arc::new(Ctrl {
                tx,
                sent_inputs: Mutex::new(Vec::new()),
                on_answer_events: Mutex::new(Vec::new()),
            });
            self.ctrls.lock().unwrap().push(Arc::clone(&ctrl));
            let caps = SessionCapabilities {
                output_schema: self.session_output_schema,
                ..Default::default()
            };
            Ok(Box::new(TurnTestSession {
                provider_session_id: format!("prov-{n}"),
                session_caps: caps,
                rx: Mutex::new(Some(rx)),
                turn_seq: AtomicU64::new(0),
                ctrl,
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
            self.resume_specs.lock().unwrap().push(spec.clone());
            let (tx, rx) = event_channel(64);
            let ctrl = Arc::new(Ctrl {
                tx,
                sent_inputs: Mutex::new(Vec::new()),
                on_answer_events: Mutex::new(Vec::new()),
            });
            self.ctrls.lock().unwrap().push(Arc::clone(&ctrl));
            let caps = SessionCapabilities {
                output_schema: self.session_output_schema,
                ..Default::default()
            };
            Ok(Box::new(TurnTestSession {
                provider_session_id: spec.provider_session_id,
                session_caps: caps,
                rx: Mutex::new(Some(rx)),
                turn_seq: AtomicU64::new(0),
                ctrl,
            }) as Box<dyn DriverSession>)
        })
    }
}

fn deny_request(interaction_id: &str, turn_id: &str) -> InteractionRequest {
    InteractionRequest {
        interaction_id: interaction_id.to_owned(),
        turn_id: turn_id.to_owned(),
        kind: InteractionKind::CommandApproval {
            command: vec!["rm".to_owned(), "-rf".to_owned(), "tmp".to_owned()],
            cwd: None,
            reason: Some("blocked".to_owned()),
        },
        original_kind: "command_approval".to_owned(),
        title: "Deny command".to_owned(),
        decisions: vec![
            DecisionOption {
                decision_id: "allow_once".to_owned(),
                label: "Allow".to_owned(),
                kind: DecisionKind::AllowOnce,
            },
            DecisionOption {
                decision_id: "deny_once".to_owned(),
                label: "Deny".to_owned(),
                kind: DecisionKind::DenyOnce,
            },
        ],
        protected: false,
        response_schema: None,
        max_response_bytes: None,
    }
}

fn assert_turn_record_omits_bodies(val: &Value) {
    let obj = val.as_object().expect("turn record JSON object");
    for forbidden in [
        "input_text",
        "text",
        "inline_text",
        "assistant_text",
        "structured_output",
        "artifact",
        "artifacts",
        "input_artifact",
        "output_schema",
    ] {
        assert!(
            !obj.contains_key(forbidden),
            "TurnRecord must omit '{forbidden}', got {val}"
        );
    }
}

#[tokio::test]
async fn turn_records_denial_and_core_output_schema_precedence() {
    let home = TempDir::new("precedence-home");
    let ws = TempDir::new("precedence-ws");
    // Even if legacy `native_output_schema` is true, session capability `PromptValidated`
    // must govern `effective_settings.output_schema` and core validation.
    let prompt_drv = TurnTestDriver::new(
        "drv-prompt",
        true,
        OutputSchemaSupport::Unknown,
        OutputSchemaSupport::PromptValidated,
    );
    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![prompt_drv.clone()],
    )
    .await
    .expect("create engine");

    let schema = json!({
        "type": "object",
        "required": ["verdict"],
        "additionalProperties": false,
        "properties": {
            "verdict": { "type": "string", "enum": ["pass", "fail"] }
        }
    });

    let snap = engine
        .create_session(
            &CallerContext::ExternalHost,
            CreateSessionRequest {
                workspace: ws.path().to_path_buf(),
                driver: Some("drv-prompt".to_owned()),
                role: None,
                inline_instructions: None,
                parent_session_id: None,
                model: None,
                effort: None,
                access: Some(AccessMode::ReadOnly),
                approval_policy: Some(ApprovalPolicy::AutoDeny),
                output_schema: Some(schema),
                allow_delegation: false,
                policy: None,
                context_refs: Vec::new(),
                constraints: Default::default(),
                mailbox_tools: None,
                mcp_servers: Vec::new(),
                require_mcp_attach_verification: true,
            },
        )
        .await
        .expect("create session");

    // Snapshot effective settings reports non-native core enforcement accurately.
    assert_eq!(
        snap.effective_settings.output_schema,
        EffectiveSetting::dolgorae_enforced(OutputSchemaReport {
            configured: true,
            native_enforcement: false,
        })
    );
    let snap_val = serde_json::to_value(&snap).unwrap();
    assert_eq!(
        snap_val["effective_settings"]["output_schema"],
        json!({
            "value": { "configured": true, "native_enforcement": false },
            "evidence": "dolgorae_enforced"
        })
    );

    let ctrl = prompt_drv.last_ctrl();

    // Turn 1: Denied interaction + NO final assistant answer under core output_schema
    // -> completed_after_denial / DENIED_INTERACTION takes precedence over missing-output mismatch.
    let t1 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "SECRET_PROMPT_T1".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit t1");
    ctrl.emit(NormalizedEvent::InteractionRequested {
        request: deny_request("int-1", &t1.turn_id),
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionResolved {
        interaction_id: "int-1".to_owned(),
        turn_id: t1.turn_id.clone(),
        decision_id: Some("deny_once".to_owned()),
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t1.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;

    poll_until("t1 completed_after_denial", || async {
        engine
            .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t1.turn_id)
            .await
            .map(|r| r.status == TurnRecordStatus::CompletedAfterDenial)
            .unwrap_or(false)
    })
    .await;

    let r1 = engine
        .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t1.turn_id)
        .await
        .expect("get t1");
    assert_eq!(r1.status, TurnRecordStatus::CompletedAfterDenial);
    assert_eq!(r1.error_code.as_deref(), Some("DENIED_INTERACTION"));
    assert!(r1.error_message.is_some());
    assert!(r1.completed_at.is_some());
    assert_eq!(r1.denied_interactions_count, 1);
    assert!(r1.delivered_mailbox_message_ids.is_empty());
    let r1_json = serde_json::to_value(&r1).unwrap();
    assert_turn_record_omits_bodies(&r1_json);
    assert!(
        !serde_json::to_string(&r1_json)
            .unwrap()
            .contains("SECRET_PROMPT_T1")
    );

    // Turn 2: Denied interaction + non-matching final assistant answer under core output_schema
    // -> failed / OUTPUT_SCHEMA_MISMATCH (even though denied_interactions_count == 1).
    let t2 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "SECRET_PROMPT_T2".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit t2");
    ctrl.emit(NormalizedEvent::InteractionRequested {
        request: deny_request("int-2", &t2.turn_id),
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionResolved {
        interaction_id: "int-2".to_owned(),
        turn_id: t2.turn_id.clone(),
        decision_id: Some("deny_once".to_owned()),
    })
    .await;
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: t2.turn_id.clone(),
        item_id: Some("msg-2".to_owned()),
        text: r#"{"verdict":"maybe","secret_body":"SECRET_ASSISTANT_T2"}"#.to_owned(),
        structured_output: None,
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t2.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;

    poll_until("t2 failed schema mismatch", || async {
        engine
            .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t2.turn_id)
            .await
            .map(|r| r.status == TurnRecordStatus::Failed)
            .unwrap_or(false)
    })
    .await;

    let r2 = engine
        .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t2.turn_id)
        .await
        .expect("get t2");
    assert_eq!(r2.status, TurnRecordStatus::Failed);
    assert_eq!(r2.error_code.as_deref(), Some("OUTPUT_SCHEMA_MISMATCH"));
    assert_eq!(r2.denied_interactions_count, 1);
    let errs = r2
        .error_details
        .as_ref()
        .and_then(|d| d["validation_errors"].as_array())
        .expect("validation_errors array");
    assert!(!errs.is_empty());
    let r2_json = serde_json::to_value(&r2).unwrap();
    assert_turn_record_omits_bodies(&r2_json);
    assert!(
        !serde_json::to_string(&r2_json)
            .unwrap()
            .contains("SECRET_ASSISTANT_T2")
    );

    // Turn 3: Denied interaction + VALID final assistant answer -> completed (denied_count == 1).
    let t3 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "prompt 3".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit t3");
    ctrl.emit(NormalizedEvent::InteractionRequested {
        request: deny_request("int-3a", &t3.turn_id),
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionResolved {
        interaction_id: "int-3a".to_owned(),
        turn_id: t3.turn_id.clone(),
        decision_id: Some("deny_once".to_owned()),
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionRequested {
        request: deny_request("int-3b", &t3.turn_id),
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionResolved {
        interaction_id: "int-3b".to_owned(),
        turn_id: t3.turn_id.clone(),
        decision_id: Some("allow_once".to_owned()),
    })
    .await;
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: t3.turn_id.clone(),
        item_id: Some("msg-3".to_owned()),
        text: r#"{"verdict":"pass"}"#.to_owned(),
        structured_output: None,
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t3.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;

    poll_until("t3 completed", || async {
        engine
            .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t3.turn_id)
            .await
            .map(|r| r.status == TurnRecordStatus::Completed)
            .unwrap_or(false)
    })
    .await;
    let r3 = engine
        .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t3.turn_id)
        .await
        .expect("get t3");
    assert_eq!(r3.status, TurnRecordStatus::Completed);
    assert_eq!(r3.error_code, None);
    assert_eq!(r3.denied_interactions_count, 1);

    // Turn 4: Zero denied interactions + NO final assistant answer under core output_schema
    // -> failed / OUTPUT_SCHEMA_MISMATCH.
    let t4 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "prompt 4".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit t4");
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t4.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    poll_until("t4 failed missing answer", || async {
        engine
            .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t4.turn_id)
            .await
            .map(|r| r.status == TurnRecordStatus::Failed)
            .unwrap_or(false)
    })
    .await;
    let r4 = engine
        .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t4.turn_id)
        .await
        .expect("get t4");
    assert_eq!(r4.error_code.as_deref(), Some("OUTPUT_SCHEMA_MISMATCH"));
    assert_eq!(r4.denied_interactions_count, 0);

    // Turn 5: Explicit provider `interrupted` after a denial -> preserved verbatim (`interrupted`),
    // NEVER overwritten by denial-ended derivation or schema mismatch.
    let t5 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "prompt 5".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit t5");
    ctrl.emit(NormalizedEvent::InteractionRequested {
        request: deny_request("int-5", &t5.turn_id),
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionResolved {
        interaction_id: "int-5".to_owned(),
        turn_id: t5.turn_id.clone(),
        decision_id: Some("deny_once".to_owned()),
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t5.turn_id.clone(),
        status: TurnTerminalStatus::Interrupted,
        error: Some("user cancelled".to_owned()),
    })
    .await;
    poll_until("t5 interrupted", || async {
        engine
            .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t5.turn_id)
            .await
            .map(|r| r.status == TurnRecordStatus::Interrupted)
            .unwrap_or(false)
    })
    .await;
    let r5 = engine
        .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t5.turn_id)
        .await
        .expect("get t5");
    assert_eq!(r5.status, TurnRecordStatus::Interrupted);
    assert_eq!(r5.error_code, None);
    assert_eq!(r5.error_message.as_deref(), Some("user cancelled"));
    assert_eq!(r5.denied_interactions_count, 1);

    // Turn 6: Explicit provider `failed` after a denial -> preserved verbatim (`failed`).
    let t6 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "prompt 6".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit t6");
    ctrl.emit(NormalizedEvent::InteractionRequested {
        request: deny_request("int-6", &t6.turn_id),
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionResolved {
        interaction_id: "int-6".to_owned(),
        turn_id: t6.turn_id.clone(),
        decision_id: Some("deny_once".to_owned()),
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t6.turn_id.clone(),
        status: TurnTerminalStatus::Failed,
        error: Some("provider crash".to_owned()),
    })
    .await;
    poll_until("t6 failed verbatim", || async {
        engine
            .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t6.turn_id)
            .await
            .map(|r| r.status == TurnRecordStatus::Failed)
            .unwrap_or(false)
    })
    .await;
    let r6 = engine
        .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t6.turn_id)
        .await
        .expect("get t6");
    assert_eq!(r6.status, TurnRecordStatus::Failed);
    assert_eq!(r6.error_code, None);
    assert_eq!(r6.error_message.as_deref(), Some("provider crash"));
    assert_eq!(r6.denied_interactions_count, 1);

    // Verify list_turns returns all 6 turns in creation order, omitting bodies, and checks errors.
    let list = engine
        .list_turns(&CallerContext::ExternalHost, &snap.session_id)
        .await
        .expect("list turns");
    assert_eq!(list.session_id, snap.session_id);
    assert!(list.revision > 0);
    assert_eq!(list.head_cursor.value(), list.revision);
    let ids: Vec<&str> = list.turns.iter().map(|t| t.turn_id.as_str()).collect();
    assert_eq!(
        ids,
        vec![
            t1.turn_id.as_str(),
            t2.turn_id.as_str(),
            t3.turn_id.as_str(),
            t4.turn_id.as_str(),
            t5.turn_id.as_str(),
            t6.turn_id.as_str(),
        ]
    );
    let list_json = serde_json::to_value(&list).unwrap();
    for item in list_json["turns"].as_array().unwrap() {
        assert_turn_record_omits_bodies(item);
    }

    // Durable turn_completed events preserve legacy fields (turn_id, status, error)
    // and add record_status, error_code, error_details, record_error_message, denied_interactions_count.
    let page = engine
        .get_timeline(&CallerContext::ExternalHost, &snap.session_id, None, 200)
        .await
        .expect("timeline");
    let tc_t1 = page
        .items
        .iter()
        .find(|it| {
            it.kind == "turn_completed" && it.turn_id.as_deref() == Some(t1.turn_id.as_str())
        })
        .expect("t1 turn_completed event");
    let p1 = tc_t1.payload.as_ref().unwrap();
    assert_eq!(p1["turn_id"], t1.turn_id);
    assert_eq!(p1["status"], "completed");
    assert_eq!(p1["record_status"], "completed_after_denial");
    assert!(p1.get("error").is_some());
    assert!(p1["record_error_message"].is_string());
    assert_eq!(p1["error_code"], "DENIED_INTERACTION");
    assert_eq!(p1["denied_interactions_count"], 1);

    let tc_t2 = page
        .items
        .iter()
        .find(|it| {
            it.kind == "turn_completed" && it.turn_id.as_deref() == Some(t2.turn_id.as_str())
        })
        .expect("t2 turn_completed event");
    let p2 = tc_t2.payload.as_ref().unwrap();
    assert_eq!(p2["status"], "completed");
    assert_eq!(p2["record_status"], "failed");
    assert_eq!(p2["error_code"], "OUTPUT_SCHEMA_MISMATCH");
    assert!(p2["error_details"]["validation_errors"].is_array());
    assert_eq!(p2["denied_interactions_count"], 1);

    // Unknown turn_id -> 404 NOT_FOUND; empty turn_id -> 400 BAD_REQUEST.
    assert_eq!(
        engine
            .get_turn(
                &CallerContext::ExternalHost,
                &snap.session_id,
                "no-such-turn"
            )
            .await
            .expect_err("missing turn")
            .code,
        ErrorCode::NotFound
    );
    assert_eq!(
        engine
            .get_turn(&CallerContext::ExternalHost, &snap.session_id, "   ")
            .await
            .expect_err("empty turn_id")
            .code,
        ErrorCode::BadRequest
    );
}

const V3_FIXTURE_SQL: &str = "
PRAGMA user_version = 3;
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
    error_message TEXT,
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
INSERT INTO sessions VALUES (
    'sess-v3', 'sess-v3', NULL, 0,
    3, 1, 0,
    NULL, NULL, NULL,
    'drv-v3', 'prov-v3', NULL, NULL, '/tmp/v3-ws',
    'idle', 'read_only', 'auto_deny', NULL, NULL, NULL,
    1, 3, 1,
    1, NULL, '2026-12-01T00:00:00Z', '2026-12-01T00:00:05Z'
);
INSERT INTO turns VALUES (
    'turn-legacy-1', 'sess-v3', 1, 'completed',
    'legacy prompt hidden', NULL, NULL, NULL,
    '2026-12-01T00:00:01Z', '2026-12-01T00:00:02Z'
);
INSERT INTO turns VALUES (
    'pending-hidden', 'sess-v3', 1, 'reserved',
    'hidden reservation', NULL, NULL, NULL,
    '2026-12-01T00:00:03Z', NULL
);
INSERT INTO interactions (
    session_id, interaction_id, turn_id, session_generation,
    interaction_revision, session_revision, kind_json, original_kind,
    title, decisions_json, protected, status, decision_id, is_denied,
    created_at, resolved_at
) VALUES (
    'sess-v3', 'int-legacy-denied', 'turn-legacy-1', 1,
    1, 2, '{\"kind\":\"command_approval\",\"command\":[\"echo\"]}', 'cmd',
    'Cmd', '[{\"decision_id\":\"deny_once\",\"label\":\"Deny\",\"kind\":\"deny_once\"}]',
    0, 'resolved', 'deny_once', 1,
    '2026-12-01T00:00:01Z', '2026-12-01T00:00:02Z'
);
";

#[tokio::test]
async fn sqlite_v3_to_v4_migration_preserves_turns_and_is_idempotent() {
    let drv = TurnTestDriver::new(
        "drv-v3",
        false,
        OutputSchemaSupport::PromptValidated,
        OutputSchemaSupport::PromptValidated,
    );

    // 1. Clean v3 -> v4 upgrade.
    let home = TempDir::new("v3-migrate");
    let db_path = home.path().join("state.db");
    {
        let conn = rusqlite::Connection::open(&db_path).expect("open v3 db");
        conn.execute_batch(V3_FIXTURE_SQL).expect("seed v3 db");
    }

    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .expect("migrate v3 -> v4");

    let ver: i32 = rusqlite::Connection::open(&db_path)
        .unwrap()
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(ver, 8);

    let list = engine
        .list_turns(&CallerContext::ExternalHost, "sess-v3")
        .await
        .expect("list migrated turns");
    // Reserved placeholder row is never exposed.
    assert_eq!(list.turns.len(), 1);
    assert_eq!(list.turns[0].turn_id, "turn-legacy-1");
    assert_eq!(list.turns[0].status, TurnRecordStatus::Completed);
    assert_eq!(list.turns[0].denied_interactions_count, 1);
    assert!(list.turns[0].delivered_mailbox_message_ids.is_empty());
    assert_eq!(
        engine
            .get_turn(&CallerContext::ExternalHost, "sess-v3", "pending-hidden")
            .await
            .expect_err("reserved row must be 404")
            .code,
        ErrorCode::NotFound
    );

    // 2. Partial-column idempotency: simulate interrupted v3 -> v4 where error_code already exists.
    let partial_home = TempDir::new("v3-partial");
    let partial_db = partial_home.path().join("state.db");
    {
        let conn = rusqlite::Connection::open(&partial_db).expect("open partial v3 db");
        conn.execute_batch(V3_FIXTURE_SQL).expect("seed partial v3");
        conn.execute_batch("ALTER TABLE turns ADD COLUMN error_code TEXT;")
            .expect("pre-add error_code");
    }
    let partial_engine = CoreEngine::new(
        CoreConfig::new(partial_home.path().to_path_buf()),
        vec![drv],
    )
    .await
    .expect("idempotent v3 -> v4 migration");
    let partial_ver: i32 = rusqlite::Connection::open(&partial_db)
        .unwrap()
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(partial_ver, 8);
    let rec = partial_engine
        .get_turn(&CallerContext::ExternalHost, "sess-v3", "turn-legacy-1")
        .await
        .expect("get turn after partial migration");
    assert_eq!(rec.denied_interactions_count, 1);
}

#[tokio::test]
async fn turn_records_scope_auth_and_native_session_only_override() {
    let home = TempDir::new("scope-home");
    let ws = TempDir::new("scope-ws");
    let session_only_drv = TurnTestDriver::new(
        "drv-sess-only",
        true,
        OutputSchemaSupport::NativeSessionOnly,
        OutputSchemaSupport::NativeSessionOnly,
    );
    let prompt_drv = TurnTestDriver::new(
        "drv-prompt-resume",
        false,
        OutputSchemaSupport::PromptValidated,
        OutputSchemaSupport::PromptValidated,
    );
    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![session_only_drv.clone(), prompt_drv.clone()],
    )
    .await
    .expect("create engine");

    // 1. NativeSessionOnly without session schema + per-turn output_schema_override
    //    triggers core validation and records OUTPUT_SCHEMA_MISMATCH on invalid JSON.
    let parent = engine
        .create_session(
            &CallerContext::ExternalHost,
            CreateSessionRequest {
                workspace: ws.path().to_path_buf(),
                driver: Some("drv-sess-only".to_owned()),
                role: None,
                inline_instructions: None,
                parent_session_id: None,
                model: None,
                effort: None,
                access: Some(AccessMode::ReadOnly),
                approval_policy: Some(ApprovalPolicy::AutoDeny),
                output_schema: None,
                allow_delegation: true,
                policy: None,
                context_refs: Vec::new(),
                constraints: Default::default(),
                mailbox_tools: None,
                mcp_servers: Vec::new(),
                require_mcp_attach_verification: true,
            },
        )
        .await
        .expect("create parent");
    let parent_ctrl = session_only_drv.last_ctrl();

    let override_schema = json!({
        "type": "object",
        "required": ["ok"],
        "properties": { "ok": { "type": "boolean" } }
    });
    let pt = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &parent.session_id,
            SubmitTurnRequest {
                text: "check".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: Some(override_schema),
            },
        )
        .await
        .expect("submit override turn");
    parent_ctrl
        .emit(NormalizedEvent::AssistantMessage {
            turn_id: pt.turn_id.clone(),
            item_id: Some("m-bad-json".to_owned()),
            text: "not valid json".to_owned(),
            structured_output: None,
        })
        .await;
    parent_ctrl
        .emit(NormalizedEvent::TurnCompleted {
            turn_id: pt.turn_id.clone(),
            status: TurnTerminalStatus::Completed,
            error: None,
        })
        .await;
    poll_until("override turn failed", || async {
        engine
            .get_turn(
                &CallerContext::ExternalHost,
                &parent.session_id,
                &pt.turn_id,
            )
            .await
            .map(|r| r.status == TurnRecordStatus::Failed)
            .unwrap_or(false)
    })
    .await;
    let rec = engine
        .get_turn(
            &CallerContext::ExternalHost,
            &parent.session_id,
            &pt.turn_id,
        )
        .await
        .expect("get override turn");
    assert_eq!(rec.error_code.as_deref(), Some("OUTPUT_SCHEMA_MISMATCH"));

    // 2. ScopedActor authorization: parent can read self and direct child; child cannot read parent.
    let child = engine
        .create_session(
            &CallerContext::ExternalHost,
            CreateSessionRequest {
                workspace: ws.path().to_path_buf(),
                driver: Some("drv-prompt-resume".to_owned()),
                role: None,
                inline_instructions: None,
                parent_session_id: Some(parent.session_id.clone()),
                model: None,
                effort: None,
                access: Some(AccessMode::ReadOnly),
                approval_policy: Some(ApprovalPolicy::AutoDeny),
                output_schema: Some(json!({"type": "object"})),
                allow_delegation: false,
                policy: None,
                context_refs: Vec::new(),
                constraints: Default::default(),
                mailbox_tools: None,
                mcp_servers: Vec::new(),
                require_mcp_attach_verification: true,
            },
        )
        .await
        .expect("create child");

    let parent_tok = engine
        .mint_actor_token(&CallerContext::ExternalHost, &parent.session_id)
        .await
        .expect("parent token");
    let child_tok = engine
        .mint_actor_token(&CallerContext::ExternalHost, &child.session_id)
        .await
        .expect("child token");
    let parent_caller = CallerContext::ScopedActor(
        engine
            .authenticate_actor_token(&parent_tok)
            .await
            .expect("auth parent"),
    );
    let child_caller = CallerContext::ScopedActor(
        engine
            .authenticate_actor_token(&child_tok)
            .await
            .expect("auth child"),
    );

    assert_eq!(
        engine
            .list_turns(&parent_caller, &parent.session_id)
            .await
            .expect("parent reads self")
            .turns
            .len(),
        1
    );
    assert!(
        engine
            .list_turns(&parent_caller, &child.session_id)
            .await
            .is_ok(),
        "parent may read direct child turns"
    );
    assert_eq!(
        engine
            .list_turns(&child_caller, &parent.session_id)
            .await
            .expect_err("child cannot read parent turns")
            .code,
        ErrorCode::ForbiddenScope
    );
    assert_eq!(
        engine
            .get_turn(&child_caller, &parent.session_id, &pt.turn_id)
            .await
            .expect_err("child cannot get parent turn")
            .code,
        ErrorCode::ForbiddenScope
    );

    // 3. Resume preserves effective_settings.output_schema = dolgorae_enforced(configured: true, native: false).
    let resumed = engine
        .resume_session(
            &CallerContext::ExternalHost,
            &child.session_id,
            Default::default(),
        )
        .await
        .expect("resume child");
    assert_eq!(
        resumed.effective_settings.output_schema,
        EffectiveSetting::dolgorae_enforced(OutputSchemaReport {
            configured: true,
            native_enforcement: false,
        })
    );
}

#[tokio::test]
async fn task128_prompt_validated_forwarding_predenial_text_and_bounded_schema_checks() {
    let home = TempDir::new("rework-home");
    let ws = TempDir::new("rework-ws");
    let prompt_drv = TurnTestDriver::new(
        "drv-prompt-rework",
        false,
        OutputSchemaSupport::PromptValidated,
        OutputSchemaSupport::PromptValidated,
    );
    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![prompt_drv.clone()],
    )
    .await
    .expect("create engine");

    let session_schema = json!({
        "type": "object",
        "required": ["count", "tag", "items", "choice"],
        "additionalProperties": false,
        "properties": {
            "count": { "type": "integer", "minimum": 1, "maximum": 10, "multipleOf": 5 },
            "tag": { "type": "string", "minLength": 2, "maxLength": 6 },
            "items": { "type": "array", "minItems": 1, "maxItems": 3, "uniqueItems": true, "items": { "type": "string" } },
            "choice": { "oneOf": [ { "type": "string", "const": "alpha" }, { "type": "integer", "exclusiveMinimum": 0, "exclusiveMaximum": 3 } ] },
            "extra_rule": { "allOf": [ { "type": "string" }, { "not": { "const": "forbidden" } } ], "anyOf": [ { "minLength": 2 } ] }
        }
    });

    let snap = engine
        .create_session(
            &CallerContext::ExternalHost,
            CreateSessionRequest {
                workspace: ws.path().to_path_buf(),
                driver: Some("drv-prompt-rework".to_owned()),
                role: None,
                inline_instructions: None,
                parent_session_id: None,
                model: None,
                effort: None,
                access: Some(AccessMode::ReadOnly),
                approval_policy: Some(ApprovalPolicy::AutoDeny),
                output_schema: Some(session_schema.clone()),
                allow_delegation: false,
                policy: None,
                context_refs: Vec::new(),
                constraints: Default::default(),
                mailbox_tools: None,
                mcp_servers: Vec::new(),
                require_mcp_attach_verification: true,
            },
        )
        .await
        .expect("create session");
    let ctrl = prompt_drv.last_ctrl();

    // H1/N2: PromptValidated receives session output_schema via SessionSpec (not duplicated on TurnInput);
    // TurnStarted updates existing row.
    let starts = prompt_drv.start_specs.lock().unwrap().clone();
    assert_eq!(starts.len(), 1);
    assert_eq!(starts[0].output_schema, Some(session_schema));
    let t1 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "run turn 1".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit t1");
    let inputs = ctrl.take_inputs();
    assert_eq!(inputs.len(), 1);
    assert_eq!(inputs[0].output_schema_override, None);

    // M1 case A: TurnStarted -> pre-denial AssistantMessage -> InteractionRequested + InteractionResolved(deny) -> TurnCompleted.
    ctrl.emit(NormalizedEvent::TurnStarted {
        turn_id: t1.turn_id.clone(),
    })
    .await;
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: t1.turn_id.clone(),
        item_id: Some("msg-pre".to_owned()),
        text: "pre-denial answer".to_owned(),
        structured_output: None,
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionRequested {
        request: deny_request("int-pre-msg", &t1.turn_id),
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionResolved {
        interaction_id: "int-pre-msg".to_owned(),
        turn_id: t1.turn_id.clone(),
        decision_id: Some("deny_once".to_owned()),
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t1.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    poll_until("t1 completed_after_denial", || async {
        engine
            .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t1.turn_id)
            .await
            .map(|r| r.status == TurnRecordStatus::CompletedAfterDenial)
            .unwrap_or(false)
    })
    .await;

    // M1 case B: pre-denial TextDelta -> denial -> buffered AssistantMessage flushed after denial -> completed_after_denial.
    let t2 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "run turn 2".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit t2");
    let _ = ctrl.take_inputs();
    ctrl.emit(NormalizedEvent::TurnStarted {
        turn_id: t2.turn_id.clone(),
    })
    .await;
    ctrl.emit(NormalizedEvent::TextDelta {
        turn_id: t2.turn_id.clone(),
        item_id: Some("msg-buf".to_owned()),
        delta: "thinking before denial".to_owned(),
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionRequested {
        request: deny_request("int-buf", &t2.turn_id),
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionResolved {
        interaction_id: "int-buf".to_owned(),
        turn_id: t2.turn_id.clone(),
        decision_id: Some("deny_once".to_owned()),
    })
    .await;
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: t2.turn_id.clone(),
        item_id: Some("msg-buf".to_owned()),
        text: "thinking before denial".to_owned(),
        structured_output: None,
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t2.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    poll_until("t2 completed_after_denial", || async {
        engine
            .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t2.turn_id)
            .await
            .map(|r| r.status == TurnRecordStatus::CompletedAfterDenial)
            .unwrap_or(false)
    })
    .await;

    // M1 case C + M3: post-denial TextDelta + valid integer float (5.0) & extended keywords -> completed!
    let t3 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "run turn 3".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit t3");
    let _ = ctrl.take_inputs();
    ctrl.emit(NormalizedEvent::InteractionRequested {
        request: deny_request("int-post", &t3.turn_id),
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionResolved {
        interaction_id: "int-post".to_owned(),
        turn_id: t3.turn_id.clone(),
        decision_id: Some("deny_once".to_owned()),
    })
    .await;
    ctrl.emit(NormalizedEvent::TextDelta {
        turn_id: t3.turn_id.clone(),
        item_id: Some("msg-post".to_owned()),
        delta: "{\"count\":5.0".to_owned(),
    })
    .await;
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: t3.turn_id.clone(),
        item_id: Some("msg-post".to_owned()),
        text: String::new(),
        structured_output: Some(json!({
            "count": 5.0,
            "tag": "ok",
            "items": ["x", "y"],
            "choice": 2,
            "extra_rule": "allowed"
        })),
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t3.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    poll_until("t3 completed", || async {
        engine
            .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t3.turn_id)
            .await
            .map(|r| r.status == TurnRecordStatus::Completed && r.denied_interactions_count == 1)
            .unwrap_or(false)
    })
    .await;

    // M1 case D: TextDelta -> pre-denial AssistantMessage #1 -> denial -> non-streamed post-denial AssistantMessage #2
    // must NOT be poisoned by consumed pre-denial deltas (validates schema & completes or fails OUTPUT_SCHEMA_MISMATCH).
    let t3b = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "run turn 3b".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit t3b");
    let _ = ctrl.take_inputs();
    ctrl.emit(NormalizedEvent::TurnStarted {
        turn_id: t3b.turn_id.clone(),
    })
    .await;
    ctrl.emit(NormalizedEvent::TextDelta {
        turn_id: t3b.turn_id.clone(),
        item_id: Some("msg-pre-3b".to_owned()),
        delta: "checking tool".to_owned(),
    })
    .await;
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: t3b.turn_id.clone(),
        item_id: Some("msg-pre-3b".to_owned()),
        text: "checking tool".to_owned(),
        structured_output: None,
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionRequested {
        request: deny_request("int-post-nonstream", &t3b.turn_id),
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionResolved {
        interaction_id: "int-post-nonstream".to_owned(),
        turn_id: t3b.turn_id.clone(),
        decision_id: Some("deny_once".to_owned()),
    })
    .await;
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: t3b.turn_id.clone(),
        item_id: Some("msg-post-nonstream".to_owned()),
        text: String::new(),
        structured_output: Some(json!({
            "count": 10.0,
            "tag": "ok",
            "items": ["z"],
            "choice": 1
        })),
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t3b.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    poll_until("t3b completed", || async {
        engine
            .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t3b.turn_id)
            .await
            .map(|r| r.status == TurnRecordStatus::Completed && r.denied_interactions_count == 1)
            .unwrap_or(false)
    })
    .await;

    // L1: Secret additional property key is never echoed and validation_errors is capped at <= 16.
    let secret_key = "SECRET_EXTRA_PROPERTY_LEAK_TOKEN";
    let huge_bad = json!({
        "type": "object",
        "additionalProperties": false,
        "properties": {
            "arr": { "type": "array", "items": { "type": "integer", "minimum": 100 } }
        }
    });
    let t4 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "run turn 4".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: Some(huge_bad),
            },
        )
        .await
        .expect("submit t4");
    let _ = ctrl.take_inputs();
    let twenty_five_bad: Vec<i64> = (0..25).collect();
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: t4.turn_id.clone(),
        item_id: Some("msg-bad".to_owned()),
        text: String::new(),
        structured_output: Some(json!({
            "arr": twenty_five_bad,
            secret_key: "leaked",
        })),
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t4.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    poll_until("t4 failed", || async {
        engine
            .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t4.turn_id)
            .await
            .map(|r| r.status == TurnRecordStatus::Failed)
            .unwrap_or(false)
    })
    .await;
    let r4 = engine
        .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t4.turn_id)
        .await
        .expect("get t4");
    let serialized_r4 = serde_json::to_string(&r4).unwrap();
    assert!(
        !serialized_r4.contains(secret_key),
        "must not echo extra key: {serialized_r4}"
    );
    let errs = r4.error_details.as_ref().unwrap()["validation_errors"]
        .as_array()
        .unwrap();
    assert!(errs.len() <= 16);
    assert!(
        errs.iter()
            .all(|e| e.as_str().unwrap().chars().count() <= 200)
    );
    assert!(r4.error_message.as_ref().unwrap().chars().count() <= 1024);

    // M2: legacy/unconstrained turn_completed event keeps provider status & error unchanged.
    let plain_snap = engine
        .create_session(
            &CallerContext::ExternalHost,
            CreateSessionRequest {
                workspace: ws.path().to_path_buf(),
                driver: Some("drv-prompt-rework".to_owned()),
                role: None,
                inline_instructions: None,
                parent_session_id: None,
                model: None,
                effort: None,
                access: Some(AccessMode::ReadOnly),
                approval_policy: Some(ApprovalPolicy::AutoDeny),
                output_schema: None,
                allow_delegation: false,
                policy: None,
                context_refs: Vec::new(),
                constraints: Default::default(),
                mailbox_tools: None,
                mcp_servers: Vec::new(),
                require_mcp_attach_verification: true,
            },
        )
        .await
        .expect("create plain session");
    let plain_ctrl = prompt_drv.last_ctrl();
    let pt = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &plain_snap.session_id,
            SubmitTurnRequest {
                text: "plain turn".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit plain");
    plain_ctrl
        .emit(NormalizedEvent::TurnCompleted {
            turn_id: pt.turn_id.clone(),
            status: TurnTerminalStatus::Completed,
            error: Some("provider note".to_owned()),
        })
        .await;
    poll_until("plain completed", || async {
        engine
            .get_turn(
                &CallerContext::ExternalHost,
                &plain_snap.session_id,
                &pt.turn_id,
            )
            .await
            .map(|r| r.status == TurnRecordStatus::Completed)
            .unwrap_or(false)
    })
    .await;
    let tl = engine
        .get_timeline(
            &CallerContext::ExternalHost,
            &plain_snap.session_id,
            None,
            50,
        )
        .await
        .expect("timeline");
    let tc = tl
        .items
        .iter()
        .find(|i| i.kind == "turn_completed" && i.turn_id.as_deref() == Some(pt.turn_id.as_str()))
        .expect("plain turn_completed");
    assert_eq!(tc.payload.as_ref().unwrap()["status"], "completed");
    assert_eq!(tc.payload.as_ref().unwrap()["error"], "provider note");
}

#[tokio::test]
async fn sqlite_v1_and_v2_to_v4_migration_and_reopen_v4_succeed() {
    let drv = TurnTestDriver::new(
        "drv-mig",
        false,
        OutputSchemaSupport::PromptValidated,
        OutputSchemaSupport::PromptValidated,
    );

    // 1. Seed a v1 schema (no turns table yet, missing v2/v3/v4 tables) and open CoreEngine.
    let home_v1 = TempDir::new("v1-mig");
    let db_v1 = home_v1.path().join("state.db");
    {
        let conn = rusqlite::Connection::open(&db_v1).expect("open v1 db");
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
                 answer_json TEXT,
                 created_at TEXT NOT NULL,
                 resolved_at TEXT,
                 PRIMARY KEY (session_id, interaction_id)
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
                 'sess-v1', 'sess-v1', NULL, 0, 2, 1, 0,
                 NULL, NULL, NULL, 'drv-mig', 'prov-v1', NULL, NULL, '/tmp/v1-ws',
                 'idle', 'read_only', 'auto_deny', NULL,
                 1, 0, 0, 1, NULL, '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z'
             );",
        )
        .expect("seed v1");
    }

    let eng1 = CoreEngine::new(
        CoreConfig::new(home_v1.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .expect("migrate v1 -> v4");
    let v1_upgraded: i32 = rusqlite::Connection::open(&db_v1)
        .unwrap()
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(v1_upgraded, 8);
    assert!(
        eng1.list_turns(&CallerContext::ExternalHost, "sess-v1")
            .await
            .expect("list turns after v1->v4")
            .turns
            .is_empty()
    );
    drop(eng1);

    // Reopen already-migrated v4 database cleanly and verify denied index exists.
    let eng1_reopen = CoreEngine::new(
        CoreConfig::new(home_v1.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .expect("reopen v4");
    assert!(
        eng1_reopen
            .list_turns(&CallerContext::ExternalHost, "sess-v1")
            .await
            .expect("list turns on reopen")
            .turns
            .is_empty()
    );
    let has_idx: i64 = rusqlite::Connection::open(&db_v1)
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name='idx_interactions_session_turn_denied'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(has_idx, 1);

    // 2. Seed a v2 schema (with v2 session_context_refs & constraints_json, no v3 tables yet).
    let home_v2 = TempDir::new("v2-mig");
    let db_v2 = home_v2.path().join("state.db");
    {
        let conn = rusqlite::Connection::open(&db_v2).expect("open v2 db");
        conn.execute_batch(
            "PRAGMA user_version = 2;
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
             CREATE TABLE mailbox_messages (
                 message_id TEXT PRIMARY KEY,
                 session_id TEXT NOT NULL,
                 cursor INTEGER NOT NULL,
                 from_session_id TEXT,
                 subject TEXT,
                 inline_body TEXT,
                 artifact_json TEXT,
                 artifact_ids_json TEXT NOT NULL,
                 created_at TEXT NOT NULL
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
                 PRIMARY KEY (artifact_id, root_session_id)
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
             INSERT INTO sessions VALUES (
                 'sess-v2', 'sess-v2', NULL, 0, 2, 1, 0,
                 NULL, NULL, NULL, 'drv-mig', 'prov-v2', NULL, NULL, '/tmp/v2-ws',
                 'idle', 'read_only', 'auto_deny', NULL, NULL, NULL,
                 1, 0, 0, 1, NULL, '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z'
             );",
        )
        .expect("seed v2");
    }

    let eng2 = CoreEngine::new(CoreConfig::new(home_v2.path().to_path_buf()), vec![drv])
        .await
        .expect("migrate v2 -> v4");
    let v2_upgraded: i32 = rusqlite::Connection::open(&db_v2)
        .unwrap()
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(v2_upgraded, 8);
    assert!(
        eng2.list_turns(&CallerContext::ExternalHost, "sess-v2")
            .await
            .expect("list turns after v2->v4")
            .turns
            .is_empty()
    );
}

#[tokio::test]
async fn task128_structured_output_after_deltas_schema_forwarding_and_answer_epoch_edges() {
    let home = TempDir::new("edges-home");
    let ws = TempDir::new("edges-ws");
    let drv_unknown = TurnTestDriver::new(
        "drv-unknown",
        false,
        OutputSchemaSupport::Unknown,
        OutputSchemaSupport::Unknown,
    );
    let drv_native_turn = TurnTestDriver::new(
        "drv-native-turn",
        true,
        OutputSchemaSupport::NativePerTurn,
        OutputSchemaSupport::NativePerTurn,
    );
    let drv_native_sess = TurnTestDriver::new(
        "drv-native-sess",
        true,
        OutputSchemaSupport::NativeSessionOnly,
        OutputSchemaSupport::NativeSessionOnly,
    );
    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![
            drv_unknown.clone(),
            drv_native_turn.clone(),
            drv_native_sess.clone(),
        ],
    )
    .await
    .expect("create engine");

    let schema = json!({
        "type": "object",
        "required": ["ok"],
        "additionalProperties": false,
        "properties": { "ok": { "type": "boolean" } }
    });

    // N2/G1: Unknown, PromptValidated, NativePerTurn, and NativeSessionOnly all receive
    // SessionSpec.output_schema at session start & resume without duplicating rec.output_schema
    // onto every turn's TurnInput.output_schema_override.
    for (driver_id, drv) in [
        ("drv-unknown", &drv_unknown),
        ("drv-native-turn", &drv_native_turn),
        ("drv-native-sess", &drv_native_sess),
    ] {
        let s = engine
            .create_session(
                &CallerContext::ExternalHost,
                CreateSessionRequest {
                    workspace: ws.path().to_path_buf(),
                    driver: Some(driver_id.to_owned()),
                    role: None,
                    inline_instructions: None,
                    parent_session_id: None,
                    model: None,
                    effort: None,
                    access: Some(AccessMode::ReadOnly),
                    approval_policy: Some(ApprovalPolicy::Interactive),
                    output_schema: Some(schema.clone()),
                    allow_delegation: false,
                    policy: None,
                    context_refs: Vec::new(),
                    constraints: Default::default(),
                    mailbox_tools: None,
                    mcp_servers: Vec::new(),
                    require_mcp_attach_verification: true,
                },
            )
            .await
            .expect("create session");
        assert_eq!(
            drv.start_specs
                .lock()
                .unwrap()
                .last()
                .unwrap()
                .output_schema,
            Some(schema.clone())
        );
        let acc = engine
            .submit_turn(
                &CallerContext::ExternalHost,
                &s.session_id,
                SubmitTurnRequest {
                    text: "check forwarding".to_owned(),
                    effort: None,
                    attachments: Vec::new(),
                    output_schema_override: None,
                },
            )
            .await
            .expect("submit");
        let ctrl_s = drv.last_ctrl();
        let inputs = ctrl_s.take_inputs();
        assert_eq!(inputs.len(), 1);
        assert_eq!(inputs[0].output_schema_override, None);
        ctrl_s
            .emit(NormalizedEvent::TurnCompleted {
                turn_id: acc.turn_id.clone(),
                status: TurnTerminalStatus::Completed,
                error: None,
            })
            .await;
        poll_until("idle before resume", || async {
            engine
                .get_session(&CallerContext::ExternalHost, &s.session_id)
                .await
                .map(|cur| cur.active_turn_id.is_none())
                .unwrap_or(false)
        })
        .await;
        let _ = engine
            .resume_session(
                &CallerContext::ExternalHost,
                &s.session_id,
                Default::default(),
            )
            .await
            .expect("resume session");
        assert_eq!(
            drv.resume_specs
                .lock()
                .unwrap()
                .last()
                .unwrap()
                .output_schema,
            Some(schema.clone())
        );
        let _ = engine
            .close_session(&CallerContext::ExternalHost, &s.session_id)
            .await;
    }

    // F1 + G4: Session with core schema validation (`drv-unknown`).
    let snap = engine
        .create_session(
            &CallerContext::ExternalHost,
            CreateSessionRequest {
                workspace: ws.path().to_path_buf(),
                driver: Some("drv-unknown".to_owned()),
                role: None,
                inline_instructions: None,
                parent_session_id: None,
                model: None,
                effort: None,
                access: Some(AccessMode::ReadOnly),
                approval_policy: Some(ApprovalPolicy::Interactive),
                output_schema: Some(schema.clone()),
                allow_delegation: false,
                policy: None,
                context_refs: Vec::new(),
                constraints: Default::default(),
                mailbox_tools: None,
                mcp_servers: Vec::new(),
                require_mcp_attach_verification: true,
            },
        )
        .await
        .expect("create f1 session");
    let ctrl = drv_unknown.last_ctrl();

    // F1-A: pre-denial TextDelta -> interactive answer_interaction denial (G4) ->
    // post-denial AssistantMessage { text: "", structured_output: Some(valid) } -> Completed!
    let t1 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "f1 valid structured".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit t1");
    ctrl.emit(NormalizedEvent::TurnStarted {
        turn_id: t1.turn_id.clone(),
    })
    .await;
    ctrl.emit(NormalizedEvent::TextDelta {
        turn_id: t1.turn_id.clone(),
        item_id: Some("msg-1".to_owned()),
        delta: "Let me inspect...".to_owned(),
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionRequested {
        request: deny_request("int-ans-deny", &t1.turn_id),
    })
    .await;
    poll_until("int-ans-deny recorded", || async {
        engine
            .list_interactions(&CallerContext::ExternalHost, &snap.session_id, None)
            .await
            .map(|l| !l.interactions.is_empty())
            .unwrap_or(false)
    })
    .await;
    let cur = engine
        .get_session(&CallerContext::ExternalHost, &snap.session_id)
        .await
        .unwrap();
    engine
        .answer_interaction(
            &CallerContext::ExternalHost,
            &snap.session_id,
            "int-ans-deny",
            AnswerInteractionRequest {
                turn_id: t1.turn_id.clone(),
                session_generation: cur.session_generation,
                expected_interaction_revision: cur.interaction_revision,
                expected_session_revision: Some(cur.revision),
                decision_id: "deny_once".to_owned(),
                answers: Default::default(),
                payload: None,
            },
        )
        .await
        .expect("answer deny_once");
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: t1.turn_id.clone(),
        item_id: Some("msg-struct-1".to_owned()),
        text: String::new(),
        structured_output: Some(json!({ "ok": true })),
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t1.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    poll_until("f1-a completed", || async {
        engine
            .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t1.turn_id)
            .await
            .map(|r| r.status == TurnRecordStatus::Completed && r.denied_interactions_count == 1)
            .unwrap_or(false)
    })
    .await;

    // F1-B: pre-denial TextDelta -> ToolActivity denied (G4) + InteractionResolved(deny) ->
    // post-denial AssistantMessage { text: "", structured_output: Some(invalid) } -> Failed / OUTPUT_SCHEMA_MISMATCH!
    let t2 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "f1 invalid structured".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit t2");
    ctrl.emit(NormalizedEvent::TurnStarted {
        turn_id: t2.turn_id.clone(),
    })
    .await;
    ctrl.emit(NormalizedEvent::TextDelta {
        turn_id: t2.turn_id.clone(),
        item_id: Some("msg-2".to_owned()),
        delta: "Checking command".to_owned(),
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionRequested {
        request: deny_request("int-tool-deny", &t2.turn_id),
    })
    .await;
    ctrl.emit(
        NormalizedEvent::tool_activity(
            t2.turn_id.clone(),
            "tool-denied-2".to_owned(),
            "bash",
            ToolActivityStatus::Failed,
            Some("denied".to_owned()),
            Some("rm -rf /tmp".to_owned()),
            None,
            Vec::new(),
        )
        .with_tool_details(ToolActivityDetails {
            outcome: Some(ToolActivityOutcome::Denied),
            denied: Some(DeniedToolRequest {
                kind: "command_approval".to_owned(),
                requested: Some("rm -rf /tmp".to_owned()),
                reason: Some("blocked".to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        }),
    )
    .await;
    ctrl.emit(NormalizedEvent::InteractionResolved {
        interaction_id: "int-tool-deny".to_owned(),
        turn_id: t2.turn_id.clone(),
        decision_id: Some("deny_once".to_owned()),
    })
    .await;
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: t2.turn_id.clone(),
        item_id: Some("msg-struct-2".to_owned()),
        text: String::new(),
        structured_output: Some(json!({ "ok": "wrong-type" })),
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t2.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    poll_until("f1-b mismatch", || async {
        engine
            .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t2.turn_id)
            .await
            .map(|r| {
                r.status == TurnRecordStatus::Failed
                    && r.error_code.as_deref() == Some("OUTPUT_SCHEMA_MISMATCH")
                    && r.denied_interactions_count == 1
            })
            .unwrap_or(false)
    })
    .await;

    // F1-C: pre-denial TextDelta -> denial -> fresh non-streamed text AssistantMessage (text != delta_buf) -> Completed!
    let t3 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "f1 fresh non-streamed text".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit t3");
    ctrl.emit(NormalizedEvent::TurnStarted {
        turn_id: t3.turn_id.clone(),
    })
    .await;
    ctrl.emit(NormalizedEvent::TextDelta {
        turn_id: t3.turn_id.clone(),
        item_id: Some("msg-3".to_owned()),
        delta: "pre-denial thinking".to_owned(),
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionRequested {
        request: deny_request("int-fresh-3", &t3.turn_id),
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionResolved {
        interaction_id: "int-fresh-3".to_owned(),
        turn_id: t3.turn_id.clone(),
        decision_id: Some("deny_once".to_owned()),
    })
    .await;
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: t3.turn_id.clone(),
        item_id: Some("msg-3-final".to_owned()),
        text: "{\"ok\":true}".to_owned(),
        structured_output: None,
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t3.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    poll_until("f1-c completed", || async {
        engine
            .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t3.turn_id)
            .await
            .map(|r| r.status == TurnRecordStatus::Completed && r.denied_interactions_count == 1)
            .unwrap_or(false)
    })
    .await;

    // G4 invalid-answer variant: pre-denial TextDelta -> denial -> flushed buffer -> STILL fails if NOT buffered,
    // AND post-denial invalid text after M1 -> OUTPUT_SCHEMA_MISMATCH!
    let t4 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "g4 invalid after denial".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit t4");
    ctrl.emit(NormalizedEvent::TurnStarted {
        turn_id: t4.turn_id.clone(),
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionRequested {
        request: deny_request("int-g4", &t4.turn_id),
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionResolved {
        interaction_id: "int-g4".to_owned(),
        turn_id: t4.turn_id.clone(),
        decision_id: Some("deny_once".to_owned()),
    })
    .await;
    ctrl.emit(NormalizedEvent::TextDelta {
        turn_id: t4.turn_id.clone(),
        item_id: Some("msg-4".to_owned()),
        delta: "not json at all".to_owned(),
    })
    .await;
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: t4.turn_id.clone(),
        item_id: Some("msg-4".to_owned()),
        text: "not json at all".to_owned(),
        structured_output: None,
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t4.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    poll_until("g4 mismatch", || async {
        engine
            .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t4.turn_id)
            .await
            .map(|r| {
                r.status == TurnRecordStatus::Failed
                    && r.error_code.as_deref() == Some("OUTPUT_SCHEMA_MISMATCH")
                    && r.denied_interactions_count == 1
            })
            .unwrap_or(false)
    })
    .await;

    // N1: Fast driver emits post-denial TextDelta + AssistantMessage + TurnCompleted DURING answer_interaction
    // before commit_interaction_answer returns; TurnCompleted must still wait & preserve Completed + denied_count=1.
    let t_race = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "n1 fast driver race".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit t_race");
    ctrl.emit(NormalizedEvent::TurnStarted {
        turn_id: t_race.turn_id.clone(),
    })
    .await;
    ctrl.emit(NormalizedEvent::TextDelta {
        turn_id: t_race.turn_id.clone(),
        item_id: Some("msg-race".to_owned()),
        delta: "before race denial".to_owned(),
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionRequested {
        request: deny_request("int-race", &t_race.turn_id),
    })
    .await;
    poll_until("int-race recorded", || async {
        engine
            .list_interactions(
                &CallerContext::ExternalHost,
                &snap.session_id,
                Some(dolgorae_core::InteractionStatus::Pending),
            )
            .await
            .map(|l| {
                l.interactions
                    .iter()
                    .any(|i| i.interaction_id == "int-race")
            })
            .unwrap_or(false)
    })
    .await;
    ctrl.queue_on_answer(vec![
        NormalizedEvent::TextDelta {
            turn_id: t_race.turn_id.clone(),
            item_id: Some("msg-race-post".to_owned()),
            delta: "{\"ok\":true}".to_owned(),
        },
        NormalizedEvent::AssistantMessage {
            turn_id: t_race.turn_id.clone(),
            item_id: Some("msg-race-post".to_owned()),
            text: "{\"ok\":true}".to_owned(),
            structured_output: None,
        },
        NormalizedEvent::TurnCompleted {
            turn_id: t_race.turn_id.clone(),
            status: TurnTerminalStatus::Completed,
            error: None,
        },
    ]);
    let cur_race = engine
        .get_session(&CallerContext::ExternalHost, &snap.session_id)
        .await
        .unwrap();
    engine
        .answer_interaction(
            &CallerContext::ExternalHost,
            &snap.session_id,
            "int-race",
            AnswerInteractionRequest {
                turn_id: t_race.turn_id.clone(),
                session_generation: cur_race.session_generation,
                expected_interaction_revision: cur_race.interaction_revision,
                expected_session_revision: Some(cur_race.revision),
                decision_id: "deny_once".to_owned(),
                answers: Default::default(),
                payload: None,
            },
        )
        .await
        .expect("answer int-race");
    poll_until("n1 fast race completed", || async {
        engine
            .get_turn(
                &CallerContext::ExternalHost,
                &snap.session_id,
                &t_race.turn_id,
            )
            .await
            .map(|r| r.status == TurnRecordStatus::Completed && r.denied_interactions_count == 1)
            .unwrap_or(false)
    })
    .await;

    // L1/L2: >MAX_INLINE_BYTES truncated delta_buf uses exact SHA-256 comparison so identical
    // spilled pre-denial flush yields completed_after_denial, whereas different spilled answer validates.
    let big_pre = "x".repeat(dolgorae_core::MAX_INLINE_BYTES + 128);
    let t_big_flush = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "l1 big flush".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit big flush");
    ctrl.emit(NormalizedEvent::TurnStarted {
        turn_id: t_big_flush.turn_id.clone(),
    })
    .await;
    ctrl.emit(NormalizedEvent::TextDelta {
        turn_id: t_big_flush.turn_id.clone(),
        item_id: Some("msg-big-1".to_owned()),
        delta: big_pre.clone(),
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionRequested {
        request: deny_request("int-big-1", &t_big_flush.turn_id),
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionResolved {
        interaction_id: "int-big-1".to_owned(),
        turn_id: t_big_flush.turn_id.clone(),
        decision_id: Some("deny_once".to_owned()),
    })
    .await;
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: t_big_flush.turn_id.clone(),
        item_id: Some("msg-big-1".to_owned()),
        text: big_pre.clone(),
        structured_output: None,
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t_big_flush.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    poll_until("big flush completed_after_denial", || async {
        engine
            .get_turn(
                &CallerContext::ExternalHost,
                &snap.session_id,
                &t_big_flush.turn_id,
            )
            .await
            .map(|r| r.status == TurnRecordStatus::CompletedAfterDenial)
            .unwrap_or(false)
    })
    .await;

    let t_big_diff = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "l1 big different".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit big diff");
    ctrl.emit(NormalizedEvent::TurnStarted {
        turn_id: t_big_diff.turn_id.clone(),
    })
    .await;
    ctrl.emit(NormalizedEvent::TextDelta {
        turn_id: t_big_diff.turn_id.clone(),
        item_id: Some("msg-big-2".to_owned()),
        delta: big_pre,
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionRequested {
        request: deny_request("int-big-2", &t_big_diff.turn_id),
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionResolved {
        interaction_id: "int-big-2".to_owned(),
        turn_id: t_big_diff.turn_id.clone(),
        decision_id: Some("deny_once".to_owned()),
    })
    .await;
    let different_spilled = format!(
        "{{\"ok\":true}}{}",
        " ".repeat(dolgorae_core::MAX_INLINE_BYTES)
    );
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: t_big_diff.turn_id.clone(),
        item_id: Some("msg-big-2".to_owned()),
        text: different_spilled,
        structured_output: None,
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t_big_diff.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    poll_until("big different completed", || async {
        engine
            .get_turn(
                &CallerContext::ExternalHost,
                &snap.session_id,
                &t_big_diff.turn_id,
            )
            .await
            .map(|r| r.status == TurnRecordStatus::Completed && r.denied_interactions_count == 1)
            .unwrap_or(false)
    })
    .await;

    // L3: Unknown session_id -> 404 NOT_FOUND for both list_turns and get_turn.
    assert_eq!(
        engine
            .list_turns(&CallerContext::ExternalHost, "no-such-session")
            .await
            .expect_err("unknown session list_turns")
            .code,
        ErrorCode::NotFound
    );
    assert_eq!(
        engine
            .get_turn(&CallerContext::ExternalHost, "no-such-session", "turn-1")
            .await
            .expect_err("unknown session get_turn")
            .code,
        ErrorCode::NotFound
    );
}

#[tokio::test]
async fn task156_core_get_turn_result_comprehensive() {
    let home = TempDir::new("t156-core-home");
    let ws = TempDir::new("t156-core-ws");
    let drv = TurnTestDriver::new(
        "prompt-val-t156",
        false,
        OutputSchemaSupport::PromptValidated,
        OutputSchemaSupport::PromptValidated,
    );
    let mut cfg = CoreConfig::new(home.path().to_path_buf());
    cfg.mcp_bin_path = Some(PathBuf::from("/bin/echo"));
    cfg.socket_path = Some(home.path().join("dolgorae.sock"));
    let engine = CoreEngine::new(cfg, vec![drv.clone()])
        .await
        .expect("engine");

    let schema = json!({
        "type": "object",
        "required": ["ok"],
        "properties": { "ok": { "type": "boolean" } }
    });

    // Session 1: with context_refs (for D11 check) and output_schema (PromptValidated).
    let snap = engine
        .create_session(
            &CallerContext::ExternalHost,
            CreateSessionRequest {
                workspace: ws.path().to_path_buf(),
                driver: Some("prompt-val-t156".to_owned()),
                role: None,
                inline_instructions: None,
                parent_session_id: None,
                model: None,
                effort: None,
                access: Some(AccessMode::ReadOnly),
                approval_policy: Some(ApprovalPolicy::Interactive),
                output_schema: Some(schema.clone()),
                allow_delegation: false,
                mailbox_tools: None,
                policy: None,
                context_refs: vec!["aq:doksuri:task:TASK-156".to_owned()],
                constraints: Default::default(),
                mcp_servers: Vec::new(),
                require_mcp_attach_verification: true,
            },
        )
        .await
        .expect("create session");
    let ctrl = drv.last_ctrl();

    // Turn 1: inline + normal structured_output (structured_output_omitted == false),
    // while get_turn and list_turns remain strictly status-only, and D11 omits context_refs.
    let t1 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "inline json".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit t1");
    ctrl.emit(NormalizedEvent::TurnStarted {
        turn_id: t1.turn_id.clone(),
    })
    .await;
    // Mid-turn preamble while running: get_turn_result MUST gate assistant_message to None!
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: t1.turn_id.clone(),
        item_id: Some("preamble-1".to_owned()),
        text: "thinking before finishing".to_owned(),
        structured_output: None,
    })
    .await;
    poll_until("t1 preamble persisted while running", || async {
        engine
            .get_timeline(&CallerContext::ExternalHost, &snap.session_id, None, 50)
            .await
            .map(|p| {
                p.items.iter().any(|it| {
                    it.kind == "assistant_message" && it.turn_id.as_deref() == Some(&t1.turn_id)
                })
            })
            .unwrap_or(false)
    })
    .await;
    let running_res = engine
        .get_turn_result(&CallerContext::ExternalHost, &snap.session_id, &t1.turn_id)
        .await
        .expect("running result");
    assert_eq!(running_res.turn.status, TurnRecordStatus::Running);
    assert!(running_res.assistant_message.is_none());
    assert!(!running_res.assistant_output_pruned);

    // Final valid JSON answer completes t1.
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: t1.turn_id.clone(),
        item_id: Some("final-1".to_owned()),
        text: r#"{"ok":true,"note":"done"}"#.to_owned(),
        structured_output: None,
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t1.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    poll_until("t1 completed", || async {
        engine
            .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t1.turn_id)
            .await
            .map(|r| r.status == TurnRecordStatus::Completed)
            .unwrap_or(false)
    })
    .await;

    let res1 = engine
        .get_turn_result(&CallerContext::ExternalHost, &snap.session_id, &t1.turn_id)
        .await
        .expect("res1");
    assert_eq!(res1.session_id, snap.session_id);
    assert_eq!(res1.turn.status, TurnRecordStatus::Completed);
    assert!(!res1.assistant_output_pruned);
    let msg1 = res1.assistant_message.as_ref().expect("msg1");
    assert_eq!(msg1.item_id.as_deref(), Some("final-1"));
    assert_eq!(
        msg1.inline_text.as_deref(),
        Some(r#"{"ok":true,"note":"done"}"#)
    );
    assert!(msg1.artifact.is_none());
    assert_eq!(
        msg1.structured_output,
        Some(json!({"ok": true, "note": "done"}))
    );
    assert!(!msg1.structured_output_omitted);
    assert!(msg1.schema_validation.as_ref().is_some_and(|v| v.validated));

    // D11: TurnResult carries no context_refs; status-only get_turn carries no assistant body.
    let res1_val = serde_json::to_value(&res1).expect("serialize res1");
    assert!(res1_val.get("context_refs").is_none());
    let turn1_only = engine
        .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t1.turn_id)
        .await
        .expect("get_turn");
    let turn1_val = serde_json::to_value(&turn1_only).expect("serialize turn1");
    assert!(turn1_val.get("assistant_message").is_none());
    assert!(turn1_val.get("inline_text").is_none());

    // Turn 2: spilled artifact > 256 KiB with structured_output -> artifact=Some, structured_output=None, structured_output_omitted=true.
    let t2 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "spilled json".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit t2");
    let big_pad = "a".repeat(dolgorae_core::MAX_INLINE_BYTES + 1024);
    let big_json = format!(r#"{{"ok":true,"pad":"{big_pad}"}}"#);
    ctrl.emit(NormalizedEvent::TurnStarted {
        turn_id: t2.turn_id.clone(),
    })
    .await;
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: t2.turn_id.clone(),
        item_id: Some("big-2".to_owned()),
        text: big_json,
        structured_output: None,
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t2.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    poll_until("t2 completed", || async {
        engine
            .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t2.turn_id)
            .await
            .map(|r| r.status == TurnRecordStatus::Completed)
            .unwrap_or(false)
    })
    .await;
    let res2 = engine
        .get_turn_result(&CallerContext::ExternalHost, &snap.session_id, &t2.turn_id)
        .await
        .expect("res2");
    let msg2 = res2.assistant_message.as_ref().expect("msg2");
    assert!(msg2.inline_text.is_none());
    assert!(msg2.artifact.is_some());
    assert!(msg2.structured_output.is_none());
    assert!(msg2.structured_output_omitted);
    assert!(!res2.assistant_output_pruned);

    // Turn 3: short inline text paired with > 256 KiB provider-supplied structured_output ->
    // inline_text=Some, artifact=None, structured_output=None, structured_output_omitted=true.
    let t3 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "short text oversized structured".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit t3");
    ctrl.emit(NormalizedEvent::TurnStarted {
        turn_id: t3.turn_id.clone(),
    })
    .await;
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: t3.turn_id.clone(),
        item_id: Some("oversized-so-3".to_owned()),
        text: "short summary".to_owned(),
        structured_output: Some(json!({ "ok": true, "blob": big_pad })),
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t3.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    poll_until("t3 completed", || async {
        engine
            .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t3.turn_id)
            .await
            .map(|r| r.status == TurnRecordStatus::Completed)
            .unwrap_or(false)
    })
    .await;
    let res3 = engine
        .get_turn_result(&CallerContext::ExternalHost, &snap.session_id, &t3.turn_id)
        .await
        .expect("res3");
    let msg3 = res3.assistant_message.as_ref().expect("msg3");
    assert_eq!(msg3.inline_text.as_deref(), Some("short summary"));
    assert!(msg3.artifact.is_none());
    assert!(msg3.structured_output.is_none());
    assert!(msg3.structured_output_omitted);

    // Turn 4: OUTPUT_SCHEMA_MISMATCH WITH a recorded message -> returns message + schema_validation.validated == false.
    let t4 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "bad json".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit t4");
    ctrl.emit(NormalizedEvent::TurnStarted {
        turn_id: t4.turn_id.clone(),
    })
    .await;
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: t4.turn_id.clone(),
        item_id: Some("bad-4".to_owned()),
        text: r#"{"ok":"not-a-bool"}"#.to_owned(),
        structured_output: None,
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t4.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    poll_until("t4 schema mismatch", || async {
        engine
            .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t4.turn_id)
            .await
            .map(|r| r.status == TurnRecordStatus::Failed)
            .unwrap_or(false)
    })
    .await;
    let res4 = engine
        .get_turn_result(&CallerContext::ExternalHost, &snap.session_id, &t4.turn_id)
        .await
        .expect("res4");
    assert_eq!(res4.turn.status, TurnRecordStatus::Failed);
    assert_eq!(
        res4.turn.error_code.as_deref(),
        Some("OUTPUT_SCHEMA_MISMATCH")
    );
    assert!(!res4.assistant_output_pruned);
    let msg4 = res4.assistant_message.as_ref().expect("msg4");
    assert_eq!(msg4.inline_text.as_deref(), Some(r#"{"ok":"not-a-bool"}"#));
    assert_eq!(
        msg4.schema_validation.as_ref().map(|v| v.validated),
        Some(false)
    );

    // Turn 5: OUTPUT_SCHEMA_MISMATCH WITHOUT a recorded message -> assistant_message=None, errors in error_details.validation_errors.
    let t5 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "empty schema fail".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit t5");
    ctrl.emit(NormalizedEvent::TurnStarted {
        turn_id: t5.turn_id.clone(),
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t5.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    poll_until("t5 empty schema mismatch", || async {
        engine
            .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t5.turn_id)
            .await
            .map(|r| r.status == TurnRecordStatus::Failed)
            .unwrap_or(false)
    })
    .await;
    let res5 = engine
        .get_turn_result(&CallerContext::ExternalHost, &snap.session_id, &t5.turn_id)
        .await
        .expect("res5");
    assert_eq!(
        res5.turn.error_code.as_deref(),
        Some("OUTPUT_SCHEMA_MISMATCH")
    );
    assert!(res5.assistant_message.is_none());
    assert!(!res5.assistant_output_pruned);
    assert!(
        res5.turn
            .error_details
            .as_ref()
            .and_then(|d| d.get("validation_errors"))
            .and_then(Value::as_array)
            .is_some_and(|a| !a.is_empty())
    );

    // Turn 6: completed_after_denial with pre-denial message -> assistant_message=None, pruned=false.
    let t6 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "denied turn".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit t6");
    ctrl.emit(NormalizedEvent::TurnStarted {
        turn_id: t6.turn_id.clone(),
    })
    .await;
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: t6.turn_id.clone(),
        item_id: Some("pre-denial-6".to_owned()),
        text: r#"{"ok":true}"#.to_owned(),
        structured_output: None,
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionRequested {
        request: deny_request("int-t156-6", &t6.turn_id),
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionResolved {
        interaction_id: "int-t156-6".to_owned(),
        turn_id: t6.turn_id.clone(),
        decision_id: Some("deny_once".to_owned()),
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t6.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    poll_until("t6 completed_after_denial", || async {
        engine
            .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t6.turn_id)
            .await
            .map(|r| r.status == TurnRecordStatus::CompletedAfterDenial)
            .unwrap_or(false)
    })
    .await;
    let res6 = engine
        .get_turn_result(&CallerContext::ExternalHost, &snap.session_id, &t6.turn_id)
        .await
        .expect("res6");
    assert_eq!(res6.turn.status, TurnRecordStatus::CompletedAfterDenial);
    assert!(res6.assistant_message.is_none());
    assert!(!res6.assistant_output_pruned);

    // Turn 7 & Turn 8: non-OUTPUT_SCHEMA_MISMATCH failed & interrupted with emitted text -> assistant_message=None, pruned=false.
    for (idx, (term_status, expected_status)) in [
        (TurnTerminalStatus::Failed, TurnRecordStatus::Failed),
        (
            TurnTerminalStatus::Interrupted,
            TurnRecordStatus::Interrupted,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let t = engine
            .submit_turn(
                &CallerContext::ExternalHost,
                &snap.session_id,
                SubmitTurnRequest {
                    text: format!("terminal {idx}"),
                    effort: None,
                    attachments: Vec::new(),
                    output_schema_override: None,
                },
            )
            .await
            .expect("submit terminal");
        ctrl.emit(NormalizedEvent::TurnStarted {
            turn_id: t.turn_id.clone(),
        })
        .await;
        ctrl.emit(NormalizedEvent::AssistantMessage {
            turn_id: t.turn_id.clone(),
            item_id: Some(format!("partial-{idx}")),
            text: r#"{"ok":true}"#.to_owned(),
            structured_output: None,
        })
        .await;
        ctrl.emit(NormalizedEvent::TurnCompleted {
            turn_id: t.turn_id.clone(),
            status: term_status,
            error: Some("aborted".to_owned()),
        })
        .await;
        poll_until("terminal turn settled", || async {
            engine
                .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t.turn_id)
                .await
                .map(|r| r.status == expected_status)
                .unwrap_or(false)
        })
        .await;
        let res = engine
            .get_turn_result(&CallerContext::ExternalHost, &snap.session_id, &t.turn_id)
            .await
            .expect("terminal result");
        assert_eq!(res.turn.status, expected_status);
        assert!(res.assistant_message.is_none());
        assert!(!res.assistant_output_pruned);
    }

    // Authorization parity: 400 empty/whitespace turn_id, 404 unknown session/turn,
    // 403 self_only actor and unrelated scoped actor, 200 self/direct child.
    assert_eq!(
        engine
            .get_turn_result(&CallerContext::ExternalHost, &snap.session_id, "")
            .await
            .expect_err("empty turn_id")
            .code,
        ErrorCode::BadRequest
    );
    assert_eq!(
        engine
            .get_turn_result(&CallerContext::ExternalHost, &snap.session_id, "   ")
            .await
            .expect_err("ws turn_id")
            .code,
        ErrorCode::BadRequest
    );
    assert_eq!(
        engine
            .get_turn_result(&CallerContext::ExternalHost, "no-such-session", &t1.turn_id)
            .await
            .expect_err("unknown session")
            .code,
        ErrorCode::NotFound
    );
    assert_eq!(
        engine
            .get_turn_result(
                &CallerContext::ExternalHost,
                &snap.session_id,
                "no-such-turn"
            )
            .await
            .expect_err("unknown turn")
            .code,
        ErrorCode::NotFound
    );

    let self_only_caller = CallerContext::ScopedActor(dolgorae_core::ActorScope {
        session_id: snap.session_id.clone(),
        root_session_id: snap.root_session_id.clone(),
        access: AccessMode::ReadOnly,
        workspace: ws.path().to_path_buf(),
        mailbox_tool_profile: dolgorae_core::MailboxToolProfile::SelfOnly,
    });
    assert_eq!(
        engine
            .get_turn_result(&self_only_caller, &snap.session_id, &t1.turn_id)
            .await
            .expect_err("self_only forbidden")
            .code,
        ErrorCode::ForbiddenScope
    );

    let unrelated_caller = CallerContext::ScopedActor(dolgorae_core::ActorScope {
        session_id: "unrelated-sess".to_owned(),
        root_session_id: "unrelated-root".to_owned(),
        access: AccessMode::ReadOnly,
        workspace: ws.path().to_path_buf(),
        mailbox_tool_profile: dolgorae_core::MailboxToolProfile::Full,
    });
    assert_eq!(
        engine
            .get_turn_result(&unrelated_caller, &snap.session_id, &t1.turn_id)
            .await
            .expect_err("unrelated forbidden")
            .code,
        ErrorCode::ForbiddenScope
    );

    let self_full_caller = CallerContext::ScopedActor(dolgorae_core::ActorScope {
        session_id: snap.session_id.clone(),
        root_session_id: snap.root_session_id.clone(),
        access: AccessMode::ReadOnly,
        workspace: ws.path().to_path_buf(),
        mailbox_tool_profile: dolgorae_core::MailboxToolProfile::Full,
    });
    let self_res = engine
        .get_turn_result(&self_full_caller, &snap.session_id, &t1.turn_id)
        .await
        .expect("self full allowed");
    assert_eq!(self_res.turn.turn_id, t1.turn_id);

    // Post-denial answer on a completed turn returns ONLY the post-denial message (not pre-denial).
    let t9 = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &snap.session_id,
            SubmitTurnRequest {
                text: "post-denial answer".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit t9");
    ctrl.emit(NormalizedEvent::TurnStarted {
        turn_id: t9.turn_id.clone(),
    })
    .await;
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: t9.turn_id.clone(),
        item_id: Some("pre-9".to_owned()),
        text: r#"{"ok":false}"#.to_owned(),
        structured_output: None,
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionRequested {
        request: deny_request("int-t156-9", &t9.turn_id),
    })
    .await;
    ctrl.emit(NormalizedEvent::InteractionResolved {
        interaction_id: "int-t156-9".to_owned(),
        turn_id: t9.turn_id.clone(),
        decision_id: Some("deny_once".to_owned()),
    })
    .await;
    ctrl.emit(NormalizedEvent::AssistantMessage {
        turn_id: t9.turn_id.clone(),
        item_id: Some("post-9".to_owned()),
        text: r#"{"ok":true}"#.to_owned(),
        structured_output: None,
    })
    .await;
    ctrl.emit(NormalizedEvent::TurnCompleted {
        turn_id: t9.turn_id.clone(),
        status: TurnTerminalStatus::Completed,
        error: None,
    })
    .await;
    poll_until("t9 completed with post-denial answer", || async {
        engine
            .get_turn(&CallerContext::ExternalHost, &snap.session_id, &t9.turn_id)
            .await
            .map(|r| r.status == TurnRecordStatus::Completed && r.denied_interactions_count == 1)
            .unwrap_or(false)
    })
    .await;
    let res9 = engine
        .get_turn_result(&CallerContext::ExternalHost, &snap.session_id, &t9.turn_id)
        .await
        .expect("res9");
    let msg9 = res9.assistant_message.as_ref().expect("msg9");
    assert_eq!(msg9.item_id.as_deref(), Some("post-9"));
    assert_eq!(msg9.inline_text.as_deref(), Some(r#"{"ok":true}"#));
    assert!(!msg9.structured_output_omitted);

    // Spilled plain text without structured_output -> artifact=Some, structured_output=None, structured_output_omitted=false.
    let plain_snap = engine
        .create_session(
            &CallerContext::ExternalHost,
            CreateSessionRequest {
                workspace: ws.path().to_path_buf(),
                driver: Some("prompt-val-t156".to_owned()),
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
            },
        )
        .await
        .expect("create plain session");
    let plain_ctrl = drv.last_ctrl();
    let tp = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &plain_snap.session_id,
            SubmitTurnRequest {
                text: "spilled plain text".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect("submit tp");
    plain_ctrl
        .emit(NormalizedEvent::TurnStarted {
            turn_id: tp.turn_id.clone(),
        })
        .await;
    plain_ctrl
        .emit(NormalizedEvent::AssistantMessage {
            turn_id: tp.turn_id.clone(),
            item_id: Some("plain-big".to_owned()),
            text: "p".repeat(dolgorae_core::MAX_INLINE_BYTES + 256),
            structured_output: None,
        })
        .await;
    plain_ctrl
        .emit(NormalizedEvent::TurnCompleted {
            turn_id: tp.turn_id.clone(),
            status: TurnTerminalStatus::Completed,
            error: None,
        })
        .await;
    poll_until("tp completed", || async {
        engine
            .get_turn(
                &CallerContext::ExternalHost,
                &plain_snap.session_id,
                &tp.turn_id,
            )
            .await
            .map(|r| r.status == TurnRecordStatus::Completed)
            .unwrap_or(false)
    })
    .await;
    let res_plain = engine
        .get_turn_result(
            &CallerContext::ExternalHost,
            &plain_snap.session_id,
            &tp.turn_id,
        )
        .await
        .expect("res_plain");
    let msg_plain = res_plain.assistant_message.as_ref().expect("msg_plain");
    assert!(msg_plain.inline_text.is_none());
    assert!(msg_plain.artifact.is_some());
    assert!(msg_plain.structured_output.is_none());
    assert!(!msg_plain.structured_output_omitted);
}
