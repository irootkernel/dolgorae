use std::collections::BTreeMap;
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dolgorae_core::{
    AccessMode, AgentDriver, AnswerInteractionRequest, ApprovalBehaviorValue, ApprovalPolicy,
    AttachedMcpServer, AuthMode, CallerContext, Constraint, CoreConfig, CoreEngine,
    CreateSessionRequest, Cursor, DecisionKind, DecisionOption, DriverBinaryIdentity,
    DriverCapabilities, DriverError, DriverFeatures, DriverSession, EffectiveAuthMode,
    EffectiveSetting, EffectiveSettings, ErrorCode, ExitProof, INTERNAL_MAILBOX_MCP_SERVER,
    InteractionAnswer, InteractionKind, InteractionRequest, InteractionStatus, McpAllowEnforcer,
    McpServerInjection, NormalizedEvent, OutputSchemaReport, ReadScope, ReplayResult,
    ResumeSessionRequest, ResumeSpec, SessionCapabilities, SessionConstraints, SessionFilter,
    SessionSpec, SettingEvidence, ToolActivityDetails, ToolActivityOutcome, ToolActivityStatus,
    TurnAck, TurnInput, WriteScope,
};
use dolgorae_spi::test_support::TestTempDir;
use dolgorae_spi::{EventReceiver, EventSender, FileChangeEntry, UserQuestionItem, event_channel};
use serde_json::json;
use uuid::Uuid;

struct ConfigurableDriver {
    id: String,
    native_schema: bool,
    mcp_injection: bool,
    caller_mcp_attach_verification: bool,
    read_roots_feature: Mutex<Option<bool>>,
    effective: Mutex<EffectiveSettings>,
    starts: Arc<AtomicUsize>,
    closes: Arc<AtomicUsize>,
    event_tx: Mutex<Option<EventSender>>,
    race_db_path: Mutex<Option<PathBuf>>,
    last_spec: Mutex<Option<SessionSpec>>,
    last_resume_spec: Mutex<Option<ResumeSpec>>,
}

impl ConfigurableDriver {
    fn new(id: &str, native_schema: bool, effective: EffectiveSettings) -> Arc<Self> {
        Arc::new(Self {
            id: id.to_owned(),
            native_schema,
            mcp_injection: true,
            caller_mcp_attach_verification: true,
            read_roots_feature: Mutex::new(None),
            effective: Mutex::new(effective),
            starts: Arc::new(AtomicUsize::new(0)),
            closes: Arc::new(AtomicUsize::new(0)),
            event_tx: Mutex::new(None),
            race_db_path: Mutex::new(None),
            last_spec: Mutex::new(None),
            last_resume_spec: Mutex::new(None),
        })
    }

    fn without_mcp_injection(
        id: &str,
        native_schema: bool,
        effective: EffectiveSettings,
    ) -> Arc<Self> {
        Arc::new(Self {
            id: id.to_owned(),
            native_schema,
            mcp_injection: false,
            caller_mcp_attach_verification: true,
            read_roots_feature: Mutex::new(None),
            effective: Mutex::new(effective),
            starts: Arc::new(AtomicUsize::new(0)),
            closes: Arc::new(AtomicUsize::new(0)),
            event_tx: Mutex::new(None),
            race_db_path: Mutex::new(None),
            last_spec: Mutex::new(None),
            last_resume_spec: Mutex::new(None),
        })
    }

    fn without_caller_mcp_attach_verification(
        id: &str,
        native_schema: bool,
        effective: EffectiveSettings,
    ) -> Arc<Self> {
        Arc::new(Self {
            id: id.to_owned(),
            native_schema,
            mcp_injection: true,
            caller_mcp_attach_verification: false,
            read_roots_feature: Mutex::new(None),
            effective: Mutex::new(effective),
            starts: Arc::new(AtomicUsize::new(0)),
            closes: Arc::new(AtomicUsize::new(0)),
            event_tx: Mutex::new(None),
            race_db_path: Mutex::new(None),
            last_spec: Mutex::new(None),
            last_resume_spec: Mutex::new(None),
        })
    }

    fn sender(&self) -> EventSender {
        self.event_tx.lock().unwrap().as_ref().expect("tx").clone()
    }
}

struct ConfigurableSession {
    prov_id: String,
    effective: EffectiveSettings,
    rx: Option<EventReceiver>,
    tx: EventSender,
    closes: Arc<AtomicUsize>,
    race_db_path: Option<PathBuf>,
}

impl DriverSession for ConfigurableSession {
    fn provider_session_id(&self) -> &str {
        &self.prov_id
    }

    fn session_capabilities(&self) -> SessionCapabilities {
        SessionCapabilities {
            resume: Some(self.effective.non_persistent_history.value != Some(true)),
            ..SessionCapabilities::default()
        }
    }

    fn effective_settings(&self) -> EffectiveSettings {
        self.effective.clone()
    }

    fn take_events(&mut self) -> Option<EventReceiver> {
        self.rx.take()
    }

    fn send_turn<'life0, 'async_trait>(
        &'life0 self,
        _input: TurnInput,
    ) -> Pin<Box<dyn Future<Output = Result<TurnAck, DriverError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async { Ok(TurnAck::new("turn-1")) })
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
        let tx = self.tx.clone();
        let race_db = self.race_db_path.clone();
        Box::pin(async move {
            if let Some(db_path) = race_db {
                // Deterministically force the driver-resolved-first race: emit
                // InteractionResolved(decision_id: None) and wait until SQLite reflects
                // status = 'resolved' (with is_denied = 0) before core commits the answer.
                let iid = answer.interaction_id.clone();
                let _ = tx
                    .send(NormalizedEvent::interaction_resolved(
                        iid.clone(),
                        "turn-1".to_owned(),
                        None,
                    ))
                    .await;
                let deadline = std::time::Instant::now() + Duration::from_secs(5);
                let mut observed_resolved = false;
                while std::time::Instant::now() < deadline {
                    if let Ok(conn) = rusqlite::Connection::open(&db_path)
                        && let Ok((status, is_denied)) = conn.query_row(
                            "SELECT status, is_denied FROM interactions WHERE interaction_id = ?1",
                            rusqlite::params![&iid],
                            |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
                        )
                        && status == "resolved"
                    {
                        assert_eq!(
                            is_denied, 0,
                            "driver None resolution must leave is_denied = 0"
                        );
                        observed_resolved = true;
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                assert!(
                    observed_resolved,
                    "timed out waiting for drain task to persist driver-first resolution"
                );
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
        self.closes.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(ExitProof::unknown()) })
    }
}

impl AgentDriver for ConfigurableDriver {
    fn driver_id(&self) -> &'static str {
        Box::leak(self.id.clone().into_boxed_str())
    }

    fn supports_caller_mcp_attach_verification(&self) -> bool {
        self.caller_mcp_attach_verification
    }

    #[allow(deprecated)]
    fn probe<'life0, 'async_trait>(
        &'life0 self,
    ) -> Pin<Box<dyn Future<Output = Result<DriverCapabilities, DriverError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        let id = self.id.clone();
        let native_schema = self.native_schema;
        let mcp_injection = self.mcp_injection;
        let read_roots = *self.read_roots_feature.lock().unwrap();
        Box::pin(async move {
            Ok(DriverCapabilities {
                driver_id: id,
                cli_version: Some("1.0.0".to_owned()),
                available: true,
                unavailable_reason: None,
                models: Vec::new(),
                minimum_version: None,
                features: DriverFeatures {
                    read_roots,
                    ..DriverFeatures::default()
                },
                supports_effort: true,
                supports_interactive_approval: true,
                native_output_schema: native_schema,
                supports_mcp_injection: mcp_injection,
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
        self.starts.fetch_add(1, Ordering::SeqCst);
        *self.last_spec.lock().unwrap() = Some(spec);
        let eff = self.effective.lock().unwrap().clone();
        let closes = Arc::clone(&self.closes);
        let race_db_path = self.race_db_path.lock().unwrap().clone();
        let (tx, rx) = event_channel(64);
        *self.event_tx.lock().unwrap() = Some(tx.clone());
        Box::pin(async move {
            Ok(Box::new(ConfigurableSession {
                prov_id: format!("prov-{}", Uuid::now_v7()),
                effective: eff,
                rx: Some(rx),
                tx,
                closes,
                race_db_path,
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
        self.starts.fetch_add(1, Ordering::SeqCst);
        *self.last_resume_spec.lock().unwrap() = Some(spec.clone());
        let eff = self.effective.lock().unwrap().clone();
        let closes = Arc::clone(&self.closes);
        let (tx, rx) = event_channel(64);
        *self.event_tx.lock().unwrap() = Some(tx.clone());
        Box::pin(async move {
            Ok(Box::new(ConfigurableSession {
                prov_id: spec.provider_session_id,
                effective: eff,
                rx: Some(rx),
                tx,
                closes,
                race_db_path: None,
            }) as Box<dyn DriverSession>)
        })
    }
}

fn base_req(ws: &Path, driver: &str, access: AccessMode) -> CreateSessionRequest {
    CreateSessionRequest {
        workspace: ws.to_path_buf(),
        driver: Some(driver.to_owned()),
        role: None,
        inline_instructions: None,
        parent_session_id: None,
        model: Some("model-1".to_owned()),
        effort: Some("high".to_owned()),
        access: Some(access),
        approval_policy: Some(ApprovalPolicy::Interactive),
        output_schema: None,
        allow_delegation: false,
        mailbox_tools: None,
        policy: None,
        context_refs: Vec::new(),
        constraints: SessionConstraints::default(),
        mcp_servers: Vec::new(),
        require_mcp_attach_verification: None,
    }
}

#[tokio::test]
async fn core_enforces_required_optional_contradictory_usage_billed_and_output_schema() {
    let home = TestTempDir::new("core-enforces");
    let ws = TestTempDir::new("core-enforces-ws");

    let unverified_drv = ConfigurableDriver::new("drv-unver", false, EffectiveSettings::default());
    let billed_drv = ConfigurableDriver::new(
        "drv-billed",
        true,
        EffectiveSettings {
            auth_mode: EffectiveAuthMode::provider_reported(AuthMode::UsageBilled),
            ..EffectiveSettings::default()
        },
    );
    let native_drv = ConfigurableDriver::new(
        "drv-native",
        true,
        EffectiveSettings {
            write_scope: EffectiveSetting::provider_reported(WriteScope::WorkspaceOnly),
            network_access: EffectiveSetting::provider_reported(true),
            non_persistent_history: EffectiveSetting::provider_reported(true),
            auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
            driver_binary: EffectiveSetting::dolgorae_enforced(DriverBinaryIdentity {
                path: Some("/usr/local/bin/sample".to_owned()),
                sha256: Some("0".repeat(64)),
                version: Some("1.0.0".to_owned()),
                qualified: false,
            }),
            ..EffectiveSettings::default()
        },
    );

    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![
            unverified_drv.clone(),
            billed_drv.clone(),
            native_drv.clone(),
        ],
    )
    .await
    .expect("engine");

    // 1. Symmetric contradictory access vs write_scope fails with 400 BAD_REQUEST before driver start.
    let mut c1 = base_req(ws.path(), "drv-native", AccessMode::ReadOnly);
    c1.constraints.write_scope = Some(Constraint::required(WriteScope::WorkspaceOnly));
    let err1 = engine
        .create_session(&CallerContext::ExternalHost, c1)
        .await
        .expect_err("read_only + workspace_only must fail");
    assert_eq!(err1.code, ErrorCode::BadRequest);

    let mut c2 = base_req(ws.path(), "drv-native", AccessMode::WorkspaceWrite);
    c2.constraints.write_scope = Some(Constraint::optional(WriteScope::None));
    let err2 = engine
        .create_session(&CallerContext::ExternalHost, c2)
        .await
        .expect_err("workspace_write + none must fail");
    assert_eq!(err2.code, ErrorCode::BadRequest);
    assert_eq!(
        native_drv.starts.load(Ordering::SeqCst),
        0,
        "contradictory access/write_scope must reject before spawning driver"
    );

    // 2. usage_billed fails before creation returns, closes driver handle, and persists 0 sessions.
    let err_bill = engine
        .create_session(
            &CallerContext::ExternalHost,
            base_req(ws.path(), "drv-billed", AccessMode::ReadOnly),
        )
        .await
        .expect_err("usage_billed must fail");
    assert_eq!(err_bill.code, ErrorCode::InternalError);
    assert_eq!(
        err_bill
            .details
            .as_ref()
            .and_then(|d| d["driver_error_kind"].as_str()),
        Some("auth")
    );
    assert_eq!(billed_drv.closes.load(Ordering::SeqCst), 1);

    // 3. Required constraint on unverified driver fails with 501 DRIVER_UNSUPPORTED and closes handle.
    let mut req_fail = base_req(ws.path(), "drv-unver", AccessMode::WorkspaceWrite);
    req_fail.constraints.write_scope = Some(Constraint::required(WriteScope::WorkspaceOnly));
    let err_req = engine
        .create_session(&CallerContext::ExternalHost, req_fail)
        .await
        .expect_err("required unverified must fail");
    assert_eq!(err_req.code, ErrorCode::DriverUnsupported);
    assert_eq!(unverified_drv.closes.load(Ordering::SeqCst), 1);

    assert!(
        engine
            .list_sessions(&CallerContext::ExternalHost, SessionFilter::default())
            .await
            .expect("list")
            .is_empty(),
        "failed creations must leave zero DB rows"
    );

    // 4. Optional mismatch on native driver proceeds and preserves observed conflicting value (`true`) with `unverified` evidence.
    let mut opt_req = base_req(ws.path(), "drv-native", AccessMode::WorkspaceWrite);
    opt_req.output_schema = Some(json!({"type": "object"}));
    opt_req.constraints = SessionConstraints {
        write_scope: Some(Constraint::required(WriteScope::WorkspaceOnly)),
        read_scope: Some(Constraint::optional(ReadScope::WorkspaceOnly)),
        network_access: Some(Constraint::optional(false)),
        non_persistent_history: Some(Constraint::required(true)),
        ..SessionConstraints::default()
    };
    let snap = engine
        .create_session(&CallerContext::ExternalHost, opt_req)
        .await
        .expect("optional mismatch proceeds");
    assert_eq!(
        snap.effective_settings.write_scope,
        EffectiveSetting::provider_reported(WriteScope::WorkspaceOnly)
    );
    assert_eq!(
        snap.effective_settings.read_scope,
        EffectiveSetting::unverified_null()
    );
    assert_eq!(
        snap.effective_settings.network_access,
        EffectiveSetting::unverified(Some(true))
    );
    assert_eq!(
        snap.effective_settings.output_schema,
        EffectiveSetting::provider_reported(OutputSchemaReport {
            configured: true,
            native_enforcement: true,
        })
    );
    assert_eq!(
        snap.effective_settings.model.evidence,
        SettingEvidence::Unverified
    );

    // 5. Non-native driver with output_schema reports dolgorae_enforced + native_enforcement: false.
    let mut prompt_req = base_req(ws.path(), "drv-unver", AccessMode::ReadOnly);
    prompt_req.output_schema = Some(json!({"type": "object"}));
    let prompt_snap = engine
        .create_session(&CallerContext::ExternalHost, prompt_req)
        .await
        .expect("prompt validated session");
    assert_eq!(
        prompt_snap.effective_settings.output_schema,
        EffectiveSetting::dolgorae_enforced(OutputSchemaReport {
            configured: true,
            native_enforcement: false,
        })
    );

    // 5b. Optional non_persistent_history (value: true, required: false) with unverified/null driver
    //     report still blocks resume with 501 DRIVER_UNSUPPORTED.
    let mut opt_eph_req = base_req(ws.path(), "drv-unver", AccessMode::ReadOnly);
    opt_eph_req.constraints.non_persistent_history = Some(Constraint::optional(true));
    let opt_eph_snap = engine
        .create_session(&CallerContext::ExternalHost, opt_eph_req)
        .await
        .expect("optional non_persistent_history proceeds");
    assert_eq!(
        opt_eph_snap.effective_settings.non_persistent_history,
        EffectiveSetting::unverified_null()
    );
    let opt_eph_resume_err = engine
        .resume_session(
            &CallerContext::ExternalHost,
            &opt_eph_snap.session_id,
            ResumeSessionRequest::default(),
        )
        .await
        .expect_err("session created with non_persistent_history=true must not resume");
    assert_eq!(opt_eph_resume_err.code, ErrorCode::DriverUnsupported);

    // 6. Post-restart resume of persisted ephemeral session fails closed with 501 DRIVER_UNSUPPORTED,
    //    and resuming a persistent constrained session with a contradictory access override fails with 400 BAD_REQUEST.
    let persist_eff = EffectiveSettings {
        write_scope: EffectiveSetting::provider_reported(WriteScope::WorkspaceOnly),
        auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
        non_persistent_history: EffectiveSetting::provider_reported(false),
        ..EffectiveSettings::default()
    };
    *native_drv.effective.lock().unwrap() = persist_eff;
    let mut persist_req = base_req(ws.path(), "drv-native", AccessMode::WorkspaceWrite);
    persist_req.constraints.write_scope = Some(Constraint::required(WriteScope::WorkspaceOnly));
    let persist_snap = engine
        .create_session(&CallerContext::ExternalHost, persist_req)
        .await
        .expect("persistent workspace_only session");

    drop(engine);
    let restarted = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![native_drv.clone()],
    )
    .await
    .expect("restart");
    let resume_err = restarted
        .resume_session(
            &CallerContext::ExternalHost,
            &snap.session_id,
            ResumeSessionRequest::default(),
        )
        .await
        .expect_err("ephemeral session must not resume after restart");
    assert_eq!(resume_err.code, ErrorCode::DriverUnsupported);

    let contradict_resume_err = restarted
        .resume_session(
            &CallerContext::ExternalHost,
            &persist_snap.session_id,
            ResumeSessionRequest {
                access: Some(AccessMode::ReadOnly),
                ..ResumeSessionRequest::default()
            },
        )
        .await
        .expect_err("contradictory resume access override must fail with 400 BAD_REQUEST");
    assert_eq!(contradict_resume_err.code, ErrorCode::BadRequest);
}

async fn wait_for_pending_interaction(
    engine: &CoreEngine,
    session_id: &str,
    interaction_id: &str,
) -> dolgorae_core::InteractionRecord {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        let list = engine
            .list_interactions(
                &CallerContext::ExternalHost,
                session_id,
                Some(InteractionStatus::Pending),
            )
            .await
            .unwrap();
        if let Some(found) = list
            .interactions
            .into_iter()
            .find(|i| i.interaction_id == interaction_id)
        {
            return found;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for pending interaction '{interaction_id}'");
}

#[tokio::test]
async fn denied_interactions_count_tracks_auto_denials_user_question_interactive_denies_and_race() {
    let home = TestTempDir::new("denied-count");
    let ws = TestTempDir::new("denied-count-ws");
    let drv = ConfigurableDriver::new(
        "drv-deny",
        true,
        EffectiveSettings {
            approval_behavior: EffectiveSetting::provider_reported(ApprovalBehaviorValue::new(
                ApprovalPolicy::Interactive,
                Some("untrusted".to_owned()),
            )),
            ..EffectiveSettings::default()
        },
    );
    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .expect("engine");
    let snap = engine
        .create_session(
            &CallerContext::ExternalHost,
            base_req(ws.path(), "drv-deny", AccessMode::ReadOnly),
        )
        .await
        .expect("create");
    let tx = drv.sender();

    // 1. Auto-denied UserQuestion (decisions_json only has submit/cancel, driver resolves with canonical "deny_once").
    let q_req = InteractionRequest::new(
        "int-q-auto",
        "turn-1",
        InteractionKind::UserQuestion {
            questions: vec![UserQuestionItem {
                id: "q1".to_owned(),
                header: None,
                question: "Token?".to_owned(),
                options: Vec::new(),
                allows_other: true,
                is_secret: true,
            }],
        },
        "requestUserInput",
        "Question",
        DecisionOption::list(&[
            ("submit", "Submit", DecisionKind::Submit),
            ("cancel", "Cancel", DecisionKind::Cancel),
        ]),
    );
    tx.send(NormalizedEvent::InteractionRequested { request: q_req })
        .await
        .unwrap();
    tx.send(NormalizedEvent::interaction_resolved(
        "int-q-auto".to_owned(),
        "turn-1".to_owned(),
        Some("deny_once".to_owned()),
    ))
    .await
    .unwrap();

    // 2. Interactive allow (MUST NOT increment denied count) + interactive deny (MUST increment) + cancel (MUST NOT increment).
    for (iid, kind_id) in [
        ("int-allow", "allow_once"),
        ("int-deny", "deny_once"),
        ("int-cancel", "cancel"),
    ] {
        let req = InteractionRequest::new(
            iid,
            "turn-1",
            InteractionKind::CommandApproval {
                command: vec!["echo".to_owned()],
                cwd: None,
                reason: None,
            },
            "cmdApproval",
            "Run cmd",
            DecisionOption::list(&[
                ("allow_once", "Allow", DecisionKind::AllowOnce),
                ("deny_once", "Deny", DecisionKind::DenyOnce),
                ("cancel", "Cancel", DecisionKind::Cancel),
            ]),
        );
        tx.send(NormalizedEvent::InteractionRequested { request: req })
            .await
            .unwrap();
        let rec = wait_for_pending_interaction(&engine, &snap.session_id, iid).await;
        engine
            .answer_interaction(
                &CallerContext::ExternalHost,
                &snap.session_id,
                iid,
                AnswerInteractionRequest {
                    turn_id: rec.turn_id,
                    session_generation: rec.session_generation,
                    expected_interaction_revision: rec.interaction_revision,
                    expected_session_revision: Some(rec.session_revision),
                    decision_id: kind_id.to_owned(),
                    answers: BTreeMap::new(),
                    payload: None,
                },
            )
            .await
            .expect("answer interaction");
    }

    // 3. Deterministic concurrent race branch: driver resolves with decision_id = None and SQLite
    //    records status = 'resolved' BEFORE core commits DenySession via commit_interaction_answer.
    *drv.race_db_path.lock().unwrap() = Some(home.path().join("state.db"));
    let race_snap = engine
        .create_session(
            &CallerContext::ExternalHost,
            base_req(ws.path(), "drv-deny", AccessMode::ReadOnly),
        )
        .await
        .expect("create race session");
    let race_tx = drv.sender();
    let race_req = InteractionRequest::new(
        "int-race-deny",
        "turn-1",
        InteractionKind::CommandApproval {
            command: vec!["rm".to_owned()],
            cwd: None,
            reason: None,
        },
        "cmdApproval",
        "Run rm",
        DecisionOption::list(&[("deny_sess", "Deny Session", DecisionKind::DenySession)]),
    );
    race_tx
        .send(NormalizedEvent::InteractionRequested { request: race_req })
        .await
        .unwrap();
    let race_rec =
        wait_for_pending_interaction(&engine, &race_snap.session_id, "int-race-deny").await;
    engine
        .answer_interaction(
            &CallerContext::ExternalHost,
            &race_snap.session_id,
            "int-race-deny",
            AnswerInteractionRequest {
                turn_id: race_rec.turn_id,
                session_generation: race_rec.session_generation,
                expected_interaction_revision: race_rec.interaction_revision,
                expected_session_revision: Some(race_rec.session_revision),
                decision_id: "deny_sess".to_owned(),
                answers: BTreeMap::new(),
                payload: None,
            },
        )
        .await
        .expect("race answer");

    // Verify counts: first session has 2 denials (auto-denied UserQuestion + interactive deny_once; NOT allow_once or cancel).
    let updated = engine
        .get_session(&CallerContext::ExternalHost, &snap.session_id)
        .await
        .expect("get_session");
    assert_eq!(
        updated
            .effective_settings
            .approval_behavior
            .value
            .as_ref()
            .map(|v| v.denied_interactions_count),
        Some(2)
    );
    // Race session has 1 denial despite driver emitting decision_id: None first.
    let updated_race = engine
        .get_session(&CallerContext::ExternalHost, &race_snap.session_id)
        .await
        .expect("get race session");
    assert_eq!(
        updated_race
            .effective_settings
            .approval_behavior
            .value
            .as_ref()
            .map(|v| v.denied_interactions_count),
        Some(1)
    );
}

const V2_FIXTURE_SQL: &str = "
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
CREATE TABLE session_context_refs (
    session_id TEXT NOT NULL,
    position INTEGER NOT NULL,
    context_ref TEXT NOT NULL,
    PRIMARY KEY (session_id, position),
    UNIQUE (session_id, context_ref),
    FOREIGN KEY (session_id) REFERENCES sessions(session_id) ON DELETE CASCADE
);
CREATE TABLE session_events (
    session_id TEXT NOT NULL, cursor INTEGER NOT NULL, event_type TEXT NOT NULL,
    turn_id TEXT, inline_text TEXT, payload_json TEXT NOT NULL, artifact_json TEXT,
    created_at TEXT NOT NULL, PRIMARY KEY (session_id, cursor)
);
CREATE TABLE turns (
    turn_id TEXT NOT NULL, session_id TEXT NOT NULL, session_generation INTEGER NOT NULL,
    status TEXT NOT NULL, input_text TEXT, input_artifact_json TEXT,
    output_schema_json TEXT, error_message TEXT, created_at TEXT NOT NULL,
    completed_at TEXT, PRIMARY KEY (session_id, turn_id)
);
CREATE TABLE interactions (
    session_id TEXT NOT NULL, interaction_id TEXT NOT NULL, turn_id TEXT NOT NULL,
    session_generation INTEGER NOT NULL, interaction_revision INTEGER NOT NULL,
    session_revision INTEGER NOT NULL, kind_json TEXT NOT NULL, original_kind TEXT NOT NULL,
    title TEXT NOT NULL, decisions_json TEXT NOT NULL, protected INTEGER NOT NULL,
    response_schema_json TEXT, max_response_bytes INTEGER, status TEXT NOT NULL,
    decision_id TEXT, answer_json TEXT, created_at TEXT NOT NULL, resolved_at TEXT,
    PRIMARY KEY (session_id, interaction_id)
);
CREATE TABLE mailbox_messages (
    message_id TEXT PRIMARY KEY, session_id TEXT NOT NULL, cursor INTEGER NOT NULL,
    from_session_id TEXT, subject TEXT, inline_body TEXT, artifact_json TEXT,
    artifact_ids_json TEXT NOT NULL, created_at TEXT NOT NULL
);
CREATE TABLE artifacts (
    artifact_id TEXT PRIMARY KEY, sha256 TEXT NOT NULL, media_type TEXT NOT NULL,
    byte_len INTEGER NOT NULL, root_session_id TEXT, created_at TEXT NOT NULL
);
CREATE TABLE artifact_scopes (
    artifact_id TEXT NOT NULL, root_session_id TEXT NOT NULL,
    PRIMARY KEY (artifact_id, root_session_id)
);
CREATE TABLE actor_tokens (
    token_hash TEXT PRIMARY KEY, session_id TEXT NOT NULL, root_session_id TEXT NOT NULL,
    created_at TEXT NOT NULL, revoked_at TEXT
);
CREATE TABLE writer_leases (
    workspace TEXT PRIMARY KEY, holder_session_id TEXT NOT NULL, acquired_at TEXT NOT NULL
);
PRAGMA user_version = 2;
INSERT INTO sessions (
    session_id, root_session_id, parent_session_id, depth,
    max_delegation_depth, allow_actor_collaboration, allow_delegation,
    driver, provider_session_id, model, effort, workspace, status,
    access, approval_policy, output_schema_json, session_generation, revision,
    interaction_revision, earliest_retained_cursor, created_at, updated_at
) VALUES (
    'sess-v2-legacy', 'sess-v2-legacy', NULL, 0,
    3, 1, 0,
    'drv-legacy', 'prov-v2', 'gpt-old', 'low', '/tmp/v2-ws', 'idle',
    'read_only', 'auto_deny', '{\"type\":\"object\"}', 1, 1, 0, 1,
    '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z'
), (
    'sess-v2-no-schema', 'sess-v2-no-schema', NULL, 0,
    3, 1, 0,
    'drv-legacy', 'prov-v2-b', NULL, NULL, '/tmp/v2-ws', 'idle',
    'read_only', 'auto_deny', NULL, 1, 1, 0, 1,
    '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z'
);
INSERT INTO interactions (
    session_id, interaction_id, turn_id, session_generation,
    interaction_revision, session_revision, kind_json, original_kind,
    title, decisions_json, protected, status, decision_id, created_at, resolved_at
) VALUES
    ('sess-v2-legacy', 'v2-deny-opt', 't1', 1, 1, 1, '{\"kind\":\"command_approval\",\"command\":[\"ls\"]}',
     'cmd', 'Cmd', '[{\"decision_id\":\"custom_no\",\"label\":\"No\",\"kind\":\"deny_once\"}]',
     0, 'resolved', 'custom_no', '2026-12-01T00:00:01Z', '2026-12-01T00:00:02Z'),
    ('sess-v2-legacy', 'v2-deny-q', 't1', 1, 2, 2, '{\"kind\":\"user_question\",\"questions\":[]}',
     'question', 'Q', '[{\"decision_id\":\"submit\",\"label\":\"Submit\",\"kind\":\"submit\"}]',
     0, 'resolved', 'deny_once', '2026-12-01T00:00:03Z', '2026-12-01T00:00:04Z'),
    ('sess-v2-legacy', 'v2-allow', 't1', 1, 3, 3, '{\"kind\":\"command_approval\",\"command\":[\"pwd\"]}',
     'cmd', 'Cmd', '[{\"decision_id\":\"allow_once\",\"label\":\"Allow\",\"kind\":\"allow_once\"}]',
     0, 'resolved', 'allow_once', '2026-12-01T00:00:05Z', '2026-12-01T00:00:06Z'),
    ('sess-v2-legacy', 'v2-pending', 't1', 1, 4, 4, '{\"kind\":\"command_approval\",\"command\":[\"id\"]}',
     'cmd', 'Cmd', '[{\"decision_id\":\"deny_once\",\"label\":\"Deny\",\"kind\":\"deny_once\"}]',
     0, 'pending', NULL, '2026-12-01T00:00:07Z', NULL);
";

#[tokio::test]
async fn sqlite_v2_to_v3_in_place_migration_preserves_legacy_sessions() {
    let home = TestTempDir::new("v2-migrate");
    let db_path = home.path().join("state.db");
    {
        let conn = rusqlite::Connection::open(&db_path).expect("open v2 db");
        conn.execute_batch(V2_FIXTURE_SQL).expect("seed v2 db");
    }

    let drv = ConfigurableDriver::new("drv-legacy", true, EffectiveSettings::default());
    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .expect("migrate v2 -> v3");
    let ver: i32 = rusqlite::Connection::open(&db_path)
        .unwrap()
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(ver, 8);

    let legacy = engine
        .get_session(&CallerContext::ExternalHost, "sess-v2-legacy")
        .await
        .expect("load migrated v2 session");
    assert_eq!(
        legacy.effective_settings.working_directory,
        EffectiveSetting::unverified(Some("/tmp/v2-ws".to_owned()))
    );
    assert_eq!(
        legacy.effective_settings.auth_mode,
        EffectiveAuthMode::unknown()
    );
    assert_eq!(
        legacy.effective_settings.output_schema,
        EffectiveSetting::unverified(Some(OutputSchemaReport {
            configured: true,
            native_enforcement: false,
        }))
    );
    let legacy_no_schema = engine
        .get_session(&CallerContext::ExternalHost, "sess-v2-no-schema")
        .await
        .expect("load migrated v2 session without schema");
    assert_eq!(
        legacy_no_schema.effective_settings.output_schema,
        OutputSchemaReport::effective(false, false)
    );
    assert_eq!(
        legacy
            .effective_settings
            .approval_behavior
            .value
            .as_ref()
            .map(|v| (v.policy, v.denied_interactions_count)),
        Some((ApprovalPolicy::AutoDeny, 2)),
        "pre-v3 denied interactions must be backfilled into is_denied"
    );

    // Partial-column idempotency: simulate an interrupted v2 -> v3 migration where only
    // sessions.effective_settings_json was added while user_version remained 2.
    let partial_home = TestTempDir::new("v2-partial");
    let partial_db = partial_home.path().join("state.db");
    {
        let conn = rusqlite::Connection::open(&partial_db).expect("open partial v2 db");
        conn.execute_batch(V2_FIXTURE_SQL)
            .expect("seed partial v2 db");
        conn.execute_batch("ALTER TABLE sessions ADD COLUMN effective_settings_json TEXT;")
            .expect("pre-add partial column");
    }
    let partial_engine = CoreEngine::new(
        CoreConfig::new(partial_home.path().to_path_buf()),
        vec![drv],
    )
    .await
    .expect("idempotent partial v2 -> v3 migration must succeed");
    let partial_ver: i32 = rusqlite::Connection::open(&partial_db)
        .unwrap()
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(partial_ver, 8);
    let partial_legacy = partial_engine
        .get_session(&CallerContext::ExternalHost, "sess-v2-legacy")
        .await
        .expect("load session after idempotent partial migration");
    assert_eq!(
        partial_legacy
            .effective_settings
            .approval_behavior
            .value
            .as_ref()
            .map(|v| v.denied_interactions_count),
        Some(2)
    );
}

#[tokio::test]
async fn task125_tool_surface_config_isolation_web_search_and_pre_task125_v3_compat() {
    use dolgorae_spi::{
        ConfigIsolationGroup1, ConfigIsolationGroup2, ConfigIsolationReport, NativeToolGroup,
        ToolSurfaceConstraint, ToolSurfaceEnforcer, ToolSurfaceForm, ToolSurfaceReport,
    };

    let home = TestTempDir::new("core-t125-home");
    let ws = TestTempDir::new("core-t125-ws");
    let eff_unremovable_ws = EffectiveSettings {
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
                loaded_instruction_sources: vec!["/home/user/.codex/AGENTS.md".into()],
                remaining_skills: vec!["my-skill".into()],
            }),
        },
        ..EffectiveSettings::default()
    };
    let drv = ConfigurableDriver::new("drv-t125", true, eff_unremovable_ws);
    let drv_unported = ConfigurableDriver::new(
        "drv-unported",
        false,
        EffectiveSettings {
            auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
            ..EffectiveSettings::default()
        },
    );
    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv.clone(), drv_unported],
    )
    .await
    .expect("engine");

    // 1. Empty MCP server name in allowed_mcp_servers -> 400 BAD_REQUEST.
    let mut bad_mcp = base_req(ws.path(), "drv-t125", AccessMode::WorkspaceWrite);
    bad_mcp.constraints.tool_surface = Some(Constraint::required(ToolSurfaceConstraint {
        native_tools: NativeToolGroup::WorkspaceFiles,
        allowed_mcp_servers: vec!["  ".into()],
    }));
    let err = engine
        .create_session(&CallerContext::ExternalHost, bad_mcp)
        .await
        .expect_err("empty allowed_mcp_servers entry must fail");
    assert_eq!(err.code, ErrorCode::BadRequest);

    // 2. Path (b): decoupled web_search ({ value: false, required: false }) + Group 1 isolation with
    //    partial Group 2 succeeds and preserves enforced tool_surface and network_access.
    let mut decoupled = base_req(ws.path(), "drv-t125", AccessMode::WorkspaceWrite);
    decoupled.constraints = SessionConstraints {
        network_access: Some(Constraint::required(false)),
        tool_surface: Some(Constraint::required(ToolSurfaceConstraint {
            native_tools: NativeToolGroup::WorkspaceFiles,
            allowed_mcp_servers: vec![],
        })),
        config_isolation: Some(Constraint::required(true)),
        web_search: Some(Constraint::optional(false)),
        ..SessionConstraints::default()
    };
    let snap = engine
        .create_session(&CallerContext::ExternalHost, decoupled)
        .await
        .expect("decoupled web_search + Group 1 partial Group 2 succeeds");
    assert_eq!(
        snap.effective_settings.web_search,
        EffectiveSetting::unverified(Some(true))
    );
    assert_eq!(
        snap.effective_settings.tool_surface.evidence,
        SettingEvidence::DolgoraeEnforced
    );
    assert_eq!(
        snap.effective_settings.network_access.evidence,
        SettingEvidence::ProviderReported
    );
    assert_eq!(
        snap.effective_settings.config_isolation.group_1.evidence,
        SettingEvidence::DolgoraeEnforced
    );
    assert_eq!(
        snap.effective_settings.config_isolation.group_2.evidence,
        SettingEvidence::ProviderReported
    );
    assert_eq!(
        snap.effective_settings
            .config_isolation
            .group_2
            .value
            .as_ref()
            .expect("group_2")
            .loaded_instruction_sources,
        vec!["/home/user/.codex/AGENTS.md".to_owned()]
    );

    // 3. Path (c): web_search: { value: false, required: true } fails with 501 DRIVER_UNSUPPORTED.
    let mut req_ws_off = base_req(ws.path(), "drv-t125", AccessMode::WorkspaceWrite);
    req_ws_off.constraints.web_search = Some(Constraint::required(false));
    let err_c = engine
        .create_session(&CallerContext::ExternalHost, req_ws_off)
        .await
        .expect_err("required unremovable web_search must fail");
    assert_eq!(err_c.code, ErrorCode::DriverUnsupported);

    // 4. Path (a): restricted tool_surface + web_search: None + effective web_search == true
    //    violates tool_surface (required -> 501; optional -> tool_surface unverified).
    let mut path_a_req = base_req(ws.path(), "drv-t125", AccessMode::WorkspaceWrite);
    path_a_req.constraints.tool_surface = Some(Constraint::required(ToolSurfaceConstraint {
        native_tools: NativeToolGroup::WorkspaceFiles,
        allowed_mcp_servers: vec![],
    }));
    let err_a = engine
        .create_session(&CallerContext::ExternalHost, path_a_req)
        .await
        .expect_err("path (a) required must fail");
    assert_eq!(err_a.code, ErrorCode::DriverUnsupported);

    let mut path_a_opt = base_req(ws.path(), "drv-t125", AccessMode::WorkspaceWrite);
    path_a_opt.constraints.tool_surface = Some(Constraint::optional(ToolSurfaceConstraint {
        native_tools: NativeToolGroup::WorkspaceFiles,
        allowed_mcp_servers: vec![],
    }));
    let snap_a_opt = engine
        .create_session(&CallerContext::ExternalHost, path_a_opt)
        .await
        .expect("path (a) optional proceeds");
    assert_eq!(
        snap_a_opt.effective_settings.tool_surface.evidence,
        SettingEvidence::Unverified
    );

    // 5. Unported driver defaults new fields to unverified_null: required fails 501, optional succeeds.
    for (label, c) in [
        (
            "tool_surface",
            SessionConstraints {
                tool_surface: Some(Constraint::required(ToolSurfaceConstraint {
                    native_tools: NativeToolGroup::WorkspaceFiles,
                    allowed_mcp_servers: vec![],
                })),
                ..SessionConstraints::default()
            },
        ),
        (
            "config_isolation",
            SessionConstraints {
                config_isolation: Some(Constraint::required(true)),
                ..SessionConstraints::default()
            },
        ),
        (
            "web_search",
            SessionConstraints {
                web_search: Some(Constraint::required(false)),
                ..SessionConstraints::default()
            },
        ),
    ] {
        let mut req = base_req(ws.path(), "drv-unported", AccessMode::ReadOnly);
        req.constraints = c;
        let e = engine
            .create_session(&CallerContext::ExternalHost, req)
            .await
            .expect_err(&format!("unported {label} required must fail"));
        assert_eq!(e.code, ErrorCode::DriverUnsupported);
    }

    // 6. Pre-TASK-125 SQLite v3 JSON row (missing tool_surface/web_search/config_isolation keys)
    //    deserializes cleanly without migration (SCHEMA_VERSION stays 3).
    let db_path = home.path().join("state.db");
    {
        let conn = rusqlite::Connection::open(&db_path).expect("open state.db");
        let pre125_constraints = r#"{"write_scope":{"value":"workspace_only","required":true}}"#;
        let pre125_eff = r#"{"working_directory":{"value":"/tmp","evidence":"provider_reported"},"write_scope":{"value":"workspace_only","evidence":"provider_reported"},"read_scope":{"value":null,"evidence":"unverified"},"network_access":{"value":false,"evidence":"provider_reported"},"model":{"value":"m1","evidence":"provider_reported"},"effort":{"value":null,"evidence":"unverified"},"auth_mode":{"value":"subscription","evidence":"provider_reported"},"approval_behavior":{"value":{"policy":"auto_deny","provider_policy":null,"denied_interactions_count":0},"evidence":"provider_reported"},"non_persistent_history":{"value":false,"evidence":"provider_reported"},"driver_binary":{"value":null,"evidence":"unverified"},"output_schema":{"value":{"configured":false,"native_enforcement":false},"evidence":"dolgorae_enforced"}}"#;
        conn.execute(
            "UPDATE sessions SET constraints_json = ?1, effective_settings_json = ?2 WHERE session_id = ?3",
            rusqlite::params![pre125_constraints, pre125_eff, snap.session_id],
        )
        .expect("overwrite with pre-TASK-125 v3 JSON");
    }
    let reloaded = engine
        .get_session(&CallerContext::ExternalHost, &snap.session_id)
        .await
        .expect("pre-TASK-125 v3 row must load cleanly");
    assert_eq!(
        reloaded.effective_settings.tool_surface,
        EffectiveSetting::unverified_null()
    );
    assert_eq!(
        reloaded.effective_settings.web_search,
        EffectiveSetting::unverified_null()
    );
    assert_eq!(
        reloaded.effective_settings.config_isolation,
        ConfigIsolationReport::default()
    );

    // 7. tool_surface `none` and `full` (including delegated session with allow_delegation: true
    //    and allowed_mcp_servers: []) succeed across CoreEngine.
    let drv_none = ConfigurableDriver::new(
        "drv-none",
        true,
        EffectiveSettings {
            auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
            tool_surface: EffectiveSetting::dolgorae_enforced(ToolSurfaceReport {
                native_tools: Some(NativeToolGroup::None),
                allowed_mcp_servers: vec![],
                form: ToolSurfaceForm::Contained,
                enforcer: ToolSurfaceEnforcer::Provider,
                remaining_native_tools: vec!["apply_patch".into(), "functions.exec".into()],
            }),
            web_search: EffectiveSetting::dolgorae_enforced(false),
            ..EffectiveSettings::default()
        },
    );
    let drv_full = ConfigurableDriver::new(
        "drv-full",
        true,
        EffectiveSettings {
            auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
            tool_surface: EffectiveSetting::dolgorae_enforced(ToolSurfaceReport {
                native_tools: Some(NativeToolGroup::Full),
                allowed_mcp_servers: vec![],
                form: ToolSurfaceForm::Unrestricted,
                enforcer: ToolSurfaceEnforcer::Provider,
                remaining_native_tools: vec!["shell".into(), "apply_patch".into()],
            }),
            ..EffectiveSettings::default()
        },
    );
    let engine_modes = CoreEngine::new(
        CoreConfig::new(TestTempDir::new("core-t125-modes").path().to_path_buf()),
        vec![drv_none, drv_full],
    )
    .await
    .expect("engine modes");

    let mut none_req = base_req(ws.path(), "drv-none", AccessMode::ReadOnly);
    none_req.constraints.tool_surface = Some(Constraint::required(ToolSurfaceConstraint {
        native_tools: NativeToolGroup::None,
        allowed_mcp_servers: vec![],
    }));
    let none_snap = engine_modes
        .create_session(&CallerContext::ExternalHost, none_req)
        .await
        .expect("tool_surface none succeeds");
    assert_eq!(
        none_snap
            .effective_settings
            .tool_surface
            .value
            .as_ref()
            .expect("none ts")
            .native_tools,
        Some(NativeToolGroup::None)
    );

    let mut full_del_req = base_req(ws.path(), "drv-full", AccessMode::WorkspaceWrite);
    full_del_req.allow_delegation = true;
    full_del_req.constraints.tool_surface = Some(Constraint::required(ToolSurfaceConstraint {
        native_tools: NativeToolGroup::Full,
        allowed_mcp_servers: vec![],
    }));
    let full_snap = engine_modes
        .create_session(&CallerContext::ExternalHost, full_del_req)
        .await
        .expect("delegated session with tool_surface full + allowed_mcp_servers: [] succeeds");
    assert_eq!(
        full_snap
            .effective_settings
            .tool_surface
            .value
            .as_ref()
            .expect("full ts")
            .form,
        ToolSurfaceForm::Unrestricted
    );
}

#[derive(Default)]
struct LogCapture {
    lines: Arc<Mutex<Vec<String>>>,
}

impl tracing::field::Visit for LogCapture {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.lines
            .lock()
            .unwrap()
            .push(format!("{}={value:?}", field.name()));
    }
}

struct CaptureSubscriber {
    lines: Arc<Mutex<Vec<String>>>,
}

impl tracing::Subscriber for CaptureSubscriber {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut visitor = LogCapture {
            lines: Arc::clone(&self.lines),
        };
        event.record(&mut visitor);
    }
    fn enter(&self, _span: &tracing::span::Id) {}
    fn exit(&self, _span: &tracing::span::Id) {}
}

#[tokio::test]
async fn task126_core_caller_mcp_validation_attach_scoped_actor_and_zero_secret_leak() {
    let home = TestTempDir::new("core-t126-home");
    let ws = TestTempDir::new("core-t126-ws");
    let secret = "CORE_MCP_ENV_SECRET_SENTINEL_9c4e1a";

    let attached_eff = EffectiveSettings {
        auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
        mcp_servers: EffectiveSetting::provider_reported(vec![AttachedMcpServer {
            name: "docs".into(),
            attached: true,
            tool_count: 5,
            runs_outside_provider_sandbox: true,
        }]),
        approval_behavior: EffectiveSetting::for_approval_with_mcp(
            ApprovalPolicy::Interactive,
            Some("untrusted".into()),
            McpAllowEnforcer::Dolgorae,
        ),
        ..EffectiveSettings::default()
    };
    let drv_ok = ConfigurableDriver::new("drv-ok", true, attached_eff);
    let drv_unverified = ConfigurableDriver::new(
        "drv-unv",
        true,
        EffectiveSettings {
            auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
            ..EffectiveSettings::default()
        },
    );
    let drv_no_mcp = ConfigurableDriver::without_mcp_injection(
        "drv-nomcp",
        true,
        EffectiveSettings {
            auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
            ..EffectiveSettings::default()
        },
    );
    let drv_no_attach_ver = ConfigurableDriver::without_caller_mcp_attach_verification(
        "drv-noattach",
        true,
        EffectiveSettings {
            auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
            ..EffectiveSettings::default()
        },
    );
    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![
            Arc::clone(&drv_ok) as Arc<dyn AgentDriver>,
            Arc::clone(&drv_unverified) as Arc<dyn AgentDriver>,
            Arc::clone(&drv_no_mcp) as Arc<dyn AgentDriver>,
            Arc::clone(&drv_no_attach_ver) as Arc<dyn AgentDriver>,
        ],
    )
    .await
    .expect("engine");

    // 1. Validation failures -> 400 BAD_REQUEST without echoing env secret.
    let valid_entry = McpServerInjection {
        name: "docs".into(),
        command: PathBuf::from("/usr/local/bin/mcp-docs"),
        args: vec!["--stdio".into()],
        env: BTreeMap::from([("SECRET_KEY".into(), secret.into())]),
    };
    for bad_name in ["", "  ", " docs", INTERNAL_MAILBOX_MCP_SERVER] {
        let mut r = base_req(ws.path(), "drv-ok", AccessMode::ReadOnly);
        let mut e = valid_entry.clone();
        e.name = bad_name.into();
        r.mcp_servers = vec![e];
        let err = engine
            .create_session(&CallerContext::ExternalHost, r)
            .await
            .expect_err("bad name");
        assert_eq!(err.code, ErrorCode::BadRequest);
        assert!(!err.message.contains(secret));
    }
    {
        let mut r = base_req(ws.path(), "drv-ok", AccessMode::ReadOnly);
        r.mcp_servers = vec![valid_entry.clone(), valid_entry.clone()];
        let err = engine
            .create_session(&CallerContext::ExternalHost, r)
            .await
            .expect_err("duplicate");
        assert_eq!(err.code, ErrorCode::BadRequest);
    }
    {
        let mut r = base_req(ws.path(), "drv-ok", AccessMode::ReadOnly);
        let mut e = valid_entry.clone();
        e.env.insert("BAD=KEY".into(), secret.into());
        r.mcp_servers = vec![e];
        let err = engine
            .create_session(&CallerContext::ExternalHost, r)
            .await
            .expect_err("bad env key");
        assert_eq!(err.code, ErrorCode::BadRequest);
        assert!(!err.message.contains(secret));
    }

    // 2. Driver without MCP injection support or without attach verification -> 501 DRIVER_UNSUPPORTED.
    {
        let mut r = base_req(ws.path(), "drv-nomcp", AccessMode::ReadOnly);
        r.mcp_servers = vec![valid_entry.clone()];
        let err = engine
            .create_session(&CallerContext::ExternalHost, r)
            .await
            .expect_err("no mcp injection");
        assert_eq!(err.code, ErrorCode::DriverUnsupported);
        assert_eq!(drv_no_mcp.starts.load(Ordering::SeqCst), 0);
    }
    {
        let mut r = base_req(ws.path(), "drv-noattach", AccessMode::ReadOnly);
        r.mcp_servers = vec![valid_entry.clone()];
        r.require_mcp_attach_verification = Some(true);
        let err = engine
            .create_session(&CallerContext::ExternalHost, r)
            .await
            .expect_err("explicit true without attach verification");
        assert_eq!(err.code, ErrorCode::DriverUnsupported);
        assert_eq!(
            drv_no_attach_ver.starts.load(Ordering::SeqCst),
            0,
            "driver without caller MCP attach verification must fail 501 before spawning child when explicitly required"
        );
    }
    {
        let mut r = base_req(ws.path(), "drv-unv", AccessMode::ReadOnly);
        r.mcp_servers = vec![valid_entry.clone()];
        let err = engine
            .create_session(&CallerContext::ExternalHost, r)
            .await
            .expect_err("unverified attach");
        assert_eq!(err.code, ErrorCode::DriverUnsupported);
        assert_eq!(drv_unverified.closes.load(Ordering::SeqCst), 1);
    }

    // 3. Happy path under captured tracing subscriber: check snapshot, events, logs, SQLite DB, resume & ScopedActor block.
    let captured_logs = Arc::new(Mutex::new(Vec::<String>::new()));
    let subscriber = CaptureSubscriber {
        lines: Arc::clone(&captured_logs),
    };
    let dispatch = tracing::Dispatch::new(subscriber);
    let _guard = tracing::dispatcher::set_default(&dispatch);

    let mut ok_req = base_req(ws.path(), "drv-ok", AccessMode::WorkspaceWrite);
    ok_req.allow_delegation = true;
    ok_req.mcp_servers = vec![valid_entry.clone()];
    let snap = engine
        .create_session(&CallerContext::ExternalHost, ok_req)
        .await
        .expect("create session with caller mcp");
    assert_eq!(
        snap.effective_settings.mcp_servers,
        EffectiveSetting::provider_reported(vec![AttachedMcpServer {
            name: "docs".into(),
            attached: true,
            tool_count: 5,
            runs_outside_provider_sandbox: true,
        }])
    );
    assert_eq!(
        snap.effective_settings
            .approval_behavior
            .value
            .as_ref()
            .expect("ab")
            .mcp_allow_enforcer,
        Some(McpAllowEnforcer::Dolgorae)
    );
    // Verify AQUARIUM_CONTEXT + caller env were delivered to launch-only SessionSpec.
    let launched = drv_ok.last_spec.lock().unwrap().clone().expect("spec");
    let launched_docs = launched
        .mcp_servers
        .iter()
        .find(|s| s.name == "docs")
        .expect("docs injected");
    assert_eq!(
        launched_docs.env.get("SECRET_KEY").map(String::as_str),
        Some(secret)
    );
    assert!(
        launched_docs
            .env
            .contains_key(dolgorae_core::AQUARIUM_CONTEXT_ENV)
    );

    // ScopedActor cannot attach caller-supplied mcp_servers (403 FORBIDDEN_SCOPE).
    let tok = engine
        .mint_actor_token(&CallerContext::ExternalHost, &snap.session_id)
        .await
        .expect("mint token");
    let actor_scope = engine
        .authenticate_actor_token(&tok)
        .await
        .expect("auth actor");
    let mut scoped_req = base_req(ws.path(), "drv-ok", AccessMode::ReadOnly);
    scoped_req.parent_session_id = Some(snap.session_id.clone());
    scoped_req.mcp_servers = vec![valid_entry.clone()];
    let scoped_err = engine
        .create_session(&CallerContext::ScopedActor(actor_scope), scoped_req)
        .await
        .expect_err("scoped actor cannot attach mcp_servers");
    assert_eq!(scoped_err.code, ErrorCode::ForbiddenScope);

    // Denied interaction preserves mcp_allow_enforcer on reload.
    let tx = drv_ok.sender();
    tx.send(NormalizedEvent::InteractionRequested {
        request: InteractionRequest::new(
            "int-126",
            "turn-1",
            InteractionKind::UserQuestion {
                questions: vec![UserQuestionItem {
                    id: "q1".into(),
                    header: None,
                    question: "Confirm?".into(),
                    options: vec![],
                    allows_other: false,
                    is_secret: false,
                }],
            },
            "item/tool/requestUserInput",
            "Confirm?",
            vec![DecisionOption::new(
                "deny_once",
                "Deny",
                DecisionKind::DenyOnce,
            )],
        ),
    })
    .await
    .expect("emit req");
    tx.send(NormalizedEvent::interaction_resolved(
        "int-126".to_owned(),
        "turn-1".to_owned(),
        Some("deny_once".into()),
    ))
    .await
    .expect("emit res");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let reloaded = loop {
        let snap_now = engine
            .get_session(&CallerContext::ExternalHost, &snap.session_id)
            .await
            .expect("reload");
        if snap_now
            .effective_settings
            .approval_behavior
            .value
            .as_ref()
            .is_some_and(|ab| ab.denied_interactions_count == 1)
        {
            break snap_now;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for denied_interactions_count == 1"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    let ab = reloaded
        .effective_settings
        .approval_behavior
        .value
        .as_ref()
        .expect("ab");
    assert_eq!(ab.denied_interactions_count, 1);
    assert_eq!(ab.mcp_allow_enforcer, Some(McpAllowEnforcer::Dolgorae));

    // Resume succeeds with empty caller mcp_servers (launch-time only) and reports value = [].
    let resumed = engine
        .resume_session(
            &CallerContext::ExternalHost,
            &snap.session_id,
            ResumeSessionRequest::default(),
        )
        .await
        .expect("resume succeeds");
    assert_eq!(resumed.session_id, snap.session_id);
    assert_eq!(
        resumed.effective_settings.mcp_servers,
        EffectiveSetting::dolgorae_enforced(Vec::new())
    );

    // Exhaustive secret redaction check across snapshot, events, logs, and SQLite DB files.
    let snap_json = serde_json::to_string(&reloaded).unwrap();
    assert!(!snap_json.contains(secret), "secret leaked in snapshot");
    let timeline = engine
        .get_timeline(&CallerContext::ExternalHost, &snap.session_id, None, 100)
        .await
        .expect("timeline");
    let timeline_json = serde_json::to_string(&timeline).unwrap();
    assert!(!timeline_json.contains(secret), "secret leaked in events");
    let all_logs = captured_logs.lock().unwrap().join("\n");
    assert!(!all_logs.contains(secret), "secret leaked in tracing logs");
    for entry in fs::read_dir(home.path()).expect("read home") {
        let p = entry.expect("entry").path();
        if p.is_file() {
            let raw = fs::read(&p).expect("read db file");
            assert!(
                !raw.windows(secret.len()).any(|w| w == secret.as_bytes()),
                "secret leaked into persisted file {}",
                p.display()
            );
        }
    }
}

#[tokio::test]
async fn task135_read_roots_validation_canonicalization_scope_and_resume() {
    let home = TestTempDir::new("t135-home");
    let ws = TestTempDir::new("t135-ws");
    let ro_a = TestTempDir::new("t135-ro-a");
    let ro_b = TestTempDir::new("t135-ro-b");
    let sub_dir = ws.path().join("sub-ro");
    fs::create_dir_all(&sub_dir).expect("mkdir sub");
    let regular_file = ws.path().join("not-a-dir.txt");
    fs::write(&regular_file, "hello").expect("write file");
    let missing_dir = ws.path().join("does-not-exist-135");

    let ro_a_canon = fs::canonicalize(ro_a.path())
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let ro_b_canon = fs::canonicalize(ro_b.path())
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let sub_canon = fs::canonicalize(&sub_dir)
        .unwrap()
        .to_string_lossy()
        .into_owned();

    // Symlink inside workspace pointing outside workspace (for symlink-safe ScopedActor test)
    // and symlink alias pointing to ro_a (for deduplication test).
    #[cfg(unix)]
    let (escape_link, alias_link) = {
        let esc = ws.path().join("escape-link");
        std::os::unix::fs::symlink(ro_a.path(), &esc).expect("symlink escape");
        let alias = ws.path().join("ro-a-alias");
        std::os::unix::fs::symlink(ro_a.path(), &alias).expect("symlink alias");
        (esc, alias)
    };

    let drv_supported = ConfigurableDriver::new(
        "drv-ro-ok",
        true,
        EffectiveSettings {
            auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
            read_scope: EffectiveSetting::provider_reported(ReadScope::WorkspaceOnly),
            read_roots: EffectiveSetting::dolgorae_enforced(vec![
                ro_a_canon.clone(),
                ro_b_canon.clone(),
            ]),
            ..EffectiveSettings::default()
        },
    );
    *drv_supported.read_roots_feature.lock().unwrap() = Some(true);

    let drv_no_native = ConfigurableDriver::new(
        "drv-no-ro",
        true,
        EffectiveSettings {
            auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
            read_scope: EffectiveSetting::unverified_null(),
            read_roots: EffectiveSetting::unverified_null(),
            ..EffectiveSettings::default()
        },
    );
    *drv_no_native.read_roots_feature.lock().unwrap() = Some(false);

    let drv_unported = ConfigurableDriver::new(
        "drv-unported",
        false,
        EffectiveSettings {
            auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
            ..EffectiveSettings::default()
        },
    );

    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![
            Arc::clone(&drv_supported) as Arc<dyn AgentDriver>,
            Arc::clone(&drv_no_native) as Arc<dyn AgentDriver>,
            Arc::clone(&drv_unported) as Arc<dyn AgentDriver>,
        ],
    )
    .await
    .expect("engine");

    // 1. Invalid read_roots fail pre-spawn with 400 BAD_REQUEST (missing, regular file, empty/whitespace).
    for bad in [
        missing_dir.to_string_lossy().into_owned(),
        regular_file.to_string_lossy().into_owned(),
        String::new(),
        "   ".to_owned(),
    ] {
        let mut req = base_req(ws.path(), "drv-ro-ok", AccessMode::WorkspaceWrite);
        req.constraints.read_roots = Some(Constraint::optional(vec![bad.clone()]));
        let err = engine
            .create_session(&CallerContext::ExternalHost, req)
            .await
            .expect_err("bad read_root must fail");
        assert_eq!(err.code, ErrorCode::BadRequest, "bad read_root={bad:?}");
    }
    assert_eq!(drv_supported.starts.load(Ordering::SeqCst), 0);

    // 2. Supported driver: canonicalize, deduplicate (including symlink alias), and report read_roots & read_scope
    //    in both WorkspaceWrite and ReadOnly modes, plus resume re-verification.
    for access in [AccessMode::WorkspaceWrite, AccessMode::ReadOnly] {
        let mut raw_roots = vec![
            ro_a.path().to_string_lossy().into_owned(),
            ro_b.path().to_string_lossy().into_owned(),
            ro_a.path().to_string_lossy().into_owned(),
        ];
        #[cfg(unix)]
        raw_roots.push(alias_link.to_string_lossy().into_owned());

        let mut req = base_req(ws.path(), "drv-ro-ok", access);
        req.constraints.read_roots = Some(Constraint::required(raw_roots));
        req.constraints.read_scope = Some(Constraint::required(ReadScope::WorkspaceOnly));
        let snap = engine
            .create_session(&CallerContext::ExternalHost, req)
            .await
            .expect("supported read_roots succeeds");
        assert_eq!(
            snap.effective_settings.read_roots,
            EffectiveSetting::dolgorae_enforced(vec![ro_a_canon.clone(), ro_b_canon.clone()])
        );
        assert_eq!(
            snap.effective_settings.read_scope,
            EffectiveSetting::provider_reported(ReadScope::WorkspaceOnly)
        );
        let launched = drv_supported
            .last_spec
            .lock()
            .unwrap()
            .clone()
            .expect("spec");
        assert_eq!(
            launched.constraints.read_roots.expect("rr").value,
            vec![ro_a_canon.clone(), ro_b_canon.clone()]
        );

        let resumed = engine
            .resume_session(
                &CallerContext::ExternalHost,
                &snap.session_id,
                ResumeSessionRequest::default(),
            )
            .await
            .expect("resume preserves canonical read_roots");
        assert_eq!(
            resumed.effective_settings.read_roots,
            EffectiveSetting::dolgorae_enforced(vec![ro_a_canon.clone(), ro_b_canon.clone()])
        );
        let resume_spec = drv_supported
            .last_resume_spec
            .lock()
            .unwrap()
            .clone()
            .expect("resume spec");
        assert_eq!(
            resume_spec.constraints.read_roots.expect("rr").value,
            vec![ro_a_canon.clone(), ro_b_canon.clone()]
        );
        engine
            .close_session(&CallerContext::ExternalHost, &snap.session_id)
            .await
            .expect("close");
    }

    // 3. Driver advertising features.read_roots == Some(false): pre-spawn 501 on required: true
    //    in both WorkspaceWrite and ReadOnly modes, and unverified on required: false (start + resume).
    for access in [AccessMode::WorkspaceWrite, AccessMode::ReadOnly] {
        let mut req_fail = base_req(ws.path(), "drv-no-ro", access);
        req_fail.constraints.read_roots = Some(Constraint::required(vec![
            ro_a.path().to_string_lossy().into_owned(),
        ]));
        let err = engine
            .create_session(&CallerContext::ExternalHost, req_fail)
            .await
            .expect_err("required read_roots on unsupported driver fails");
        assert_eq!(err.code, ErrorCode::DriverUnsupported);
    }
    assert_eq!(
        drv_no_native.starts.load(Ordering::SeqCst),
        0,
        "pre-spawn gate must block before spawning driver"
    );

    let mut req_opt = base_req(ws.path(), "drv-no-ro", AccessMode::WorkspaceWrite);
    req_opt.constraints.read_roots = Some(Constraint::optional(vec![
        ro_a.path().to_string_lossy().into_owned(),
    ]));
    let snap_opt = engine
        .create_session(&CallerContext::ExternalHost, req_opt)
        .await
        .expect("optional read_roots proceeds unverified");
    assert_eq!(
        snap_opt.effective_settings.read_roots,
        EffectiveSetting::unverified_null()
    );
    assert_eq!(
        snap_opt.effective_settings.read_scope,
        EffectiveSetting::unverified_null()
    );
    let resumed_opt = engine
        .resume_session(
            &CallerContext::ExternalHost,
            &snap_opt.session_id,
            ResumeSessionRequest::default(),
        )
        .await
        .expect("resume optional read_roots");
    assert_eq!(
        resumed_opt.effective_settings.read_roots,
        EffectiveSetting::unverified_null()
    );
    engine
        .close_session(&CallerContext::ExternalHost, &snap_opt.session_id)
        .await
        .expect("close opt");

    // 4. Persisted required: true read_roots also fails pre-spawn on resume if driver flips to read_roots: Some(false).
    let mut req_flip = base_req(ws.path(), "drv-ro-ok", AccessMode::ReadOnly);
    req_flip.constraints.read_roots = Some(Constraint::required(vec![
        ro_a.path().to_string_lossy().into_owned(),
        ro_b.path().to_string_lossy().into_owned(),
    ]));
    let snap_flip = engine
        .create_session(&CallerContext::ExternalHost, req_flip)
        .await
        .expect("create before flip");
    let starts_before_flip = drv_supported.starts.load(Ordering::SeqCst);
    *drv_supported.read_roots_feature.lock().unwrap() = Some(false);
    let flip_err = engine
        .resume_session(
            &CallerContext::ExternalHost,
            &snap_flip.session_id,
            ResumeSessionRequest::default(),
        )
        .await
        .expect_err("resume must fail pre-spawn when driver drops read_roots");
    assert_eq!(flip_err.code, ErrorCode::DriverUnsupported);
    assert_eq!(
        drv_supported.starts.load(Ordering::SeqCst),
        starts_before_flip
    );
    *drv_supported.read_roots_feature.lock().unwrap() = Some(true);
    engine
        .close_session(&CallerContext::ExternalHost, &snap_flip.session_id)
        .await
        .expect("close flip");

    // 5. Unported driver (features.read_roots == None): required: true cleans up driver & fails 501;
    //    empty [] or omitted read_roots succeeds with dolgorae_enforced([]).
    let mut req_unp = base_req(ws.path(), "drv-unported", AccessMode::WorkspaceWrite);
    req_unp.constraints.read_roots = Some(Constraint::required(vec![
        ro_a.path().to_string_lossy().into_owned(),
    ]));
    let unp_err = engine
        .create_session(&CallerContext::ExternalHost, req_unp)
        .await
        .expect_err("unported driver fails required read_roots");
    assert_eq!(unp_err.code, ErrorCode::DriverUnsupported);
    assert_eq!(drv_unported.closes.load(Ordering::SeqCst), 1);

    let mut req_empty = base_req(ws.path(), "drv-unported", AccessMode::ReadOnly);
    req_empty.constraints.read_roots = Some(Constraint::required(Vec::new()));
    let snap_empty = engine
        .create_session(&CallerContext::ExternalHost, req_empty)
        .await
        .expect("empty read_roots succeeds");
    assert_eq!(
        snap_empty.effective_settings.read_roots,
        EffectiveSetting::dolgorae_enforced(Vec::new())
    );

    // 6. ScopedActor: outside directory & symlink escape rejected with 403 FORBIDDEN_SCOPE;
    //    in-workspace subdir allowed.
    let mut parent_req = base_req(ws.path(), "drv-unported", AccessMode::ReadOnly);
    parent_req.allow_delegation = true;
    let parent = engine
        .create_session(&CallerContext::ExternalHost, parent_req)
        .await
        .expect("parent");
    assert_eq!(
        parent.effective_settings.read_roots,
        EffectiveSetting::dolgorae_enforced(Vec::new())
    );
    let tok = engine
        .mint_actor_token(&CallerContext::ExternalHost, &parent.session_id)
        .await
        .expect("mint");
    let scope = engine.authenticate_actor_token(&tok).await.expect("auth");

    let mut esc_direct = base_req(ws.path(), "drv-ro-ok", AccessMode::ReadOnly);
    esc_direct.parent_session_id = Some(parent.session_id.clone());
    esc_direct.constraints.read_roots = Some(Constraint::optional(vec![
        ro_a.path().to_string_lossy().into_owned(),
    ]));
    assert_eq!(
        engine
            .create_session(&CallerContext::ScopedActor(scope.clone()), esc_direct)
            .await
            .expect_err("direct escape")
            .code,
        ErrorCode::ForbiddenScope
    );

    #[cfg(unix)]
    {
        let mut esc_sym = base_req(ws.path(), "drv-ro-ok", AccessMode::ReadOnly);
        esc_sym.parent_session_id = Some(parent.session_id.clone());
        esc_sym.constraints.read_roots = Some(Constraint::optional(vec![
            escape_link.to_string_lossy().into_owned(),
        ]));
        assert_eq!(
            engine
                .create_session(&CallerContext::ScopedActor(scope.clone()), esc_sym)
                .await
                .expect_err("symlink escape")
                .code,
            ErrorCode::ForbiddenScope
        );
    }

    *drv_supported.effective.lock().unwrap() = EffectiveSettings {
        auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
        read_scope: EffectiveSetting::provider_reported(ReadScope::WorkspaceOnly),
        read_roots: EffectiveSetting::dolgorae_enforced(vec![sub_canon.clone()]),
        ..EffectiveSettings::default()
    };
    let mut scoped_ok = base_req(ws.path(), "drv-ro-ok", AccessMode::ReadOnly);
    scoped_ok.parent_session_id = Some(parent.session_id.clone());
    scoped_ok.constraints.read_roots = Some(Constraint::required(vec![
        sub_dir.to_string_lossy().into_owned(),
    ]));
    let child = engine
        .create_session(&CallerContext::ScopedActor(scope), scoped_ok)
        .await
        .expect("in-workspace read_root allowed for scoped actor");
    assert_eq!(
        child.effective_settings.read_roots,
        EffectiveSetting::dolgorae_enforced(vec![sub_canon])
    );
}

#[tokio::test]
async fn task136_durable_tool_activity_records_read_write_web_mcp_legacy_and_denied() {
    let home = TestTempDir::new("t136-home");
    let ws = TestTempDir::new("t136-ws");
    let drv = ConfigurableDriver::new(
        "drv-t136",
        true,
        EffectiveSettings {
            auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
            ..EffectiveSettings::default()
        },
    );
    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![Arc::clone(&drv) as Arc<dyn AgentDriver>],
    )
    .await
    .expect("core engine");

    let snap = engine
        .create_session(
            &CallerContext::ExternalHost,
            base_req(ws.path(), "drv-t136", AccessMode::WorkspaceWrite),
        )
        .await
        .expect("create session");
    let sid = snap.session_id.clone();
    let (_, mut live_rx) = engine
        .subscribe_events(&CallerContext::ExternalHost, &sid, None)
        .await
        .expect("subscribe");
    let tx = drv.sender();

    // 1. Native file read (paths_read populated, paths_written empty).
    tx.send(
        NormalizedEvent::tool_activity(
            "t1".into(),
            "it-read".into(),
            "command_execution",
            ToolActivityStatus::Completed,
            Some("read files".into()),
            Some("cat README.md".into()),
            Some(0),
            Vec::new(),
        )
        .with_tool_details(ToolActivityDetails {
            paths_read: vec!["README.md".into(), "docs/specs/README.md".into()],
            outcome: Some(ToolActivityOutcome::Completed),
            ..Default::default()
        }),
    )
    .await
    .unwrap();

    // 2. Native file write (paths_written kept apart from paths_read; legacy paths kept).
    tx.send(
        NormalizedEvent::tool_activity(
            "t1".into(),
            "it-write".into(),
            "file_change",
            ToolActivityStatus::Completed,
            Some("renamed module".into()),
            None,
            None,
            vec!["src/old.rs".into()],
        )
        .with_tool_details(ToolActivityDetails {
            paths_written: vec!["src/old.rs".into(), "src/new.rs".into()],
            outcome: Some(ToolActivityOutcome::Completed),
            ..Default::default()
        }),
    )
    .await
    .unwrap();

    // 3. Web search with explicit valid RFC 3339 driver timestamp (fractional + offset).
    tx.send(
        NormalizedEvent::tool_activity(
            "t1".into(),
            "it-web".into(),
            "web_search",
            ToolActivityStatus::Completed,
            Some("sqlite wal".into()),
            None,
            None,
            Vec::new(),
        )
        .with_tool_details(ToolActivityDetails {
            query: Some("sqlite wal".into()),
            urls: vec![
                "https://sqlite.org/wal.html".into(),
                "https://docs.rs/rusqlite".into(),
            ],
            outcome: Some(ToolActivityOutcome::Completed),
            timestamp: Some("2026-12-04T12:00:00.250+09:00".into()),
            ..Default::default()
        }),
    )
    .await
    .unwrap();

    // 3b. Malformed/invalid RFC 3339 driver timestamps fall back to durable created_at.
    for (item_id, bad_ts) in [
        ("it-bad-ts-str", "not-a-timestamp"),
        ("it-bad-ts-cal", "2026-02-30T12:00:00Z"),
    ] {
        tx.send(
            NormalizedEvent::tool_activity(
                "t1".into(),
                item_id.into(),
                "shell",
                ToolActivityStatus::Completed,
                Some("ok".into()),
                None,
                Some(0),
                Vec::new(),
            )
            .with_tool_details(ToolActivityDetails {
                timestamp: Some(bad_ts.into()),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    }

    // 4. MCP tool call with mcp_server & tool_name.
    tx.send(
        NormalizedEvent::tool_activity(
            "t1".into(),
            "it-mcp".into(),
            "lookup_spec",
            ToolActivityStatus::Completed,
            Some("found".into()),
            None,
            None,
            Vec::new(),
        )
        .with_tool_details(ToolActivityDetails {
            mcp_server: Some("docs_mcp".into()),
            outcome: Some(ToolActivityOutcome::Completed),
            ..Default::default()
        }),
    )
    .await
    .unwrap();

    // 5. Legacy minimal ToolActivity (no details) keeps all 7 legacy fields + derives outcome/timestamp.
    tx.send(NormalizedEvent::tool_activity(
        "t1".into(),
        "it-legacy".into(),
        "shell",
        ToolActivityStatus::Failed,
        Some("exit 2".into()),
        Some("false".into()),
        Some(2),
        vec!["Cargo.toml".into()],
    ))
    .await
    .unwrap();

    // 6. Ephemeral Delta must NOT create a durable tool_activity row.
    tx.send(NormalizedEvent::tool_activity(
        "t1".into(),
        "it-delta".into(),
        "command_execution",
        ToolActivityStatus::Delta,
        Some("streaming chunk".into()),
        None,
        None,
        Vec::new(),
    ))
    .await
    .unwrap();

    // 7. Auto-denied interactions across FileChangeApproval (with diff), McpElicitation (with schema),
    //    UserQuestion (secret), PermissionRequest, and Unsupported (with secret payload).
    let std_opts = DecisionOption::list(&[
        ("allow_once", "Allow", DecisionKind::AllowOnce),
        ("deny_once", "Deny", DecisionKind::DenyOnce),
        ("cancel", "Cancel", DecisionKind::Cancel),
    ]);
    let auto_denied_reqs = vec![
        InteractionRequest::new(
            "auto-fc",
            "t1",
            InteractionKind::FileChangeApproval {
                changes: vec![FileChangeEntry::new(
                    "  src/a.rs  ",
                    Some(" src/b.rs ".into()),
                    "update",
                    Some("SECRET_UNIFIED_DIFF_TEXT".into()),
                )],
                reason: Some("outside workspace".into()),
            },
            "item/fileChange/requestApproval",
            "Approve 1 file change",
            std_opts.clone(),
        ),
        InteractionRequest::new(
            "auto-mcp",
            "t1",
            InteractionKind::McpElicitation {
                server_name: "vault_mcp".into(),
                message: "Confirm vault scope".into(),
                requested_schema: Some(json!({"secret_schema_marker": "MUST_NOT_LEAK"})),
            },
            "mcpServer/elicitation/request",
            "MCP elicitation from vault_mcp",
            std_opts.clone(),
        ),
        {
            let mut q = InteractionRequest::new(
                "auto-secret-q",
                "t1",
                InteractionKind::UserQuestion {
                    questions: vec![UserQuestionItem {
                        id: "q1".into(),
                        header: Some("API Secret".into()),
                        question: "RAW_SECRET_PROMPT_VALUE".into(),
                        options: Vec::new(),
                        allows_other: true,
                        is_secret: true,
                    }],
                },
                "item/tool/requestUserInput",
                "Secret question",
                std_opts.clone(),
            );
            q.protected = true;
            q
        },
        InteractionRequest::new(
            "auto-unsup",
            "t1",
            InteractionKind::Unsupported {
                original_kind: "vendor/customOp".into(),
                reason: Some("unmapped".into()),
                payload: json!({"opaque_secret": "RAW_UNSUPPORTED_SECRET"}),
            },
            "vendor/customOp",
            "Unsupported vendor op",
            std_opts.clone(),
        ),
    ];
    for req in auto_denied_reqs {
        let iid = req.interaction_id.clone();
        tx.send(NormalizedEvent::InteractionRequested { request: req })
            .await
            .unwrap();
        tx.send(NormalizedEvent::interaction_resolved(
            iid,
            "t1".into(),
            Some("deny_once".into()),
        ))
        .await
        .unwrap();
    }

    // 8. Interactive user-denied CommandApproval (Pending branch) + allow_once + cancel (non-denied).
    let cmd_req = InteractionRequest::new(
        "user-deny-cmd",
        "t1",
        InteractionKind::CommandApproval {
            command: vec!["rm".into(), "-rf".into(), "/etc".into()],
            cwd: Some("/tmp".into()),
            reason: Some("dangerous command".into()),
        },
        "item/commandExecution/requestApproval",
        "Run command: rm -rf /etc",
        std_opts.clone(),
    );
    tx.send(NormalizedEvent::InteractionRequested { request: cmd_req })
        .await
        .unwrap();
    let allow_req = InteractionRequest::new(
        "user-allow-perm",
        "t1",
        InteractionKind::PermissionRequest {
            permissions: vec!["filesystem:read:/tmp".into()],
            reason: None,
        },
        "item/permissions/requestApproval",
        "Permission grant",
        std_opts.clone(),
    );
    tx.send(NormalizedEvent::InteractionRequested { request: allow_req })
        .await
        .unwrap();
    let cancel_req = InteractionRequest::new(
        "user-cancel-perm",
        "t1",
        InteractionKind::PermissionRequest {
            permissions: vec!["network:read".into()],
            reason: None,
        },
        "item/permissions/requestApproval",
        "Cancel permission",
        std_opts.clone(),
    );
    tx.send(NormalizedEvent::InteractionRequested {
        request: cancel_req,
    })
    .await
    .unwrap();

    // Wait for all three pending interactions to persist.
    let pending_list = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let list = engine
                .list_interactions(
                    &CallerContext::ExternalHost,
                    &sid,
                    Some(InteractionStatus::Pending),
                )
                .await
                .unwrap();
            if list.interactions.len() == 3 {
                return list;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("three pending interactions");

    // Deny `user-deny-cmd` via answer_interaction and verify cursor/revision stamp invariant.
    let deny_rec = pending_list
        .interactions
        .iter()
        .find(|i| i.interaction_id == "user-deny-cmd")
        .unwrap();
    let deny_resp = engine
        .answer_interaction(
            &CallerContext::ExternalHost,
            &sid,
            "user-deny-cmd",
            AnswerInteractionRequest {
                turn_id: "t1".into(),
                session_generation: deny_rec.session_generation,
                expected_interaction_revision: pending_list.interaction_revision,
                expected_session_revision: Some(pending_list.session_revision),
                decision_id: "deny_once".into(),
                answers: BTreeMap::new(),
                payload: Some(json!({"secret_user_note": "USER_ANSWER_SECRET"})),
            },
        )
        .await
        .expect("deny answer");
    assert_eq!(
        deny_resp.head_cursor.value(),
        deny_resp.session_revision,
        "head_cursor must match final post-tool_activity revision"
    );
    assert_eq!(
        deny_resp.session_revision,
        deny_resp.interaction_revision + 1,
        "denied answer appends interaction_resolved (C) + tool_activity (C+1)"
    );

    // Allow `user-allow-perm` and cancel `user-cancel-perm` -> neither produces a denied tool_activity.
    let after_deny = engine
        .list_interactions(
            &CallerContext::ExternalHost,
            &sid,
            Some(InteractionStatus::Pending),
        )
        .await
        .unwrap();
    let allow_rec = after_deny
        .interactions
        .iter()
        .find(|i| i.interaction_id == "user-allow-perm")
        .unwrap();
    let allow_resp = engine
        .answer_interaction(
            &CallerContext::ExternalHost,
            &sid,
            "user-allow-perm",
            AnswerInteractionRequest {
                turn_id: "t1".into(),
                session_generation: allow_rec.session_generation,
                expected_interaction_revision: after_deny.interaction_revision,
                expected_session_revision: Some(after_deny.session_revision),
                decision_id: "allow_once".into(),
                answers: BTreeMap::new(),
                payload: None,
            },
        )
        .await
        .expect("allow answer");
    assert_eq!(allow_resp.session_revision, allow_resp.interaction_revision);

    let after_allow = engine
        .list_interactions(
            &CallerContext::ExternalHost,
            &sid,
            Some(InteractionStatus::Pending),
        )
        .await
        .unwrap();
    let cancel_rec = after_allow
        .interactions
        .iter()
        .find(|i| i.interaction_id == "user-cancel-perm")
        .unwrap();
    let cancel_resp = engine
        .answer_interaction(
            &CallerContext::ExternalHost,
            &sid,
            "user-cancel-perm",
            AnswerInteractionRequest {
                turn_id: "t1".into(),
                session_generation: cancel_rec.session_generation,
                expected_interaction_revision: after_allow.interaction_revision,
                expected_session_revision: Some(after_allow.session_revision),
                decision_id: "cancel".into(),
                answers: BTreeMap::new(),
                payload: None,
            },
        )
        .await
        .expect("cancel answer");
    // Resolving the final pending interaction transitions `blocked(permission)` -> `working`
    // and emits a durable `activity_status_changed` event (+1 revision beyond interaction_revision).
    assert_eq!(
        cancel_resp.session_revision,
        cancel_resp.interaction_revision + 1
    );

    // 9. Concurrent race-upgrade branch on a second session where driver emits
    //    InteractionResolved(None) before commit_interaction_answer runs.
    *drv.race_db_path.lock().unwrap() = Some(home.path().join("state.db"));
    let race_snap = engine
        .create_session(
            &CallerContext::ExternalHost,
            base_req(ws.path(), "drv-t136", AccessMode::ReadOnly),
        )
        .await
        .expect("create race session");
    let race_sid = race_snap.session_id.clone();
    let race_tx = drv.sender();
    let race_req = InteractionRequest::new(
        "race-deny-perm",
        "turn-1",
        InteractionKind::PermissionRequest {
            permissions: vec!["filesystem:write:/etc".into()],
            reason: Some("system write".into()),
        },
        "item/permissions/requestApproval",
        "Race permission",
        std_opts,
    );
    race_tx
        .send(NormalizedEvent::InteractionRequested { request: race_req })
        .await
        .unwrap();
    let race_rec = wait_for_pending_interaction(&engine, &race_sid, "race-deny-perm").await;
    let race_resp = engine
        .answer_interaction(
            &CallerContext::ExternalHost,
            &race_sid,
            "race-deny-perm",
            AnswerInteractionRequest {
                turn_id: race_rec.turn_id,
                session_generation: race_rec.session_generation,
                expected_interaction_revision: race_rec.interaction_revision,
                expected_session_revision: Some(race_rec.session_revision),
                decision_id: "deny_once".into(),
                answers: BTreeMap::new(),
                payload: None,
            },
        )
        .await
        .expect("race deny answer");
    assert_eq!(race_resp.head_cursor.value(), race_resp.session_revision);
    assert!(race_resp.session_revision > race_resp.interaction_revision);
    let race_tl = engine
        .get_timeline(&CallerContext::ExternalHost, &race_sid, None, 50)
        .await
        .expect("race timeline");
    let race_den = race_tl
        .items
        .iter()
        .find(|it| {
            it.kind == "tool_activity"
                && it.payload.as_ref().unwrap()["item_id"] == "interaction:race-deny-perm"
        })
        .expect("race denied tool_activity")
        .payload
        .as_ref()
        .unwrap();
    assert_eq!(race_den["outcome"], json!("denied"));
    assert_eq!(race_den["denied"]["kind"], json!("permission_request"));
    assert_eq!(
        race_den["denied"]["requested"],
        json!("filesystem:write:/etc")
    );

    // Collect live events to verify ephemeral tool_delta and cursor-ordered broadcast.
    let mut live_events = Vec::new();
    while let Ok(ev) = live_rx.try_recv() {
        live_events.push(ev);
    }
    assert!(
        live_events
            .iter()
            .any(|e| e.event_type == "tool_delta" && e.cursor.is_none()),
        "ephemeral tool_delta must broadcast live without cursor"
    );
    let live_deny_res_pos = live_events
        .iter()
        .position(|e| {
            e.event_type == "interaction_resolved" && e.payload["interaction_id"] == "user-deny-cmd"
        })
        .expect("live interaction_resolved");
    let live_deny_tool_pos = live_events
        .iter()
        .position(|e| {
            e.event_type == "tool_activity" && e.payload["item_id"] == "interaction:user-deny-cmd"
        })
        .expect("live denied tool_activity");
    assert!(live_deny_tool_pos > live_deny_res_pos);
    assert_eq!(
        live_events[live_deny_tool_pos].cursor,
        Some(deny_resp.head_cursor)
    );

    // Query durable timeline and durable event replay.
    let timeline = engine
        .get_timeline(&CallerContext::ExternalHost, &sid, None, 200)
        .await
        .expect("timeline");
    let replay = match engine
        .subscribe_events(&CallerContext::ExternalHost, &sid, Some(Cursor(0)))
        .await
        .expect("replay")
        .0
    {
        ReplayResult::Events(evs) => evs,
        other => panic!("expected events replay, got {other:?}"),
    };
    let tool_items: Vec<_> = timeline
        .items
        .iter()
        .filter(|it| it.kind == "tool_activity")
        .collect();
    let replay_tools: Vec<_> = replay
        .iter()
        .filter(|ev| ev.event_type == "tool_activity")
        .collect();
    assert_eq!(tool_items.len(), replay_tools.len());

    // Ephemeral delta must not appear in durable storage.
    assert!(
        !tool_items
            .iter()
            .any(|it| it.payload.as_ref().unwrap()["item_id"] == "it-delta")
    );
    // Allow/cancel interactions must not emit denied tool_activity.
    assert!(
        !tool_items
            .iter()
            .any(|it| it.payload.as_ref().unwrap()["item_id"] == "interaction:user-allow-perm")
    );
    assert!(
        !tool_items
            .iter()
            .any(|it| it.payload.as_ref().unwrap()["item_id"] == "interaction:user-cancel-perm")
    );

    let find_item = |id: &str| {
        tool_items
            .iter()
            .find(|it| it.payload.as_ref().unwrap()["item_id"] == id)
            .unwrap_or_else(|| panic!("missing durable tool_activity '{id}'"))
    };

    // Check read
    let read_it = find_item("it-read");
    let rp = read_it.payload.as_ref().unwrap();
    assert_eq!(
        rp["paths_read"],
        json!(["README.md", "docs/specs/README.md"])
    );
    assert_eq!(rp["paths_written"], json!([]));
    assert_eq!(rp["outcome"], json!("completed"));
    assert_eq!(rp["timestamp"], json!(read_it.created_at));

    // Check write
    let write_it = find_item("it-write");
    let wp = write_it.payload.as_ref().unwrap();
    assert_eq!(wp["paths"], json!(["src/old.rs"]));
    assert_eq!(wp["paths_read"], json!([]));
    assert_eq!(wp["paths_written"], json!(["src/old.rs", "src/new.rs"]));
    assert_eq!(wp["outcome"], json!("completed"));

    // Check web search (valid RFC 3339 with offset preserved) and malformed timestamp fallbacks.
    let web_it = find_item("it-web");
    let webp = web_it.payload.as_ref().unwrap();
    assert_eq!(webp["tool_name"], json!("web_search"));
    assert_eq!(webp["query"], json!("sqlite wal"));
    assert_eq!(
        webp["urls"],
        json!(["https://sqlite.org/wal.html", "https://docs.rs/rusqlite"])
    );
    assert_eq!(webp["timestamp"], json!("2026-12-04T12:00:00.250+09:00"));
    for bad_id in ["it-bad-ts-str", "it-bad-ts-cal"] {
        let bad_it = find_item(bad_id);
        let badp = bad_it.payload.as_ref().unwrap();
        assert_eq!(
            badp["timestamp"],
            json!(bad_it.created_at),
            "invalid RFC 3339 timestamp for {bad_id} must fall back to created_at"
        );
    }

    // Check MCP call
    let mcp_it = find_item("it-mcp");
    let mcpp = mcp_it.payload.as_ref().unwrap();
    assert_eq!(mcpp["mcp_server"], json!("docs_mcp"));
    assert_eq!(mcpp["tool_name"], json!("lookup_spec"));
    assert_eq!(mcpp["outcome"], json!("completed"));
    assert_eq!(mcpp["timestamp"], json!(mcp_it.created_at));

    // Check legacy 7-field preservation
    let leg_it = find_item("it-legacy");
    let legp = leg_it.payload.as_ref().unwrap();
    assert_eq!(legp["item_id"], json!("it-legacy"));
    assert_eq!(legp["tool_name"], json!("shell"));
    assert_eq!(legp["status"], json!("failed"));
    assert_eq!(legp["summary"], json!("exit 2"));
    assert_eq!(legp["command"], json!("false"));
    assert_eq!(legp["exit_status"], json!(2));
    assert_eq!(legp["paths"], json!(["Cargo.toml"]));
    assert_eq!(legp["outcome"], json!("failed"));
    assert_eq!(legp["timestamp"], json!(leg_it.created_at));
    assert!(legp["denied"].is_null());

    // Check denied records & secret/diff/schema/payload hygiene
    let fc_den = find_item("interaction:auto-fc").payload.as_ref().unwrap();
    assert_eq!(fc_den["status"], json!("failed"));
    assert_eq!(fc_den["outcome"], json!("denied"));
    assert_eq!(fc_den["paths_written"], json!(["src/a.rs", "src/b.rs"]));
    assert_eq!(fc_den["denied"]["kind"], json!("file_change_approval"));

    let mcp_den = find_item("interaction:auto-mcp").payload.as_ref().unwrap();
    assert_eq!(mcp_den["mcp_server"], json!("vault_mcp"));
    assert_eq!(mcp_den["outcome"], json!("denied"));
    assert_eq!(mcp_den["denied"]["kind"], json!("mcp_elicitation"));
    assert_eq!(mcp_den["denied"]["requested"], json!("Confirm vault scope"));

    let secret_q_den = find_item("interaction:auto-secret-q")
        .payload
        .as_ref()
        .unwrap();
    assert_eq!(
        secret_q_den["denied"]["requested"],
        json!("[secret prompt]")
    );

    let unsup_den = find_item("interaction:auto-unsup")
        .payload
        .as_ref()
        .unwrap();
    assert_eq!(unsup_den["denied"]["kind"], json!("unsupported"));
    assert_eq!(unsup_den["denied"]["requested"], json!("vendor/customOp"));

    let cmd_den = find_item("interaction:user-deny-cmd")
        .payload
        .as_ref()
        .unwrap();
    assert_eq!(cmd_den["command"], json!("rm -rf /etc"));
    assert_eq!(cmd_den["outcome"], json!("denied"));
    assert_eq!(cmd_den["denied"]["kind"], json!("command_approval"));
    assert_eq!(
        cmd_den["denied"]["requested"],
        json!("rm -rf /etc (cwd=/tmp)")
    );
    assert_eq!(cmd_den["denied"]["reason"], json!("dangerous command"));

    // Ensure sensitive values NEVER leaked into any durable tool_activity payload.
    let serialized_tools = serde_json::to_string(&tool_items).unwrap();
    for forbidden in [
        "SECRET_UNIFIED_DIFF_TEXT",
        "MUST_NOT_LEAK",
        "RAW_SECRET_PROMPT_VALUE",
        "RAW_UNSUPPORTED_SECRET",
        "USER_ANSWER_SECRET",
    ] {
        assert!(
            !serialized_tools.contains(forbidden),
            "forbidden value '{forbidden}' leaked into tool_activity: {serialized_tools}"
        );
    }

    // Final session snapshot stamp invariant holds.
    let final_snap = engine
        .get_session(&CallerContext::ExternalHost, &sid)
        .await
        .unwrap();
    assert_eq!(final_snap.head_cursor.value(), final_snap.revision);
    assert!(final_snap.interaction_revision <= final_snap.revision);
    assert_eq!(
        final_snap
            .effective_settings
            .approval_behavior
            .value
            .as_ref()
            .map(|v| v.denied_interactions_count),
        Some(5)
    );
}

#[tokio::test]
async fn post_creation_usage_billed_persists_effective_settings_fails_session_and_rejects_turns() {
    use dolgorae_core::{DriverErrorKind, SessionStatus, SubmitTurnRequest, TurnTerminalStatus};

    struct PostCreationUsageBilledSession {
        prov_id: String,
        effective: Arc<Mutex<EffectiveSettings>>,
        rx: Option<EventReceiver>,
        tx: EventSender,
    }

    impl DriverSession for PostCreationUsageBilledSession {
        fn provider_session_id(&self) -> &str {
            &self.prov_id
        }
        fn session_capabilities(&self) -> SessionCapabilities {
            SessionCapabilities::default()
        }
        fn effective_settings(&self) -> EffectiveSettings {
            self.effective.lock().unwrap().clone()
        }
        fn take_events(&mut self) -> Option<EventReceiver> {
            self.rx.take()
        }
        fn send_turn<'life0, 'async_trait>(
            &'life0 self,
            _input: TurnInput,
        ) -> Pin<Box<dyn Future<Output = Result<TurnAck, DriverError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            let eff = Arc::clone(&self.effective);
            let tx = self.tx.clone();
            Box::pin(async move {
                let tid = "turn-post-auth-1".to_owned();
                {
                    let mut guard = eff.lock().unwrap();
                    guard.auth_mode = EffectiveAuthMode::provider_reported(AuthMode::UsageBilled);
                }
                let _ = tx
                    .send(NormalizedEvent::TurnStarted {
                        turn_id: tid.clone(),
                    })
                    .await;
                let _ = tx
                    .send(NormalizedEvent::error(
                        Some(tid.clone()),
                        "usage-billed authentication detected post-creation".into(),
                        false,
                        DriverErrorKind::Auth,
                        Some("ANTHROPIC_API_KEY".into()),
                    ))
                    .await;
                let _ = tx
                    .send(NormalizedEvent::turn_completed(
                        tid.clone(),
                        TurnTerminalStatus::Failed,
                        Some("usage_billed detected post-creation".into()),
                    ))
                    .await;
                let _ = tx
                    .send(NormalizedEvent::SessionClosed {
                        reason: Some("usage_billed detected post-creation".into()),
                    })
                    .await;
                Ok(TurnAck::new(tid))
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

    struct PostCreationUsageBilledDriver;
    impl AgentDriver for PostCreationUsageBilledDriver {
        fn driver_id(&self) -> &'static str {
            "post-usage-billed-drv"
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
                    "post-usage-billed-drv",
                    Some("1.0.0".into()),
                    true,
                    None,
                    None,
                    DriverFeatures::default(),
                ))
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
                let (tx, rx) = event_channel(32);
                let eff = EffectiveSettings {
                    auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
                    ..EffectiveSettings::default()
                };
                Ok(Box::new(PostCreationUsageBilledSession {
                    prov_id: "prov-post-auth-1".into(),
                    effective: Arc::new(Mutex::new(eff)),
                    rx: Some(rx),
                    tx,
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
            Box::pin(async { Err(DriverError::Unsupported("no resume".into())) })
        }
    }

    let tmp = TestTempDir::new("post-usage-billed");
    let home = tmp.path().join("home");
    let ws = tmp.path().join("ws");
    fs::create_dir_all(&ws).unwrap();
    let engine = CoreEngine::new(
        CoreConfig::new(home),
        vec![Arc::new(PostCreationUsageBilledDriver) as Arc<dyn AgentDriver>],
    )
    .await
    .unwrap();
    let mut req = base_req(&ws, "post-usage-billed-drv", AccessMode::ReadOnly);
    req.approval_policy = Some(ApprovalPolicy::AutoDeny);
    req.output_schema = Some(json!({"type": "object"}));
    let created = engine
        .create_session(&CallerContext::ExternalHost, req)
        .await
        .unwrap();
    let sid = created.session_id.clone();
    assert_eq!(
        created.effective_settings.auth_mode,
        EffectiveAuthMode::provider_reported(AuthMode::Subscription)
    );

    let _turn = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &sid,
            SubmitTurnRequest {
                text: "trigger post-creation usage_billed".into(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let fetched = loop {
        let snap = engine
            .get_session(&CallerContext::ExternalHost, &sid)
            .await
            .unwrap();
        if snap.status == SessionStatus::Failed {
            break snap;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for session to transition to Failed: {snap:?}"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    };
    assert_eq!(fetched.status, SessionStatus::Failed);
    assert_eq!(
        fetched.effective_settings.auth_mode,
        EffectiveAuthMode::provider_reported(AuthMode::UsageBilled)
    );
    // Core-merged fields must survive post-creation auth/SessionClosed updates intact.
    assert_eq!(
        fetched.effective_settings.working_directory,
        created.effective_settings.working_directory
    );
    assert_eq!(
        fetched.effective_settings.output_schema,
        created.effective_settings.output_schema
    );
    assert_eq!(
        fetched.effective_settings.read_roots,
        created.effective_settings.read_roots
    );
    assert_eq!(
        fetched.effective_settings.mcp_servers,
        created.effective_settings.mcp_servers
    );

    let rejected = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &sid,
            SubmitTurnRequest {
                text: "must be rejected".into(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .expect_err("subsequent submit_turn must be rejected on failed session");
    assert_eq!(rejected.code, ErrorCode::SnapshotConflict);
}

#[tokio::test]
async fn effective_settings_refreshes_on_turn_completed_and_close_session() {
    use dolgorae_core::{SubmitTurnRequest, TurnTerminalStatus};

    struct MutatingSettingsSession {
        prov_id: String,
        effective: Arc<Mutex<EffectiveSettings>>,
        rx: Option<EventReceiver>,
        tx: EventSender,
    }
    impl DriverSession for MutatingSettingsSession {
        fn provider_session_id(&self) -> &str {
            &self.prov_id
        }
        fn effective_settings(&self) -> EffectiveSettings {
            self.effective.lock().unwrap().clone()
        }
        fn take_events(&mut self) -> Option<EventReceiver> {
            self.rx.take()
        }
        fn send_turn<'life0, 'async_trait>(
            &'life0 self,
            _input: TurnInput,
        ) -> Pin<Box<dyn Future<Output = Result<TurnAck, DriverError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            let tx = self.tx.clone();
            let eff = Arc::clone(&self.effective);
            Box::pin(async move {
                {
                    let mut g = eff.lock().unwrap();
                    g.model = EffectiveSetting::provider_reported("claude-sonnet-live".into());
                    g.write_scope.evidence = SettingEvidence::Unverified;
                    g.network_access.evidence = SettingEvidence::Unverified;
                    g.read_roots.evidence = SettingEvidence::Unverified;
                    g.config_isolation.group_1.evidence = SettingEvidence::Unverified;
                    if let Some(ref mut g1) = g.config_isolation.group_1.value {
                        g1.isolated = false;
                        g1.plugins_removed = false;
                    }
                }
                let _ = tx
                    .send(NormalizedEvent::TurnStarted {
                        turn_id: "turn-mut-1".into(),
                    })
                    .await;
                let _ = tx
                    .send(NormalizedEvent::turn_completed(
                        "turn-mut-1".into(),
                        TurnTerminalStatus::Completed,
                        None,
                    ))
                    .await;
                Ok(TurnAck::new("turn-mut-1"))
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
            let eff = Arc::clone(&self.effective);
            Box::pin(async move {
                eff.lock().unwrap().model =
                    EffectiveSetting::provider_reported("claude-sonnet-closed".into());
                Ok(ExitProof::unknown())
            })
        }
    }

    struct MutatingSettingsDriver {
        ro_str: String,
    }
    impl AgentDriver for MutatingSettingsDriver {
        fn driver_id(&self) -> &'static str {
            "mut-settings-drv"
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
                    "mut-settings-drv",
                    Some("1.0.0".into()),
                    true,
                    None,
                    None,
                    DriverFeatures {
                        read_roots: Some(true),
                        ..DriverFeatures::default()
                    },
                ))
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
            let ro = self.ro_str.clone();
            Box::pin(async move {
                let (tx, rx) = event_channel(32);
                let g1 = dolgorae_spi::ConfigIsolationGroup1 {
                    isolated: true,
                    hooks_removed: true,
                    plugins_removed: true,
                    user_mcp_servers_removed: true,
                    ..Default::default()
                };
                let mut eff = EffectiveSettings {
                    write_scope: EffectiveSetting::dolgorae_enforced(WriteScope::WorkspaceOnly),
                    network_access: EffectiveSetting::dolgorae_enforced(false),
                    read_roots: EffectiveSetting::dolgorae_enforced(vec![ro]),
                    auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
                    ..EffectiveSettings::default()
                };
                eff.config_isolation.group_1 = EffectiveSetting::dolgorae_enforced(g1);
                Ok(Box::new(MutatingSettingsSession {
                    prov_id: "prov-mut-1".into(),
                    effective: Arc::new(Mutex::new(eff)),
                    rx: Some(rx),
                    tx,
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
            Box::pin(async { Err(DriverError::Unsupported("no resume".into())) })
        }
    }

    let tmp = TestTempDir::new("mut-settings");
    let home = tmp.path().join("home");
    let ws = tmp.path().join("ws");
    let ro = tmp.path().join("ro");
    fs::create_dir_all(&ws).unwrap();
    fs::create_dir_all(&ro).unwrap();
    let ro_str = fs::canonicalize(&ro)
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let engine = CoreEngine::new(
        CoreConfig::new(home),
        vec![Arc::new(MutatingSettingsDriver {
            ro_str: ro_str.clone(),
        }) as Arc<dyn AgentDriver>],
    )
    .await
    .unwrap();
    let mut req = base_req(&ws, "mut-settings-drv", AccessMode::WorkspaceWrite);
    req.constraints.write_scope = Some(Constraint::optional(WriteScope::WorkspaceOnly));
    req.constraints.network_access = Some(Constraint::optional(false));
    req.constraints.read_roots = Some(Constraint::optional(vec![ro_str]));
    req.constraints.config_isolation = Some(Constraint::required(true));
    let created = engine
        .create_session(&CallerContext::ExternalHost, req)
        .await
        .unwrap();
    let sid = created.session_id.clone();
    assert_eq!(
        created.effective_settings.config_isolation.group_1.evidence,
        SettingEvidence::DolgoraeEnforced
    );
    assert_eq!(
        created.effective_settings.write_scope.evidence,
        SettingEvidence::DolgoraeEnforced
    );
    assert_eq!(
        created.effective_settings.network_access.evidence,
        SettingEvidence::DolgoraeEnforced
    );
    assert_eq!(
        created.effective_settings.read_roots.evidence,
        SettingEvidence::DolgoraeEnforced
    );

    let _ = engine
        .submit_turn(
            &CallerContext::ExternalHost,
            &sid,
            SubmitTurnRequest {
                text: "mutate effective settings during turn".into(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            },
        )
        .await
        .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let after_turn = loop {
        let snap = engine
            .get_session(&CallerContext::ExternalHost, &sid)
            .await
            .unwrap();
        if snap.effective_settings.model.value.as_deref() == Some("claude-sonnet-live") {
            break snap;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for TurnCompleted effective_settings refresh: {snap:?}"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    };
    assert_eq!(
        after_turn.effective_settings.write_scope.evidence,
        SettingEvidence::Unverified
    );
    assert_eq!(
        after_turn.effective_settings.network_access.evidence,
        SettingEvidence::Unverified
    );
    assert_eq!(
        after_turn.effective_settings.read_roots.evidence,
        SettingEvidence::Unverified
    );
    assert_eq!(
        after_turn
            .effective_settings
            .config_isolation
            .group_1
            .evidence,
        SettingEvidence::Unverified
    );
    let g1_after = after_turn
        .effective_settings
        .config_isolation
        .group_1
        .value
        .as_ref()
        .expect("group_1 value preserved");
    assert!(!g1_after.isolated);
    assert!(!g1_after.plugins_removed);
    assert!(g1_after.user_mcp_servers_removed);

    let closed = engine
        .close_session(&CallerContext::ExternalHost, &sid)
        .await
        .unwrap();
    assert_eq!(
        closed.effective_settings.model.value.as_deref(),
        Some("claude-sonnet-closed")
    );
}

#[tokio::test]
async fn task153_opt_in_unverified_caller_mcp_forwarding_and_fail_closed_invariants() {
    use dolgorae_spi::{
        NativeToolGroup, ToolSurfaceConstraint, ToolSurfaceEnforcer, ToolSurfaceForm,
        ToolSurfaceReport,
    };
    let home = TestTempDir::new("core-t153-home");
    let ws = TestTempDir::new("core-t153-ws");
    let secret = "CORE_T153_SECRET_SENTINEL_7e1c9d";

    // Serde nullable-bool validation on CreateSessionRequest (TASK-165):
    // omitted or explicit null -> None (omitted on serialize),
    // true -> Some(true), false -> Some(false), non-boolean non-null -> error.
    let omitted: CreateSessionRequest = serde_json::from_value(serde_json::json!({
        "workspace": ws.path(),
        "driver": "drv-noattach"
    }))
    .expect("omitted require_mcp_attach_verification defaults to None");
    assert_eq!(omitted.require_mcp_attach_verification, None);
    let reencoded = serde_json::to_value(&omitted).expect("serialize omitted");
    assert!(reencoded.get("require_mcp_attach_verification").is_none());
    let explicit_null: CreateSessionRequest = serde_json::from_value(serde_json::json!({
        "workspace": ws.path(),
        "driver": "drv-noattach",
        "require_mcp_attach_verification": null
    }))
    .expect("null require_mcp_attach_verification deserializes as None");
    assert_eq!(explicit_null.require_mcp_attach_verification, None);
    let explicit_true: CreateSessionRequest = serde_json::from_value(serde_json::json!({
        "workspace": ws.path(),
        "driver": "drv-noattach",
        "require_mcp_attach_verification": true
    }))
    .expect("explicit true deserializes");
    assert_eq!(explicit_true.require_mcp_attach_verification, Some(true));
    let explicit_false: CreateSessionRequest = serde_json::from_value(serde_json::json!({
        "workspace": ws.path(),
        "driver": "drv-noattach",
        "require_mcp_attach_verification": false
    }))
    .expect("explicit false deserializes");
    assert_eq!(explicit_false.require_mcp_attach_verification, Some(false));
    for bad in [
        serde_json::json!("false"),
        serde_json::json!(1),
        serde_json::json!([]),
    ] {
        let res = serde_json::from_value::<CreateSessionRequest>(serde_json::json!({
            "workspace": ws.path(),
            "driver": "drv-noattach",
            "require_mcp_attach_verification": bad
        }));
        assert!(
            res.is_err(),
            "non-boolean non-null require_mcp_attach_verification must fail deserialization"
        );
    }

    let unverified_list_eff = EffectiveSettings {
        auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
        mcp_servers: EffectiveSetting::unverified(Some(vec![AttachedMcpServer {
            name: "docs".into(),
            attached: true,
            tool_count: 0,
            runs_outside_provider_sandbox: true,
        }])),
        approval_behavior: EffectiveSetting::for_approval_with_mcp(
            ApprovalPolicy::AutoDeny,
            None,
            McpAllowEnforcer::Dolgorae,
        ),
        tool_surface: EffectiveSetting::dolgorae_enforced(ToolSurfaceReport {
            native_tools: Some(NativeToolGroup::WorkspaceFiles),
            allowed_mcp_servers: vec!["docs".into()],
            form: ToolSurfaceForm::Removed,
            enforcer: ToolSurfaceEnforcer::Provider,
            remaining_native_tools: vec!["Read".into()],
        }),
        ..EffectiveSettings::default()
    };
    let drv_noattach = ConfigurableDriver::without_caller_mcp_attach_verification(
        "drv-noattach",
        true,
        unverified_list_eff,
    );
    let drv_unv_null = ConfigurableDriver::without_caller_mcp_attach_verification(
        "drv-unv-null",
        true,
        EffectiveSettings {
            auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
            ..EffectiveSettings::default()
        },
    );
    let drv_nomcp = ConfigurableDriver::without_mcp_injection(
        "drv-nomcp",
        true,
        EffectiveSettings {
            auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
            ..EffectiveSettings::default()
        },
    );
    // Verifying driver that observes an explicit attach failure (`attached: false`).
    let drv_reported_fail = ConfigurableDriver::new(
        "drv-reported-fail",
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
    // Verifying driver that reports an empty list for a declared server.
    let drv_reported_missing = ConfigurableDriver::new(
        "drv-reported-missing",
        true,
        EffectiveSettings {
            auth_mode: EffectiveAuthMode::provider_reported(AuthMode::Subscription),
            mcp_servers: EffectiveSetting::provider_reported(Vec::new()),
            ..EffectiveSettings::default()
        },
    );

    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![
            Arc::clone(&drv_noattach) as Arc<dyn AgentDriver>,
            Arc::clone(&drv_unv_null) as Arc<dyn AgentDriver>,
            Arc::clone(&drv_nomcp) as Arc<dyn AgentDriver>,
            Arc::clone(&drv_reported_fail) as Arc<dyn AgentDriver>,
            Arc::clone(&drv_reported_missing) as Arc<dyn AgentDriver>,
        ],
    )
    .await
    .expect("engine");

    let entry = McpServerInjection {
        name: "docs".into(),
        command: PathBuf::from("/usr/local/bin/mcp-docs"),
        args: vec!["--stdio".into()],
        env: BTreeMap::from([
            ("SECRET_KEY".into(), secret.into()),
            (
                dolgorae_core::AQUARIUM_CONTEXT_ENV.into(),
                "caller-spoofed".into(),
            ),
        ]),
    };

    // 1. Explicit require_mcp_attach_verification=Some(true) fails pre-spawn with 501.
    {
        let mut r = base_req(ws.path(), "drv-noattach", AccessMode::ReadOnly);
        r.mcp_servers = vec![entry.clone()];
        r.require_mcp_attach_verification = Some(true);
        let err = engine
            .create_session(&CallerContext::ExternalHost, r)
            .await
            .expect_err("explicit true fail-closed");
        assert_eq!(err.code, ErrorCode::DriverUnsupported);
        assert_eq!(drv_noattach.starts.load(Ordering::SeqCst), 0);
    }

    // 2. Omitted / None on drv-noattach smart-defaults to false, forwards, and preserves
    //    SettingEvidence::Unverified + AQUARIUM_CONTEXT overwrite + zero secret leak.
    let snap = {
        let mut r = base_req(ws.path(), "drv-noattach", AccessMode::ReadOnly);
        r.approval_policy = Some(ApprovalPolicy::AutoDeny);
        r.context_refs = vec!["aq:doksuri:task:t153".into()];
        r.mcp_servers = vec![entry.clone()];
        r.require_mcp_attach_verification = None;
        engine
            .create_session(&CallerContext::ExternalHost, r)
            .await
            .expect("smart-default unverified forward succeeds")
    };
    assert_eq!(drv_noattach.starts.load(Ordering::SeqCst), 1);
    assert_eq!(
        snap.effective_settings.mcp_servers,
        EffectiveSetting::unverified(Some(vec![AttachedMcpServer {
            name: "docs".into(),
            attached: true,
            tool_count: 0,
            runs_outside_provider_sandbox: true,
        }]))
    );
    let launched = drv_noattach
        .last_spec
        .lock()
        .unwrap()
        .clone()
        .expect("spec");
    let launched_docs = launched
        .mcp_servers
        .iter()
        .find(|s| s.name == "docs")
        .expect("docs forwarded");
    assert_eq!(
        launched_docs.env.get("SECRET_KEY").map(String::as_str),
        Some(secret)
    );
    let injected_ctx = launched_docs
        .env
        .get(dolgorae_core::AQUARIUM_CONTEXT_ENV)
        .expect("AQUARIUM_CONTEXT injected");
    assert!(
        injected_ctx.contains("aq:doksuri:task:t153"),
        "expected composed AQUARIUM_CONTEXT, got {injected_ctx}"
    );
    assert!(!injected_ctx.contains("caller-spoofed"));
    assert!(!serde_json::to_string(&snap).unwrap().contains(secret));

    // 3. Unverified driver returning value=None still produces truthful unverified AttachedMcpServer
    //    metadata with runs_outside_provider_sandbox=true.
    {
        let mut r = base_req(ws.path(), "drv-unv-null", AccessMode::ReadOnly);
        r.mcp_servers = vec![entry.clone()];
        r.require_mcp_attach_verification = Some(false);
        let s = engine
            .create_session(&CallerContext::ExternalHost, r)
            .await
            .expect("unverified null populates metadata");
        assert_eq!(
            s.effective_settings.mcp_servers,
            EffectiveSetting::unverified(Some(vec![AttachedMcpServer {
                name: "docs".into(),
                attached: true,
                tool_count: 0,
                runs_outside_provider_sandbox: true,
            }]))
        );
    }

    // 4. Observed attach failures on verifying drivers STAY fail-closed (501) across
    //    None (smart-default true), Some(true), and Some(false).
    for (drv_id, drv) in [
        ("drv-reported-fail", &drv_reported_fail),
        ("drv-reported-missing", &drv_reported_missing),
    ] {
        for flag in [None, Some(true), Some(false)] {
            let mut r = base_req(ws.path(), drv_id, AccessMode::ReadOnly);
            r.mcp_servers = vec![entry.clone()];
            r.require_mcp_attach_verification = flag;
            let err = engine
                .create_session(&CallerContext::ExternalHost, r)
                .await
                .expect_err("observed attach failure must stay fail-closed");
            assert_eq!(
                err.code,
                ErrorCode::DriverUnsupported,
                "driver={drv_id} flag={flag:?}"
            );
        }
        assert_eq!(drv.closes.load(Ordering::SeqCst), 3, "driver={drv_id}");
    }

    // 5. Unconditional guards remain enforced when require_mcp_attach_verification=false:
    //    - !caps.mcp_injection_supported() -> 501 before spawn
    //    - invalid mcp_servers (reserved "dolgorae") -> 400
    //    - ScopedActor -> 403
    //    - tool_surface.allowed_mcp_servers mismatch (required: true) -> 501
    {
        let mut r = base_req(ws.path(), "drv-nomcp", AccessMode::ReadOnly);
        r.mcp_servers = vec![entry.clone()];
        r.require_mcp_attach_verification = Some(false);
        let err = engine
            .create_session(&CallerContext::ExternalHost, r)
            .await
            .expect_err("no mcp injection still rejected");
        assert_eq!(err.code, ErrorCode::DriverUnsupported);
        assert_eq!(drv_nomcp.starts.load(Ordering::SeqCst), 0);
    }
    {
        let mut r = base_req(ws.path(), "drv-noattach", AccessMode::ReadOnly);
        let mut bad = entry.clone();
        bad.name = INTERNAL_MAILBOX_MCP_SERVER.into();
        r.mcp_servers = vec![bad];
        r.require_mcp_attach_verification = Some(false);
        let err = engine
            .create_session(&CallerContext::ExternalHost, r)
            .await
            .expect_err("reserved name still rejected");
        assert_eq!(err.code, ErrorCode::BadRequest);
    }
    {
        let mut parent_req = base_req(ws.path(), "drv-noattach", AccessMode::ReadOnly);
        parent_req.allow_delegation = true;
        let parent = engine
            .create_session(&CallerContext::ExternalHost, parent_req)
            .await
            .expect("parent");
        let tok = engine
            .mint_actor_token(&CallerContext::ExternalHost, &parent.session_id)
            .await
            .expect("mint");
        let scope = engine.authenticate_actor_token(&tok).await.expect("auth");
        let mut scoped_req = base_req(ws.path(), "drv-noattach", AccessMode::ReadOnly);
        scoped_req.parent_session_id = Some(parent.session_id);
        scoped_req.mcp_servers = vec![entry.clone()];
        scoped_req.require_mcp_attach_verification = Some(false);
        let err = engine
            .create_session(&CallerContext::ScopedActor(scope), scoped_req)
            .await
            .expect_err("scoped actor still forbidden");
        assert_eq!(err.code, ErrorCode::ForbiddenScope);
    }
    {
        let mut r = base_req(ws.path(), "drv-noattach", AccessMode::ReadOnly);
        r.mcp_servers = vec![entry];
        r.require_mcp_attach_verification = Some(false);
        r.constraints.tool_surface = Some(Constraint {
            value: ToolSurfaceConstraint {
                native_tools: NativeToolGroup::WorkspaceFiles,
                allowed_mcp_servers: Vec::new(),
            },
            required: true,
        });
        let err = engine
            .create_session(&CallerContext::ExternalHost, r)
            .await
            .expect_err("tool_surface.allowed_mcp_servers still enforced");
        assert_eq!(err.code, ErrorCode::DriverUnsupported);
    }
}
