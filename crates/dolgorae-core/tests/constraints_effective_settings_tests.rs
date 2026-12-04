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
    AuthMode, CallerContext, Constraint, CoreConfig, CoreEngine, CreateSessionRequest,
    DecisionKind, DecisionOption, DriverBinaryIdentity, DriverCapabilities, DriverError,
    DriverFeatures, DriverSession, EffectiveAuthMode, EffectiveSetting, EffectiveSettings,
    ErrorCode, ExitProof, InteractionAnswer, InteractionKind, InteractionRequest,
    InteractionStatus, NormalizedEvent, OutputSchemaReport, ReadScope, ResumeSessionRequest,
    ResumeSpec, SessionCapabilities, SessionConstraints, SessionFilter, SessionSpec,
    SettingEvidence, TurnAck, TurnInput, WriteScope,
};
use dolgorae_spi::{EventReceiver, EventSender, UserQuestionItem, event_channel};
use serde_json::json;
use uuid::Uuid;

struct TempDir(PathBuf);
impl TempDir {
    fn new(label: &str) -> Self {
        let p = std::env::temp_dir().join(format!("dolgorae-core-c124-{label}-{}", Uuid::now_v7()));
        fs::create_dir_all(&p).expect("mkdir");
        Self(p)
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

struct ConfigurableDriver {
    id: String,
    native_schema: bool,
    effective: Mutex<EffectiveSettings>,
    starts: Arc<AtomicUsize>,
    closes: Arc<AtomicUsize>,
    event_tx: Mutex<Option<EventSender>>,
    race_db_path: Mutex<Option<PathBuf>>,
}

impl ConfigurableDriver {
    fn new(id: &str, native_schema: bool, effective: EffectiveSettings) -> Arc<Self> {
        Arc::new(Self {
            id: id.to_owned(),
            native_schema,
            effective: Mutex::new(effective),
            starts: Arc::new(AtomicUsize::new(0)),
            closes: Arc::new(AtomicUsize::new(0)),
            event_tx: Mutex::new(None),
            race_db_path: Mutex::new(None),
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
        Box::pin(async move {
            Ok(DriverCapabilities {
                driver_id: id,
                cli_version: Some("1.0.0".to_owned()),
                available: true,
                unavailable_reason: None,
                models: Vec::new(),
                qualified_versions: Vec::new(),
                features: DriverFeatures::default(),
                supports_effort: true,
                supports_interactive_approval: true,
                native_output_schema: native_schema,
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
        self.starts.fetch_add(1, Ordering::SeqCst);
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
        parent_session_id: None,
        model: Some("model-1".to_owned()),
        effort: Some("high".to_owned()),
        access: Some(access),
        approval_policy: Some(ApprovalPolicy::Interactive),
        output_schema: None,
        allow_delegation: false,
        policy: None,
        context_refs: Vec::new(),
        constraints: SessionConstraints::default(),
    }
}

#[tokio::test]
async fn core_enforces_required_optional_contradictory_usage_billed_and_output_schema() {
    let home = TempDir::new("core-enforces");
    let ws = TempDir::new("core-enforces-ws");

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
    let home = TempDir::new("denied-count");
    let ws = TempDir::new("denied-count-ws");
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
                    expected_session_revision: rec.session_revision,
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
                expected_session_revision: race_rec.session_revision,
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
    let home = TempDir::new("v2-migrate");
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
    assert_eq!(ver, 3);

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
    let partial_home = TempDir::new("v2-partial");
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
    assert_eq!(partial_ver, 3);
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
