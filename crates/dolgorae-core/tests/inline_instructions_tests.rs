//! Comprehensive core tests for `TASK-130`:
//! - Inline instructions at session creation (`InlineInstructions { name, text }`):
//!   validation (`[a-zA-Z0-9_-]+`, non-empty trimmed text, `<= 64 KiB`), exact raw
//!   UTF-8 SHA-256 digest on `SessionSnapshot`, no role file lookup, explicit
//!   `driver` requirement, delivery on `SessionSpec` and `ResumeSpec`, and
//!   persistence across daemon restart.
//! - Role-file session regression (`role`, `instruction_name`, `instruction_sha256`)
//!   and plain session regression (`None`, omitted in serialized JSON).
//! - Rejections (`400 BAD_REQUEST`): `role` + `inline_instructions`, unknown
//!   fields (`#[serde(deny_unknown_fields)]`), invalid names, empty/whitespace
//!   text, `> 64 KiB` text, and missing `driver`.
//! - Ancestor delegation cycle detection (`409 DELEGATION_CYCLE`) across
//!   inline-to-inline, inline-to-role, and role-to-inline combinations.
//! - Atomic, idempotent SQLite `v5 -> v6` migration (`sessions.instruction_name`
//!   column + backfill from `sessions.role`).

use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use dolgorae_core::{
    AccessMode, AgentDriver, ApprovalPolicy, CallerContext, CoreConfig, CoreEngine,
    CreateSessionRequest, DriverCapabilities, DriverError, DriverFeatures, DriverSession,
    ErrorCode, ExitProof, InlineInstructions, InteractionAnswer, MAX_ROLE_FILE_BYTES,
    ResumeSessionRequest, ResumeSpec, SessionCapabilities, SessionConstraints, SessionSpec,
    TurnAck, TurnInput, load_role, parse_inline_instructions,
};
use dolgorae_spi::{EventReceiver, EventSender, event_channel};
use sha2::{Digest, Sha256};
use uuid::Uuid;

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("dolgorae-t130-{label}-{}", Uuid::now_v7()));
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

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for b in digest {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

struct CaptureSession {
    prov_id: String,
    _tx: EventSender,
    rx: Mutex<Option<EventReceiver>>,
}

impl DriverSession for CaptureSession {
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
        Box::pin(async {
            Ok(TurnAck {
                turn_id: "t130-turn-1".to_owned(),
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

struct CaptureDriver {
    id: &'static str,
    seq: AtomicU64,
    start_specs: Mutex<Vec<SessionSpec>>,
    resume_specs: Mutex<Vec<ResumeSpec>>,
}

impl CaptureDriver {
    fn new(id: &'static str) -> Arc<Self> {
        Arc::new(Self {
            id,
            seq: AtomicU64::new(0),
            start_specs: Mutex::new(Vec::new()),
            resume_specs: Mutex::new(Vec::new()),
        })
    }
}

impl AgentDriver for CaptureDriver {
    fn driver_id(&self) -> &'static str {
        self.id
    }

    #[allow(deprecated)]
    fn probe<'life0, 'async_trait>(
        &'life0 self,
    ) -> Pin<Box<dyn Future<Output = Result<DriverCapabilities, DriverError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        let id = self.id.to_owned();
        Box::pin(async move {
            Ok(DriverCapabilities {
                driver_id: id,
                cli_version: Some("1.0.0".to_owned()),
                available: true,
                unavailable_reason: None,
                models: Vec::new(),
                qualified_versions: Vec::new(),
                features: DriverFeatures {
                    resume: Some(true),
                    mcp_injection: Some(true),
                    ..DriverFeatures::default()
                },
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
            let (tx, rx) = event_channel(16);
            Ok(Box::new(CaptureSession {
                prov_id: format!("prov-{n}"),
                _tx: tx,
                rx: Mutex::new(Some(rx)),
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
            let prov_id = spec.provider_session_id.clone();
            self.resume_specs.lock().unwrap().push(spec);
            let (tx, rx) = event_channel(16);
            Ok(Box::new(CaptureSession {
                prov_id,
                _tx: tx,
                rx: Mutex::new(Some(rx)),
            }) as Box<dyn DriverSession>)
        })
    }
}

fn base_req(ws: &Path, driver: Option<&str>) -> CreateSessionRequest {
    CreateSessionRequest {
        workspace: ws.to_path_buf(),
        driver: driver.map(str::to_owned),
        role: None,
        inline_instructions: None,
        parent_session_id: None,
        model: None,
        effort: None,
        access: Some(AccessMode::ReadOnly),
        approval_policy: Some(ApprovalPolicy::AutoDeny),
        output_schema: None,
        allow_delegation: false,
        mailbox_tools: None,
        policy: None,
        context_refs: Vec::new(),
        constraints: SessionConstraints::default(),
        mcp_servers: Vec::new(),
        require_mcp_attach_verification: true,
    }
}

#[tokio::test]
async fn inline_instructions_start_resume_restart_and_role_plain_regressions() {
    let home = TempDir::new("inline-home");
    let ws = TempDir::new("inline-ws");
    let drv = CaptureDriver::new("mock-t130");

    // Place a role file on disk with the SAME name as an inline session to prove
    // inline instructions never look up or read `.dolgorae/roles/<name>.md`.
    let roles_dir = ws.path().join(".dolgorae/roles");
    fs::create_dir_all(&roles_dir).unwrap();
    fs::write(
        roles_dir.join("wiki-mgr.md"),
        "---\ndriver: mock-t130\naccess: workspace_write\n---\nFROM_ROLE_FILE_SHOULD_NOT_BE_USED",
    )
    .unwrap();
    fs::write(
        roles_dir.join("reviewer.md"),
        "---\ndriver: mock-t130\naccess: read_only\napproval_policy: auto_deny\n---\nReview carefully.",
    )
    .unwrap();

    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .expect("create engine");

    // 1. Inline instructions session (preserving exact raw whitespace bytes in digest & delivery).
    let raw_text = "  Manage wiki pages concisely.\nNo edits outside scope.  \n";
    let expected_sha = sha256_hex(raw_text.as_bytes());
    assert_eq!(
        parse_inline_instructions("wiki-mgr", raw_text).unwrap(),
        expected_sha
    );

    let mut req = base_req(ws.path(), Some("mock-t130"));
    req.inline_instructions = Some(InlineInstructions {
        name: "wiki-mgr".to_owned(),
        text: raw_text.to_owned(),
    });
    let inline_snap = engine
        .create_session(&CallerContext::ExternalHost, req)
        .await
        .expect("create inline session");
    assert_eq!(inline_snap.role, None);
    assert_eq!(inline_snap.instruction_name.as_deref(), Some("wiki-mgr"));
    assert_eq!(
        inline_snap.instruction_sha256.as_deref(),
        Some(expected_sha.as_str())
    );
    assert_eq!(inline_snap.access, AccessMode::ReadOnly);

    // Driver SessionSpec received raw inline text, NOT the on-disk role file.
    {
        let starts = drv.start_specs.lock().unwrap();
        assert_eq!(starts.len(), 1);
        assert_eq!(starts[0].role_instructions.as_deref(), Some(raw_text));
    }

    // Resume delivers exact inline text on ResumeSpec and preserves snapshot fields.
    let resumed = engine
        .resume_session(
            &CallerContext::ExternalHost,
            &inline_snap.session_id,
            ResumeSessionRequest::default(),
        )
        .await
        .expect("resume inline session");
    assert_eq!(resumed.role, None);
    assert_eq!(resumed.instruction_name.as_deref(), Some("wiki-mgr"));
    assert_eq!(
        resumed.instruction_sha256.as_deref(),
        Some(expected_sha.as_str())
    );
    {
        let resumes = drv.resume_specs.lock().unwrap();
        assert_eq!(resumes.len(), 1);
        assert_eq!(resumes[0].role_instructions.as_deref(), Some(raw_text));
    }

    // 2. Role-file session regression: continues working unchanged and reports
    //    `role`, `instruction_name`, and `instruction_sha256`.
    let loaded_role = load_role(home.path(), Some(ws.path()), "reviewer").unwrap();
    let mut role_req = base_req(ws.path(), None);
    role_req.role = Some("reviewer".to_owned());
    let role_snap = engine
        .create_session(&CallerContext::ExternalHost, role_req)
        .await
        .expect("create role session");
    assert_eq!(role_snap.role.as_deref(), Some("reviewer"));
    assert_eq!(role_snap.instruction_name.as_deref(), Some("reviewer"));
    assert_eq!(
        role_snap.instruction_sha256.as_deref(),
        Some(loaded_role.summary.snapshot_sha256.as_str())
    );
    {
        let starts = drv.start_specs.lock().unwrap();
        assert_eq!(
            starts[1].role_instructions.as_deref(),
            Some("Review carefully.")
        );
    }

    // 3. Plain session regression: `role`, `instruction_name`, and `instruction_sha256`
    //    are all `None`, and instruction fields are omitted from serialized JSON.
    let plain_snap = engine
        .create_session(
            &CallerContext::ExternalHost,
            base_req(ws.path(), Some("mock-t130")),
        )
        .await
        .expect("create plain session");
    assert_eq!(plain_snap.role, None);
    assert_eq!(plain_snap.instruction_name, None);
    assert_eq!(plain_snap.instruction_sha256, None);
    let plain_json = serde_json::to_value(&plain_snap).unwrap();
    assert!(plain_json.get("instruction_name").is_none());
    assert!(plain_json.get("instruction_sha256").is_none());

    // 4. Restart persistence: reload engine against same SQLite database.
    engine.shutdown_all_sessions().await;
    drop(engine);

    let reloaded = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .expect("reopen engine");
    let fetched_inline = reloaded
        .get_session(&CallerContext::ExternalHost, &inline_snap.session_id)
        .await
        .expect("fetch inline after restart");
    assert_eq!(fetched_inline.role, None);
    assert_eq!(fetched_inline.instruction_name.as_deref(), Some("wiki-mgr"));
    assert_eq!(
        fetched_inline.instruction_sha256.as_deref(),
        Some(expected_sha.as_str())
    );
    let fetched_role = reloaded
        .get_session(&CallerContext::ExternalHost, &role_snap.session_id)
        .await
        .expect("fetch role after restart");
    assert_eq!(fetched_role.role.as_deref(), Some("reviewer"));
    assert_eq!(fetched_role.instruction_name.as_deref(), Some("reviewer"));
    assert_eq!(
        fetched_role.instruction_sha256.as_deref(),
        Some(loaded_role.summary.snapshot_sha256.as_str())
    );
}

#[tokio::test]
async fn inline_instructions_validation_bounds_and_rejections() {
    let home = TempDir::new("inline-val-home");
    let ws = TempDir::new("inline-val-ws");
    let drv = CaptureDriver::new("mock-val");
    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .expect("create engine");

    // 1. Unknown field rejected by serde (`#[serde(deny_unknown_fields)]`).
    let bad_json = r#"{"name":"ok","text":"hello","extra":true}"#;
    assert!(serde_json::from_str::<InlineInstructions>(bad_json).is_err());

    // 2. Both `role` and `inline_instructions` -> immediate 400 BAD_REQUEST.
    let mut both_req = base_req(ws.path(), Some("mock-val"));
    both_req.role = Some("reviewer".to_owned());
    both_req.inline_instructions = Some(InlineInstructions {
        name: "reviewer".to_owned(),
        text: "inline text".to_owned(),
    });
    let err = engine
        .create_session(&CallerContext::ExternalHost, both_req)
        .await
        .expect_err("role + inline must fail");
    assert_eq!(err.code, ErrorCode::BadRequest);

    // 3. Inline instructions without explicit `driver` -> 400 BAD_REQUEST.
    let mut no_drv = base_req(ws.path(), None);
    no_drv.inline_instructions = Some(InlineInstructions {
        name: "inline_only".to_owned(),
        text: "do work".to_owned(),
    });
    let err = engine
        .create_session(&CallerContext::ExternalHost, no_drv)
        .await
        .expect_err("missing driver must fail");
    assert_eq!(err.code, ErrorCode::BadRequest);

    // 4. Invalid names -> 400 BAD_REQUEST.
    for bad_name in ["", "../escape", "bad name", "a/b", "role.md", "foo:bar"] {
        let mut req = base_req(ws.path(), Some("mock-val"));
        req.inline_instructions = Some(InlineInstructions {
            name: bad_name.to_owned(),
            text: "valid text".to_owned(),
        });
        let err = engine
            .create_session(&CallerContext::ExternalHost, req)
            .await
            .expect_err("invalid name must fail");
        assert_eq!(err.code, ErrorCode::BadRequest, "bad name '{bad_name}'");
    }

    // 5. Empty or whitespace-only text -> 400 BAD_REQUEST.
    for empty_text in ["", "   ", "\n\t\r "] {
        let mut req = base_req(ws.path(), Some("mock-val"));
        req.inline_instructions = Some(InlineInstructions {
            name: "valid_name".to_owned(),
            text: empty_text.to_owned(),
        });
        let err = engine
            .create_session(&CallerContext::ExternalHost, req)
            .await
            .expect_err("empty text must fail");
        assert_eq!(err.code, ErrorCode::BadRequest);
    }

    // 6. > 64 KiB text -> 400 BAD_REQUEST; exact 64 KiB succeeds.
    let too_large = "a".repeat(MAX_ROLE_FILE_BYTES + 1);
    let mut over_req = base_req(ws.path(), Some("mock-val"));
    over_req.inline_instructions = Some(InlineInstructions {
        name: "too_big".to_owned(),
        text: too_large,
    });
    let err = engine
        .create_session(&CallerContext::ExternalHost, over_req)
        .await
        .expect_err(">64 KiB must fail");
    assert_eq!(err.code, ErrorCode::BadRequest);

    let exact_max = "b".repeat(MAX_ROLE_FILE_BYTES);
    let expected_max_sha = sha256_hex(exact_max.as_bytes());
    let mut max_req = base_req(ws.path(), Some("mock-val"));
    max_req.inline_instructions = Some(InlineInstructions {
        name: "exact_max".to_owned(),
        text: exact_max,
    });
    let max_snap = engine
        .create_session(&CallerContext::ExternalHost, max_req)
        .await
        .expect("exact 64 KiB must succeed");
    assert_eq!(
        max_snap.instruction_sha256.as_deref(),
        Some(expected_max_sha.as_str())
    );
}

#[tokio::test]
async fn inline_instructions_ancestor_delegation_cycle_detection() {
    let home = TempDir::new("inline-cycle-home");
    let ws = TempDir::new("inline-cycle-ws");
    let drv = CaptureDriver::new("mock-cycle");

    let roles_dir = ws.path().join(".dolgorae/roles");
    fs::create_dir_all(&roles_dir).unwrap();
    fs::write(
        roles_dir.join("shared_role.md"),
        "---\ndriver: mock-cycle\naccess: read_only\n---\nRole instructions.",
    )
    .unwrap();

    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .expect("create engine");

    // 1. Inline parent -> inline child with same instruction name -> 409 DELEGATION_CYCLE.
    let mut root_req = base_req(ws.path(), Some("mock-cycle"));
    root_req.allow_delegation = true;
    root_req.inline_instructions = Some(InlineInstructions {
        name: "shared_role".to_owned(),
        text: "Root inline instructions.".to_owned(),
    });
    let inline_root = engine
        .create_session(&CallerContext::ExternalHost, root_req)
        .await
        .expect("create inline root");

    let mut dup_inline = base_req(ws.path(), Some("mock-cycle"));
    dup_inline.parent_session_id = Some(inline_root.session_id.clone());
    dup_inline.inline_instructions = Some(InlineInstructions {
        name: "shared_role".to_owned(),
        text: "Child inline instructions.".to_owned(),
    });
    let err = engine
        .create_session(&CallerContext::ExternalHost, dup_inline)
        .await
        .expect_err("inline -> inline same name must cycle");
    assert_eq!(err.code, ErrorCode::DelegationCycle);

    // 2. Inline parent -> role child with same name -> 409 DELEGATION_CYCLE.
    let mut role_child = base_req(ws.path(), Some("mock-cycle"));
    role_child.parent_session_id = Some(inline_root.session_id.clone());
    role_child.role = Some("shared_role".to_owned());
    let err = engine
        .create_session(&CallerContext::ExternalHost, role_child)
        .await
        .expect_err("inline -> role same name must cycle");
    assert_eq!(err.code, ErrorCode::DelegationCycle);

    // 3. Inline parent -> inline child with DIFFERENT name -> allowed.
    let mut distinct_child = base_req(ws.path(), Some("mock-cycle"));
    distinct_child.parent_session_id = Some(inline_root.session_id.clone());
    distinct_child.inline_instructions = Some(InlineInstructions {
        name: "distinct_worker".to_owned(),
        text: "Distinct child instructions.".to_owned(),
    });
    let child_ok = engine
        .create_session(&CallerContext::ExternalHost, distinct_child)
        .await
        .expect("distinct inline child succeeds");
    assert_eq!(
        child_ok.instruction_name.as_deref(),
        Some("distinct_worker")
    );

    // 4. Role parent -> inline child with same name -> 409 DELEGATION_CYCLE.
    let mut role_root_req = base_req(ws.path(), Some("mock-cycle"));
    role_root_req.allow_delegation = true;
    role_root_req.role = Some("shared_role".to_owned());
    let role_root = engine
        .create_session(&CallerContext::ExternalHost, role_root_req)
        .await
        .expect("create role root");

    let mut inline_reentry = base_req(ws.path(), Some("mock-cycle"));
    inline_reentry.parent_session_id = Some(role_root.session_id.clone());
    inline_reentry.inline_instructions = Some(InlineInstructions {
        name: "shared_role".to_owned(),
        text: "Re-entry inline.".to_owned(),
    });
    let err = engine
        .create_session(&CallerContext::ExternalHost, inline_reentry)
        .await
        .expect_err("role -> inline same name must cycle");
    assert_eq!(err.code, ErrorCode::DelegationCycle);
}

#[tokio::test]
async fn sqlite_v5_to_v6_migration_backfills_instruction_name_and_is_idempotent() {
    let drv = CaptureDriver::new("mock-mig");
    let v5_sql = "
        PRAGMA user_version = 5;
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
            exit_proof_json TEXT,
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
            UNIQUE (session_id, context_ref)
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
        CREATE TABLE session_artifacts (
            session_id TEXT NOT NULL,
            artifact_id TEXT NOT NULL,
            PRIMARY KEY (session_id, artifact_id)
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
            'sess-v5-role', 'sess-v5-role', NULL, 0, 3, 1, 0,
            'legacy-role', 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
            'Legacy role instructions', 'mock-mig', 'prov-1', NULL, NULL, '/tmp/v5-ws',
            'idle', 'read_only', 'auto_deny', NULL, NULL, NULL, NULL,
            1, 1, 0, 1, NULL, '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z'
        );
        INSERT INTO sessions VALUES (
            'sess-v5-plain', 'sess-v5-plain', NULL, 0, 3, 1, 0,
            NULL, NULL, NULL, 'mock-mig', 'prov-2', NULL, NULL, '/tmp/v5-ws',
            'idle', 'read_only', 'auto_deny', NULL, NULL, NULL, NULL,
            1, 1, 0, 1, NULL, '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z'
        );
    ";

    // 1. Standard v5 -> v6 migration.
    let home = TempDir::new("v5-mig");
    let db_path = home.path().join("state.db");
    {
        let conn = rusqlite::Connection::open(&db_path).expect("open v5 db");
        conn.execute_batch(v5_sql).expect("seed v5 db");
    }
    let engine = CoreEngine::new(
        CoreConfig::new(home.path().to_path_buf()),
        vec![drv.clone()],
    )
    .await
    .expect("migrate v5 -> v6");
    let ver: i32 = rusqlite::Connection::open(&db_path)
        .unwrap()
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(ver, 8);

    let role_snap = engine
        .get_session(&CallerContext::ExternalHost, "sess-v5-role")
        .await
        .expect("get migrated role session");
    assert_eq!(role_snap.role.as_deref(), Some("legacy-role"));
    assert_eq!(role_snap.instruction_name.as_deref(), Some("legacy-role"));
    assert_eq!(
        role_snap.instruction_sha256.as_deref(),
        Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
    );

    let plain_snap = engine
        .get_session(&CallerContext::ExternalHost, "sess-v5-plain")
        .await
        .expect("get migrated plain session");
    assert_eq!(plain_snap.role, None);
    assert_eq!(plain_snap.instruction_name, None);
    assert_eq!(plain_snap.instruction_sha256, None);

    // 2. Partial-migration idempotency: column already exists while user_version = 5.
    let partial_home = TempDir::new("v5-partial");
    let partial_db = partial_home.path().join("state.db");
    {
        let conn = rusqlite::Connection::open(&partial_db).expect("open partial v5 db");
        conn.execute_batch(v5_sql).expect("seed partial v5 db");
        conn.execute_batch("ALTER TABLE sessions ADD COLUMN instruction_name TEXT;")
            .expect("pre-add instruction_name");
    }
    let partial_engine = CoreEngine::new(
        CoreConfig::new(partial_home.path().to_path_buf()),
        vec![drv],
    )
    .await
    .expect("idempotent partial v5 -> v6 migration");
    let partial_ver: i32 = rusqlite::Connection::open(&partial_db)
        .unwrap()
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(partial_ver, 8);
    let partial_role = partial_engine
        .get_session(&CallerContext::ExternalHost, "sess-v5-role")
        .await
        .expect("get role session after partial migration");
    assert_eq!(
        partial_role.instruction_name.as_deref(),
        Some("legacy-role")
    );
}
