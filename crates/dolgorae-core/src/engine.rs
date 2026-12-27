//! Unified Session/Actor/Delegation/Mailbox orchestration engine.
//!
//! `CoreEngine` is the sole authority for session lifecycles, monotonic
//! cursor/revision stamps, optimistic concurrency, delegation invariants,
//! scoped actor authentication, mailbox isolation, wait-graph cycle checks,
//! workspace writer leases, and bounded artifact management.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use dolgorae_spi::{
    AccessMode, AgentDriver, ApprovalBehaviorValue, ApprovalPolicy, AttachedMcpServer, AuthMode,
    DriverCapabilities, DriverError, DriverErrorKind, DriverFeatures, DriverSession,
    EffectiveSetting, EffectiveSettings, EventReceiver, ExitProof, INTERNAL_MAILBOX_MCP_SERVER,
    InteractionAnswer, McpServerInjection, NormalizedEvent, OutputSchemaReport,
    OutputSchemaSupport, ResumeSpec, SessionCapabilities, SessionConstraints, SessionSpec,
    SettingEvidence, SettingScope, ToolActivityOutcome, ToolActivityStatus, TurnInput, WriteScope,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::{Notify, broadcast};
use tokio::task::JoinHandle;
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::activity::ActivityStatus;
use crate::artifacts::ArtifactStore;
use crate::error::CoreError;
use crate::roles;
use crate::schema::validate_json_schema;
use crate::store::{
    NewDurableEvent, NewMailboxRow, NewSessionRow, ResumeSessionUpdate, Store, generate_actor_token,
};
use crate::types::{
    ActorScope, AnswerInteractionRequest, AnswerInteractionResponse, ArtifactRef, CallerContext,
    CapabilitiesSnapshot, CoreConfig, CreateSessionRequest, Cursor, InteractionList,
    InteractionStatus, MailboxMessage, MailboxPage, MailboxSenderKind, MailboxToolProfile,
    PostMailboxRequest, PurgeSessionResponse, ReplayResult, ResumeSessionRequest, RoleDetail,
    RoleSummary, SchemaValidationResult, SessionEffectiveSettings, SessionEvent, SessionFilter,
    SessionSnapshot, SessionStatus, SizeBounds, SubmitTurnRequest, TimelinePage, TurnAccepted,
    TurnListResponse, TurnRecord, TurnResult, WaitMode, WaitSessionsRequest, WaitSessionsResponse,
    WriterLease, is_valid_rfc3339, now_rfc3339,
};

const MIN_BROADCAST_CAPACITY: usize = 4;

type LiveAnswerHandle = (
    Arc<Box<dyn DriverSession>>,
    Arc<tokio::sync::Mutex<()>>,
    Arc<AtomicU64>,
    Arc<tokio::sync::Mutex<()>>,
);
type PendingEffortSlot = Arc<Mutex<Option<(Option<String>, Option<bool>)>>>;
type PendingPlaceholderSlot = Arc<Mutex<Option<String>>>;
type LiveTurnHandle = (
    Arc<Box<dyn DriverSession>>,
    u64,
    SettingScope,
    OutputSchemaSupport,
    PendingEffortSlot,
    PendingPlaceholderSlot,
);

struct PendingEffortGuard(PendingEffortSlot);
impl Drop for PendingEffortGuard {
    fn drop(&mut self) {
        let _ = self.0.lock().unwrap_or_else(|e| e.into_inner()).take();
    }
}

struct PendingPlaceholderGuard {
    slot: PendingPlaceholderSlot,
    placeholder: String,
}

impl Drop for PendingPlaceholderGuard {
    fn drop(&mut self) {
        let mut guard = self.slot.lock().unwrap_or_else(|e| e.into_inner());
        if guard.as_deref() == Some(self.placeholder.as_str()) {
            *guard = None;
        }
    }
}

struct LiveSession {
    driver_session: Arc<Box<dyn DriverSession>>,
    answer_lock: Arc<tokio::sync::Mutex<()>>,
    generation: u64,
    effort_scope: SettingScope,
    output_schema_support: OutputSchemaSupport,
    pending_effort: PendingEffortSlot,
    pending_placeholder: PendingPlaceholderSlot,
    denial_epoch: Arc<AtomicU64>,
    denial_commit_lock: Arc<tokio::sync::Mutex<()>>,
    drain_handle: JoinHandle<()>,
}

#[derive(Default)]
struct WaitGraphState {
    entries: HashMap<u64, (String, Vec<String>)>,
}

struct WaitGraph {
    next_id: AtomicU64,
    state: Mutex<WaitGraphState>,
}

impl WaitGraph {
    fn new() -> Self {
        Self {
            next_id: AtomicU64::new(1),
            state: Mutex::new(WaitGraphState::default()),
        }
    }

    fn register(
        self: &Arc<Self>,
        waiter: String,
        targets: Vec<String>,
    ) -> Result<WaitGuard, CoreError> {
        if targets.iter().any(|t| t == &waiter) {
            return Err(CoreError::delegation_cycle(format!(
                "session '{waiter}' cannot wait on itself"
            )));
        }

        let mut guard = self
            .state
            .lock()
            .map_err(|_| CoreError::internal("wait graph lock poisoned"))?;

        // Build adjacency map from existing edges and run DFS from each target.
        let mut adj: HashMap<&str, Vec<&str>> = HashMap::new();
        for (src, dsts) in guard.entries.values() {
            let entry = adj.entry(src.as_str()).or_default();
            for dst in dsts {
                entry.push(dst.as_str());
            }
        }

        let mut visited: HashSet<&str> = HashSet::new();
        let mut stack: Vec<&str> = targets.iter().map(String::as_str).collect();
        while let Some(node) = stack.pop() {
            if node == waiter.as_str() {
                return Err(CoreError::delegation_cycle(format!(
                    "cyclic wait detected involving session '{waiter}'"
                )));
            }
            if !visited.insert(node) {
                continue;
            }
            if let Some(nexts) = adj.get(node) {
                stack.extend(nexts.iter().copied());
            }
        }

        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        guard.entries.insert(id, (waiter, targets));
        Ok(WaitGuard {
            graph: Arc::clone(self),
            id,
        })
    }

    fn unregister(&self, id: u64) {
        if let Ok(mut guard) = self.state.lock() {
            guard.entries.remove(&id);
        }
    }
}

struct WaitGuard {
    graph: Arc<WaitGraph>,
    id: u64,
}

impl Drop for WaitGuard {
    fn drop(&mut self) {
        self.graph.unregister(self.id);
    }
}

struct EngineInner {
    config: CoreConfig,
    store: Store,
    artifacts: ArtifactStore,
    drivers: HashMap<String, Arc<dyn AgentDriver>>,
    live_sessions: Mutex<HashMap<String, LiveSession>>,
    channels: Mutex<HashMap<String, broadcast::Sender<SessionEvent>>>,
    teardown_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    artifact_gc_lock: tokio::sync::RwLock<()>,
    wait_graph: Arc<WaitGraph>,
    wait_notify: Arc<Notify>,
}

impl Drop for EngineInner {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.live_sessions.lock() {
            for (_, live) in guard.drain() {
                live.drain_handle.abort();
            }
        }
    }
}

impl EngineInner {
    fn broadcast_sender(&self, session_id: &str) -> broadcast::Sender<SessionEvent> {
        let cap = self
            .config
            .event_broadcast_capacity
            .max(MIN_BROADCAST_CAPACITY);
        let mut guard = self.channels.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .entry(session_id.to_owned())
            .or_insert_with(|| broadcast::channel(cap).0)
            .clone()
    }

    fn emit_live(&self, session_id: &str, event: SessionEvent) {
        let tx = {
            let guard = self.channels.lock().unwrap_or_else(|e| e.into_inner());
            guard.get(session_id).cloned()
        };
        if let Some(sender) = tx {
            let _ = sender.send(event);
        }
    }

    fn session_teardown_lock(&self, session_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut guard = self
            .teardown_locks
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            guard
                .entry(session_id.to_owned())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    fn prune_teardown_lock(&self, session_id: &str, lock: Arc<tokio::sync::Mutex<()>>) {
        let mut guard = self
            .teardown_locks
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if guard
            .get(session_id)
            .is_some_and(|entry| Arc::ptr_eq(entry, &lock) && Arc::strong_count(entry) == 2)
        {
            guard.remove(session_id);
        }
    }

    fn remove_session_runtime_state(&self, session_id: &str) {
        self.channels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(session_id);
        self.teardown_locks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(session_id);
    }

    /// Caller must hold `self.artifact_gc_lock.read()` across this call and any enclosing
    /// SQLite row insertion that links `artifact_id` to `session_id`.
    async fn spill_and_record_artifact_locked(
        &self,
        text: String,
        root_session_id: &str,
        session_id: &str,
    ) -> Result<(Option<String>, Option<ArtifactRef>), CoreError> {
        let (inline, artifact) = self.artifacts.spill_inline_text(text)?;
        if let Some(ref art) = artifact {
            self.store
                .record_artifact(
                    art.clone(),
                    Some(root_session_id.to_owned()),
                    Some(session_id.to_owned()),
                )
                .await?;
        }
        Ok((inline, artifact))
    }

    async fn spill_and_record_artifact(
        &self,
        text: String,
        root_session_id: &str,
        session_id: &str,
    ) -> Result<(Option<String>, Option<ArtifactRef>), CoreError> {
        let _gc_guard = self.artifact_gc_lock.read().await;
        self.spill_and_record_artifact_locked(text, root_session_id, session_id)
            .await
    }

    fn get_live_driver(&self, session_id: &str) -> Option<(Arc<Box<dyn DriverSession>>, u64)> {
        let guard = self.live_sessions.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .get(session_id)
            .map(|l| (Arc::clone(&l.driver_session), l.generation))
    }

    fn get_live_turn_handle(&self, session_id: &str) -> Option<LiveTurnHandle> {
        let guard = self.live_sessions.lock().unwrap_or_else(|e| e.into_inner());
        guard.get(session_id).map(|l| {
            (
                Arc::clone(&l.driver_session),
                l.generation,
                l.effort_scope,
                l.output_schema_support,
                Arc::clone(&l.pending_effort),
                Arc::clone(&l.pending_placeholder),
            )
        })
    }

    fn get_live_answer_handle(&self, session_id: &str) -> Option<LiveAnswerHandle> {
        let guard = self.live_sessions.lock().unwrap_or_else(|e| e.into_inner());
        guard.get(session_id).map(|l| {
            (
                Arc::clone(&l.driver_session),
                Arc::clone(&l.answer_lock),
                Arc::clone(&l.denial_epoch),
                Arc::clone(&l.denial_commit_lock),
            )
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn install_live_session(
        self: &Arc<Self>,
        session_id: String,
        generation: u64,
        root_session_id: String,
        output_schema_support: OutputSchemaSupport,
        has_session_output_schema: bool,
        effort_scope: SettingScope,
        mut driver_session: Box<dyn DriverSession>,
    ) {
        let event_rx = driver_session.take_events();
        let driver_arc = Arc::new(driver_session);
        let pending_effort: PendingEffortSlot = Arc::new(Mutex::new(None));
        let pending_placeholder: PendingPlaceholderSlot = Arc::new(Mutex::new(None));
        let denial_epoch = Arc::new(AtomicU64::new(0));
        let denial_commit_lock = Arc::new(tokio::sync::Mutex::new(()));
        let _ = self.broadcast_sender(&session_id);

        let weak = Arc::downgrade(self);
        let driver_weak = Arc::downgrade(&driver_arc);
        let sid_clone = session_id.clone();
        let pending_for_drain = Arc::clone(&pending_effort);
        let placeholder_for_drain = Arc::clone(&pending_placeholder);
        let denial_epoch_for_drain = Arc::clone(&denial_epoch);
        let denial_commit_for_drain = Arc::clone(&denial_commit_lock);
        let drain_handle = tokio::spawn(async move {
            if let Some(rx) = event_rx {
                drain_driver_events(
                    weak,
                    driver_weak,
                    sid_clone,
                    root_session_id,
                    generation,
                    output_schema_support,
                    has_session_output_schema,
                    pending_for_drain,
                    placeholder_for_drain,
                    denial_epoch_for_drain,
                    denial_commit_for_drain,
                    rx,
                )
                .await;
            }
        });

        let mut guard = self.live_sessions.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(prev) = guard.insert(
            session_id,
            LiveSession {
                driver_session: driver_arc,
                answer_lock: Arc::new(tokio::sync::Mutex::new(())),
                generation,
                effort_scope,
                output_schema_support,
                pending_effort,
                pending_placeholder,
                denial_epoch,
                denial_commit_lock,
                drain_handle,
            },
        ) {
            prev.drain_handle.abort();
        }
    }

    fn take_live_if_generation(&self, session_id: &str, generation: u64) -> Option<LiveSession> {
        let mut guard = self.live_sessions.lock().unwrap_or_else(|e| e.into_inner());
        if guard
            .get(session_id)
            .is_some_and(|live| live.generation == generation)
        {
            guard.remove(session_id)
        } else {
            None
        }
    }

    fn take_live_session(&self, session_id: &str) -> Option<LiveSession> {
        let mut guard = self.live_sessions.lock().unwrap_or_else(|e| e.into_inner());
        guard.remove(session_id)
    }
}

/// Core orchestration engine for Dolgorae v2.
pub struct CoreEngine {
    inner: Arc<EngineInner>,
}

impl CoreEngine {
    /// Initializes SQLite persistence, content-addressed artifact storage,
    /// driver registry, and runs deterministic startup crash recovery.
    pub async fn new(
        config: CoreConfig,
        drivers: Vec<Arc<dyn AgentDriver>>,
    ) -> Result<Self, CoreError> {
        let artifacts = ArtifactStore::open(&config.home_dir)?;
        let store = Store::open(&config.home_dir, config.max_retained_events_per_session)?;
        let _ = store.recover_on_startup().await?;

        let mut driver_map = HashMap::new();
        for drv in drivers {
            driver_map.insert(drv.driver_id().to_owned(), drv);
        }

        Ok(Self {
            inner: Arc::new(EngineInner {
                config,
                store,
                artifacts,
                drivers: driver_map,
                live_sessions: Mutex::new(HashMap::new()),
                channels: Mutex::new(HashMap::new()),
                teardown_locks: Mutex::new(HashMap::new()),
                artifact_gc_lock: tokio::sync::RwLock::new(()),
                wait_graph: Arc::new(WaitGraph::new()),
                wait_notify: Arc::new(Notify::new()),
            }),
        })
    }

    /// Probes all registered drivers and returns daemon capabilities and bounds.
    #[allow(deprecated)]
    pub async fn capabilities(&self) -> Result<CapabilitiesSnapshot, CoreError> {
        let mut driver_caps = Vec::with_capacity(self.inner.drivers.len());
        let mut ids: Vec<&String> = self.inner.drivers.keys().collect();
        ids.sort();
        for id in ids {
            let drv = &self.inner.drivers[id];
            match drv.probe().await {
                Ok(caps) => driver_caps.push(caps),
                Err(err) => driver_caps.push(dolgorae_spi::DriverCapabilities {
                    driver_id: id.clone(),
                    cli_version: None,
                    available: false,
                    unavailable_reason: Some(err.to_string()),
                    models: Vec::new(),
                    minimum_version: None,
                    features: DriverFeatures::default(),
                    supports_effort: false,
                    supports_interactive_approval: false,
                    native_output_schema: false,
                    supports_mcp_injection: false,
                    supports_resume: false,
                }),
            }
        }
        Ok(CapabilitiesSnapshot {
            api_version: "v2".to_owned(),
            bounds: SizeBounds::default(),
            context_refs: Some(crate::types::ContextRefsCapabilities::default()),
            drivers: driver_caps,
        })
    }

    /// Lists resolved roles for an optional workspace (`<workspace>/.dolgorae/roles`
    /// shadowing `<home_dir>/roles`).
    pub fn list_roles(&self, workspace: Option<&Path>) -> Result<Vec<RoleSummary>, CoreError> {
        roles::list_roles(&self.inner.config.home_dir, workspace)
    }

    /// Loads one resolved role by name.
    pub fn get_role(&self, name: &str, workspace: Option<&Path>) -> Result<RoleDetail, CoreError> {
        roles::load_role(&self.inner.config.home_dir, workspace, name)
    }

    /// Verifies a scoped actor bearer token using constant-time digest comparison
    /// and active session/root scope binding.
    pub async fn authenticate_actor_token(&self, token: &str) -> Result<ActorScope, CoreError> {
        self.inner.store.verify_actor_token(token).await
    }

    /// Mints a fresh scoped actor bearer token for an active session (ExternalHost only).
    pub async fn mint_actor_token(
        &self,
        caller: &CallerContext,
        session_id: &str,
    ) -> Result<Zeroizing<String>, CoreError> {
        if !matches!(caller, CallerContext::ExternalHost) {
            return Err(CoreError::forbidden_scope(
                "only external host callers may mint actor tokens directly",
            ));
        }
        self.inner
            .store
            .mint_actor_token_for_session(session_id)
            .await
    }

    /// Creates a root session or delegated child actor, enforcing Invariant 4,
    /// role trust boundaries, writer leases, and immediate event-stream draining.
    pub async fn create_session(
        &self,
        caller: &CallerContext,
        mut req: CreateSessionRequest,
    ) -> Result<SessionSnapshot, CoreError> {
        reject_self_only_actor(caller, "create_session")?;
        if req.role.is_some() && req.inline_instructions.is_some() {
            return Err(CoreError::bad_request(
                "cannot specify both 'role' and 'inline_instructions' in the same request",
            ));
        }
        let inline_sha256 = match req.inline_instructions.as_ref() {
            Some(inline) => Some(roles::parse_inline_instructions(
                &inline.name,
                &inline.text,
            )?),
            None => None,
        };
        let explicit_refs = crate::context::validate_explicit_context_refs(&req.context_refs)?;
        let canon_ws = canonicalize_workspace(&req.workspace)?;
        let canon_ws_str = path_to_string(&canon_ws)?;
        let canon_read_roots = canonicalize_read_roots(&mut req.constraints)?;

        let parent_id = match caller {
            CallerContext::ExternalHost => req.parent_session_id.clone(),
            CallerContext::ScopedActor(scope) => {
                if !req.mcp_servers.is_empty() {
                    return Err(CoreError::forbidden_scope(
                        "scoped actor cannot attach caller-supplied MCP servers",
                    ));
                }
                if let Some(ref requested_parent) = req.parent_session_id
                    && requested_parent != &scope.session_id
                {
                    return Err(CoreError::forbidden_scope(
                        "scoped actor can only delegate children under its own session_id",
                    ));
                }
                if !canon_ws.starts_with(&scope.workspace) {
                    return Err(CoreError::forbidden_scope(format!(
                        "workspace '{}' escapes actor workspace '{}'",
                        canon_ws.display(),
                        scope.workspace.display()
                    )));
                }
                for root in &canon_read_roots {
                    if !root.starts_with(&scope.workspace) {
                        return Err(CoreError::forbidden_scope(format!(
                            "read_root '{}' escapes actor workspace '{}'",
                            root.display(),
                            scope.workspace.display()
                        )));
                    }
                }
                Some(scope.session_id.clone())
            }
        };

        let session_id = format!("sess-{}", Uuid::now_v7());
        let (root_session_id, depth, policy, parent_record) = if let Some(ref pid) = parent_id {
            let parent = self.inner.store.get_session_record(pid).await?;
            if matches!(
                parent.snapshot.status,
                SessionStatus::Closed | SessionStatus::Failed
            ) {
                return Err(CoreError::snapshot_conflict(
                    "cannot delegate under a closed or failed parent session",
                ));
            }
            let next_depth = parent.snapshot.depth.saturating_add(1);
            if next_depth > parent.snapshot.policy.max_delegation_depth {
                return Err(CoreError::delegation_depth_exceeded(format!(
                    "delegation depth {next_depth} exceeds max_delegation_depth {}",
                    parent.snapshot.policy.max_delegation_depth
                )));
            }
            if let Some(req_policy) = req.policy {
                req_policy.validate()?;
                if req_policy.max_delegation_depth > parent.snapshot.policy.max_delegation_depth
                    || (req_policy.allow_actor_collaboration
                        && !parent.snapshot.policy.allow_actor_collaboration)
                {
                    return Err(CoreError::forbidden_scope(
                        "child session cannot weaken parent delegation policy",
                    ));
                }
            }
            (
                parent.snapshot.root_session_id.clone(),
                next_depth,
                parent.snapshot.policy,
                Some(parent),
            )
        } else {
            let policy = req.policy.unwrap_or_default();
            policy.validate()?;
            (session_id.clone(), 0u8, policy, None)
        };

        let loaded_role = match req.role.as_deref() {
            Some(role_name) => Some(roles::load_role(
                &self.inner.config.home_dir,
                Some(&canon_ws),
                role_name,
            )?),
            None => None,
        };

        let driver_id = req
            .driver
            .clone()
            .or_else(|| loaded_role.as_ref().and_then(|r| r.summary.driver.clone()))
            .ok_or_else(|| {
                CoreError::bad_request("driver must be specified or provided by role")
            })?;

        let driver = self.inner.drivers.get(&driver_id).cloned().ok_or_else(|| {
            CoreError::driver_unavailable(format!("unknown driver '{driver_id}'"))
        })?;

        let mailbox_tool_profile = if req.allow_delegation || parent_id.is_some() {
            if matches!(
                req.mailbox_tools,
                Some(MailboxToolProfile::None | MailboxToolProfile::SelfOnly)
            ) {
                return Err(CoreError::bad_request(
                    "delegated children and delegating root sessions cannot disable or downgrade mailbox_tools",
                ));
            }
            MailboxToolProfile::Full
        } else {
            match req.mailbox_tools {
                None | Some(MailboxToolProfile::None) => MailboxToolProfile::None,
                Some(MailboxToolProfile::SelfOnly) => MailboxToolProfile::SelfOnly,
                Some(MailboxToolProfile::Full) => {
                    return Err(CoreError::bad_request(
                        "mailbox_tools 'full' requires allow_delegation or a delegated child session",
                    ));
                }
            }
        };

        let caps = driver.probe().await?;
        if !caps.available {
            return Err(CoreError::driver_unavailable(
                caps.unavailable_reason
                    .unwrap_or_else(|| format!("driver '{driver_id}' is unavailable")),
            ));
        }
        if mailbox_tool_profile == MailboxToolProfile::SelfOnly {
            if !caps.mcp_injection_supported() {
                return Err(CoreError::driver_unsupported(format!(
                    "driver '{driver_id}' does not support MCP injection required for mailbox_tools 'self_only'"
                )));
            }
            if self.inner.config.mcp_bin_path.is_none() {
                return Err(CoreError::driver_unsupported(
                    "daemon has no configured MCP binary path (mcp_bin_path) required for mailbox_tools 'self_only'",
                ));
            }
        }

        let access = req
            .access
            .or_else(|| loaded_role.as_ref().map(|r| r.summary.access))
            .unwrap_or(AccessMode::ReadOnly);

        // Role trust boundary & non-escalation check.
        if let CallerContext::ScopedActor(scope) = caller
            && scope.access == AccessMode::ReadOnly
            && access == AccessMode::WorkspaceWrite
        {
            return Err(CoreError::forbidden_scope(
                "read_only scoped actor cannot escalate child access to workspace_write",
            ));
        }
        if let Some(ref parent) = parent_record {
            let parent_ws = Path::new(&parent.snapshot.workspace);
            if !canon_ws.starts_with(parent_ws) {
                return Err(CoreError::forbidden_scope(format!(
                    "child workspace '{}' escapes parent workspace '{}'",
                    canon_ws.display(),
                    parent_ws.display()
                )));
            }
            if parent.snapshot.access == AccessMode::ReadOnly
                && access == AccessMode::WorkspaceWrite
            {
                return Err(CoreError::forbidden_scope(
                    "child of read_only parent cannot escalate access to workspace_write",
                ));
            }
        }

        // Ancestor (role/instruction_name, canonical_workspace) re-entry cycle detection.
        let candidate_instruction_name = req
            .role
            .as_deref()
            .or(req.inline_instructions.as_ref().map(|i| i.name.as_str()));
        if let (Some(pid), Some(inst_name)) = (parent_id.as_deref(), candidate_instruction_name) {
            let ancestors = self.inner.store.get_ancestors(pid).await?;
            for anc in ancestors {
                let anc_name = anc.role.as_deref().or(anc.instruction_name.as_deref());
                if matches!(anc.status, SessionStatus::Active | SessionStatus::Idle)
                    && anc_name == Some(inst_name)
                    && anc.workspace == canon_ws_str
                {
                    return Err(CoreError::delegation_cycle(format!(
                        "delegation cycle: ancestor '{}' already owns role/instruction '{}' on workspace '{}'",
                        anc.session_id, inst_name, canon_ws_str
                    )));
                }
            }
        }

        validate_session_request_constraints(access, &req.constraints)?;
        check_read_roots_driver_support(&driver_id, caps.features.read_roots, &req.constraints)?;
        dolgorae_spi::validate_caller_mcp_servers(&req.mcp_servers)
            .map_err(CoreError::bad_request)?;
        let require_attach_verify = req
            .require_mcp_attach_verification
            .unwrap_or_else(|| driver.supports_caller_mcp_attach_verification());
        if !req.mcp_servers.is_empty() {
            if !caps.mcp_injection_supported() {
                return Err(CoreError::driver_unsupported(format!(
                    "driver '{driver_id}' does not support caller-supplied MCP servers"
                )));
            }
            if require_attach_verify && !driver.supports_caller_mcp_attach_verification() {
                return Err(CoreError::driver_unsupported(format!(
                    "driver '{driver_id}' does not support caller-supplied MCP server attach verification"
                )));
            }
        }

        // Optional single-writer lease conflict check.
        if access == AccessMode::WorkspaceWrite {
            self.inner
                .store
                .check_writer_lease_conflict(&canon_ws_str, None)
                .await?;
        }

        let approval_policy = req
            .approval_policy
            .or_else(|| loaded_role.as_ref().map(|r| r.summary.approval_policy))
            .unwrap_or(ApprovalPolicy::Interactive);

        if let Some(ref parent) = parent_record {
            check_approval_policy_escalation(parent.snapshot.approval_policy, approval_policy)?;
        }

        let model = req
            .model
            .clone()
            .or_else(|| loaded_role.as_ref().and_then(|r| r.summary.model.clone()));
        let effort = req
            .effort
            .clone()
            .or_else(|| loaded_role.as_ref().and_then(|r| r.summary.effort.clone()));
        let output_schema = req
            .output_schema
            .clone()
            .or_else(|| loaded_role.as_ref().and_then(|r| r.output_schema.clone()));
        let (instruction_name, role_snapshot_sha256, role_instructions) =
            if let Some(inline) = req.inline_instructions {
                (Some(inline.name), inline_sha256, Some(inline.text))
            } else if let Some(loaded) = loaded_role.as_ref() {
                (
                    req.role.clone(),
                    Some(loaded.summary.snapshot_sha256.clone()),
                    Some(loaded.instructions.clone()),
                )
            } else {
                (None, None, None)
            };

        let stored_context_refs = match parent_record.as_ref() {
            Some(parent) => crate::context::merge_inherited_context_refs(
                explicit_refs,
                &parent.snapshot.context_refs,
            ),
            None => explicit_refs,
        };
        let composed_ctx = crate::context::compose_aquarium_context(
            &session_id,
            &root_session_id,
            &stored_context_refs,
        );
        if let Some(ref diag) = composed_ctx.diagnostic {
            tracing::warn!(
                session_id = %session_id,
                omitted = composed_ctx.omitted_count,
                "{diag}"
            );
        }

        let mut actor_token_hash = None;
        let mut mcp_servers = Vec::new();
        let mut mailbox_mcp_injected = false;
        if mailbox_tool_profile != MailboxToolProfile::None {
            let (raw_token, hash) = generate_actor_token()?;
            actor_token_hash = Some(hash);
            if caps.mcp_injection_supported()
                && let Some(ref bin_path) = self.inner.config.mcp_bin_path
            {
                mcp_servers.push(build_scoped_mcp_injection(
                    bin_path,
                    self.inner.config.socket_path.as_deref(),
                    &session_id,
                    &root_session_id,
                    &raw_token,
                    mailbox_tool_profile,
                ));
                mailbox_mcp_injected = true;
            }
        }
        mcp_servers.extend(req.mcp_servers.iter().cloned());
        for entry in &mut mcp_servers {
            entry.env.insert(
                crate::context::AQUARIUM_CONTEXT_ENV.to_owned(),
                composed_ctx.value.clone(),
            );
        }

        let mut spec_env = BTreeMap::new();
        spec_env.insert(
            crate::context::AQUARIUM_CONTEXT_ENV.to_owned(),
            composed_ctx.value,
        );

        let spec = SessionSpec {
            workspace: canon_ws.clone(),
            role_instructions: role_instructions.clone(),
            model: model.clone(),
            effort: effort.clone(),
            access,
            approval_policy,
            output_schema: output_schema.clone(),
            mcp_servers,
            env: spec_env,
            constraints: req.constraints.clone(),
        };

        let driver_session = driver.start_session(spec).await?;
        let provider_session_id = driver_session.provider_session_id().to_owned();
        let session_caps = driver_session.session_capabilities();
        let effort_scope = if session_caps.effort_scope != SettingScope::Unknown {
            session_caps.effort_scope
        } else {
            caps.effort_scope()
        };
        let output_schema_support = resolve_output_schema_support(&session_caps, &caps);
        let has_session_output_schema = output_schema.is_some();

        let effective_settings = match assemble_and_verify_effective_settings(
            driver_session.effective_settings(),
            &req.constraints,
            &req.mcp_servers,
            require_attach_verify,
            &canon_ws_str,
            model.as_deref(),
            effort.as_deref(),
            approval_policy,
            output_schema.is_some(),
            output_schema_support,
            mailbox_mcp_injected,
        ) {
            Ok(eff) => eff,
            Err(err) => {
                close_driver_on_abort(&session_id, driver_session, "constraint/auth rejection")
                    .await;
                return Err(err);
            }
        };

        let (snapshot, created_ev) = match self
            .inner
            .store
            .insert_session(NewSessionRow {
                session_id: session_id.clone(),
                root_session_id: root_session_id.clone(),
                parent_session_id: parent_id,
                depth,
                policy,
                allow_delegation: req.allow_delegation,
                mailbox_tool_profile,
                role: req.role,
                instruction_name,
                role_snapshot_sha256,
                role_instructions,
                driver: driver_id,
                provider_session_id,
                model,
                effort,
                workspace: canon_ws_str,
                access,
                approval_policy,
                output_schema,
                actor_token_hash,
                context_refs: stored_context_refs,
                constraints: req.constraints,
                effective_settings,
            })
            .await
        {
            Ok(pair) => pair,
            Err(err) => {
                close_driver_on_abort(&session_id, driver_session, "insert failure").await;
                return Err(err);
            }
        };

        self.inner.install_live_session(
            session_id.clone(),
            snapshot.session_generation,
            root_session_id,
            output_schema_support,
            has_session_output_schema,
            effort_scope,
            driver_session,
        );
        self.inner.emit_live(&session_id, created_ev);
        Ok(snapshot)
    }

    /// Fetches the current coherent snapshot of a session.
    pub async fn get_session(
        &self,
        caller: &CallerContext,
        session_id: &str,
    ) -> Result<SessionSnapshot, CoreError> {
        let rec = self.inner.store.get_session_record(session_id).await?;
        authorize_self_or_direct_child(caller, &rec.snapshot)?;
        Ok(rec.snapshot)
    }

    /// Fetches the derived provider-neutral activity status of a session (`specs` §12).
    pub async fn get_activity_status(
        &self,
        caller: &CallerContext,
        session_id: &str,
    ) -> Result<ActivityStatus, CoreError> {
        let rec = self.inner.store.get_session_record(session_id).await?;
        authorize_self_or_direct_child(caller, &rec.snapshot)?;
        Ok(rec.activity_status)
    }

    /// Lists sessions visible to `caller`, automatically scoped to the actor's
    /// `root_session_id` when invoked by a `ScopedActor`.
    pub async fn list_sessions(
        &self,
        caller: &CallerContext,
        mut filter: SessionFilter,
    ) -> Result<Vec<SessionSnapshot>, CoreError> {
        reject_self_only_actor(caller, "list_sessions")?;
        if let CallerContext::ScopedActor(scope) = caller {
            if let Some(ref requested_root) = filter.root_session_id
                && requested_root != &scope.root_session_id
            {
                return Err(CoreError::forbidden_scope(
                    "scoped actor cannot query sessions outside its root_session_id",
                ));
            }
            filter.root_session_id = Some(scope.root_session_id.clone());
        }
        if let Some(ref raw_ws) = filter.workspace {
            filter.workspace = Some(crate::context::normalize_workspace_filter(raw_ws)?);
        }
        if let Some(ref ctx_ref) = filter.context_ref {
            crate::context::validate_context_ref(ctx_ref)?;
        }
        self.inner.store.list_sessions(filter).await
    }

    /// Resumes an idle/detached session, bumping `session_generation`, rotating
    /// any delegating actor token, re-injecting scoped MCP, and immediately
    /// attaching the driver event drain task.
    pub async fn resume_session(
        &self,
        caller: &CallerContext,
        session_id: &str,
        req: ResumeSessionRequest,
    ) -> Result<SessionSnapshot, CoreError> {
        let rec = self.inner.store.get_session_record(session_id).await?;
        authorize_direct_child(caller, &rec.snapshot, "resume_session")?;
        if rec.snapshot.status == SessionStatus::Closed {
            return Err(CoreError::snapshot_conflict(
                "cannot resume a closed session",
            ));
        }

        let driver = self
            .inner
            .drivers
            .get(&rec.snapshot.driver)
            .cloned()
            .ok_or_else(|| {
                CoreError::driver_unavailable(format!("unknown driver '{}'", rec.snapshot.driver))
            })?;

        let caps = driver.probe().await?;
        if !caps.available {
            return Err(CoreError::driver_unavailable(
                caps.unavailable_reason
                    .unwrap_or_else(|| format!("driver '{}' is unavailable", rec.snapshot.driver)),
            ));
        }
        let live_resume_unsupported = self
            .inner
            .get_live_driver(session_id)
            .is_some_and(|(drv, _)| drv.session_capabilities().resume == Some(false));
        let persisted_ephemeral = rec.snapshot.effective_settings.non_persistent_history.value
            == Some(true)
            || rec
                .constraints
                .non_persistent_history
                .is_some_and(|c| c.value);
        if !caps.resume_supported() || live_resume_unsupported || persisted_ephemeral {
            return Err(CoreError::driver_unsupported(format!(
                "driver '{}' does not support resuming this session",
                rec.snapshot.driver
            )));
        }

        let access = req.access.unwrap_or(rec.snapshot.access);
        validate_session_request_constraints(access, &rec.constraints)?;
        check_read_roots_driver_support(
            &rec.snapshot.driver,
            caps.features.read_roots,
            &rec.constraints,
        )?;
        if let CallerContext::ScopedActor(scope) = caller
            && scope.access == AccessMode::ReadOnly
            && access == AccessMode::WorkspaceWrite
        {
            return Err(CoreError::forbidden_scope(
                "read_only scoped actor cannot escalate session to workspace_write on resume",
            ));
        }
        if access == AccessMode::WorkspaceWrite {
            self.inner
                .store
                .check_writer_lease_conflict(&rec.snapshot.workspace, Some(session_id))
                .await?;
        }

        let model = req.model.or_else(|| rec.snapshot.model.clone());
        let effort = req.effort.or_else(|| rec.snapshot.effort.clone());
        let approval_policy = req.approval_policy.unwrap_or(rec.snapshot.approval_policy);
        if matches!(caller, CallerContext::ScopedActor(_)) {
            check_approval_policy_escalation(rec.snapshot.approval_policy, approval_policy)?;
        }

        let composed_ctx = crate::context::compose_aquarium_context(
            session_id,
            &rec.snapshot.root_session_id,
            &rec.snapshot.context_refs,
        );
        if let Some(ref diag) = composed_ctx.diagnostic {
            tracing::warn!(
                session_id = %session_id,
                omitted = composed_ctx.omitted_count,
                "{diag}"
            );
        }

        let mailbox_tool_profile =
            if rec.allow_delegation || rec.snapshot.parent_session_id.is_some() {
                MailboxToolProfile::Full
            } else {
                rec.mailbox_tool_profile
            };
        if mailbox_tool_profile == MailboxToolProfile::SelfOnly {
            if !caps.mcp_injection_supported() {
                return Err(CoreError::driver_unsupported(format!(
                    "driver '{}' does not support MCP injection required for mailbox_tools 'self_only'",
                    rec.snapshot.driver
                )));
            }
            if self.inner.config.mcp_bin_path.is_none() {
                return Err(CoreError::driver_unsupported(
                    "daemon has no configured MCP binary path (mcp_bin_path) required for mailbox_tools 'self_only'",
                ));
            }
        }

        let mut new_actor_token_hash = None;
        let mut mcp_servers = Vec::new();
        let mut mailbox_mcp_injected = false;
        if mailbox_tool_profile != MailboxToolProfile::None {
            let (raw_token, hash) = generate_actor_token()?;
            new_actor_token_hash = Some(hash);
            if caps.mcp_injection_supported()
                && let Some(ref bin_path) = self.inner.config.mcp_bin_path
            {
                mcp_servers.push(build_scoped_mcp_injection(
                    bin_path,
                    self.inner.config.socket_path.as_deref(),
                    session_id,
                    &rec.snapshot.root_session_id,
                    &raw_token,
                    mailbox_tool_profile,
                ));
                mailbox_mcp_injected = true;
            }
        }
        for entry in &mut mcp_servers {
            entry.env.insert(
                crate::context::AQUARIUM_CONTEXT_ENV.to_owned(),
                composed_ctx.value.clone(),
            );
        }

        let mut spec_env = BTreeMap::new();
        spec_env.insert(
            crate::context::AQUARIUM_CONTEXT_ENV.to_owned(),
            composed_ctx.value,
        );

        let spec = ResumeSpec {
            provider_session_id: rec.provider_session_id.clone(),
            workspace: PathBuf::from(&rec.snapshot.workspace),
            role_instructions: rec.role_instructions.clone(),
            model: model.clone(),
            effort: effort.clone(),
            access,
            approval_policy,
            output_schema: rec.output_schema.clone(),
            mcp_servers,
            env: spec_env,
            constraints: rec.constraints.clone(),
        };

        // If the session is currently live, cleanly close the old driver before resuming.
        // Do not hold session_teardown_lock here so concurrent resume stays non-blocking across paused close().
        let closed_live_generation =
            if let Some(old_live) = self.inner.take_live_session(session_id) {
                let old_gen = old_live.generation;
                old_live.drain_handle.abort();
                if let Err(join_err) = old_live.drain_handle.await
                    && join_err.is_panic()
                {
                    tracing::warn!(
                        session_id = %session_id,
                        error = %join_err,
                        "previous driver event drain panicked before resume"
                    );
                }
                match old_live.driver_session.close().await {
                    Ok(proof) => tracing::debug!(
                        session_id = %session_id,
                        ?proof,
                        "closed previous live driver session before resume"
                    ),
                    Err(err) => tracing::warn!(
                        session_id = %session_id,
                        error = %err,
                        "failed closing previous live driver session before resume"
                    ),
                }
                Some(old_gen)
            } else {
                None
            };

        let driver_session = match driver.resume_session(spec).await {
            Ok(session) => session,
            Err(err) => {
                if let Some(old_gen) = closed_live_generation {
                    self.rollback_failed_resume(session_id, old_gen).await;
                }
                return Err(err.into());
            }
        };
        let new_provider_sid = driver_session.provider_session_id().to_owned();
        let session_caps = driver_session.session_capabilities();
        let effort_scope = if session_caps.effort_scope != SettingScope::Unknown {
            session_caps.effort_scope
        } else {
            caps.effort_scope()
        };
        let output_schema_support = resolve_output_schema_support(&session_caps, &caps);
        let effective_settings = match assemble_and_verify_effective_settings(
            driver_session.effective_settings(),
            &rec.constraints,
            &[],
            true,
            &rec.snapshot.workspace,
            model.as_deref(),
            effort.as_deref(),
            approval_policy,
            rec.output_schema.is_some(),
            output_schema_support,
            mailbox_mcp_injected,
        ) {
            Ok(eff) => eff,
            Err(err) => {
                close_driver_on_abort(
                    session_id,
                    driver_session,
                    "resume constraint/auth rejection",
                )
                .await;
                if let Some(old_gen) = closed_live_generation {
                    self.rollback_failed_resume(session_id, old_gen).await;
                }
                return Err(err);
            }
        };

        let (snapshot, resumed_evs) = match self
            .inner
            .store
            .update_session_resumed(ResumeSessionUpdate {
                session_id: session_id.to_owned(),
                provider_session_id: new_provider_sid,
                model,
                effort,
                access,
                approval_policy,
                new_actor_token_hash,
                effective_settings,
            })
            .await
        {
            Ok(pair) => pair,
            Err(err) => {
                close_driver_on_abort(session_id, driver_session, "resume store update failure")
                    .await;
                if let Some(old_gen) = closed_live_generation {
                    self.rollback_failed_resume(session_id, old_gen).await;
                }
                return Err(err);
            }
        };

        self.inner.install_live_session(
            session_id.to_owned(),
            snapshot.session_generation,
            snapshot.root_session_id.clone(),
            output_schema_support,
            rec.output_schema.is_some(),
            effort_scope,
            driver_session,
        );
        for ev in resumed_evs {
            self.inner.emit_live(session_id, ev);
        }
        Ok(snapshot)
    }

    async fn rollback_failed_resume(&self, session_id: &str, expected_generation: u64) {
        match self
            .inner
            .store
            .detach_session_on_resume_failure(session_id, expected_generation)
            .await
        {
            Ok((_, evs)) if !evs.is_empty() => {
                for ev in evs {
                    self.inner.emit_live(session_id, ev);
                }
                self.inner.wait_notify.notify_waiters();
            }
            Ok(_) => {}
            Err(store_err) => tracing::warn!(
                session_id = %session_id,
                error = %store_err,
                "store error detaching active session after failed resume"
            ),
        }
    }

    /// Gracefully closes a session, revoking actor tokens, expiring pending
    /// interactions, releasing writer leases, and waking any waiters.
    pub async fn close_session(
        &self,
        caller: &CallerContext,
        session_id: &str,
    ) -> Result<SessionSnapshot, CoreError> {
        let rec = self.inner.store.get_session_record(session_id).await?;
        authorize_direct_child(caller, &rec.snapshot, "close_session")?;

        let teardown_lock = self.inner.session_teardown_lock(session_id);
        let _teardown_guard = teardown_lock.lock().await;

        let exit_proof = if let Some(live) = self.inner.take_live_session(session_id) {
            live.drain_handle.abort();
            if let Err(join_err) = live.drain_handle.await
                && join_err.is_panic()
            {
                tracing::warn!(
                    session_id = %session_id,
                    error = %join_err,
                    "driver event drain panicked before close_session abort"
                );
            }
            let proof = match live.driver_session.close().await {
                Ok(proof) => {
                    tracing::debug!(
                        session_id = %session_id,
                        ?proof,
                        "closed driver session"
                    );
                    proof
                }
                Err(err) => {
                    tracing::warn!(
                        session_id = %session_id,
                        error = %err,
                        "driver session close returned error"
                    );
                    ExitProof::unknown()
                }
            };
            let latest = live.driver_session.effective_settings();
            if let Err(err) = self
                .inner
                .store
                .update_session_effective_settings(session_id, live.generation, &latest)
                .await
            {
                tracing::warn!(session_id = %session_id, %err, "store error updating effective_settings on close_session");
            }
            Some(proof)
        } else {
            Some(ExitProof::unknown())
        };

        let close_res = self
            .inner
            .store
            .close_or_fail_session(
                session_id,
                SessionStatus::Closed,
                Some("closed".to_owned()),
                exit_proof,
                None,
            )
            .await;

        drop(_teardown_guard);
        self.inner.prune_teardown_lock(session_id, teardown_lock);
        let (snap, evs) = close_res?;
        for event in evs {
            self.inner.emit_live(session_id, event);
        }
        self.inner.wait_notify.notify_waiters();
        Ok(snap)
    }

    /// Permanently deletes a closed or failed session's durable records, events,
    /// turns, interactions, mailbox messages, and unshared artifacts while
    /// preserving any artifact still referenced by another session (`specs` §14.2).
    pub async fn purge_session(
        &self,
        caller: &CallerContext,
        session_id: &str,
    ) -> Result<PurgeSessionResponse, CoreError> {
        if matches!(caller, CallerContext::ScopedActor(_)) {
            return Err(CoreError::forbidden_scope(
                "scoped actor cannot purge sessions",
            ));
        }

        let inner = Arc::clone(&self.inner);
        let sid = session_id.to_owned();
        // Run teardown/GC serialization, SQLite purge, and unshared blob unlinking inside a
        // spawned task so client disconnect / future cancellation cannot release `_gc_guard`
        // early while `remove_blob` is still running.
        tokio::spawn(async move {
            let (purge_res, remove_runtime) = {
                let teardown_lock = inner.session_teardown_lock(&sid);
                let _teardown_guard = teardown_lock.lock().await;
                if inner.get_live_driver(&sid).is_some() {
                    (
                        Err(CoreError::snapshot_conflict(format!(
                            "cannot purge session '{sid}' while live driver handle is attached"
                        ))),
                        false,
                    )
                } else {
                    let _gc_guard = inner.artifact_gc_lock.write().await;
                    match inner.store.purge_session(&sid).await {
                        Ok((resp, blobs_to_remove)) => {
                            if !blobs_to_remove.is_empty() {
                                let artifacts = inner.artifacts.clone();
                                let blob_sid = sid.clone();
                                let _ = tokio::task::spawn_blocking(move || {
                                    for sha in blobs_to_remove {
                                        if let Err(err) = artifacts.remove_blob(&sha) {
                                            tracing::warn!(
                                                session_id = %blob_sid,
                                                sha256 = %sha,
                                                error = %err,
                                                "failed to remove unreferenced artifact blob during purge"
                                            );
                                        }
                                    }
                                })
                                .await;
                            }
                            (Ok(resp), true)
                        }
                        Err(err) => {
                            let missing = err.code == crate::error::ErrorCode::NotFound;
                            (Err(err), missing)
                        }
                    }
                }
            };
            if remove_runtime {
                inner.remove_session_runtime_state(&sid);
            }
            let resp = purge_res?;
            inner.wait_notify.notify_waiters();
            Ok(resp)
        })
        .await
        .map_err(|e| CoreError::internal(format!("purge task failed: {e}")))?
    }

    /// Gracefully detaches all live driver sessions on daemon shutdown (SIGINT/SIGTERM),
    /// closing driver processes (PGID teardown) while transitioning active sessions
    /// to resumable `Idle` state (bumping `session_generation`, revoking tokens,
    /// expiring pending interactions, and releasing writer leases).
    pub async fn shutdown_all_sessions(&self) {
        let drained: Vec<(String, LiveSession)> = {
            let mut guard = self
                .inner
                .live_sessions
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            guard.drain().collect()
        };

        for (sid, live) in drained {
            live.drain_handle.abort();
            match live.driver_session.close().await {
                Ok(proof) => tracing::debug!(
                    session_id = %sid,
                    ?proof,
                    "closed driver session on daemon shutdown"
                ),
                Err(err) => tracing::warn!(
                    session_id = %sid,
                    error = %err,
                    "driver session close returned error on daemon shutdown"
                ),
            }
            let _ = self.inner.store.detach_session_on_shutdown(&sid).await;
        }
        self.inner.wait_notify.notify_waiters();
    }

    /// Submits a new turn to an active session, rejecting concurrent active
    /// turns with `409 SNAPSHOT_CONFLICT`.
    pub async fn submit_turn(
        &self,
        caller: &CallerContext,
        session_id: &str,
        req: SubmitTurnRequest,
    ) -> Result<TurnAccepted, CoreError> {
        let rec = self.inner.store.get_session_record(session_id).await?;
        authorize_direct_child(caller, &rec.snapshot, "submit_turn")?;

        let (
            driver_session,
            generation,
            effort_scope,
            output_schema_support,
            pending_effort,
            pending_placeholder,
        ) = self.inner.get_live_turn_handle(session_id).ok_or_else(|| {
            CoreError::snapshot_conflict("session is not attached to a live driver")
        })?;

        if output_schema_support == OutputSchemaSupport::NativeSessionOnly
            && let (Some(bound), Some(override_schema)) = (
                rec.output_schema.as_ref(),
                req.output_schema_override.as_ref(),
            )
            && override_schema != bound
        {
            return Err(CoreError::bad_request(
                "output_schema_override conflicts with session-level output_schema on a session-scoped driver",
            ));
        }

        let attachment_artifact_ids: Vec<String> = req
            .attachments
            .iter()
            .filter_map(|att| self.inner.artifacts.artifact_id_for_path(&att.path))
            .collect();

        let placeholder = format!("pending-{}", Uuid::now_v7());
        let (inline_text, input_artifact, driver_text) = {
            let _gc_guard = self.inner.artifact_gc_lock.read().await;
            let (inline_text, input_artifact) = self
                .inner
                .spill_and_record_artifact_locked(
                    req.text.clone(),
                    &rec.snapshot.root_session_id,
                    session_id,
                )
                .await?;
            let claimed_mailbox = self
                .inner
                .store
                .reserve_active_turn(
                    session_id,
                    &placeholder,
                    inline_text.clone(),
                    input_artifact.clone(),
                    attachment_artifact_ids,
                    req.output_schema_override.clone(),
                )
                .await?;
            let driver_text = if claimed_mailbox.is_empty() {
                req.text
            } else {
                let resolved = match resolve_mailbox_bodies_locked(
                    &self.inner.artifacts,
                    claimed_mailbox,
                    self.inner.config.max_mailbox_message_bytes,
                )
                .await
                {
                    Ok(entries) => entries,
                    Err(err) => {
                        let _ = self
                            .inner
                            .store
                            .release_turn_reservation(session_id, &placeholder)
                            .await;
                        return Err(err);
                    }
                };
                format_first_turn_mailbox_preamble(&resolved, &req.text)
            };
            (inline_text, input_artifact, driver_text)
        };
        *pending_placeholder
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(placeholder.clone());
        let _placeholder_guard = PendingPlaceholderGuard {
            slot: Arc::clone(&pending_placeholder),
            placeholder: placeholder.clone(),
        };

        let requested_effort = req.effort.clone();
        let predicted_effort_applied = if requested_effort.is_some() {
            match effort_scope {
                SettingScope::PerTurn => Some(true),
                SettingScope::Session | SettingScope::Unsupported => Some(false),
                SettingScope::Unknown => None,
            }
        } else {
            None
        };
        if requested_effort.is_some() {
            *pending_effort.lock().unwrap_or_else(|e| e.into_inner()) =
                Some((requested_effort.clone(), predicted_effort_applied));
        }
        let _effort_guard = PendingEffortGuard(Arc::clone(&pending_effort));

        let ack = match driver_session
            .send_turn(TurnInput {
                text: driver_text,
                effort: req.effort,
                attachments: req.attachments,
                output_schema_override: req.output_schema_override.clone(),
            })
            .await
        {
            Ok(ack) => ack,
            Err(err) if err.kind() == DriverErrorKind::Timeout => {
                // Ambiguous vs post-start submission timeout (specs §11.2 #3):
                // only the owning live generation reconciles timeout failure, and the
                // durable store checks `session_generation == generation` inside a single
                // transaction so a concurrent `resume_session` cannot be clobbered.
                let teardown_lock = self.inner.session_teardown_lock(session_id);
                let _teardown_guard = teardown_lock.lock().await;
                if let Some(live) = self.inner.take_live_if_generation(session_id, generation) {
                    live.drain_handle.abort();
                    if let Err(join_err) = live.drain_handle.await
                        && join_err.is_panic()
                    {
                        tracing::warn!(
                            session_id = %session_id,
                            error = %join_err,
                            "driver event drain panicked before submission timeout abort"
                        );
                    }

                    // Close the provider process before releasing leases or revoking tokens.
                    let exit_proof = match driver_session.close().await {
                        Ok(proof) => {
                            tracing::debug!(
                                session_id = %session_id,
                                ?proof,
                                "closed driver session after submission timeout"
                            );
                            proof
                        }
                        Err(close_err) => {
                            tracing::warn!(
                                session_id = %session_id,
                                error = %close_err,
                                "driver session close failed after submission timeout"
                            );
                            ExitProof::unknown()
                        }
                    };

                    match self
                        .inner
                        .store
                        .fail_session_on_timeout(
                            session_id,
                            generation,
                            &err.to_string(),
                            err.native_code(),
                            Some(exit_proof),
                        )
                        .await
                    {
                        Ok(evs) if !evs.is_empty() => {
                            for ev in evs {
                                self.inner.emit_live(session_id, ev);
                            }
                            self.inner.wait_notify.notify_waiters();
                        }
                        Ok(_) => {}
                        Err(store_err) => tracing::warn!(
                            session_id = %session_id,
                            error = %store_err,
                            "store error failing session after submission timeout"
                        ),
                    }
                }
                drop(_teardown_guard);
                self.inner.prune_teardown_lock(session_id, teardown_lock);
                return Err(err.into());
            }
            Err(err) => {
                let _ = self
                    .inner
                    .store
                    .release_turn_reservation(session_id, &placeholder)
                    .await;
                return Err(err.into());
            }
        };

        let effort_applied = if requested_effort.is_some() {
            ack.effort_applied.or(predicted_effort_applied)
        } else {
            None
        };
        if requested_effort.is_some() {
            *pending_effort.lock().unwrap_or_else(|e| e.into_inner()) =
                Some((requested_effort.clone(), effort_applied));
        }

        let (revision, head_cursor, start_evs) = match self
            .inner
            .store
            .finalize_turn_start(
                session_id,
                &ack.turn_id,
                Some(&placeholder),
                inline_text,
                input_artifact,
                req.output_schema_override,
                requested_effort,
                effort_applied,
            )
            .await
        {
            Ok(res) => res,
            Err(err) => {
                // `driver.send_turn` already succeeded synchronously, so preserve
                // `delivered_in_turn_id` and leave `prior_turns >= 1`.
                if let Ok(fail_evs) = self
                    .inner
                    .store
                    .abandon_post_send_turn_reservation(
                        session_id,
                        &placeholder,
                        "TURN_FINALIZE_FAILED",
                        &err.to_string(),
                    )
                    .await
                {
                    for ev in fail_evs {
                        self.inner.emit_live(session_id, ev);
                    }
                }
                return Err(err);
            }
        };
        drop(_effort_guard);
        drop(_placeholder_guard);

        for ev in start_evs {
            self.inner.emit_live(session_id, ev);
        }
        Ok(TurnAccepted {
            session_id: session_id.to_owned(),
            turn_id: ack.turn_id,
            revision,
            head_cursor,
            effort_applied,
        })
    }

    /// Requests interruption of the active turn on a live session.
    pub async fn interrupt_turn(
        &self,
        caller: &CallerContext,
        session_id: &str,
        turn_id: &str,
    ) -> Result<(), CoreError> {
        let rec = self.inner.store.get_session_record(session_id).await?;
        authorize_direct_child(caller, &rec.snapshot, "interrupt_turn")?;
        if rec.snapshot.active_turn_id.as_deref() != Some(turn_id) {
            return Err(CoreError::not_found(format!(
                "active turn '{turn_id}' not found on session '{session_id}'"
            )));
        }
        let (driver_session, _) = self.inner.get_live_driver(session_id).ok_or_else(|| {
            CoreError::snapshot_conflict("session is not attached to a live driver")
        })?;
        driver_session.interrupt_turn(turn_id).await?;
        Ok(())
    }

    /// Lists status-only turn records for a session (omitting prompt and assistant bodies).
    pub async fn list_turns(
        &self,
        caller: &CallerContext,
        session_id: &str,
    ) -> Result<TurnListResponse, CoreError> {
        let rec = self.inner.store.get_session_record(session_id).await?;
        authorize_self_or_direct_child(caller, &rec.snapshot)?;
        self.inner.store.list_turns(session_id).await
    }

    /// Returns a single status-only turn record (omitting prompt and assistant bodies).
    pub async fn get_turn(
        &self,
        caller: &CallerContext,
        session_id: &str,
        turn_id: &str,
    ) -> Result<TurnRecord, CoreError> {
        if turn_id.trim().is_empty() {
            return Err(CoreError::bad_request("turn_id must not be empty"));
        }
        let rec = self.inner.store.get_session_record(session_id).await?;
        authorize_self_or_direct_child(caller, &rec.snapshot)?;
        self.inner.store.get_turn(session_id, turn_id).await
    }

    /// Returns a single turn record with its bounded final post-denial assistant output.
    pub async fn get_turn_result(
        &self,
        caller: &CallerContext,
        session_id: &str,
        turn_id: &str,
    ) -> Result<TurnResult, CoreError> {
        if turn_id.trim().is_empty() {
            return Err(CoreError::bad_request("turn_id must not be empty"));
        }
        let rec = self.inner.store.get_session_record(session_id).await?;
        authorize_self_or_direct_child(caller, &rec.snapshot)?;
        self.inner.store.get_turn_result(session_id, turn_id).await
    }

    /// Returns a bounded (`<= 4 MiB`) timeline page with distinct `highest_cursor`
    /// and opaque `next_page_token`.
    pub async fn get_timeline(
        &self,
        caller: &CallerContext,
        session_id: &str,
        page_token: Option<String>,
        limit: usize,
    ) -> Result<TimelinePage, CoreError> {
        let rec = self.inner.store.get_session_record(session_id).await?;
        authorize_self_or_direct_child(caller, &rec.snapshot)?;
        self.inner
            .store
            .list_timeline(session_id, page_token, limit)
            .await
    }

    /// Replays durable events strictly after `after` (or signals `RefreshRequired`
    /// on retention gap / future cursor) and returns a live broadcast receiver
    /// subscribed BEFORE the replay query so no live events are missed.
    pub async fn subscribe_events(
        &self,
        caller: &CallerContext,
        session_id: &str,
        after: Option<Cursor>,
    ) -> Result<(ReplayResult, broadcast::Receiver<SessionEvent>), CoreError> {
        let rec = self.inner.store.get_session_record(session_id).await?;
        authorize_self_or_direct_child(caller, &rec.snapshot)?;

        let rx = self.inner.broadcast_sender(session_id).subscribe();
        let replay = match after {
            Some(cursor) => self.inner.store.replay_events(session_id, cursor).await?,
            None => ReplayResult::Events(Vec::new()),
        };
        Ok((replay, rx))
    }

    /// Lists interactions for a session with current monotonic revision stamps.
    pub async fn list_interactions(
        &self,
        caller: &CallerContext,
        session_id: &str,
        status: Option<InteractionStatus>,
    ) -> Result<InteractionList, CoreError> {
        let rec = self.inner.store.get_session_record(session_id).await?;
        authorize_self_or_direct_child(caller, &rec.snapshot)?;
        self.inner.store.list_interactions(session_id, status).await
    }

    /// Answers a pending interaction with strict optimistic concurrency checks:
    /// serializes per session, validates read-only BEFORE driver delivery, and
    /// commits durable resolution ONLY AFTER the driver accepts the decision.
    ///
    /// Scoped actors are NEVER authorized to answer self or child approvals.
    pub async fn answer_interaction(
        &self,
        caller: &CallerContext,
        session_id: &str,
        interaction_id: &str,
        req: AnswerInteractionRequest,
    ) -> Result<AnswerInteractionResponse, CoreError> {
        if !matches!(caller, CallerContext::ExternalHost) {
            return Err(CoreError::forbidden_scope(
                "scoped actors cannot answer interactive approval requests",
            ));
        }

        let (driver_session, answer_lock, denial_epoch, denial_commit_lock) = self
            .inner
            .get_live_answer_handle(session_id)
            .ok_or_else(|| {
                CoreError::snapshot_conflict("session is not attached to a live driver")
            })?;

        let _serial = answer_lock.lock().await;

        let (answer_json, is_denied) = self
            .inner
            .store
            .validate_interaction_answer(session_id, interaction_id, req.clone())
            .await?;

        let _denial_commit_guard = if is_denied {
            // Serialize TurnCompleted against an in-flight denial answer AND bump denial_epoch
            // before driver delivery so fast drivers emitting post-denial deltas see the new epoch.
            denial_epoch.fetch_add(1, Ordering::SeqCst);
            Some(denial_commit_lock.lock().await)
        } else {
            None
        };

        let spi_answer = InteractionAnswer {
            interaction_id: interaction_id.to_owned(),
            decision_id: req.decision_id.clone(),
            answers: req.answers.clone(),
            payload: req.payload.clone(),
        };

        driver_session.answer_interaction(spi_answer).await?;

        let (resp, events) = self
            .inner
            .store
            .commit_interaction_answer(session_id, interaction_id, req, answer_json)
            .await?;
        drop(_denial_commit_guard);

        for ev in events {
            self.inner.emit_live(session_id, ev);
        }
        Ok(resp)
    }

    /// Delivers a durable mailbox message, enforcing tree isolation, parent-child
    /// vs. peer collaboration rules, and >256 KiB artifact spilling.
    pub async fn post_mailbox_message(
        &self,
        caller: &CallerContext,
        target_session_id: &str,
        req: PostMailboxRequest,
    ) -> Result<MailboxMessage, CoreError> {
        let target = self
            .inner
            .store
            .get_session_record(target_session_id)
            .await?;

        let (from_session_id, sender_kind) = match caller {
            CallerContext::ExternalHost => {
                if req.from_session_id.as_deref() == Some(target_session_id) {
                    return Err(CoreError::bad_request(
                        "external host cannot spoof target session as from_session_id",
                    ));
                }
                (req.from_session_id.clone(), MailboxSenderKind::Host)
            }
            CallerContext::ScopedActor(scope) => {
                if scope.mailbox_tool_profile == MailboxToolProfile::SelfOnly
                    && target_session_id != scope.session_id
                {
                    return Err(CoreError::forbidden_scope(
                        "self_only mailbox actor may only send messages to its own mailbox",
                    ));
                }
                if let Some(ref f) = req.from_session_id
                    && f != &scope.session_id
                {
                    return Err(CoreError::forbidden_scope(
                        "scoped actor cannot spoof from_session_id",
                    ));
                }
                let sk = if scope.session_id == target_session_id {
                    MailboxSenderKind::Self_
                } else {
                    MailboxSenderKind::Actor
                };
                (Some(scope.session_id.clone()), sk)
            }
        };

        let max_bytes = self.inner.config.max_mailbox_message_bytes;
        if req.body.len() > max_bytes {
            return Err(CoreError::payload_too_large(format!(
                "mailbox message body ({} bytes) exceeds maximum allowed size ({max_bytes} bytes)",
                req.body.len()
            ))
            .with_details(json!({
                "limit_kind": "mailbox_message_bytes",
                "limit": max_bytes,
                "actual": req.body.len(),
            })));
        }

        if let Some(ref sender_id) = from_session_id {
            let sender = self.inner.store.get_session_record(sender_id).await?;
            if sender.snapshot.root_session_id != target.snapshot.root_session_id {
                return Err(CoreError::forbidden_scope(
                    "cross-tree mailbox delivery is forbidden",
                ));
            }
            let is_self = sender_id == target_session_id;
            let is_direct_parent_child = target.snapshot.parent_session_id.as_deref()
                == Some(sender_id.as_str())
                || sender.snapshot.parent_session_id.as_deref() == Some(target_session_id);

            if !is_self
                && !is_direct_parent_child
                && !target.snapshot.policy.allow_actor_collaboration
            {
                return Err(CoreError::forbidden_scope(
                    "peer actor mailbox collaboration is disabled by session policy",
                ));
            }
        }

        let max_messages = self.inner.config.max_mailbox_messages_per_session;
        let current_count = self
            .inner
            .store
            .mailbox_message_count(target_session_id, sender_kind, from_session_id.as_deref())
            .await?;
        if current_count >= max_messages {
            return Err(CoreError::payload_too_large(format!(
                "session '{target_session_id}' mailbox reached maximum message limit ({max_messages})"
            ))
            .with_details(json!({
                "limit_kind": "mailbox_message_count",
                "limit": max_messages,
                "actual": current_count,
            })));
        }

        // Validate referenced artifact IDs against caller scope before spilling.
        // ExternalHost artifact_scopes grants happen atomically inside the
        // mailbox insert transaction after re-checking the count limit.
        let (msg, ev) = {
            let _gc_guard = self.inner.artifact_gc_lock.read().await;
            let required_root = match caller {
                CallerContext::ExternalHost => None,
                CallerContext::ScopedActor(scope) => Some(scope.root_session_id.as_str()),
            };
            for aid in &req.artifact_ids {
                let _ = self
                    .inner
                    .store
                    .get_artifact_meta(aid, required_root)
                    .await?;
            }

            let (inline_body, artifact) = self
                .inner
                .spill_and_record_artifact_locked(
                    req.body,
                    &target.snapshot.root_session_id,
                    target_session_id,
                )
                .await?;

            self.inner
                .store
                .post_mailbox_message(
                    NewMailboxRow {
                        message_id: format!("msg-{}", Uuid::now_v7()),
                        session_id: target_session_id.to_owned(),
                        from_session_id,
                        kind: req.kind,
                        sender_kind,
                        subject: req.subject,
                        inline_body,
                        artifact,
                        artifact_ids: req.artifact_ids,
                    },
                    max_messages,
                )
                .await?
        };

        self.inner.emit_live(target_session_id, ev);
        self.inner.wait_notify.notify_waiters();
        Ok(msg)
    }

    /// Lists durable mailbox messages for a session with bounded pagination.
    pub async fn list_mailbox_messages(
        &self,
        caller: &CallerContext,
        session_id: &str,
        page_token: Option<String>,
        limit: usize,
    ) -> Result<MailboxPage, CoreError> {
        let rec = self.inner.store.get_session_record(session_id).await?;
        match caller {
            CallerContext::ScopedActor(scope)
                if scope.mailbox_tool_profile == MailboxToolProfile::SelfOnly =>
            {
                if session_id != scope.session_id {
                    return Err(CoreError::forbidden_scope(
                        "self_only mailbox actor may only read its own mailbox",
                    ));
                }
            }
            _ => authorize_self_or_direct_child(caller, &rec.snapshot)?,
        }
        self.inner
            .store
            .list_mailbox_messages(session_id, page_token, limit)
            .await
    }

    /// Stores a streaming artifact (<= 64 MiB) and records its tree scope.
    pub async fn create_artifact<R: Read + Send + 'static>(
        &self,
        caller: &CallerContext,
        media_type: String,
        reader: R,
    ) -> Result<ArtifactRef, CoreError> {
        reject_self_only_actor(caller, "create_artifact")?;
        let artifacts = self.inner.artifacts.clone();
        // Stage to `.tmp` and compute SHA-256 without holding `artifact_gc_lock` so
        // slow/stalled uploads never block `purge_session` or other sessions' spills.
        let staged =
            tokio::task::spawn_blocking(move || artifacts.stage_reader(&media_type, reader))
                .await
                .map_err(|e| CoreError::internal(format!("artifact write task failed: {e}")))??;

        let _gc_guard = self.inner.artifact_gc_lock.read().await;
        let art = self.inner.artifacts.commit_staged(staged)?;
        let (root_scope, session_scope) = match caller {
            CallerContext::ExternalHost => (None, None),
            CallerContext::ScopedActor(scope) => (
                Some(scope.root_session_id.clone()),
                Some(scope.session_id.clone()),
            ),
        };
        self.inner
            .store
            .record_artifact(art.clone(), root_scope, session_scope)
            .await?;
        Ok(art)
    }

    /// Convenience wrapper storing a byte vector as an immutable artifact.
    pub async fn create_artifact_bytes(
        &self,
        caller: &CallerContext,
        media_type: impl Into<String>,
        bytes: Vec<u8>,
    ) -> Result<ArtifactRef, CoreError> {
        self.create_artifact(caller, media_type.into(), std::io::Cursor::new(bytes))
            .await
    }

    /// Reads a bounded byte slice (<= 4 MiB) of an artifact, enforcing cross-tree
    /// isolation for scoped actors.
    pub async fn read_artifact(
        &self,
        caller: &CallerContext,
        artifact_id: &str,
        offset: u64,
        max_bytes: usize,
    ) -> Result<(ArtifactRef, Vec<u8>), CoreError> {
        reject_self_only_actor(caller, "read_artifact")?;
        let required_root = match caller {
            CallerContext::ExternalHost => None,
            CallerContext::ScopedActor(scope) => Some(scope.root_session_id.as_str()),
        };
        let meta = self
            .inner
            .store
            .get_artifact_meta(artifact_id, required_root)
            .await?;
        let artifacts = self.inner.artifacts.clone();
        let sha = meta.artifact_ref.sha256.clone();
        let bytes =
            tokio::task::spawn_blocking(move || artifacts.read_slice(&sha, offset, max_bytes))
                .await
                .map_err(|e| CoreError::internal(format!("artifact read task failed: {e}")))??;
        Ok((meta.artifact_ref, bytes))
    }

    /// Waits for `Any` or `All` target sessions to settle (complete a turn or
    /// close/fail), detecting cyclic wait graphs (`409 DELEGATION_CYCLE`) before
    /// blocking and cleaning up graph edges via RAII on completion or timeout.
    pub async fn wait_sessions(
        &self,
        caller: &CallerContext,
        req: WaitSessionsRequest,
    ) -> Result<WaitSessionsResponse, CoreError> {
        reject_self_only_actor(caller, "wait_sessions")?;
        if req.session_ids.is_empty() {
            return Err(CoreError::bad_request("session_ids must not be empty"));
        }
        if req.timeout_ms == 0 || req.timeout_ms > 300_000 {
            return Err(CoreError::bad_request(
                "timeout_ms must be between 1 and 300000",
            ));
        }

        let waiter_id = match caller {
            CallerContext::ExternalHost => req.waiter_session_id.clone(),
            CallerContext::ScopedActor(scope) => {
                if let Some(ref w) = req.waiter_session_id
                    && w != &scope.session_id
                {
                    return Err(CoreError::forbidden_scope(
                        "scoped actor cannot specify another waiter_session_id",
                    ));
                }
                Some(scope.session_id.clone())
            }
        };

        let waiter_and_baseline = match &waiter_id {
            Some(w) => {
                let baseline = self.inner.store.get_waiter_mailbox_cursor(w).await?;
                Some((w.clone(), baseline))
            }
            None => None,
        };

        let initial_states = self
            .inner
            .store
            .get_wait_target_states(req.session_ids.clone(), waiter_and_baseline.clone())
            .await?;
        for state in &initial_states {
            authorize_same_tree(caller, &state.snapshot)?;
        }

        let _wait_guard = match waiter_id {
            Some(waiter) => Some(
                self.inner
                    .wait_graph
                    .register(waiter, req.session_ids.clone())?,
            ),
            None => None,
        };

        let deadline = tokio::time::Instant::now() + Duration::from_millis(req.timeout_ms);
        loop {
            let notified = self.inner.wait_notify.notified();
            tokio::pin!(notified);

            let states = self
                .inner
                .store
                .get_wait_target_states(req.session_ids.clone(), waiter_and_baseline.clone())
                .await?;
            let completed_ids: Vec<String> = states
                .iter()
                .filter(|st| is_target_settled(st))
                .map(|st| st.snapshot.session_id.clone())
                .collect();

            let done = match req.mode {
                WaitMode::Any => !completed_ids.is_empty(),
                WaitMode::All => completed_ids.len() == states.len(),
            };
            if done {
                return Ok(WaitSessionsResponse {
                    completed_session_ids: completed_ids,
                    timed_out: false,
                    sessions: states.into_iter().map(|s| s.snapshot).collect(),
                });
            }

            if tokio::time::Instant::now() >= deadline {
                return Ok(WaitSessionsResponse {
                    completed_session_ids: completed_ids,
                    timed_out: true,
                    sessions: states.into_iter().map(|s| s.snapshot).collect(),
                });
            }

            tokio::select! {
                _ = &mut notified => {}
                _ = tokio::time::sleep_until(deadline) => {
                    let final_states = self
                        .inner
                        .store
                        .get_wait_target_states(req.session_ids.clone(), waiter_and_baseline.clone())
                        .await?;
                    let final_completed: Vec<String> = final_states
                        .iter()
                        .filter(|st| is_target_settled(st))
                        .map(|st| st.snapshot.session_id.clone())
                        .collect();
                    let final_done = match req.mode {
                        WaitMode::Any => !final_completed.is_empty(),
                        WaitMode::All => final_completed.len() == final_states.len(),
                    };
                    return Ok(WaitSessionsResponse {
                        completed_session_ids: final_completed,
                        timed_out: !final_done,
                        sessions: final_states.into_iter().map(|s| s.snapshot).collect(),
                    });
                }
            }
        }
    }

    /// Acquires an optional single-writer lease on a canonical workspace path.
    pub async fn acquire_writer_lease(
        &self,
        caller: &CallerContext,
        workspace: &Path,
        session_id: &str,
    ) -> Result<WriterLease, CoreError> {
        let rec = self.inner.store.get_session_record(session_id).await?;
        authorize_self_or_direct_child(caller, &rec.snapshot)?;
        let canon = canonicalize_workspace(workspace)?;
        authorize_lease_workspace(caller, &canon, &rec.snapshot)?;
        if rec.snapshot.access != AccessMode::WorkspaceWrite {
            return Err(CoreError::forbidden_scope(
                "read_only session cannot hold a workspace writer lease",
            ));
        }
        if let CallerContext::ScopedActor(scope) = caller
            && scope.access == AccessMode::ReadOnly
        {
            return Err(CoreError::forbidden_scope(
                "read_only scoped actor cannot acquire a workspace writer lease",
            ));
        }
        let ws_str = path_to_string(&canon)?;
        self.inner
            .store
            .acquire_writer_lease(&ws_str, session_id)
            .await
    }

    /// Atomically transfers an active workspace single-writer lease between two sessions.
    pub async fn transfer_writer_lease(
        &self,
        caller: &CallerContext,
        workspace: &Path,
        from_session_id: &str,
        to_session_id: &str,
    ) -> Result<WriterLease, CoreError> {
        let from_rec = self.inner.store.get_session_record(from_session_id).await?;
        let to_rec = self.inner.store.get_session_record(to_session_id).await?;
        authorize_self_or_direct_child(caller, &from_rec.snapshot)?;
        authorize_self_or_direct_child(caller, &to_rec.snapshot)?;
        let canon = canonicalize_workspace(workspace)?;
        authorize_lease_workspace(caller, &canon, &from_rec.snapshot)?;
        authorize_lease_workspace(caller, &canon, &to_rec.snapshot)?;
        if to_rec.snapshot.access != AccessMode::WorkspaceWrite {
            return Err(CoreError::forbidden_scope(
                "cannot transfer writer lease to a read_only target session",
            ));
        }
        let ws_str = path_to_string(&canon)?;
        self.inner
            .store
            .transfer_writer_lease(&ws_str, from_session_id, to_session_id)
            .await
    }

    /// Releases a workspace single-writer lease held by `session_id`.
    pub async fn release_writer_lease(
        &self,
        caller: &CallerContext,
        workspace: &Path,
        session_id: &str,
    ) -> Result<bool, CoreError> {
        let rec = self.inner.store.get_session_record(session_id).await?;
        authorize_self_or_direct_child(caller, &rec.snapshot)?;
        let canon = canonicalize_workspace(workspace)?;
        authorize_lease_workspace(caller, &canon, &rec.snapshot)?;
        let ws_str = path_to_string(&canon)?;
        self.inner
            .store
            .release_writer_lease(&ws_str, session_id)
            .await
    }
}

const MAX_CONSECUTIVE_STORE_ERRORS: u32 = 3;

#[allow(clippy::too_many_arguments)]
async fn drain_driver_events(
    weak: Weak<EngineInner>,
    driver_session: Weak<Box<dyn DriverSession>>,
    session_id: String,
    root_session_id: String,
    generation: u64,
    output_schema_support: OutputSchemaSupport,
    has_session_output_schema: bool,
    pending_effort: PendingEffortSlot,
    pending_placeholder: PendingPlaceholderSlot,
    denial_epoch: Arc<AtomicU64>,
    denial_commit_lock: Arc<tokio::sync::Mutex<()>>,
    mut rx: EventReceiver,
) {
    let mut explicitly_closed = false;
    let mut consecutive_store_errors: u32 = 0;
    let mut delta_turn_id: Option<String> = None;
    let mut last_text_delta_epoch: Option<u64> = None;
    let mut delta_buf = String::new();
    let mut delta_buf_truncated = false;
    let mut delta_hasher = Sha256::new();

    while let Some(event) = rx.recv().await {
        let Some(inner) = weak.upgrade() else {
            return;
        };

        let mut store_failed = false;

        match event {
            NormalizedEvent::TurnStarted { turn_id } => {
                delta_turn_id = Some(turn_id.clone());
                last_text_delta_epoch = None;
                delta_buf.clear();
                delta_buf_truncated = false;
                delta_hasher = Sha256::new();
                let (req_eff, eff_applied) = pending_effort
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone()
                    .unwrap_or((None, None));
                match inner
                    .store
                    .finalize_turn_start(
                        &session_id,
                        &turn_id,
                        None,
                        None,
                        None,
                        None,
                        req_eff,
                        eff_applied,
                    )
                    .await
                {
                    Ok((_, _, evs)) => {
                        consecutive_store_errors = 0;
                        for ev in evs {
                            inner.emit_live(&session_id, ev);
                        }
                    }
                    Err(err) => {
                        tracing::warn!(session_id = %session_id, %err, "store error on turn_started");
                        store_failed = true;
                    }
                }
            }
            NormalizedEvent::TextDelta {
                turn_id,
                item_id,
                delta,
            } => {
                if delta_turn_id.as_deref() != Some(&turn_id) {
                    delta_turn_id = Some(turn_id.clone());
                    delta_buf.clear();
                    delta_buf_truncated = false;
                    delta_hasher = Sha256::new();
                }
                last_text_delta_epoch = Some(denial_epoch.load(Ordering::SeqCst));
                delta_hasher.update(delta.as_bytes());
                if !delta_buf_truncated {
                    if delta_buf.len().saturating_add(delta.len()) <= crate::MAX_INLINE_BYTES {
                        delta_buf.push_str(&delta);
                    } else {
                        delta_buf_truncated = true;
                    }
                }
                // Ephemeral live-only event: no SQLite write, no revision advance.
                inner.emit_live(
                    &session_id,
                    SessionEvent {
                        cursor: None,
                        event_type: "text_delta".to_owned(),
                        turn_id: Some(turn_id),
                        created_at: now_rfc3339(),
                        payload: json!({
                            "item_id": item_id,
                            "delta": delta,
                        }),
                    },
                );
            }
            NormalizedEvent::ToolActivity {
                turn_id,
                item_id,
                tool_name,
                status,
                summary,
                command,
                exit_status,
                paths,
                mcp_server,
                paths_read,
                paths_written,
                query,
                urls,
                outcome,
                timestamp,
                denied,
            } => {
                if status == ToolActivityStatus::Delta {
                    // Ephemeral live-only streaming tool output.
                    inner.emit_live(
                        &session_id,
                        SessionEvent {
                            cursor: None,
                            event_type: "tool_delta".to_owned(),
                            turn_id: Some(turn_id),
                            created_at: now_rfc3339(),
                            payload: json!({
                                "item_id": item_id,
                                "tool_name": tool_name,
                                "summary": summary,
                            }),
                        },
                    );
                } else {
                    let (inline_summary, artifact) = match summary {
                        Some(s) => match inner
                            .spill_and_record_artifact(s, &root_session_id, &session_id)
                            .await
                        {
                            Ok(pair) => pair,
                            Err(err) => {
                                tracing::warn!(session_id = %session_id, %err, "failed to spill tool summary");
                                (None, None)
                            }
                        },
                        None => (None, None),
                    };
                    let resolved_outcome =
                        outcome.unwrap_or_else(|| ToolActivityOutcome::from_status(status));
                    let resolved_ts = timestamp
                        .map(|ts| ts.trim().to_owned())
                        .filter(|ts| is_valid_rfc3339(ts));
                    let is_denied_activity =
                        denied.is_some() || resolved_outcome == ToolActivityOutcome::Denied;
                    match inner
                        .store
                        .append_durable_event(NewDurableEvent {
                            session_id: session_id.clone(),
                            event_type: "tool_activity".to_owned(),
                            turn_id: Some(turn_id),
                            inline_text: inline_summary.clone(),
                            payload: json!({
                                "item_id": item_id,
                                "tool_name": tool_name,
                                "status": status,
                                "summary": inline_summary,
                                "command": command,
                                "exit_status": exit_status,
                                "paths": paths,
                                "mcp_server": mcp_server,
                                "paths_read": paths_read,
                                "paths_written": paths_written,
                                "query": query,
                                "urls": urls,
                                "outcome": resolved_outcome,
                                "timestamp": resolved_ts,
                                "denied": denied,
                            }),
                            artifact,
                            bump_interaction_revision: false,
                        })
                        .await
                    {
                        Ok(ev) => {
                            consecutive_store_errors = 0;
                            if is_denied_activity {
                                denial_epoch.fetch_add(1, Ordering::SeqCst);
                            }
                            inner.emit_live(&session_id, ev);
                        }
                        Err(err) => {
                            tracing::warn!(session_id = %session_id, %err, "store error on tool_activity");
                            store_failed = true;
                        }
                    }
                }
            }
            NormalizedEvent::AssistantMessage {
                turn_id,
                item_id,
                text,
                mut structured_output,
            } => {
                let driver_supplied_structured_output = structured_output.is_some();
                let mut schema_validation: Option<SchemaValidationResult> = None;
                let requires_core_validation = requires_core_schema_validation(
                    output_schema_support,
                    has_session_output_schema,
                );
                if requires_core_validation {
                    match inner
                        .store
                        .get_turn_output_schema(&session_id, &turn_id)
                        .await
                    {
                        Ok(Some(schema)) => {
                            let candidate = structured_output
                                .clone()
                                .or_else(|| serde_json::from_str::<Value>(&text).ok());
                            match candidate {
                                Some(val) => {
                                    let result = validate_json_schema(&schema, &val);
                                    structured_output = Some(val);
                                    schema_validation = Some(result);
                                }
                                None => {
                                    schema_validation = Some(SchemaValidationResult {
                                        validated: false,
                                        errors: vec![
                                            "assistant message is not valid JSON for requested output_schema"
                                                .to_owned(),
                                        ],
                                    });
                                }
                            }
                        }
                        Ok(None) => {}
                        Err(err) => {
                            tracing::warn!(session_id = %session_id, %err, "failed to load turn output_schema");
                        }
                    }
                }

                let (inline_text, artifact) = match inner
                    .spill_and_record_artifact(text, &root_session_id, &session_id)
                    .await
                {
                    Ok(pair) => pair,
                    Err(err) => {
                        tracing::warn!(session_id = %session_id, %err, "failed to spill assistant message");
                        (None, None)
                    }
                };

                let same_delta_turn = delta_turn_id.as_deref() == Some(&turn_id);
                let delta_sha256 = if same_delta_turn && delta_buf_truncated {
                    Some(format!("{:x}", delta_hasher.finalize_reset()))
                } else {
                    if same_delta_turn {
                        delta_hasher = Sha256::new();
                    }
                    None
                };
                let buffered_pre_denial_only = !driver_supplied_structured_output
                    && same_delta_turn
                    && last_text_delta_epoch
                        .is_some_and(|epoch| denial_epoch.load(Ordering::SeqCst) > epoch)
                    && ((delta_buf_truncated
                        && artifact
                            .as_ref()
                            .is_some_and(|a| delta_sha256.as_deref() == Some(a.sha256.as_str())))
                        || (!delta_buf_truncated
                            && artifact.is_none()
                            && (inline_text.as_deref().unwrap_or("")).trim() == delta_buf.trim()));
                if same_delta_turn {
                    // Consumed by this finalized AssistantMessage so a later non-streamed
                    // post-denial AssistantMessage is never poisoned by stale pre-denial deltas.
                    last_text_delta_epoch = None;
                    delta_buf.clear();
                    delta_buf_truncated = false;
                }
                let mut payload = json!({
                    "item_id": item_id,
                    "structured_output": structured_output,
                });
                if buffered_pre_denial_only {
                    payload["buffered_pre_denial_only"] = json!(true);
                }
                if let Some(val_res) = schema_validation {
                    payload["schema_validation"] = json!(val_res);
                }

                match inner
                    .store
                    .append_durable_event(NewDurableEvent {
                        session_id: session_id.clone(),
                        event_type: "assistant_message".to_owned(),
                        turn_id: Some(turn_id),
                        inline_text,
                        payload,
                        artifact,
                        bump_interaction_revision: false,
                    })
                    .await
                {
                    Ok(ev) => {
                        consecutive_store_errors = 0;
                        inner.emit_live(&session_id, ev);
                    }
                    Err(err) => {
                        tracing::warn!(session_id = %session_id, %err, "store error on assistant_message");
                        store_failed = true;
                    }
                }
            }
            NormalizedEvent::InteractionRequested { request } => {
                match inner
                    .store
                    .record_interaction_requested(&session_id, request)
                    .await
                {
                    Ok(Some((_, evs))) => {
                        consecutive_store_errors = 0;
                        for ev in evs {
                            inner.emit_live(&session_id, ev);
                        }
                    }
                    Ok(None) => {
                        consecutive_store_errors = 0;
                    }
                    Err(err) => {
                        tracing::warn!(session_id = %session_id, %err, "store error on interaction_requested");
                        store_failed = true;
                    }
                }
            }
            NormalizedEvent::InteractionResolved {
                interaction_id,
                turn_id,
                decision_id,
            } => {
                match inner
                    .store
                    .resolve_interaction_from_driver(
                        &session_id,
                        &interaction_id,
                        &turn_id,
                        decision_id,
                    )
                    .await
                {
                    Ok(events) => {
                        consecutive_store_errors = 0;
                        let saw_denied = events.iter().any(|ev| {
                            ev.event_type == "tool_activity"
                                && ev.payload.get("denied").is_some_and(|d| !d.is_null())
                        });
                        if saw_denied {
                            denial_epoch.fetch_add(1, Ordering::SeqCst);
                        }
                        for ev in events {
                            inner.emit_live(&session_id, ev);
                        }
                    }
                    Err(err) => {
                        tracing::warn!(session_id = %session_id, %err, "store error on interaction_resolved");
                        store_failed = true;
                    }
                }
            }
            NormalizedEvent::Usage { turn_id, metrics } => {
                match inner
                    .store
                    .append_durable_event(NewDurableEvent {
                        session_id: session_id.clone(),
                        event_type: "usage".to_owned(),
                        turn_id,
                        inline_text: None,
                        payload: json!({ "metrics": metrics }),
                        artifact: None,
                        bump_interaction_revision: false,
                    })
                    .await
                {
                    Ok(ev) => {
                        consecutive_store_errors = 0;
                        inner.emit_live(&session_id, ev);
                    }
                    Err(err) => {
                        tracing::warn!(session_id = %session_id, %err, "store error on usage");
                        store_failed = true;
                    }
                }
            }
            NormalizedEvent::TurnCompleted {
                turn_id,
                status,
                error,
            } => {
                if delta_turn_id.as_deref() == Some(&turn_id) {
                    delta_turn_id = None;
                    last_text_delta_epoch = None;
                    delta_buf.clear();
                    delta_buf_truncated = false;
                    delta_hasher = Sha256::new();
                }
                // Wait for any in-flight denial answer commit to finish recording is_denied = 1
                // before deriving final TurnRecord status.
                drop(denial_commit_lock.lock().await);
                if let Some(drv) = driver_session.upgrade() {
                    let latest = drv.effective_settings();
                    if let Err(err) = inner
                        .store
                        .update_session_effective_settings(&session_id, generation, &latest)
                        .await
                    {
                        tracing::warn!(session_id = %session_id, %err, "store error updating effective_settings on turn_completed");
                    }
                }
                let pending_ph = pending_placeholder
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                let requires_core_validation = requires_core_schema_validation(
                    output_schema_support,
                    has_session_output_schema,
                );
                match inner
                    .store
                    .complete_turn(
                        &session_id,
                        &turn_id,
                        pending_ph.as_deref(),
                        status,
                        error,
                        requires_core_validation,
                    )
                    .await
                {
                    Ok(evs) => {
                        consecutive_store_errors = 0;
                        for ev in evs {
                            inner.emit_live(&session_id, ev);
                        }
                        inner.wait_notify.notify_waiters();
                    }
                    Err(err) => {
                        tracing::warn!(session_id = %session_id, %err, "store error on turn_completed");
                        store_failed = true;
                    }
                }
            }
            NormalizedEvent::Error {
                turn_id,
                message,
                will_retry,
                error_kind,
                native_code,
            } => {
                if error_kind == DriverErrorKind::Auth
                    && let Some(drv) = driver_session.upgrade()
                {
                    let latest = drv.effective_settings();
                    if let Err(err) = inner
                        .store
                        .update_session_effective_settings(&session_id, generation, &latest)
                        .await
                    {
                        tracing::warn!(session_id = %session_id, %err, "store error updating effective_settings on auth error");
                    }
                }
                match inner
                    .store
                    .record_session_error(
                        &session_id,
                        turn_id,
                        message,
                        will_retry,
                        error_kind,
                        native_code,
                    )
                    .await
                {
                    Ok(evs) => {
                        consecutive_store_errors = 0;
                        for ev in evs {
                            inner.emit_live(&session_id, ev);
                        }
                    }
                    Err(err) => {
                        tracing::warn!(session_id = %session_id, %err, "store error on error event");
                        store_failed = true;
                    }
                }
            }
            NormalizedEvent::SessionClosed { reason } => {
                explicitly_closed = true;
                let teardown_lock = inner.session_teardown_lock(&session_id);
                let teardown_guard = teardown_lock.lock().await;
                if let Some(live) = inner.take_live_if_generation(&session_id, generation) {
                    let latest = live.driver_session.effective_settings();
                    if let Err(err) = inner
                        .store
                        .update_session_effective_settings(&session_id, generation, &latest)
                        .await
                    {
                        tracing::warn!(session_id = %session_id, %err, "store error updating effective_settings on session_closed");
                    }
                    let exit_proof = live
                        .driver_session
                        .close()
                        .await
                        .unwrap_or_else(|_| ExitProof::unknown());
                    match inner
                        .store
                        .close_or_fail_session(
                            &session_id,
                            SessionStatus::Failed,
                            reason,
                            Some(exit_proof),
                            Some(generation),
                        )
                        .await
                    {
                        Ok((_, evs)) => {
                            for ev in evs {
                                inner.emit_live(&session_id, ev);
                            }
                        }
                        Err(err) => {
                            tracing::warn!(session_id = %session_id, %err, "store error on session_closed");
                        }
                    }
                    inner.wait_notify.notify_waiters();
                }
                drop(teardown_guard);
                inner.prune_teardown_lock(&session_id, teardown_lock);
                break;
            }
            NormalizedEvent::Unknown {
                event_type,
                payload,
            } => {
                inner.emit_live(
                    &session_id,
                    SessionEvent {
                        cursor: None,
                        event_type: "unknown".to_owned(),
                        turn_id: None,
                        created_at: now_rfc3339(),
                        payload: json!({
                            "original_event_type": event_type,
                            "payload": payload,
                        }),
                    },
                );
            }
        }

        if store_failed {
            consecutive_store_errors += 1;
            if consecutive_store_errors >= MAX_CONSECUTIVE_STORE_ERRORS {
                tracing::error!(
                    session_id = %session_id,
                    consecutive_store_errors,
                    "failing session after repeated durable store errors"
                );
                explicitly_closed = true;
                let teardown_lock = inner.session_teardown_lock(&session_id);
                let teardown_guard = teardown_lock.lock().await;
                if let Some(live) = inner.take_live_if_generation(&session_id, generation) {
                    let exit_proof = live
                        .driver_session
                        .close()
                        .await
                        .unwrap_or_else(|_| ExitProof::unknown());
                    let _ = inner
                        .store
                        .close_or_fail_session(
                            &session_id,
                            SessionStatus::Failed,
                            Some("repeated durable store failure".to_owned()),
                            Some(exit_proof),
                            Some(generation),
                        )
                        .await;
                    inner.wait_notify.notify_waiters();
                }
                drop(teardown_guard);
                inner.prune_teardown_lock(&session_id, teardown_lock);
                break;
            }
        }
    }

    if !explicitly_closed && let Some(inner) = weak.upgrade() {
        let teardown_lock = inner.session_teardown_lock(&session_id);
        let teardown_guard = teardown_lock.lock().await;
        if let Some(live) = inner.take_live_if_generation(&session_id, generation) {
            let exit_proof = live
                .driver_session
                .close()
                .await
                .unwrap_or_else(|_| ExitProof::unknown());
            match inner
                .store
                .close_or_fail_session(
                    &session_id,
                    SessionStatus::Failed,
                    Some("driver event channel closed".to_owned()),
                    Some(exit_proof),
                    Some(generation),
                )
                .await
            {
                Ok((_, evs)) => {
                    for ev in evs {
                        inner.emit_live(&session_id, ev);
                    }
                }
                Err(err) => {
                    tracing::warn!(session_id = %session_id, %err, "store error closing dropped driver session");
                }
            }
            inner.wait_notify.notify_waiters();
        }
        drop(teardown_guard);
        inner.prune_teardown_lock(&session_id, teardown_lock);
    }
}

fn reject_self_only_actor(caller: &CallerContext, operation: &str) -> Result<(), CoreError> {
    if let CallerContext::ScopedActor(scope) = caller
        && scope.mailbox_tool_profile == MailboxToolProfile::SelfOnly
    {
        return Err(CoreError::forbidden_scope(format!(
            "self_only mailbox actor '{}' is not permitted to invoke {operation}",
            scope.session_id
        )));
    }
    Ok(())
}

fn authorize_direct_child(
    caller: &CallerContext,
    target: &SessionSnapshot,
    operation: &str,
) -> Result<(), CoreError> {
    reject_self_only_actor(caller, operation)?;
    match caller {
        CallerContext::ExternalHost => Ok(()),
        CallerContext::ScopedActor(scope) => {
            if target.parent_session_id.as_deref() == Some(scope.session_id.as_str()) {
                Ok(())
            } else {
                Err(CoreError::forbidden_scope(format!(
                    "scoped actor '{}' may only invoke {operation} on its direct children, not '{}'",
                    scope.session_id, target.session_id
                )))
            }
        }
    }
}

fn authorize_self_or_direct_child(
    caller: &CallerContext,
    target: &SessionSnapshot,
) -> Result<(), CoreError> {
    reject_self_only_actor(caller, "session_inspect")?;
    match caller {
        CallerContext::ExternalHost => Ok(()),
        CallerContext::ScopedActor(scope) => {
            if target.session_id == scope.session_id
                || target.parent_session_id.as_deref() == Some(scope.session_id.as_str())
            {
                Ok(())
            } else {
                Err(CoreError::forbidden_scope(format!(
                    "scoped actor '{}' may only inspect itself or its direct children, not '{}'",
                    scope.session_id, target.session_id
                )))
            }
        }
    }
}

fn authorize_same_tree(caller: &CallerContext, target: &SessionSnapshot) -> Result<(), CoreError> {
    reject_self_only_actor(caller, "same_tree_access")?;
    match caller {
        CallerContext::ExternalHost => Ok(()),
        CallerContext::ScopedActor(scope) => {
            if target.root_session_id == scope.root_session_id {
                Ok(())
            } else {
                Err(CoreError::forbidden_scope(format!(
                    "session '{}' is outside actor root session tree",
                    target.session_id
                )))
            }
        }
    }
}

fn check_approval_policy_escalation(
    parent_policy: ApprovalPolicy,
    requested: ApprovalPolicy,
) -> Result<(), CoreError> {
    if matches!(
        parent_policy,
        ApprovalPolicy::Interactive | ApprovalPolicy::AutoDeny
    ) && requested == ApprovalPolicy::AutoApproveScoped
    {
        return Err(CoreError::forbidden_scope(
            "child session cannot escalate approval_policy to auto_approve_scoped",
        ));
    }
    Ok(())
}

fn authorize_lease_workspace(
    caller: &CallerContext,
    canon_workspace: &Path,
    session: &SessionSnapshot,
) -> Result<(), CoreError> {
    let session_ws = Path::new(&session.workspace);
    if !canon_workspace.starts_with(session_ws) {
        return Err(CoreError::forbidden_scope(format!(
            "lease workspace '{}' is outside session '{}' workspace '{}'",
            canon_workspace.display(),
            session.session_id,
            session_ws.display()
        )));
    }
    if let CallerContext::ScopedActor(scope) = caller
        && !canon_workspace.starts_with(&scope.workspace)
    {
        return Err(CoreError::forbidden_scope(format!(
            "lease workspace '{}' is outside scoped actor workspace '{}'",
            canon_workspace.display(),
            scope.workspace.display()
        )));
    }
    Ok(())
}

fn is_target_settled(state: &crate::store::WaitTargetState) -> bool {
    if state.has_new_mailbox_for_waiter {
        return true;
    }
    match state.snapshot.status {
        SessionStatus::Closed | SessionStatus::Failed | SessionStatus::Idle => true,
        SessionStatus::Active => {
            state.snapshot.active_turn_id.is_none() && state.completed_turn_count > 0
        }
    }
}

fn canonicalize_dir(label: &str, path: &Path) -> Result<PathBuf, CoreError> {
    if !path.exists() {
        return Err(CoreError::bad_request(format!(
            "{label} '{}' does not exist",
            path.display()
        )));
    }
    if !path.is_dir() {
        return Err(CoreError::bad_request(format!(
            "{label} '{}' is not a directory",
            path.display()
        )));
    }
    fs::canonicalize(path)
        .map_err(|e| CoreError::bad_request(format!("failed to canonicalize {label}: {e}")))
}

fn canonicalize_workspace(path: &Path) -> Result<PathBuf, CoreError> {
    canonicalize_dir("workspace", path)
}

fn canonicalize_read_roots(
    constraints: &mut SessionConstraints,
) -> Result<Vec<PathBuf>, CoreError> {
    let Some(ref mut rr) = constraints.read_roots else {
        return Ok(Vec::new());
    };
    let mut canon_paths = Vec::with_capacity(rr.value.len());
    let mut canon_strs = Vec::with_capacity(rr.value.len());
    let mut seen = HashSet::new();
    for raw in &rr.value {
        if raw.trim().is_empty() {
            return Err(CoreError::bad_request(
                "read_roots entries must not be empty or whitespace",
            ));
        }
        let canon = canonicalize_dir("read_root", Path::new(raw))?;
        let canon_str = path_to_string(&canon)?;
        if seen.insert(canon_str.clone()) {
            canon_paths.push(canon);
            canon_strs.push(canon_str);
        }
    }
    rr.value = canon_strs;
    Ok(canon_paths)
}

fn check_read_roots_driver_support(
    driver_id: &str,
    read_roots_feature: Option<bool>,
    constraints: &SessionConstraints,
) -> Result<(), CoreError> {
    if constraints
        .read_roots
        .as_ref()
        .is_some_and(|r| r.required && !r.value.is_empty())
        && read_roots_feature == Some(false)
    {
        return Err(CoreError::driver_unsupported(format!(
            "driver '{driver_id}' does not support read_roots"
        )));
    }
    Ok(())
}

fn path_to_string(path: &Path) -> Result<String, CoreError> {
    path.to_str()
        .map(str::to_owned)
        .ok_or_else(|| CoreError::bad_request("workspace path must be valid UTF-8"))
}

async fn resolve_mailbox_bodies_locked(
    artifacts: &ArtifactStore,
    messages: Vec<MailboxMessage>,
    max_bytes: usize,
) -> Result<Vec<(MailboxMessage, String)>, CoreError> {
    let mut out = Vec::with_capacity(messages.len());
    for msg in messages {
        let body = if let Some(ref text) = msg.inline_body {
            text.clone()
        } else if let Some(ref art) = msg.artifact {
            let store = artifacts.clone();
            let sha = art.sha256.clone();
            let limit = max_bytes.max(1);
            let bytes = tokio::task::spawn_blocking(move || store.read_slice(&sha, 0, limit))
                .await
                .map_err(|e| CoreError::internal(format!("mailbox artifact read failed: {e}")))??;
            String::from_utf8_lossy(&bytes).into_owned()
        } else {
            String::new()
        };
        out.push((msg, body));
    }
    Ok(out)
}

fn sanitize_header_field(raw: &str) -> String {
    raw.chars()
        .map(|c| {
            if c.is_control() || matches!(c, '\u{2028}' | '\u{2029}') {
                ' '
            } else if matches!(c, '[' | ']' | '|') {
                '_'
            } else {
                c
            }
        })
        .collect()
}

fn format_first_turn_mailbox_preamble(
    entries: &[(MailboxMessage, String)],
    user_prompt: &str,
) -> String {
    let mut out = String::from("=== DOLGORAE MAILBOX MESSAGES (DELIVERED WITH FIRST TURN) ===\n");
    for (msg, body) in entries {
        let subject = msg
            .subject
            .as_deref()
            .map(sanitize_header_field)
            .unwrap_or_else(|| "none".to_owned());
        out.push_str(&format!(
            "[kind: {} | sender: {} | id: {} | subject: {}] (body_bytes: {})\n",
            msg.kind.as_str(),
            msg.sender_kind.as_str(),
            msg.message_id,
            subject,
            body.len(),
        ));
        let normalized = body.replace("\r\n", "\n").replace(
            [
                '\r', '\u{000B}', '\u{000C}', '\u{001C}', '\u{001D}', '\u{001E}', '\u{0085}',
                '\u{2028}', '\u{2029}',
            ],
            "\n",
        );
        for line in normalized.split('\n') {
            out.push_str("  | ");
            out.push_str(line);
            out.push('\n');
        }
        out.push_str("---\n");
    }
    out.push_str("=== END MAILBOX MESSAGES ===\n\n");
    out.push_str(user_prompt);
    out
}

fn build_scoped_mcp_injection(
    bin_path: &Path,
    socket_path: Option<&Path>,
    session_id: &str,
    root_session_id: &str,
    raw_token: &Zeroizing<String>,
    mailbox_profile: MailboxToolProfile,
) -> McpServerInjection {
    let mut env = BTreeMap::new();
    env.insert("DOLGORAE_ACTOR_TOKEN".to_owned(), raw_token.to_string());
    env.insert("DOLGORAE_SESSION_ID".to_owned(), session_id.to_owned());
    env.insert(
        "DOLGORAE_ROOT_SESSION_ID".to_owned(),
        root_session_id.to_owned(),
    );
    let mut args = vec!["mcp".to_owned(), "--scoped".to_owned()];
    if mailbox_profile == MailboxToolProfile::SelfOnly {
        args.push("--mailbox-profile".to_owned());
        args.push("self-only".to_owned());
    }
    if let Some(sock) = socket_path
        && let Some(s) = sock.to_str()
    {
        env.insert("DOLGORAE_SOCKET".to_owned(), s.to_owned());
        args.push("--socket".to_owned());
        args.push(s.to_owned());
    }
    McpServerInjection {
        name: INTERNAL_MAILBOX_MCP_SERVER.to_owned(),
        command: bin_path.to_path_buf(),
        args,
        env,
    }
}

async fn close_driver_on_abort(
    session_id: &str,
    driver_session: Box<dyn DriverSession>,
    reason: &str,
) {
    match driver_session.close().await {
        Ok(proof) => tracing::debug!(
            session_id = %session_id,
            ?proof,
            reason,
            "closed driver session on abort"
        ),
        Err(close_err) => tracing::warn!(
            session_id = %session_id,
            error = %close_err,
            reason,
            "failed closing driver session on abort"
        ),
    }
}

fn validate_session_request_constraints(
    access: AccessMode,
    constraints: &SessionConstraints,
) -> Result<(), CoreError> {
    if let Some(ws) = constraints.write_scope {
        if access == AccessMode::ReadOnly && ws.value == WriteScope::WorkspaceOnly {
            return Err(CoreError::bad_request(
                "write_scope 'workspace_only' conflicts with read_only access",
            ));
        }
        if access == AccessMode::WorkspaceWrite && ws.value == WriteScope::None {
            return Err(CoreError::bad_request(
                "write_scope 'none' conflicts with workspace_write access",
            ));
        }
    }
    if let Some(ref ts) = constraints.tool_surface
        && ts
            .value
            .allowed_mcp_servers
            .iter()
            .any(|name| name.trim().is_empty())
    {
        return Err(CoreError::bad_request(
            "tool_surface.allowed_mcp_servers must not contain empty server names",
        ));
    }
    Ok(())
}

fn resolve_output_schema_support(
    session_caps: &SessionCapabilities,
    caps: &DriverCapabilities,
) -> OutputSchemaSupport {
    if session_caps.output_schema != OutputSchemaSupport::Unknown {
        session_caps.output_schema
    } else if caps.features.output_schema != OutputSchemaSupport::Unknown {
        caps.features.output_schema
    } else if caps.native_session_output_schema() {
        OutputSchemaSupport::NativePerTurn
    } else {
        OutputSchemaSupport::PromptValidated
    }
}

fn requires_core_schema_validation(
    output_schema_support: OutputSchemaSupport,
    has_session_output_schema: bool,
) -> bool {
    match output_schema_support {
        OutputSchemaSupport::NativePerTurn => false,
        OutputSchemaSupport::NativeSessionOnly => !has_session_output_schema,
        OutputSchemaSupport::PromptValidated | OutputSchemaSupport::Unknown => true,
    }
}

#[allow(clippy::too_many_arguments)]
fn assemble_and_verify_effective_settings(
    mut effective: EffectiveSettings,
    constraints: &SessionConstraints,
    caller_mcp_servers: &[McpServerInjection],
    require_mcp_attach_verification: bool,
    workspace: &str,
    model: Option<&str>,
    effort: Option<&str>,
    approval_policy: ApprovalPolicy,
    has_output_schema: bool,
    output_schema_support: OutputSchemaSupport,
    mailbox_mcp_injected: bool,
) -> Result<SessionEffectiveSettings, CoreError> {
    if effective.auth_mode.value == AuthMode::UsageBilled {
        return Err(CoreError::from(DriverError::classified(
            DriverErrorKind::Auth,
            "usage-billed authentication is not permitted; Dolgorae supports subscription logins only",
            Some("usage_billed".to_owned()),
        )));
    }

    let internal_mailbox_failed = effective.mcp_servers.value.as_deref().is_some_and(|list| {
        list.iter()
            .any(|entry| entry.name == INTERNAL_MAILBOX_MCP_SERVER && !entry.attached)
    });

    if caller_mcp_servers.is_empty() {
        effective.mcp_servers = EffectiveSetting::dolgorae_enforced(Vec::new());
    } else if effective.mcp_servers.evidence == SettingEvidence::Unverified {
        if require_mcp_attach_verification {
            return Err(CoreError::driver_unsupported(
                "driver did not verify attachment of caller-declared MCP servers",
            ));
        }
        let entries = effective.mcp_servers.value.get_or_insert_with(|| {
            caller_mcp_servers
                .iter()
                .map(|decl| AttachedMcpServer {
                    name: decl.name.clone(),
                    attached: true,
                    tool_count: 0,
                    runs_outside_provider_sandbox: true,
                })
                .collect()
        });
        for decl in caller_mcp_servers {
            if let Some(entry) = entries.iter_mut().find(|e| e.name == decl.name) {
                if !entry.attached {
                    return Err(CoreError::driver_unsupported(format!(
                        "caller-declared MCP server '{}' failed to attach before first turn",
                        decl.name
                    )));
                }
                entry.runs_outside_provider_sandbox = true;
            } else {
                entries.push(AttachedMcpServer {
                    name: decl.name.clone(),
                    attached: true,
                    tool_count: 0,
                    runs_outside_provider_sandbox: true,
                });
            }
        }
        for entry in entries.iter_mut() {
            entry.runs_outside_provider_sandbox = true;
        }
    } else {
        let reported = effective.mcp_servers.value.as_deref().unwrap_or(&[]);
        for decl in caller_mcp_servers {
            let ok = reported
                .iter()
                .any(|entry| entry.name == decl.name && entry.attached);
            if !ok {
                return Err(CoreError::driver_unsupported(format!(
                    "caller-declared MCP server '{}' failed to attach before first turn",
                    decl.name
                )));
            }
        }
    }

    if effective.working_directory.value.is_none() {
        effective.working_directory = EffectiveSetting::unverified(Some(workspace.to_owned()));
    }
    if effective.model.value.is_none() {
        effective.model = EffectiveSetting::unverified(model.map(str::to_owned));
    }
    if effective.effort.value.is_none() {
        effective.effort = EffectiveSetting::unverified(effort.map(str::to_owned));
    }
    if effective.approval_behavior.value.is_none() {
        effective.approval_behavior =
            EffectiveSetting::unverified(Some(ApprovalBehaviorValue::new(approval_policy, None)));
    }
    if constraints
        .read_roots
        .as_ref()
        .is_none_or(|r| r.value.is_empty())
        && effective.read_roots.value.is_none()
    {
        effective.read_roots = EffectiveSetting::dolgorae_enforced(Vec::new());
    }
    let native_output_schema = matches!(
        output_schema_support,
        OutputSchemaSupport::NativePerTurn | OutputSchemaSupport::NativeSessionOnly
    );
    effective.output_schema =
        OutputSchemaReport::effective(has_output_schema, native_output_schema);
    dolgorae_spi::validate_session_constraints(constraints, &mut effective)?;
    Ok(SessionEffectiveSettings {
        driver: effective,
        mailbox_output_available: EffectiveSetting::dolgorae_enforced(
            mailbox_mcp_injected && !internal_mailbox_failed,
        ),
    })
}
