//! Live app-server session: frame routing, turn lifecycle, approvals, and teardown.
//!
//! One reader task handles all incoming frames and never waits for a user decision, so ZCode still
//! gets its provider key while an approval request is open.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, Weak};
use std::time::Duration;

use async_trait::async_trait;
use dolgorae_driver_runtime::{
    JsonRpcFrame, PendingInteractionEntry, PendingInteractionTable, RpcCorrelator,
    SharedNdjsonWriter, SupervisedProcess, build_turn_prompt_text, canonicalize_interaction_paths,
    join_or_abort_tasks, json_str, json_str_owned, json_u64, read_jsonrpc_stream,
};
use dolgorae_spi::{
    AccessMode, ApprovalPolicy, AutoDecision, DriverError, DriverErrorKind, DriverSession,
    EffectiveSettings, EventReceiver, EventSender, ExitProof, InteractionAnswer, InteractionKind,
    InteractionRequest, NormalizedEvent, SessionCapabilities, SessionSpec, TurnAck, TurnInput,
    TurnTerminalStatus, evaluate_interaction, is_mcp_allow_rule_match,
};
use serde_json::{Value, json};
use tokio::io::AsyncReadExt;
use tokio::process::{ChildStderr, ChildStdin, ChildStdout};
use tokio::sync::oneshot::{self, error::TryRecvError};
use tokio::sync::{Mutex as AsyncMutex, OnceCell, watch};
use tokio::task::JoinHandle;
use uuid::Uuid;
use zeroize::{Zeroize, Zeroizing};

use crate::DRIVER_ID;
use crate::catalog::PrivateProviderFiles;
use crate::constraints::WriteLimits;
use crate::credentials::{CredentialSource, PlanKey};
use crate::interactions::{
    ParsedInteraction, ReplyShape, RequestedTool, denied_tool_event, parse_permission,
    parse_user_input,
};
use crate::launch::CLOSE_GRACE;
use crate::protocol::{
    SessionSnapshot, provider_headers, reply, request, rpc_error, runtime_preferences,
    unsupported_method_reply,
};
use crate::redaction::{
    KeyHolder, STDERR_LINE_LIMIT, StderrTail, append_stderr, rotation_limit_error,
};
use crate::translate::Translated;
use crate::turns::{ActiveTurn, RequestClaim, TurnSlot};

/// How long ZCode may take to answer a request, or to end a turn that it was asked to stop after
/// `send_turn()` was dropped.
pub(crate) const ANSWER_LIMIT: Duration = Duration::from_secs(30);
/// How long a blocked pipe may delay `session/stop`, which is written under `emit_order`.
const STOP_WRITE_LIMIT: Duration = Duration::from_secs(3);
/// How long ZCode may take to start or end a turn after it confirmed `session/stop`.
const UNBOUND_TURN_WAIT: Duration = Duration::from_secs(2);
/// Covers everything that `close()` does before it ends the process.
pub(crate) const CLOSE_LIMIT: Duration = Duration::from_secs(3);
const TASK_JOIN_TIMEOUT: Duration = Duration::from_millis(200);
const STDERR_FLUSH_TIMEOUT: Duration = Duration::from_millis(200);
/// `session/resume` and `session/setThoughtLevel` return the whole stored history in one line. The
/// reader drops a longer line, so with the shared limit of 16 MiB a long session could not be
/// opened again.
const MAX_LINE_BYTES: usize = 64 * 1024 * 1024;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

/// ZCode runs these commands itself when a prompt starts with one. They restore or delete files of
/// the workspace, and ZCode asks nobody for approval, not even in a read-only session.
const FILE_COMMANDS: [&str; 2] = ["/fork", "/rewind"];

/// Like `trim()` in JavaScript, this also skips U+FEFF.
fn first_word(prompt: &str) -> Option<&str> {
    let mut words = prompt.split(|c: char| c.is_whitespace() || c == '\u{feff}');
    words.find(|word| !word.is_empty())
}

fn refuse_file_command(prompt: &str) -> Result<(), DriverError> {
    match first_word(prompt) {
        Some(command) if FILE_COMMANDS.contains(&command) => {
            Err(DriverError::Unsupported(format!(
                "a prompt or role cannot start with '{command}': ZCode would run it as a command \
                 that changes workspace files without asking for approval"
            )))
        }
        _ => Ok(()),
    }
}

fn busy() -> DriverError {
    DriverError::InvalidConfig("another turn is already active".into())
}

/// Reasoning levels of the current model, and the level to return to after a turn changed it.
#[derive(Debug, Default)]
pub(crate) struct EffortState {
    available: Vec<String>,
    baseline: Option<String>,
    current: Option<String>,
}

/// What the driver adds to prompts, because the protocol has no field for it.
#[derive(Debug, Default)]
pub(crate) struct SessionInstructions {
    /// Sent with the first turn.
    role: Option<String>,
    /// Sent with every turn that has no schema of its own.
    output_schema: Option<Value>,
}

impl SessionInstructions {
    pub(crate) fn new(spec: &SessionSpec, writes_constrained: bool) -> Result<Self, DriverError> {
        let role = spec.role_instructions.as_deref().map(str::trim);
        let role = role.filter(|role| !role.is_empty()).map(str::to_owned);
        if writes_constrained {
            refuse_file_command(role.as_deref().unwrap_or_default())?;
        }
        Ok(Self {
            role,
            output_schema: spec.output_schema.clone(),
        })
    }
}

struct PendingReply {
    rpc_id: Value,
    shape: ReplyShape,
    title: String,
    tool: Option<RequestedTool>,
}

type Pending = PendingInteractionTable<PendingReply>;

pub(crate) struct SessionShared {
    writer: SharedNdjsonWriter<ChildStdin>,
    rpc: RpcCorrelator,
    event_tx: EventSender,
    /// Keeps events in order. Never held while waiting for a response from ZCode.
    emit_order: AsyncMutex<()>,
    /// Set once the handshake is done.
    session_id: OnceLock<String>,
    turns: Mutex<TurnSlot>,
    pending: Mutex<Pending>,
    effort: Mutex<EffortState>,
    /// Role instructions that ZCode did not get yet.
    role: Mutex<Option<String>>,
    output_schema: Option<Value>,
    /// The key is dropped when the provider rejected it and when the session is over.
    key: Mutex<KeyHolder>,
    /// Bounded ring buffer of already-redacted app-server `stderr` lines.
    stderr: Mutex<StderrTail>,
    stderr_done_tx: watch::Sender<bool>,
    stderr_done_rx: watch::Receiver<bool>,
    credentials: CredentialSource,
    submitting: AtomicBool,
    closed: AtomicBool,
    /// Why the driver itself ended the process, when it did so outside `close()`.
    exit_reason: OnceLock<&'static str>,
    answer_limit: Duration,
    policy: SessionPolicy,
}

/// What decides an approval request without asking the user.
pub(crate) struct SessionPolicy {
    pub(crate) workspace: PathBuf,
    pub(crate) access: AccessMode,
    pub(crate) approval: ApprovalPolicy,
    pub(crate) allowed_mcp_servers: Vec<String>,
    pub(crate) writes: WriteLimits,
    /// `true` when `read_only`, `write_scope`, or canonical `read_roots` constrains writes.
    pub(crate) writes_constrained: bool,
    /// The most tools that ZCode may have, if the session was started with an exact list.
    pub(crate) tool_limit: Option<usize>,
}

impl SessionShared {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        stdin: ChildStdin,
        event_tx: EventSender,
        key: PlanKey,
        secrets: Vec<Zeroizing<String>>,
        credentials: CredentialSource,
        instructions: SessionInstructions,
        answer_limit: Duration,
        policy: SessionPolicy,
    ) -> Self {
        let (stderr_done_tx, stderr_done_rx) = watch::channel(false);
        Self {
            writer: SharedNdjsonWriter::new(stdin, "session stdin is closed"),
            rpc: RpcCorrelator::new(),
            event_tx,
            emit_order: AsyncMutex::new(()),
            session_id: OnceLock::new(),
            turns: Mutex::new(TurnSlot::default()),
            pending: Mutex::new(Pending::default()),
            effort: Mutex::new(EffortState::default()),
            role: Mutex::new(instructions.role),
            output_schema: instructions.output_schema,
            key: Mutex::new(KeyHolder::with_secrets(key, secrets)),
            stderr: Mutex::new(StderrTail::default()),
            stderr_done_tx,
            stderr_done_rx,
            credentials,
            submitting: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            exit_reason: OnceLock::new(),
            answer_limit,
            policy,
        }
    }

    /// Starts teardown: from now on no work is accepted, no request is approved, and no key is
    /// handed out. The key itself stays until the last event was scrubbed.
    pub(crate) fn mark_closed(&self) {
        self.closed.store(true, Ordering::SeqCst);
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    /// Records what the handshake returned.
    pub(crate) fn open(&self, session_id: &str, snapshot: &SessionSnapshot) {
        let _ = self.session_id.set(session_id.to_owned());
        let baseline = snapshot
            .effort
            .clone()
            .or_else(|| snapshot.default_effort.clone());
        *lock(&self.effort) = EffortState {
            available: snapshot.efforts.clone(),
            current: baseline.clone(),
            baseline,
        };
    }

    fn session_id(&self) -> &str {
        self.session_id.get().map_or("", String::as_str)
    }

    pub(crate) fn close_stdin(&self) {
        self.writer.try_close();
    }

    pub(crate) async fn call(&self, method: &str, params: Value) -> Result<Value, DriverError> {
        let frame = |id| request(id, method, &params);
        self.rpc
            .call_raw(method, ANSWER_LIMIT, |id| {
                let frame = frame(id);
                async move { self.writer.write_json(&frame).await }
            })
            .await?
            .map_err(|error| self.rpc_error(method, error))
    }

    /// The only way in which text from a JSON-RPC error gets into a `DriverError`.
    /// Error payloads are already scrubbed in `handle_frame` before `rpc.resolve()`.
    fn rpc_error(&self, method: &str, mut error: Value) -> DriverError {
        lock(&self.key).clean_error(&mut error);
        self.with_stderr(rpc_error(method, &error))
    }

    pub(crate) fn zeroize_secrets(&self) {
        lock(&self.key).zeroize_all();
    }

    pub(crate) fn push_stderr_line(&self, line: &str) {
        let Some(scrubbed) = lock(&self.key).scrub_stderr_line(line) else {
            return;
        };
        lock(&self.stderr).push_line(scrubbed);
    }

    pub(crate) fn mark_stderr_done(&self) {
        let _ = self.stderr_done_tx.send(true);
    }

    pub(crate) async fn wait_stderr_done(&self) {
        let mut rx = self.stderr_done_rx.clone();
        if *rx.borrow() {
            return;
        }
        let _ = tokio::time::timeout(STDERR_FLUSH_TIMEOUT, rx.wait_for(|done| *done)).await;
    }

    pub(crate) fn stderr_tail(&self) -> String {
        lock(&self.stderr).text()
    }

    pub(crate) fn with_stderr(&self, err: DriverError) -> DriverError {
        append_stderr(err, &self.stderr_tail())
    }

    fn check_open(&self) -> Result<(), DriverError> {
        if self.is_closed() || self.rpc.is_closed() {
            return Err(DriverError::ProcessExited("session is closed".into()));
        }
        Ok(())
    }

    /// The only place where events leave the driver, so the key is removed here.
    async fn emit(&self, event: NormalizedEvent) {
        let event = lock(&self.key).scrub_event(event);
        if let Some(event) = event {
            let _ = self.event_tx.send(event).await;
        }
    }

    /// Emits `TurnStarted` for an accepted turn, once. The caller holds `emit_order`.
    async fn emit_turn_started(&self) {
        let turn_id = lock(&self.turns).start();
        if let Some(turn_id) = turn_id {
            self.emit(NormalizedEvent::TurnStarted { turn_id }).await;
        }
    }

    async fn handle_frame(self: &Arc<Self>, frame: JsonRpcFrame) {
        match frame {
            JsonRpcFrame::Response { id, mut result } => {
                // Scrub before `rpc.resolve()` so callers never race with EOF `zeroize_all()`.
                if let Err(ref mut error) = result
                    && !lock(&self.key).clean_error(error)
                {
                    let code = error.get("code").cloned().unwrap_or(Value::Null);
                    *error = json!({"code": code, "message": "session closed"});
                }
                self.settle_submission(&id, result.is_ok());
                let stopped = lock(&self.turns).stopped_by(&id);
                if let Some(turn_id) = stopped.filter(|_| result.is_ok()) {
                    tokio::spawn(Arc::clone(self).end_unbound_turn(turn_id));
                }
                self.rpc.resolve(&id, result);
            }
            JsonRpcFrame::ServerRequest {
                raw_id,
                method,
                params,
                ..
            } => self.handle_request(raw_id, &method, &params).await,
            JsonRpcFrame::Notification { method, params } if method == "session/event" => {
                self.handle_event(params).await;
            }
            JsonRpcFrame::Notification { .. } | JsonRpcFrame::Unrecognized(_) => {}
        }
    }

    /// Applies ZCode's answer to `session/send`. After a refusal the role instructions were
    /// certainly not delivered, so the next turn sends them again.
    fn settle_submission(&self, send_key: &str, accepted: bool) {
        let mut turns = lock(&self.turns);
        let Some(turn) = turns.active.as_mut().filter(|t| t.send_key == send_key) else {
            return;
        };
        turn.accepted |= accepted;
        // Events of the turn are a stronger proof than a refusal.
        if turn.accepted {
            return;
        }
        let undelivered = turn.role.take();
        turns.active = None;
        if undelivered.is_some() {
            *lock(&self.role) = undelivered;
        }
    }

    /// Ends a turn that ZCode stopped while it was still preparing it, because ZCode can do that
    /// without any event. Does nothing when ZCode connected the turn to one of its own.
    async fn end_unbound_turn(self: Arc<Self>, turn_id: String) {
        tokio::time::sleep(UNBOUND_TURN_WAIT).await;
        let _order = self.emit_order.lock().await;
        let was_unbound = lock(&self.turns).end_unbound(&turn_id);
        if was_unbound {
            let status = TurnTerminalStatus::Interrupted;
            self.emit(NormalizedEvent::turn_completed(turn_id, status, None))
                .await;
        }
    }

    /// Writes `session/stop` for a limited time. The caller holds `emit_order`.
    async fn write_stop(&self, rpc_id: u64) -> Result<(), DriverError> {
        let params = json!({"sessionId": self.session_id()});
        let stop = request(rpc_id, "session/stop", &params);
        tokio::time::timeout(STOP_WRITE_LIMIT, self.writer.write_json(&stop))
            .await
            .unwrap_or_else(|_| {
                let message = "timeout writing 'session/stop'";
                Err(DriverError::Timeout(message.into()))
            })
    }

    async fn handle_request(&self, id: Value, method: &str, params: &Value) {
        let frame = match method {
            "interaction/requestProviderRuntimeHeaders" => {
                let holder = lock(&self.key);
                let key = holder.key().filter(|_| !self.is_closed());
                reply(&id, provider_headers(params, key))
            }
            "session/requestRuntimePreferences" => reply(&id, runtime_preferences()),
            "session/readReplyLanguage" => reply(&id, json!({"language": null})),
            "interaction/requestPermission" => {
                return self
                    .handle_interaction(id, params, parse_permission(params))
                    .await;
            }
            "interaction/requestUserInput" => {
                return self
                    .handle_interaction(id, params, parse_user_input(params))
                    .await;
            }
            _ => unsupported_method_reply(&id),
        };
        let _ = self.writer.write_json(&frame).await;
    }

    /// Decides whether an approval or question belongs to the running turn. The caller holds
    /// `emit_order`, so `close()` cannot pass this check and the reply that follows it.
    fn claim_request(&self, params: &Value, request_id: &str) -> RequestClaim {
        if self.is_closed() || json_str(params, &["sessionId"]) != Some(self.session_id()) {
            return RequestClaim::Foreign;
        }
        let origin = params.pointer("/origin/kind").and_then(Value::as_str);
        lock(&self.turns).claim_request(
            request_id,
            json_str(params, &["turnId"]),
            origin == Some("subagent"),
        )
    }

    /// Answers an approval or question by policy, or shows it to the user.
    async fn handle_interaction(&self, rpc_id: Value, params: &Value, parsed: ParsedInteraction) {
        let _order = self.emit_order.lock().await;
        let turn_id = match self.claim_request(params, &parsed.request_id) {
            RequestClaim::Owned(turn_id) => turn_id,
            RequestClaim::Repeated => return,
            RequestClaim::Foreign => {
                let reason =
                    "This request does not belong to a running Dolgorae turn, so it was denied.";
                let _ = self.send_reply(&rpc_id, parsed.reply.refusal(reason)).await;
                return;
            }
        };

        if parsed.may_use_allow_rule
            && is_mcp_allow_rule_match(&parsed.kind, &self.policy.allowed_mcp_servers)
            && let Some((approval, _)) = parsed.reply.approval()
        {
            let _ = self.send_reply(&rpc_id, approval).await;
            return;
        }

        let decision = self.decide(&parsed);
        let interaction_id = Uuid::now_v7().to_string();
        let mut shown = InteractionRequest::new(
            interaction_id.clone(),
            turn_id.clone(),
            parsed.kind,
            parsed.original_kind,
            parsed.title.clone(),
            parsed.decisions,
        );
        shown.response_schema = parsed.response_schema;

        let (answer, decision_id, denial) = match decision {
            AutoDecision::Ask => {
                let entry = PendingInteractionEntry {
                    wire_key: parsed.request_id,
                    turn_id,
                    allowed_decisions: parsed.reply.allowed_decisions(),
                    state: PendingReply {
                        rpc_id,
                        shape: parsed.reply,
                        title: parsed.title,
                        tool: parsed.tool,
                    },
                };
                lock(&self.pending).insert(interaction_id, entry);
                return self
                    .emit(NormalizedEvent::InteractionRequested { request: shown })
                    .await;
            }
            AutoDecision::Allow if let Some((approval, id)) = parsed.reply.approval() => {
                (approval, id, None)
            }
            AutoDecision::Allow => refuse(&parsed.reply, "it needs an answer from the user"),
            AutoDecision::Deny { reason } => refuse(&parsed.reply, &reason),
        };
        // Nothing waits between the claim above and this reply, so `close()` cannot come first.
        let _ = self.send_reply(&rpc_id, answer).await;
        self.emit(NormalizedEvent::InteractionRequested { request: shown })
            .await;
        self.emit(NormalizedEvent::interaction_resolved(
            interaction_id,
            turn_id.clone(),
            Some(decision_id.to_owned()),
        ))
        .await;
        if let (Some(reason), Some(tool)) = (denial, parsed.tool) {
            self.close_denied_tool(&turn_id, &tool, &parsed.title, &reason)
                .await;
        }
    }

    fn decide(&self, parsed: &ParsedInteraction) -> AutoDecision {
        let policy = &self.policy;
        if let InteractionKind::FileChangeApproval { changes, .. } = &parsed.kind
            && let Some(reason) = policy.writes.refusal(&policy.workspace, changes)
        {
            return AutoDecision::Deny {
                reason: reason.to_owned(),
            };
        }
        let kind = canonicalize_interaction_paths(&policy.workspace, &parsed.kind);
        evaluate_interaction(
            &kind,
            policy.access,
            policy.approval,
            &policy.workspace,
            false,
        )
    }

    async fn close_denied_tool(
        &self,
        turn_id: &str,
        tool: &RequestedTool,
        title: &str,
        reason: &str,
    ) {
        if let Some(turn) = lock(&self.turns).active.as_mut() {
            turn.progress.finish_tool(&tool.call_id);
        }
        self.emit(denied_tool_event(turn_id, tool, title, reason))
            .await;
    }

    async fn send_reply(&self, rpc_id: &Value, result: Value) -> Result<(), DriverError> {
        self.writer.write_json(&reply(rpc_id, result)).await
    }

    /// Refuses every open request of a turn. The caller holds `emit_order`.
    async fn cancel_pending(&self, turn_id: &str, reason: &str) {
        let drained = lock(&self.pending).drain_for_turn(turn_id);
        for (interaction_id, entry) in drained {
            let refusal = entry.state.shape.refusal(reason);
            let _ = self.send_reply(&entry.state.rpc_id, refusal).await;
            self.emit(NormalizedEvent::interaction_resolved(
                interaction_id,
                entry.turn_id,
                None,
            ))
            .await;
        }
    }

    /// Stops the turn when ZCode reports more tools than the session was started with, because the
    /// reported tool surface is then wrong. The caller holds `emit_order`.
    async fn check_tool_count(&self, payload: &Value) {
        let count = json_u64(payload, &["toolCount"]).unwrap_or_default();
        if self.policy.tool_limit.is_none_or(|l| count <= l as u64) {
            return;
        }
        {
            let mut turns = lock(&self.turns);
            let Some(turn) = turns.active.as_mut().filter(|turn| !turn.cancelling) else {
                return;
            };
            turn.cancelling = true;
            turn.progress.failure = Some("ZCode offered more tools than this session allows");
        }
        let _ = self.write_stop(self.rpc.next_id()).await;
        self.cancel_pending("", "The session has tools that it does not allow.")
            .await;
    }

    async fn handle_event(&self, mut params: Value) {
        if json_str(&params, &["sessionId"]) != Some(self.session_id()) {
            return;
        }
        let payload = params
            .get_mut("payload")
            .map(Value::take)
            .unwrap_or_default();
        let event_type = json_str(&params, &["type"]).unwrap_or_default();
        let native_turn = json_str(&params, &["turnId"]);
        let input_id = json_str_owned(&payload, &["inputId"]);
        let _order = self.emit_order.lock().await;
        if !lock(&self.turns).claim_event(event_type, native_turn, input_id.as_deref()) {
            return;
        }
        self.emit_turn_started().await;

        if event_type == "session.updated" {
            self.check_tool_count(&payload).await;
        }

        // Event fields are scrubbed field-by-field via `scrub_event` after translation so IDs
        // such as `toolCallId` and protocol discriminators (`reason`, `resultType`) stay intact.
        let (events, has_ended) = {
            let mut turns = lock(&self.turns);
            let Some(turn) = turns.active.as_mut() else {
                return;
            };
            let is_shown = turn.is_started();
            let (events, has_ended) =
                match turn.progress.apply(event_type, &payload, turn.cancelling) {
                    Translated::Progress(events) => (events, false),
                    Translated::Ended {
                        events,
                        auth_failed,
                    } => {
                        let mut key = lock(&self.key);
                        let events = events
                            .into_iter()
                            .filter_map(|event| key.scrub_event(event))
                            .collect();
                        if auth_failed {
                            let _ = key.drop_key();
                        }
                        turns.active = None;
                        (events, true)
                    }
                };
            (if is_shown { events } else { Vec::new() }, has_ended)
        };
        if has_ended {
            // Only one turn runs at a time, so every open request belongs to this one.
            self.cancel_pending("", "The turn has ended.").await;
        }
        for event in events {
            self.emit(event).await;
        }
    }

    /// Reads the stored key again after the provider rejected the previous one.
    async fn ensure_key(&self) -> Result<(), DriverError> {
        {
            let holder = lock(&self.key);
            if holder.is_exhausted() {
                return Err(rotation_limit_error());
            }
            if holder.key().is_some() {
                return Ok(());
            }
        }
        let key = self.credentials.resolve_again().await?;
        lock(&self.key).replace(key);
        if self.is_closed() {
            lock(&self.key).zeroize_all();
        }
        self.check_open()
    }

    /// Applies a per-turn reasoning level, or returns to the session's own level when none is given
    /// or ZCode does not support it. Returns `TurnAck::effort_applied`.
    async fn apply_turn_effort(
        &self,
        requested: Option<&str>,
    ) -> Result<Option<bool>, DriverError> {
        let is_available = |level: &&str| lock(&self.effort).available.iter().any(|a| a == level);
        let mut applied = false;
        if let Some(level) = requested.filter(is_available) {
            applied = match self.set_effort(level).await {
                Err(error) if !is_transport_failure(&error) => false,
                result => result?,
            };
        }
        let own = lock(&self.effort).baseline.clone();
        // A level that was just refused would be refused again, and that would fail the turn.
        let own = own.filter(|own| !applied && requested != Some(own.as_str()));
        if let Some(own) = own {
            self.set_effort(&own).await?;
        }
        Ok(requested.map(|_| applied))
    }

    /// Returns whether ZCode confirmed `level`.
    async fn set_effort(&self, level: &str) -> Result<bool, DriverError> {
        if lock(&self.effort).current.as_deref() == Some(level) {
            return Ok(true);
        }
        // Unknown until ZCode confirms it, so that the next turn repeats a failed call.
        lock(&self.effort).current = None;
        let params = json!({
            "sessionId": self.session_id(),
            "thoughtLevel": level,
            "persistAsWorkspaceLastUsed": false,
        });
        let result = self.call("session/setThoughtLevel", params).await?;
        let confirmed = SessionSnapshot::parse(&result).effort;
        let matches = confirmed.as_deref() == Some(level);
        lock(&self.effort).current = confirmed;
        Ok(matches)
    }

    /// Submits a turn and returns once it is clear whether ZCode took it.
    ///
    /// `send_turn()` runs this as a separate task. When its caller goes away, the frame is still
    /// written as a whole, and the session still learns what became of the turn.
    async fn submit(
        self: Arc<Self>,
        process: Weak<SupervisedProcess>,
        rpc_id: u64,
        frame: Value,
        turn_id: String,
        started: Arc<AtomicBool>,
    ) -> Result<(), DriverError> {
        let response = self.rpc.register_key(rpc_id.to_string());
        let write = self.writer.write_json(&frame);
        let outcome = match tokio::time::timeout(self.answer_limit, write).await {
            Ok(Ok(())) => match response.wait_raw("session/send", self.answer_limit).await {
                Ok(Ok(_)) => Ok(()),
                Ok(Err(error)) => Err(self.rpc_error("session/send", error)),
                Err(error) => Err(error),
            },
            Ok(Err(error)) => {
                // ZCode cannot read a frame whose end was never written.
                self.settle_submission(&rpc_id.to_string(), false);
                Err(error)
            }
            Err(_) => Err(DriverError::Timeout(
                "timeout writing 'session/send'".into(),
            )),
        };
        {
            let _order = self.emit_order.lock().await;
            self.emit_turn_started().await;
        }
        // Events of the turn prove that ZCode took it, whatever happened to the response.
        if started.load(Ordering::SeqCst) {
            return Ok(());
        }
        let still_held = lock(&self.turns).abandon(&turn_id);
        if let Some(ended) = still_held {
            tokio::spawn(Arc::clone(&self).end_abandoned_turn(ended, process));
        }
        outcome
    }

    /// Stops a turn that ZCode may run although nobody waits for it. If ZCode does not report its
    /// end in time, the process is ended: its state is unknown, so the slot cannot be given to
    /// another turn, and the session can be resumed afterwards.
    async fn end_abandoned_turn(
        self: Arc<Self>,
        mut ended: oneshot::Receiver<()>,
        process: Weak<SupervisedProcess>,
    ) {
        let stopped = async {
            {
                let _order = self.emit_order.lock().await;
                // If the turn has ended meanwhile, the stop would hit the next one.
                if ended.try_recv() != Err(TryRecvError::Empty) {
                    return;
                }
                let _ = self.write_stop(self.rpc.next_id()).await;
            }
            let _ = ended.await;
        };
        if tokio::time::timeout(self.answer_limit, stopped)
            .await
            .is_ok()
        {
            return;
        }
        if let Some(process) = process.upgrade() {
            let _ = self
                .exit_reason
                .set("ZCode did not report the end of a turn whose submission was cancelled");
            process.shutdown(CLOSE_GRACE).await;
        }
    }
}

/// Whether the request may have been lost, as opposed to refused by ZCode.
fn is_transport_failure(error: &DriverError) -> bool {
    matches!(error, DriverError::Io(_))
        || matches!(
            error.kind(),
            DriverErrorKind::Timeout | DriverErrorKind::ProcessExit
        )
}

/// Reply, decision id, and reason for a request that Dolgorae denies by itself.
fn refuse(shape: &ReplyShape, reason: &str) -> (Value, &'static str, Option<String>) {
    let sentence = format!("Dolgorae denied this request because {reason}.");
    (
        shape.refusal(&sentence),
        shape.refusal_decision(),
        Some(reason.to_owned()),
    )
}

struct SubmitFlag<'a>(&'a AtomicBool);

impl Drop for SubmitFlag<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

/// One ZCode session over `app-server --stdio`.
pub struct ZcodeSession {
    pub(crate) session_id: String,
    pub(crate) capabilities: SessionCapabilities,
    pub(crate) settings: EffectiveSettings,
    pub(crate) events: Option<EventReceiver>,
    pub(crate) shared: Arc<SessionShared>,
    pub(crate) process: Arc<SupervisedProcess>,
    pub(crate) provider_files: Mutex<PrivateProviderFiles>,
    pub(crate) close_limit: Duration,
    pub(crate) close_requested: OnceCell<()>,
    pub(crate) tasks: AsyncMutex<Vec<JoinHandle<()>>>,
}

#[async_trait]
impl DriverSession for ZcodeSession {
    fn provider_session_id(&self) -> &str {
        &self.session_id
    }

    fn session_capabilities(&self) -> SessionCapabilities {
        self.capabilities.clone()
    }

    fn effective_settings(&self) -> EffectiveSettings {
        self.settings.clone()
    }

    fn take_events(&mut self) -> Option<EventReceiver> {
        self.events.take()
    }

    async fn send_turn(&self, mut input: TurnInput) -> Result<TurnAck, DriverError> {
        let shared = &*self.shared;
        shared.check_open()?;
        if shared.policy.writes_constrained {
            refuse_file_command(&input.text)?;
        }
        // The answer is checked against exactly one schema, so the prompt names only that one.
        // ZCode recognizes its slash commands only at the start of the text.
        let command = first_word(&input.text);
        if matches!(command, Some("/rewind" | "/fork")) {
            input.output_schema_override = None;
        } else if input.output_schema_override.is_none() && command != Some("/compact") {
            input.output_schema_override = shared.output_schema.clone();
        }
        let prompt = build_turn_prompt_text(&input);
        if shared.submitting.swap(true, Ordering::SeqCst) {
            return Err(busy());
        }
        let _submitting = SubmitFlag(&shared.submitting);
        if lock(&shared.turns).active.is_some() {
            return Err(busy());
        }
        shared.ensure_key().await?;
        let effort_applied = shared.apply_turn_effort(input.effort.as_deref()).await?;

        let turn_id = Uuid::now_v7().to_string();
        let role = lock(&shared.role).take();
        let content = match role.as_deref() {
            Some(role) => format!("{role}\n\n{prompt}"),
            None => prompt,
        };
        let params = json!({
            "sessionId": self.session_id,
            "inputId": turn_id,
            "content": content,
        });
        let rpc_id = shared.rpc.next_id();
        let started = Arc::new(AtomicBool::new(false));
        // Goes away together with this future, which tells the session that nobody waits.
        let caller = Arc::new(());
        lock(&shared.turns).active = Some(ActiveTurn::new(
            turn_id.clone(),
            rpc_id.to_string(),
            role,
            Arc::clone(&started),
            Arc::downgrade(&caller),
        ));
        tokio::spawn(Arc::clone(&self.shared).submit(
            Arc::downgrade(&self.process),
            rpc_id,
            request(rpc_id, "session/send", &params),
            turn_id.clone(),
            started,
        ))
        .await
        .unwrap_or(Err(DriverError::Cancelled))?;
        Ok(TurnAck {
            turn_id,
            effort_applied,
        })
    }

    async fn interrupt_turn(&self, turn_id: &str) -> Result<(), DriverError> {
        let shared = &*self.shared;
        shared.check_open()?;
        let stopped = {
            let _order = shared.emit_order.lock().await;
            let (rpc_id, stopped) = shared.rpc.register_id();
            let active_id = {
                let mut turns = lock(&shared.turns);
                let Some(turn) = turns.active.as_mut() else {
                    return Ok(());
                };
                let active_id = turn.progress.turn_id.clone();
                if !turn_id.is_empty() && active_id != turn_id {
                    return Err(DriverError::InvalidConfig(format!(
                        "turn '{turn_id}' is not the active turn '{active_id}'"
                    )));
                }
                turn.cancelling = true;
                turn.stop_key = Some(rpc_id.to_string());
                active_id
            };
            // ZCode must see the stop first. After a refusal alone, the model would continue.
            shared.write_stop(rpc_id).await?;
            shared
                .cancel_pending(&active_id, "The user stopped this turn.")
                .await;
            stopped
        };
        stopped
            .wait_raw("session/stop", ANSWER_LIMIT)
            .await?
            .map(|_| ())
            .map_err(|error| shared.rpc_error("session/stop", error))
    }

    async fn answer_interaction(&self, answer: InteractionAnswer) -> Result<(), DriverError> {
        let shared = &*self.shared;
        let _order = shared.emit_order.lock().await;
        shared.check_open()?;
        let entry =
            lock(&shared.pending).take_valid(&answer.interaction_id, &answer.decision_id)?;
        let result = match entry.state.shape.answer(&answer) {
            Ok(result) => result,
            Err(error) => {
                // The request stays open, so the caller can correct the answer.
                lock(&shared.pending).insert(answer.interaction_id, entry);
                return Err(error);
            }
        };
        let sent = shared.send_reply(&entry.state.rpc_id, result).await;
        let decision = sent.is_ok().then(|| answer.decision_id.clone());
        shared
            .emit(NormalizedEvent::interaction_resolved(
                answer.interaction_id,
                entry.turn_id.clone(),
                decision,
            ))
            .await;
        if sent.is_ok()
            && entry.state.shape.refuses_tool(&answer.decision_id)
            && let Some(tool) = &entry.state.tool
        {
            shared
                .close_denied_tool(
                    &entry.turn_id,
                    tool,
                    &entry.state.title,
                    "denied by the user",
                )
                .await;
        }
        sent
    }

    async fn close(&self) -> Result<ExitProof, DriverError> {
        self.close_requested
            .get_or_init(|| async {
                let shared = &*self.shared;
                shared.mark_closed();
                // A ZCode that stopped reading also blocks the lock and the write, so the limit
                // covers more than the response.
                let goodbye = async {
                    {
                        let _order = shared.emit_order.lock().await;
                        shared.cancel_pending("", "The session is closing.").await;
                    }
                    let params = json!({"sessionId": self.session_id});
                    shared.call("session/close", params).await
                };
                let _ = tokio::time::timeout(self.close_limit, goodbye).await;
                self.shared.close_stdin();
            })
            .await;
        let proof = self.process.shutdown(CLOSE_GRACE).await;
        lock(&self.provider_files).remove_now();
        let mut tasks = self.tasks.lock().await;
        if !tasks.is_empty() {
            join_or_abort_tasks(&mut tasks, TASK_JOIN_TIMEOUT).await;
        }
        lock(&self.shared.key).zeroize_all();
        Ok(proof)
    }
}

impl Drop for ZcodeSession {
    fn drop(&mut self) {
        self.shared.mark_closed();
        self.shared.close_stdin();
        if let Ok(mut tasks) = self.tasks.try_lock() {
            tasks.drain(..).for_each(|task| task.abort());
        }
        lock(&self.shared.key).zeroize_all();
    }
}

fn flush_stderr_line(shared: &SessionShared, raw: &[u8]) {
    let trimmed = raw.strip_suffix(b"\r").unwrap_or(raw);
    if trimmed.is_empty() {
        return;
    }
    if let Ok(text) = std::str::from_utf8(trimmed) {
        shared.push_stderr_line(text);
    }
}

/// Reads newline-framed app-server `stderr` lines, discarding lines longer than
/// [`STDERR_LINE_LIMIT`] or invalid UTF-8 whole so secrets cannot split across truncation bounds.
pub(crate) async fn run_stderr_reader(mut stderr: ChildStderr, shared: Arc<SessionShared>) {
    let mut buf = Zeroizing::new([0u8; 4096]);
    let mut line_buf = Zeroizing::new(Vec::<u8>::new());
    let mut discarding = false;
    loop {
        match stderr.read(&mut *buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                let chunk = &buf[..n];
                let mut start = 0;
                while let Some(rel) = chunk[start..].iter().position(|&b| b == b'\n') {
                    let end = start + rel;
                    if !discarding {
                        let seg = &chunk[start..end];
                        if line_buf.len().saturating_add(seg.len()) <= STDERR_LINE_LIMIT {
                            line_buf.extend_from_slice(seg);
                            flush_stderr_line(&shared, &line_buf);
                        }
                    }
                    line_buf.zeroize();
                    line_buf.clear();
                    discarding = false;
                    start = end + 1;
                }
                if start < chunk.len() && !discarding {
                    let tail = &chunk[start..];
                    if line_buf.len().saturating_add(tail.len()) <= STDERR_LINE_LIMIT {
                        line_buf.extend_from_slice(tail);
                    } else {
                        line_buf.zeroize();
                        line_buf.clear();
                        discarding = true;
                    }
                }
            }
        }
    }
    if !discarding && !line_buf.is_empty() {
        flush_stderr_line(&shared, &line_buf);
    }
    line_buf.zeroize();
    shared.mark_stderr_done();
}

/// Reads frames until the app-server closes stdout, then ends the open turn and the session.
pub(crate) async fn run_stdout_reader(stdout: ChildStdout, shared: Arc<SessionShared>) {
    read_jsonrpc_stream(stdout, MAX_LINE_BYTES, DRIVER_ID, |frame| {
        let shared = Arc::clone(&shared);
        async move { shared.handle_frame(frame).await }
    })
    .await;

    shared.rpc.fail_all();
    let reason = Some(if shared.is_closed() {
        "session closed".to_owned()
    } else {
        shared.wait_stderr_done().await;
        let reason = shared.exit_reason.get();
        let base = *reason.unwrap_or(&"the ZCode app-server exited unexpectedly");
        let tail = shared.stderr_tail();
        if tail.is_empty() {
            base.to_owned()
        } else {
            format!("{base}; stderr: {tail}")
        }
    });
    let _order = shared.emit_order.lock().await;
    shared.emit_turn_started().await;
    lock(&shared.pending).clear();
    // A turn that was never shown fails in `send_turn()` and emits nothing.
    let orphan = lock(&shared.turns)
        .active
        .take()
        .filter(ActiveTurn::is_started);
    if let Some(turn) = orphan {
        shared
            .emit(NormalizedEvent::turn_completed(
                turn.progress.turn_id,
                TurnTerminalStatus::Failed,
                reason.clone(),
            ))
            .await;
    }
    shared.emit(NormalizedEvent::SessionClosed { reason }).await;
    lock(&shared.key).zeroize_all();
}

#[cfg(test)]
mod tests {
    use super::*;
    use dolgorae_spi::event_channel;
    use tokio::io::AsyncReadExt;
    use zeroize::Zeroizing;

    /// A session whose stdin goes to `cat`, so that the test can read what was written.
    async fn written_by_the_cleanup(turn_still_active: bool) -> String {
        let directory =
            std::env::temp_dir().join(format!("dolgorae-zcode-unit-{}", Uuid::now_v7()));
        let made = std::process::Command::new("python3")
            .arg(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/make_fake_install.py"
            ))
            .arg(&directory)
            .arg("fake-key-for-unit-tests")
            .status()
            .expect("run make_fake_install.py");
        assert!(made.success(), "make_fake_install.py failed");
        let install = crate::ZcodeInstall {
            bin: None,
            app_bundle: Some(directory.join("ZCode.app")),
            home: Some(directory.join("home")),
        };
        let credentials = CredentialSource::new(
            &install.resolve().expect("fake install"),
            crate::signature::SignatureCheck::configured(),
        );
        std::fs::remove_dir_all(&directory).expect("remove the fake install");
        let key = PlanKey::new(Zeroizing::new("fake-key-for-unit-tests".to_owned())).expect("key");

        let mut cat = tokio::process::Command::new("cat")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("run cat");
        let (event_tx, _events) = event_channel(8);
        let policy = SessionPolicy {
            workspace: directory,
            access: AccessMode::ReadOnly,
            approval: ApprovalPolicy::AutoDeny,
            allowed_mcp_servers: Vec::new(),
            writes: WriteLimits::default(),
            writes_constrained: true,
            tool_limit: None,
        };
        let shared = Arc::new(SessionShared::new(
            cat.stdin.take().expect("stdin"),
            event_tx,
            key,
            Vec::new(),
            credentials,
            SessionInstructions::default(),
            Duration::from_millis(100),
            policy,
        ));
        let turn = |id: &str| {
            let (id, send_key) = (id.to_owned(), format!("send-{id}"));
            Some(ActiveTurn::new(
                id,
                send_key,
                None,
                Arc::default(),
                Weak::new(),
            ))
        };
        lock(&shared.turns).active = turn("dropped");
        let ended = lock(&shared.turns).abandon("dropped").expect("active");
        if !turn_still_active {
            lock(&shared.turns).active = turn("next");
        }
        Arc::clone(&shared)
            .end_abandoned_turn(ended, Weak::new())
            .await;
        shared.close_stdin();
        let mut written = String::new();
        let mut stdout = cat.stdout.take().expect("stdout");
        stdout.read_to_string(&mut written).await.expect("read");
        cat.wait().await.expect("cat");
        written
    }

    #[tokio::test]
    async fn cleanup_of_a_dropped_turn_never_stops_the_next_one() {
        assert!(written_by_the_cleanup(true).await.contains("session/stop"));
        assert_eq!(written_by_the_cleanup(false).await, "");
    }
}
