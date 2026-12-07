//! Active Claude Code `stream-json` subprocess session lifecycle and event pump.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use dolgorae_driver_runtime::*;
use dolgorae_spi::*;
use serde_json::{Map, Value};
use tokio::process::{ChildStdin, ChildStdout};
use tokio::sync::{Mutex as AsyncMutex, oneshot};
use tokio::task::JoinHandle;
use tracing::{debug, warn};
use uuid::Uuid;

use crate::launch::{CLOSE_GRACE, McpConfigGuard};
use crate::protocol::*;
use crate::translate::*;

const TASK_JOIN_TIMEOUT: Duration = Duration::from_millis(200);
const SUBMIT_ACCEPT_WINDOW: Duration = Duration::from_millis(80);

pub(crate) fn lock_std<T>(m: &StdMutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

pub(crate) struct PendingPermState {
    pub(crate) native_id: String,
    pub(crate) original_input: Value,
    pub(crate) is_user_question: bool,
    pub(crate) question_meta: Vec<(String, String, bool)>,
}

#[derive(Default)]
pub(crate) struct ActiveTurn {
    pub(crate) turn_id: String,
    pub(crate) streamed_text: String,
    pub(crate) assistant_text: String,
    pub(crate) interrupted: bool,
    pub(crate) written: bool,
    pub(crate) started_emitted: bool,
    pub(crate) tool_names: HashMap<String, String>,
    pub(crate) submit_outcome: Option<oneshot::Sender<Result<(), DriverError>>>,
    pub(crate) write_done: Option<oneshot::Receiver<bool>>,
}

struct SubmitGuard<'a>(&'a AtomicBool);
impl Drop for SubmitGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

struct PendingTurnGuard<'a> {
    shared: &'a SharedState,
    turn_id: String,
    armed: bool,
}
impl Drop for PendingTurnGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let mut active = lock_std(&self.shared.active_turn);
            if active.as_ref().is_some_and(|t| t.turn_id == self.turn_id) {
                *active = None;
            }
        }
    }
}

fn mark_turn_started(t: &mut ActiveTurn) -> Option<String> {
    if !t.written || t.started_emitted {
        return None;
    }
    t.started_emitted = true;
    t.write_done = None;
    if let Some(tx) = t.submit_outcome.take() {
        let _ = tx.send(Ok(()));
    }
    Some(t.turn_id.clone())
}

pub(crate) struct InitHandshake {
    pub(crate) request_id: String,
    pub(crate) responder: Option<oneshot::Sender<Result<Option<String>, DriverError>>>,
    pub(crate) sid_tx: Option<oneshot::Sender<String>>,
}

pub(crate) struct SharedState {
    pub(crate) writer: SharedNdjsonWriter<ChildStdin>,
    pub(crate) event_tx: EventSender,
    pub(crate) emit_mu: AsyncMutex<()>,
    pub(crate) workspace: PathBuf,
    pub(crate) access: AccessMode,
    pub(crate) approval_policy: ApprovalPolicy,
    pub(crate) session_output_schema: Option<Value>,
    pub(crate) session_id: StdMutex<String>,
    pub(crate) active_turn: StdMutex<Option<ActiveTurn>>,
    pub(crate) pending: StdMutex<PendingInteractionTable<PendingPermState>>,
    pub(crate) submitting: AtomicBool,
    pub(crate) closed: AtomicBool,
    pub(crate) stderr_tail: StderrTail,
}

impl SharedState {
    fn busy() -> DriverError {
        DriverError::InvalidConfig("another turn is already active".into())
    }
    fn check_open(&self) -> Result<(), DriverError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(DriverError::ProcessExited("session closed".into()));
        }
        Ok(())
    }
    fn active_tid(&self) -> Option<String> {
        lock_std(&self.active_turn)
            .as_ref()
            .map(|t| t.turn_id.clone())
    }
    async fn emit_unlocked(&self, ev: NormalizedEvent) {
        let _ = self.event_tx.send(ev).await;
    }
    async fn emit(&self, ev: NormalizedEvent) {
        let _g = self.emit_mu.lock().await;
        self.emit_unlocked(ev).await;
    }
    pub(crate) async fn write_frame(&self, frame: &Value) -> Result<(), DriverError> {
        self.writer
            .write_json(frame)
            .await
            .map_err(|err| match err {
                DriverError::Io(ref io) if io.kind() == std::io::ErrorKind::BrokenPipe => {
                    DriverError::ProcessExited("claude stdin closed (broken pipe)".into())
                }
                other => other,
            })
    }
    async fn ensure_turn_started_locked(&self) -> bool {
        let rx = lock_std(&self.active_turn)
            .as_mut()
            .filter(|t| !t.written)
            .and_then(|t| t.write_done.take());
        if let Some(rx) = rx
            && rx.await.unwrap_or(false)
            && let Some(t) = lock_std(&self.active_turn).as_mut()
        {
            t.written = true;
        }
        let tid = lock_std(&self.active_turn)
            .as_mut()
            .and_then(mark_turn_started);
        if let Some(turn_id) = tid {
            self.emit_unlocked(NormalizedEvent::TurnStarted { turn_id })
                .await;
            return true;
        }
        false
    }
    async fn emit_all_unlocked(&self, evs: Vec<NormalizedEvent>) {
        for ev in evs {
            self.emit_unlocked(ev).await;
        }
    }
    async fn resolve_orphaned_unlocked(&self, turn_id: &str) {
        let drained = lock_std(&self.pending).drain_for_turn(turn_id);
        for (iid, entry) in drained {
            let ev = NormalizedEvent::interaction_resolved(iid, entry.turn_id, None);
            self.emit_unlocked(ev).await;
        }
    }
}

/// Running Claude Code `stream-json` session implementing `DriverSession`.
pub struct ClaudeSession {
    pub(crate) provider_session_id: String,
    pub(crate) session_caps: SessionCapabilities,
    pub(crate) effective_settings: EffectiveSettings,
    pub(crate) events: Option<EventReceiver>,
    pub(crate) shared: Arc<SharedState>,
    pub(crate) process: SupervisedProcess,
    pub(crate) tasks: AsyncMutex<Vec<JoinHandle<()>>>,
    pub(crate) mcp_config: McpConfigGuard,
}

#[async_trait]
impl DriverSession for ClaudeSession {
    fn provider_session_id(&self) -> &str {
        &self.provider_session_id
    }
    fn session_capabilities(&self) -> SessionCapabilities {
        self.session_caps.clone()
    }
    fn effective_settings(&self) -> EffectiveSettings {
        self.effective_settings.clone()
    }
    fn take_events(&mut self) -> Option<EventReceiver> {
        self.events.take()
    }

    async fn send_turn(&self, input: TurnInput) -> Result<TurnAck, DriverError> {
        self.shared.check_open()?;
        let include_schema = match (
            self.shared.session_output_schema.as_ref(),
            input.output_schema_override.as_ref(),
        ) {
            (Some(b), Some(o)) if o != b => {
                return Err(DriverError::InvalidConfig(
                    "output_schema_override conflicts with session-level output_schema".into(),
                ));
            }
            (None, Some(_)) => true,
            _ => false,
        };
        if self.shared.submitting.swap(true, Ordering::SeqCst) {
            return Err(SharedState::busy());
        }
        let _submit = SubmitGuard(&self.shared.submitting);

        let effort_applied = input.effort.as_ref().map(|_| false);
        let turn_id = Uuid::now_v7().to_string();
        let sid = lock_std(&self.shared.session_id).clone();
        let (outcome_tx, mut outcome_rx) = oneshot::channel();
        let (write_tx, write_rx) = oneshot::channel();
        {
            let mut active = lock_std(&self.shared.active_turn);
            self.shared.check_open()?;
            if active.is_some() {
                return Err(SharedState::busy());
            }
            *active = Some(ActiveTurn {
                turn_id: turn_id.clone(),
                submit_outcome: Some(outcome_tx),
                write_done: Some(write_rx),
                ..ActiveTurn::default()
            });
        }
        let mut guard = PendingTurnGuard {
            shared: &self.shared,
            turn_id: turn_id.clone(),
            armed: true,
        };
        let frame = encode_user_turn(&sid, &input, include_schema);
        if let Err(err) = self.shared.write_frame(&frame).await {
            drop(guard);
            let _ = write_tx.send(false);
            return Err(err);
        }
        if let Some(t) = lock_std(&self.shared.active_turn)
            .as_mut()
            .filter(|t| t.turn_id == turn_id)
        {
            t.written = true;
        }
        guard.armed = false;
        let _ = write_tx.send(true);

        let ack = TurnAck {
            turn_id,
            effort_applied,
        };
        match tokio::time::timeout(SUBMIT_ACCEPT_WINDOW, &mut outcome_rx).await {
            Ok(Ok(Ok(()))) => Ok(ack),
            Ok(Err(_)) => Err(DriverError::ProcessExited(
                "session closed before turn accepted".into(),
            )),
            Ok(Ok(Err(err))) => Err(err),
            Err(_) => {
                let _g = self.shared.emit_mu.lock().await;
                if self.shared.ensure_turn_started_locked().await {
                    return Ok(ack);
                }
                drop(_g);
                if let Ok(Err(err)) = outcome_rx.try_recv() {
                    return Err(err);
                }
                Ok(ack)
            }
        }
    }

    async fn interrupt_turn(&self, turn_id: &str) -> Result<(), DriverError> {
        self.shared.check_open()?;
        let _g = self.shared.emit_mu.lock().await;
        let active_id = {
            let mut active = lock_std(&self.shared.active_turn);
            let Some(turn) = active.as_mut() else {
                return Err(DriverError::InvalidConfig(
                    "no active turn to interrupt".into(),
                ));
            };
            if !turn_id.is_empty() && turn.turn_id != turn_id {
                return Err(DriverError::InvalidConfig(format!(
                    "turn '{turn_id}' is not the active turn '{}'",
                    turn.turn_id
                )));
            }
            turn.interrupted = true;
            turn.turn_id.clone()
        };
        let frame = encode_control_request(&Uuid::now_v7().to_string(), "interrupt");
        if let Err(err) = self.shared.write_frame(&frame).await {
            if let Some(turn) = lock_std(&self.shared.active_turn)
                .as_mut()
                .filter(|t| t.turn_id == active_id)
            {
                turn.interrupted = false;
            }
            return Err(err);
        }
        Ok(())
    }

    async fn answer_interaction(&self, answer: InteractionAnswer) -> Result<(), DriverError> {
        let _g = self.shared.emit_mu.lock().await;
        let e = lock_std(&self.shared.pending)
            .take_valid(&answer.interaction_id, &answer.decision_id)?;
        let response = match answer.decision_id.as_str() {
            ALLOW_ONCE | SUBMIT => {
                let updated = build_updated_input(
                    &e.state.original_input,
                    e.state.is_user_question,
                    &e.state.question_meta,
                    &answer,
                );
                encode_allow_response(&e.state.native_id, &updated)
            }
            DENY_ONCE | DENY_SESSION | CANCEL => {
                encode_deny_response(&e.state.native_id, "denied by caller")
            }
            other => {
                return Err(DriverError::InvalidConfig(format!(
                    "unsupported decision_id '{other}'"
                )));
            }
        };
        let res = self.shared.write_frame(&response).await;
        let dec = res.is_ok().then_some(answer.decision_id);
        let ev = NormalizedEvent::interaction_resolved(answer.interaction_id, e.turn_id, dec);
        self.shared.emit_unlocked(ev).await;
        res
    }

    async fn close(&self) -> Result<ExitProof, DriverError> {
        self.shared.closed.store(true, Ordering::SeqCst);
        self.shared.writer.try_close();
        let proof = self.process.shutdown(CLOSE_GRACE).await;
        let mut tasks = self.tasks.lock().await;
        if !tasks.is_empty() {
            join_or_abort_tasks(&mut tasks, TASK_JOIN_TIMEOUT).await;
        }
        self.mcp_config.cleanup();
        Ok(proof)
    }
}

impl Drop for ClaudeSession {
    fn drop(&mut self) {
        self.shared.closed.store(true, Ordering::SeqCst);
        self.shared.writer.try_close();
        if let Ok(mut tasks) = self.tasks.try_lock() {
            tasks.drain(..).for_each(|h| h.abort());
        }
        self.mcp_config.cleanup();
    }
}

pub(crate) async fn run_stdout_reader(
    stdout: ChildStdout,
    shared: Arc<SharedState>,
    mut hs: InitHandshake,
) {
    let mut lines = NdjsonReader::with_max_line_bytes(stdout, DEFAULT_MAX_LINE_BYTES);
    let (mut read_err, mut fatal_proto) = (None, None);
    loop {
        match lines.next_line().await {
            Ok(Some(raw)) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    continue;
                }
                match serde_json::from_str::<Value>(trimmed) {
                    Ok(frame) => handle_frame(&shared, &mut hs, frame).await,
                    Err(err) => {
                        warn!(error = %err, "ignoring malformed claude stdout frame");
                        let ev = NormalizedEvent::unknown(
                            "malformed_json",
                            Some(Value::String(trimmed.into())),
                        );
                        shared.emit(ev).await;
                    }
                }
            }
            Ok(None) => break,
            Err(DriverError::Protocol(err)) => {
                warn!(error = %err, "fatal claude stdout framing error");
                fatal_proto = Some(err);
                break;
            }
            Err(e) => {
                read_err = Some(e.to_string());
                break;
            }
        }
    }

    if let Some(tx) = hs.responder.take()
        && let Some(ref perr) = fatal_proto
    {
        let _ = tx.send(Err(DriverError::Protocol(perr.clone())));
    }

    let was_closed = shared.closed.swap(true, Ordering::SeqCst);
    let reason = if was_closed {
        "session closed".into()
    } else if let Some(ref perr) = fatal_proto {
        format!("stdout framing error: {perr}")
    } else if let Some(err) = read_err {
        format!("stdout read error: {err}")
    } else if let Some(tail) = shared.stderr_tail.last_line() {
        format!("claude process exited: {tail}")
    } else {
        "claude process exited unexpectedly".into()
    };

    let _g = shared.emit_mu.lock().await;
    let open_turn = lock_std(&shared.active_turn).take();
    if let Some(mut turn) = open_turn {
        shared.resolve_orphaned_unlocked(&turn.turn_id).await;
        if !turn.started_emitted
            && let Some(tx) = turn.submit_outcome.take()
        {
            let err = fatal_proto.map_or_else(
                || DriverError::ProcessExited(reason.clone()),
                DriverError::Protocol,
            );
            let _ = tx.send(Err(err));
        } else {
            if let Some(perr) = fatal_proto {
                let ev = NormalizedEvent::error(
                    Some(turn.turn_id.clone()),
                    perr,
                    false,
                    DriverErrorKind::Protocol,
                    Some("framing_error".into()),
                );
                shared.emit_unlocked(ev).await;
            }
            let tc = NormalizedEvent::turn_completed(
                turn.turn_id,
                TurnTerminalStatus::Failed,
                Some(reason.clone()),
            );
            shared.emit_unlocked(tc).await;
        }
    }
    shared.resolve_orphaned_unlocked("").await;
    shared
        .emit_unlocked(NormalizedEvent::SessionClosed {
            reason: Some(reason),
        })
        .await;
}

async fn handle_frame(shared: &SharedState, hs: &mut InitHandshake, frame: Value) {
    match json_str(&frame, &["type"]).unwrap_or("untagged") {
        "keep_alive" => {}
        "system" => {
            if json_str(&frame, &["subtype"]) == Some("init")
                && let Some(sid) = json_str(&frame, &["session_id"]).filter(|s| !s.is_empty())
            {
                *lock_std(&shared.session_id) = sid.into();
                if let Some(tx) = hs.sid_tx.take() {
                    let _ = tx.send(sid.into());
                }
            }
        }
        "control_response" => handle_init_response(shared, hs, &frame),
        "control_request" => handle_control_request(shared, frame).await,
        "control_cancel_request" => {
            let _g = shared.emit_mu.lock().await;
            let fb = shared.active_tid().unwrap_or_default();
            let resolved = json_str(&frame, &["request_id"])
                .and_then(|nid| lock_std(&shared.pending).resolve_by_wire_key(nid, &fb));
            if let Some((iid, tid)) = resolved {
                shared
                    .emit_unlocked(NormalizedEvent::interaction_resolved(iid, tid, None))
                    .await;
            }
        }
        "stream_event" => {
            if let Some((item_id, delta)) = parse_stream_text_delta(&frame) {
                let _g = shared.emit_mu.lock().await;
                shared.ensure_turn_started_locked().await;
                let tid = lock_std(&shared.active_turn).as_mut().map(|t| {
                    t.streamed_text.push_str(&delta);
                    t.turn_id.clone()
                });
                if let Some(turn_id) = tid {
                    let ev = NormalizedEvent::TextDelta {
                        turn_id,
                        item_id,
                        delta,
                    };
                    shared.emit_unlocked(ev).await;
                }
            }
        }
        "assistant" => {
            let _g = shared.emit_mu.lock().await;
            shared.ensure_turn_started_locked().await;
            let evs = lock_std(&shared.active_turn)
                .as_mut()
                .map_or_else(Vec::new, |t| {
                    let (text, evs) = parse_assistant_blocks(&frame, &t.turn_id, &mut t.tool_names);
                    if !text.is_empty() {
                        if !t.assistant_text.is_empty() {
                            t.assistant_text.push('\n');
                        }
                        t.assistant_text.push_str(&text);
                    }
                    evs
                });
            shared.emit_all_unlocked(evs).await;
        }
        "user" => {
            let _g = shared.emit_mu.lock().await;
            shared.ensure_turn_started_locked().await;
            let evs = lock_std(&shared.active_turn)
                .as_ref()
                .map_or_else(Vec::new, |t| {
                    parse_user_tool_results(&frame, &t.turn_id, &t.tool_names)
                });
            shared.emit_all_unlocked(evs).await;
        }
        "error" => {
            let _g = shared.emit_mu.lock().await;
            shared.ensure_turn_started_locked().await;
            let ev = parse_error_frame(&frame, shared.active_tid());
            shared.emit_unlocked(ev).await;
        }
        "result" => {
            if let Some(sid) = json_str_owned(&frame, &["session_id"]).filter(|s| !s.is_empty()) {
                *lock_std(&shared.session_id) = sid;
            }
            let _g = shared.emit_mu.lock().await;
            let taken = lock_std(&shared.active_turn).take();
            let Some(mut turn) = taken else { return };
            shared.resolve_orphaned_unlocked(&turn.turn_id).await;
            if json_bool(&frame, &["is_error"])
                && !turn.started_emitted
                && !turn.interrupted
                && let Some(tx) = turn.submit_outcome.take()
                && tx
                    .send(Err(classify_frame_error(&frame, "turn rejected")))
                    .is_ok()
            {
                return;
            }
            turn.written = true;
            if let Some(turn_id) = mark_turn_started(&mut turn) {
                shared
                    .emit_unlocked(NormalizedEvent::TurnStarted { turn_id })
                    .await;
            }
            let fb = if !turn.assistant_text.is_empty() {
                &turn.assistant_text
            } else {
                &turn.streamed_text
            };
            let evs = parse_result_events(&frame, &turn.turn_id, fb, turn.interrupted);
            shared.emit_all_unlocked(evs).await;
        }
        other => {
            let et = other.to_owned();
            debug!(event_type = %et, "forwarding unknown claude wire frame");
            shared.emit(NormalizedEvent::unknown(et, Some(frame))).await;
        }
    }
}

fn handle_init_response(shared: &SharedState, hs: &mut InitHandshake, frame: &Value) {
    let Some(resp) = frame.get("response") else {
        return;
    };
    if json_str(resp, &["request_id"]) != Some(hs.request_id.as_str()) {
        return;
    }
    let Some(tx) = hs.responder.take() else {
        return;
    };
    if json_str(resp, &["subtype"]) == Some("error") {
        let msg = json_str(resp, &["error"]).unwrap_or("initialize rejected");
        let _ = tx.send(Err(DriverError::Protocol(format!("init failed: {msg}"))));
        return;
    }
    let sid = resp
        .get("response")
        .and_then(|r| json_str(r, &["session_id"]))
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    if let Some(ref captured) = sid {
        *lock_std(&shared.session_id) = captured.clone();
    }
    let _ = tx.send(Ok(sid));
}

async fn handle_control_request(shared: &SharedState, frame: Value) {
    let Some(native_id) = json_str(&frame, &["request_id"]).map(str::to_owned) else {
        return;
    };
    let Some(req) = frame.get("request") else {
        return;
    };
    let subtype = json_str(req, &["subtype"]).unwrap_or("unknown");
    if subtype != "can_use_tool" {
        let reply = encode_error_control_response(
            &native_id,
            &format!("unsupported control_request subtype: {subtype}"),
        );
        let _ = shared.write_frame(&reply).await;
        shared
            .emit(NormalizedEvent::unknown("control_request", Some(frame)))
            .await;
        return;
    }

    let _g = shared.emit_mu.lock().await;
    shared.ensure_turn_started_locked().await;

    let tool = json_str(req, &["tool_name"]).unwrap_or("unknown");
    let orig = req
        .get("input")
        .cloned()
        .unwrap_or_else(|| Value::Object(Map::new()));
    let reason = json_str(req, &["decision_reason"]).map(str::to_owned);
    let iid = Uuid::now_v7().to_string();
    let tid = shared.active_tid().unwrap_or_default();
    let built = build_interaction_request(iid.clone(), tid.clone(), tool, &orig, reason);
    let eval_kind = canonicalize_interaction_paths(&shared.workspace, &built.request.kind);
    let decision = evaluate_interaction(
        &eval_kind,
        shared.access,
        shared.approval_policy,
        &shared.workspace,
        false,
    );

    if matches!(decision, AutoDecision::Ask) {
        let entry = PendingInteractionEntry {
            wire_key: native_id.clone(),
            turn_id: tid,
            allowed_decisions: built.allowed_decisions,
            state: PendingPermState {
                native_id,
                original_input: orig,
                is_user_question: built.is_user_question,
                question_meta: built.question_meta,
            },
        };
        lock_std(&shared.pending).insert(iid, entry);
        shared
            .emit_unlocked(NormalizedEvent::InteractionRequested {
                request: built.request,
            })
            .await;
        return;
    }
    shared
        .emit_unlocked(NormalizedEvent::InteractionRequested {
            request: built.request,
        })
        .await;
    let (reply, dec_id) = match decision {
        AutoDecision::Allow => (encode_allow_response(&native_id, &orig), ALLOW_ONCE),
        AutoDecision::Deny { reason } => (encode_deny_response(&native_id, &reason), DENY_ONCE),
        AutoDecision::Ask => unreachable!(),
    };
    let _ = shared.write_frame(&reply).await;
    shared
        .emit_unlocked(NormalizedEvent::interaction_resolved(
            iid,
            tid,
            Some(dec_id.into()),
        ))
        .await;
}
