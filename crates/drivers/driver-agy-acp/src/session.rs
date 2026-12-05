//! Live ACP stdio session lifecycle, concurrent NDJSON routing, and supervised PGID teardown.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use dolgorae_driver_runtime::{
    DEFAULT_MAX_LINE_BYTES, JsonRpcFrame, RpcCorrelator, SharedNdjsonWriter, StderrTail,
    SupervisedProcess, join_or_abort_tasks, json_str, read_jsonrpc_stream,
};
use dolgorae_spi::{
    AccessMode, ApprovalPolicy, AutoDecision, DriverError, DriverSession, EffectiveSettings,
    EventReceiver, EventSender, ExitProof, InteractionAnswer, InteractionRequest, NormalizedEvent,
    SessionCapabilities, TurnAck, TurnInput, TurnTerminalStatus, UsageMetrics,
    evaluate_interaction,
};
use serde_json::{Value, json};
use tokio::io::AsyncRead;
use tokio::process::{ChildStdin, ChildStdout};
use tokio::sync::{Mutex as AsyncMutex, OnceCell, oneshot};
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::DRIVER_ID;
use crate::launch::CLOSE_GRACE;
use crate::protocol::{
    PendingPerm, build_turn_prompt_text, extract_thought_level_current_value, perm_outcome,
};
use crate::translate::{
    classify_rpc_error, extract_prompt_response_text, extract_usage_metrics, map_error_event,
    map_session_update, map_stop_reason, parse_permission_request,
};

pub(crate) const RPC_TIMEOUT: Duration = Duration::from_secs(30);
const CLOSE_RPC_TIMEOUT: Duration = Duration::from_millis(500);
const TASK_JOIN_TIMEOUT: Duration = Duration::from_millis(200);
const SUBMIT_ACCEPT_WINDOW: Duration = Duration::from_millis(80);

#[derive(Debug, Default)]
pub(crate) struct EffortState {
    pub(crate) supported: bool,
    pub(crate) baseline: Option<String>,
    pub(crate) current: Option<String>,
}

pub(crate) enum EffortRpcError {
    Ignorable,
    Fatal(DriverError),
}

impl EffortRpcError {
    pub(crate) fn into_driver_error(self, effort: &str) -> DriverError {
        match self {
            Self::Ignorable => {
                DriverError::InvalidConfig(format!("provider rejected session effort '{effort}'"))
            }
            Self::Fatal(err) => err,
        }
    }
}

pub(crate) struct ActiveTurn {
    pub(crate) turn_id: String,
    pub(crate) prompt_rpc_key: String,
    pub(crate) accumulated_text: String,
    pub(crate) fallback_text: Option<String>,
    pub(crate) written: bool,
    pub(crate) started_emitted: bool,
    pub(crate) cancelling: bool,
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
    shared: &'a SessionShared,
    turn_id: String,
    armed: bool,
}

impl Drop for PendingTurnGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let mut active = self.shared.turn();
            if active.as_ref().is_some_and(|t| t.turn_id == self.turn_id) {
                *active = None;
            }
        }
    }
}

fn mark_turn_started(turn: &mut ActiveTurn) -> Option<String> {
    if !turn.written || turn.started_emitted {
        return None;
    }
    turn.started_emitted = true;
    turn.write_done = None;
    if let Some(tx) = turn.submit_outcome.take() {
        let _ = tx.send(Ok(()));
    }
    Some(turn.turn_id.clone())
}

fn is_turn_scoped_update(params: &Value) -> bool {
    let kind = params
        .get("update")
        .and_then(|u| json_str(u, &["sessionUpdate"]))
        .or_else(|| json_str(params, &["sessionUpdate"]));
    !matches!(
        kind,
        Some(
            "available_commands_update"
                | "session_info_update"
                | "config_option_update"
                | "current_mode_update"
        )
    )
}

pub(crate) struct SessionShared {
    pub(crate) writer: SharedNdjsonWriter<ChildStdin>,
    pub(crate) rpc: RpcCorrelator,
    pub(crate) pending: StdMutex<HashMap<String, PendingPerm>>,
    pub(crate) active_turn: StdMutex<Option<ActiveTurn>>,
    pub(crate) effort: StdMutex<EffortState>,
    pub(crate) emit_mu: AsyncMutex<()>,
    pub(crate) submitting: AtomicBool,
    pub(crate) closed: AtomicBool,
    pub(crate) event_tx: EventSender,
    pub(crate) workspace: PathBuf,
    pub(crate) access: AccessMode,
    pub(crate) approval_policy: ApprovalPolicy,
    pub(crate) stderr_tail: StderrTail,
}

impl SessionShared {
    fn pending(&self) -> MutexGuard<'_, HashMap<String, PendingPerm>> {
        self.pending.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn turn(&self) -> MutexGuard<'_, Option<ActiveTurn>> {
        self.active_turn.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn effort_state(&self) -> MutexGuard<'_, EffortState> {
        self.effort.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn init_effort(&self, supported: bool, baseline: Option<String>) {
        let mut st = self.effort_state();
        st.supported = supported;
        st.baseline = baseline.clone();
        st.current = baseline;
    }

    async fn emit_unlocked(&self, event: NormalizedEvent) {
        let _ = self.event_tx.send(event).await;
    }

    async fn emit(&self, event: NormalizedEvent) {
        let _guard = self.emit_mu.lock().await;
        self.emit_unlocked(event).await;
    }

    async fn emit_turn_started_if_needed(&self, turn: &mut ActiveTurn) {
        if let Some(turn_id) = mark_turn_started(turn) {
            self.emit_unlocked(NormalizedEvent::TurnStarted { turn_id })
                .await;
        }
    }

    async fn ensure_turn_started_locked(&self) {
        let maybe_tid = { self.turn().as_mut().and_then(mark_turn_started) };
        if let Some(turn_id) = maybe_tid {
            self.emit_unlocked(NormalizedEvent::TurnStarted { turn_id })
                .await;
        }
    }

    fn drain_pending_for_turn(&self, turn_id: &str) -> Vec<PendingPerm> {
        let mut pending = self.pending();
        let ids: Vec<String> = pending
            .iter()
            .filter(|(_, p)| turn_id.is_empty() || p.turn_id == turn_id)
            .map(|(k, _)| k.clone())
            .collect();
        ids.into_iter().filter_map(|k| pending.remove(&k)).collect()
    }

    async fn cancel_pending_unlocked(&self, drained: Vec<PendingPerm>) {
        for p in drained {
            let _ = self.reply_result(p.native_rpc_id, perm_outcome(None)).await;
            self.emit_unlocked(NormalizedEvent::interaction_resolved(
                p.interaction_id,
                p.turn_id,
                None,
            ))
            .await;
        }
    }

    async fn reply_result(&self, id: Value, result: Value) -> Result<(), DriverError> {
        self.write_frame(&json!({"jsonrpc": "2.0", "id": id, "result": result}))
            .await
    }

    pub(crate) async fn set_effort(
        &self,
        sid: &str,
        effort: &str,
    ) -> Result<String, EffortRpcError> {
        let p = json!({"sessionId": sid, "configId": "thought_level", "value": effort});
        let req = |id| async move {
            let frame = json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "session/set_config_option",
                "params": p,
            });
            self.write_frame(&frame).await
        };
        let raw = self
            .rpc
            .call_raw("session/set_config_option", RPC_TIMEOUT, req)
            .await
            .map_err(EffortRpcError::Fatal)?;
        match raw {
            Ok(res) => {
                Ok(extract_thought_level_current_value(&res).unwrap_or_else(|| effort.to_owned()))
            }
            Err(err_val) => {
                if matches!(
                    err_val.get("code").and_then(Value::as_i64),
                    Some(-32601 | -32602)
                ) {
                    Err(EffortRpcError::Ignorable)
                } else {
                    Err(EffortRpcError::Fatal(classify_rpc_error(
                        "session/set_config_option",
                        &err_val,
                    )))
                }
            }
        }
    }

    async fn reconcile_turn_effort(
        &self,
        sid: &str,
        requested: Option<&str>,
    ) -> Result<Option<bool>, DriverError> {
        let (supported, baseline, current) = {
            let st = self.effort_state();
            (st.supported, st.baseline.clone(), st.current.clone())
        };
        if let Some(req) = requested {
            if !supported {
                return Ok(Some(false));
            }
            if current.as_deref() == Some(req) {
                return Ok(Some(true));
            }
            match self.set_effort(sid, req).await {
                Ok(applied) => {
                    let matched = applied.eq_ignore_ascii_case(req);
                    self.effort_state().current = Some(applied);
                    Ok(Some(matched))
                }
                Err(EffortRpcError::Ignorable) => Ok(Some(false)),
                Err(EffortRpcError::Fatal(err)) => {
                    self.effort_state().current = None;
                    Err(err)
                }
            }
        } else {
            // Agy `thought_level` persists across turns once mutated; restore the
            // session baseline when a subsequent turn omits `effort`.
            if supported
                && current != baseline
                && let Some(base) = baseline.as_deref()
            {
                match self.set_effort(sid, base).await {
                    Ok(applied) => self.effort_state().current = Some(applied),
                    Err(EffortRpcError::Ignorable) => {}
                    Err(EffortRpcError::Fatal(err)) => {
                        self.effort_state().current = None;
                        return Err(err);
                    }
                }
            }
            Ok(None)
        }
    }

    async fn write_frame(&self, frame: &Value) -> Result<(), DriverError> {
        self.writer.write_json(frame).await
    }

    pub(crate) async fn send_rpc(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, DriverError> {
        let req = |id| async move {
            let frame = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
            self.write_frame(&frame).await
        };
        match self.rpc.call_raw(method, timeout, req).await? {
            Ok(val) => Ok(val),
            Err(err) => Err(classify_rpc_error(method, &err)),
        }
    }
}

/// Active Agy ACP session over a dedicated `--process-per-session` child.
///
/// Callers must drain `take_events()` concurrently while issuing turns or
/// answers so the bounded event channel does not apply backpressure to the
/// stdout reader. Each child runs in its own process group (`process_group(0)`)
/// supervised by `dolgorae-driver-runtime`; grandchildren calling `setsid(2)`
/// escape PGID teardown.
pub struct AgySession {
    pub(crate) provider_session_id: String,
    pub(crate) supports_close: bool,
    pub(crate) session_caps: SessionCapabilities,
    pub(crate) effective_settings: EffectiveSettings,
    pub(crate) events: Option<EventReceiver>,
    pub(crate) shared: Arc<SessionShared>,
    pub(crate) process: SupervisedProcess,
    pub(crate) close_rpc_done: OnceCell<()>,
    pub(crate) tasks: AsyncMutex<Vec<JoinHandle<()>>>,
}

#[async_trait]
impl DriverSession for AgySession {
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
        if self.shared.closed.load(Ordering::Acquire) || self.shared.rpc.is_closed() {
            return Err(DriverError::ProcessExited("session is closed".to_owned()));
        }
        if self.shared.submitting.swap(true, Ordering::SeqCst) {
            return Err(DriverError::InvalidConfig(
                "another turn is already active".to_owned(),
            ));
        }
        let _submit_guard = SubmitGuard(&self.shared.submitting);
        if self.shared.turn().is_some() {
            return Err(DriverError::InvalidConfig(
                "another turn is already active".to_owned(),
            ));
        }

        let effort_applied = self
            .shared
            .reconcile_turn_effort(&self.provider_session_id, input.effort.as_deref())
            .await?;

        let turn_id = Uuid::now_v7().to_string();
        let rpc_id = self.shared.rpc.next_id();
        let (outcome_tx, mut outcome_rx) = oneshot::channel();
        let (write_tx, write_rx) = oneshot::channel();
        {
            let mut active = self.shared.turn();
            if self.shared.closed.load(Ordering::Acquire) || self.shared.rpc.is_closed() {
                return Err(DriverError::ProcessExited("session is closed".to_owned()));
            }
            if active.is_some() {
                return Err(DriverError::InvalidConfig(
                    "another turn is already active".to_owned(),
                ));
            }
            *active = Some(ActiveTurn {
                turn_id: turn_id.clone(),
                prompt_rpc_key: rpc_id.to_string(),
                accumulated_text: String::new(),
                fallback_text: None,
                written: false,
                started_emitted: false,
                cancelling: false,
                submit_outcome: Some(outcome_tx),
                write_done: Some(write_rx),
            });
        }
        let mut pending_guard = PendingTurnGuard {
            shared: &self.shared,
            turn_id: turn_id.clone(),
            armed: true,
        };

        let req = json!({
            "jsonrpc": "2.0",
            "id": rpc_id,
            "method": "session/prompt",
            "params": {
                "sessionId": self.provider_session_id,
                "prompt": [{"type": "text", "text": build_turn_prompt_text(&input)}],
            }
        });
        if let Err(err) = self.shared.write_frame(&req).await {
            drop(pending_guard);
            let _ = write_tx.send(false);
            return Err(err);
        }
        {
            let mut active = self.shared.turn();
            if let Some(t) = active.as_mut().filter(|t| t.turn_id == turn_id) {
                t.written = true;
            }
        }
        pending_guard.armed = false;
        let _ = write_tx.send(true);

        // Wait briefly for synchronous rejection or first turn event so `TurnStarted`
        // is never emitted on rejected submissions and strictly precedes turn events.
        match tokio::time::timeout(SUBMIT_ACCEPT_WINDOW, &mut outcome_rx).await {
            Ok(Ok(Ok(()))) | Ok(Err(_)) => Ok(TurnAck {
                turn_id,
                effort_applied,
            }),
            Ok(Ok(Err(err))) => Err(err),
            Err(_) => {
                let _guard = self.shared.emit_mu.lock().await;
                let need_emit = { self.shared.turn().as_mut().and_then(mark_turn_started) };
                if let Some(tid) = need_emit {
                    self.shared
                        .emit_unlocked(NormalizedEvent::TurnStarted { turn_id: tid })
                        .await;
                    return Ok(TurnAck {
                        turn_id,
                        effort_applied,
                    });
                }
                drop(_guard);
                if let Ok(Err(err)) = outcome_rx.try_recv() {
                    return Err(err);
                }
                Ok(TurnAck {
                    turn_id,
                    effort_applied,
                })
            }
        }
    }

    async fn interrupt_turn(&self, turn_id: &str) -> Result<(), DriverError> {
        if self.shared.closed.load(Ordering::Acquire) || self.shared.rpc.is_closed() {
            return Err(DriverError::ProcessExited("session is closed".to_owned()));
        }
        let _emit = self.shared.emit_mu.lock().await;
        let drained = {
            let mut active = self.shared.turn();
            if let Some(t) = active.as_mut() {
                if !turn_id.is_empty() && t.turn_id != turn_id {
                    return Err(DriverError::InvalidConfig(format!(
                        "turn '{turn_id}' is not the active turn '{}'",
                        t.turn_id
                    )));
                }
                t.cancelling = true;
            }
            self.shared.drain_pending_for_turn(turn_id)
        };
        let notif = json!({
            "jsonrpc": "2.0",
            "method": "session/cancel",
            "params": {"sessionId": self.provider_session_id},
        });
        let write_res = self.shared.write_frame(&notif).await;
        self.shared.cancel_pending_unlocked(drained).await;
        write_res
    }

    async fn answer_interaction(&self, answer: InteractionAnswer) -> Result<(), DriverError> {
        let (native_rpc_id, turn_id, opt_id, decision_id) = {
            let mut pending = self.shared.pending();
            let p = pending.get(&answer.interaction_id).ok_or_else(|| {
                DriverError::InvalidConfig(format!(
                    "no pending interaction with id '{}'",
                    answer.interaction_id
                ))
            })?;
            let (opt_id, decision_id) =
                if let Some(opt) = p.option_by_decision.get(&answer.decision_id) {
                    (Some(opt.clone()), Some(answer.decision_id))
                } else if matches!(answer.decision_id.as_str(), "cancel" | "cancelled") {
                    (None, None)
                } else {
                    return Err(DriverError::InvalidConfig(format!(
                        "unknown decision_id '{}' for interaction '{}'",
                        answer.decision_id, answer.interaction_id
                    )));
                };
            let p = pending.remove(&answer.interaction_id).expect("checked");
            (p.native_rpc_id, p.turn_id, opt_id, decision_id)
        };

        self.shared
            .reply_result(native_rpc_id, perm_outcome(opt_id.as_deref()))
            .await?;
        self.shared
            .emit(NormalizedEvent::interaction_resolved(
                answer.interaction_id,
                turn_id,
                decision_id,
            ))
            .await;
        Ok(())
    }

    async fn close(&self) -> Result<ExitProof, DriverError> {
        self.close_rpc_done
            .get_or_init(|| async {
                self.shared.closed.store(true, Ordering::SeqCst);
                if self.supports_close {
                    let p = json!({"sessionId": self.provider_session_id});
                    let _ = tokio::time::timeout(
                        CLOSE_RPC_TIMEOUT,
                        self.shared.send_rpc("session/close", p, CLOSE_RPC_TIMEOUT),
                    )
                    .await;
                }
                self.shared.writer.try_close();
            })
            .await;
        let proof = self.process.shutdown(CLOSE_GRACE).await;
        let mut tasks = self.tasks.lock().await;
        if !tasks.is_empty() {
            join_or_abort_tasks(&mut tasks, TASK_JOIN_TIMEOUT).await;
        }
        Ok(proof)
    }
}

impl Drop for AgySession {
    fn drop(&mut self) {
        self.shared.closed.store(true, Ordering::SeqCst);
        self.shared.writer.try_close();
        if let Ok(mut tasks) = self.tasks.try_lock() {
            tasks.drain(..).for_each(|handle| handle.abort());
        }
    }
}

pub(crate) async fn run_stdout_reader(stdout: ChildStdout, shared: Arc<SessionShared>) {
    run_stdout_reader_with_limit(stdout, shared, DEFAULT_MAX_LINE_BYTES).await;
}

async fn run_stdout_reader_with_limit<R: AsyncRead + Unpin>(
    stdout: R,
    shared: Arc<SessionShared>,
    max_line_bytes: usize,
) {
    read_jsonrpc_stream(stdout, max_line_bytes, DRIVER_ID, |frame| {
        let shared = Arc::clone(&shared);
        async move { dispatch_frame(&shared, frame).await }
    })
    .await;

    shared.rpc.fail_all();
    shared.pending().clear();

    let reason = if shared.closed.load(Ordering::Acquire) {
        Some("session closed".to_owned())
    } else {
        match shared.stderr_tail.last_line() {
            Some(tail) => Some(format!("ACP process exited unexpectedly: {tail}")),
            None => Some("ACP process exited unexpectedly".to_owned()),
        }
    };

    let _guard = shared.emit_mu.lock().await;
    let orphaned = shared.turn().take();
    if let Some(mut turn) = orphaned {
        let was_written = if turn.written {
            true
        } else {
            match turn.write_done.take() {
                Some(rx) => rx.await.unwrap_or(false),
                None => false,
            }
        };
        if was_written {
            turn.written = true;
            shared.emit_turn_started_if_needed(&mut turn).await;
            let ev = NormalizedEvent::turn_completed(
                turn.turn_id,
                TurnTerminalStatus::Failed,
                reason.clone(),
            );
            shared.emit_unlocked(ev).await;
        }
    }
    shared
        .emit_unlocked(NormalizedEvent::SessionClosed { reason })
        .await;
}

async fn dispatch_frame(shared: &SessionShared, frame: JsonRpcFrame) {
    match frame {
        JsonRpcFrame::Response { id, result } => handle_rpc_response(shared, &id, result).await,
        JsonRpcFrame::Notification { method, params } => {
            handle_notification(shared, &method, &params).await;
        }
        JsonRpcFrame::ServerRequest {
            raw_id,
            method,
            params,
            ..
        } => {
            handle_server_request(shared, raw_id, &method, &params).await;
        }
        JsonRpcFrame::Unrecognized(val) => {
            shared
                .emit(NormalizedEvent::unknown(
                    "acp.unrecognized_frame",
                    Some(val),
                ))
                .await;
        }
    }
}

async fn handle_rpc_response(shared: &SessionShared, id: &str, result: Result<Value, Value>) {
    let is_prompt = shared
        .turn()
        .as_ref()
        .is_some_and(|t| t.prompt_rpc_key == id);
    if !is_prompt {
        shared.rpc.resolve(id, result);
        return;
    }

    let _guard = shared.emit_mu.lock().await;
    let completed = {
        let mut active = shared.turn();
        active
            .as_ref()
            .is_some_and(|t| t.prompt_rpc_key == id)
            .then(|| active.take())
            .flatten()
    };
    let Some(mut turn) = completed else {
        drop(_guard);
        shared.rpc.resolve(id, result);
        return;
    };
    let orphan_perms = shared.drain_pending_for_turn(&turn.turn_id);

    match result {
        Err(err_val) => {
            let classified = classify_rpc_error("session/prompt", &err_val);
            if !turn.started_emitted
                && let Some(tx) = turn.submit_outcome.take()
            {
                shared.cancel_pending_unlocked(orphan_perms).await;
                let _ = tx.send(Err(classified));
                return;
            }
            shared.cancel_pending_unlocked(orphan_perms).await;
            let message = classified.to_string();
            let err_ev = NormalizedEvent::error(
                Some(turn.turn_id.clone()),
                message.clone(),
                false,
                classified.kind(),
                classified.native_code().map(str::to_owned),
            );
            shared.emit_unlocked(err_ev).await;
            let done = NormalizedEvent::turn_completed(
                turn.turn_id,
                TurnTerminalStatus::Failed,
                Some(message),
            );
            shared.emit_unlocked(done).await;
        }
        Ok(res) => {
            turn.written = true;
            shared.emit_turn_started_if_needed(&mut turn).await;
            shared.cancel_pending_unlocked(orphan_perms).await;
            let final_text = if !turn.accumulated_text.is_empty() {
                Some(turn.accumulated_text)
            } else {
                turn.fallback_text
                    .filter(|t| !t.is_empty())
                    .or_else(|| extract_prompt_response_text(&res))
            };
            if let Some(text) = final_text {
                let msg =
                    NormalizedEvent::assistant_message(turn.turn_id.clone(), None, text, None);
                shared.emit_unlocked(msg).await;
            }
            if res.get("usage").is_some() {
                let m = extract_usage_metrics(&res);
                if m != UsageMetrics::default() {
                    let ev = NormalizedEvent::Usage {
                        turn_id: Some(turn.turn_id.clone()),
                        metrics: m,
                    };
                    shared.emit_unlocked(ev).await;
                }
            }
            let status = map_stop_reason(json_str(&res, &["stopReason"]));
            shared
                .emit_unlocked(NormalizedEvent::turn_completed(turn.turn_id, status, None))
                .await;
        }
    }
}

async fn handle_notification(shared: &SessionShared, method: &str, params: &Value) {
    let _guard = shared.emit_mu.lock().await;
    if matches!(method, "error" | "session/error")
        || (method == "session/update" && is_turn_scoped_update(params))
    {
        shared.ensure_turn_started_locked().await;
    }
    let event = if method == "session/update" {
        let mut active = shared.turn();
        match active.as_mut() {
            Some(t) => map_session_update(
                params,
                Some(&t.turn_id),
                Some(&mut t.accumulated_text),
                Some(&mut t.fallback_text),
            ),
            None => map_session_update(params, None, None, None),
        }
    } else if matches!(method, "error" | "session/error") {
        let active_tid = shared.turn().as_ref().map(|t| t.turn_id.clone());
        Some(map_error_event(params, active_tid.as_deref()))
    } else {
        Some(NormalizedEvent::unknown(
            format!("acp.notification.{method}"),
            Some(params.clone()),
        ))
    };
    if let Some(ev) = event {
        shared.emit_unlocked(ev).await;
    }
}

async fn handle_server_request(shared: &SessionShared, id: Value, method: &str, params: &Value) {
    let _guard = shared.emit_mu.lock().await;
    if method != "session/request_permission" {
        let reply = json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {"code": -32601, "message": format!("unsupported client method '{method}'")},
        });
        let _ = shared.write_frame(&reply).await;
        shared
            .emit_unlocked(NormalizedEvent::unknown(
                format!("acp.request.{method}"),
                Some(params.clone()),
            ))
            .await;
        return;
    }

    shared.ensure_turn_started_locked().await;
    let (turn_id, cancelling) = {
        let active = shared.turn();
        match active.as_ref() {
            Some(t) => (t.turn_id.clone(), t.cancelling),
            None => (String::new(), false),
        }
    };
    if cancelling {
        let _ = shared.reply_result(id, perm_outcome(None)).await;
        return;
    }

    let parsed = parse_permission_request(params);
    let interaction_id = Uuid::now_v7().to_string();
    let decision = if shared.access == AccessMode::ReadOnly && parsed.is_mode_change {
        AutoDecision::Deny {
            reason: "mode switching is denied under read_only access".to_owned(),
        }
    } else {
        evaluate_interaction(
            &parsed.kind,
            shared.access,
            shared.approval_policy,
            &shared.workspace,
            false,
        )
    };
    let request = InteractionRequest::new(
        interaction_id.clone(),
        turn_id.clone(),
        parsed.kind,
        parsed.original_kind,
        parsed.title,
        parsed.decisions,
    );

    if matches!(decision, AutoDecision::Ask) {
        let still_cancelling = {
            let active = shared.turn();
            if active.as_ref().is_some_and(|t| t.cancelling) {
                true
            } else {
                shared.pending().insert(
                    interaction_id,
                    PendingPerm {
                        interaction_id: request.interaction_id.clone(),
                        turn_id,
                        native_rpc_id: id.clone(),
                        option_by_decision: parsed.option_by_decision,
                    },
                );
                false
            }
        };
        if still_cancelling {
            let _ = shared.reply_result(id, perm_outcome(None)).await;
            return;
        }
        shared
            .emit_unlocked(NormalizedEvent::InteractionRequested { request })
            .await;
        return;
    }

    shared
        .emit_unlocked(NormalizedEvent::InteractionRequested { request })
        .await;
    // AutoApproveScoped must NEVER fall back to `allow_always`; cancel if no `allow_once`.
    let chosen = match decision {
        AutoDecision::Allow => parsed.allow_once_decision,
        AutoDecision::Deny { .. } => parsed.deny_decision,
        AutoDecision::Ask => unreachable!(),
    };
    let (opt_id, decision_id) = match chosen {
        Some((dec_id, native_opt)) => (Some(native_opt), Some(dec_id)),
        None => (None, None),
    };
    let _ = shared
        .reply_result(id, perm_outcome(opt_id.as_deref()))
        .await;
    shared
        .emit_unlocked(NormalizedEvent::interaction_resolved(
            interaction_id,
            turn_id,
            decision_id,
        ))
        .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use dolgorae_spi::event_channel;

    #[tokio::test]
    async fn stdout_reader_skips_oversize_line_and_processes_subsequent_frame() {
        let (event_tx, mut event_rx) = event_channel(16);
        let shared = Arc::new(SessionShared {
            writer: SharedNdjsonWriter::closed("test stdin closed"),
            rpc: RpcCorrelator::new(),
            pending: StdMutex::new(HashMap::new()),
            active_turn: StdMutex::new(None),
            effort: StdMutex::new(EffortState::default()),
            emit_mu: AsyncMutex::new(()),
            submitting: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            event_tx,
            workspace: PathBuf::from("/tmp"),
            access: AccessMode::ReadOnly,
            approval_policy: ApprovalPolicy::AutoDeny,
            stderr_tail: StderrTail::new(),
        });
        let oversize = format!("{{\"noise\":\"{}\"}}\n", "x".repeat(300));
        let valid = "{\"jsonrpc\":\"2.0\",\"method\":\"session/update\",\"params\":{\"update\":{\"sessionUpdate\":\"agent_message_chunk\",\"content\":{\"type\":\"text\",\"text\":\"recovered\"}}}}\n";
        run_stdout_reader_with_limit(format!("{oversize}{valid}").as_bytes(), shared, 256).await;

        let mut events = Vec::new();
        while let Some(ev) = event_rx.recv().await {
            events.push(ev);
        }
        assert!(events.iter().any(|e| matches!(
            e,
            NormalizedEvent::TextDelta { delta, .. } if delta == "recovered"
        )));
        assert!(matches!(
            events.last(),
            Some(NormalizedEvent::SessionClosed { .. })
        ));
    }

    #[tokio::test]
    async fn close_times_out_stalled_close_rpc_and_reaps_process() {
        use dolgorae_driver_runtime::spawn_process_group;
        use dolgorae_spi::PgidEmptyStatus;
        use tokio::process::Command;

        let mut cmd = Command::new("sh");
        cmd.args(["-c", "exec sleep 30"]);
        let (process, stdio) = spawn_process_group(&mut cmd).expect("spawn sleep");
        let (event_tx, event_rx) = event_channel(8);
        let shared = Arc::new(SessionShared {
            writer: SharedNdjsonWriter::new(stdio.stdin, "test stdin closed"),
            rpc: RpcCorrelator::new(),
            pending: StdMutex::new(HashMap::new()),
            active_turn: StdMutex::new(None),
            effort: StdMutex::new(EffortState::default()),
            emit_mu: AsyncMutex::new(()),
            submitting: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            event_tx,
            workspace: PathBuf::from("/tmp"),
            access: AccessMode::ReadOnly,
            approval_policy: ApprovalPolicy::AutoDeny,
            stderr_tail: StderrTail::new(),
        });
        let session = AgySession {
            provider_session_id: "sess-stalled-close".to_owned(),
            supports_close: true,
            session_caps: SessionCapabilities::default(),
            effective_settings: EffectiveSettings::default(),
            events: Some(event_rx),
            shared: Arc::clone(&shared),
            process,
            close_rpc_done: OnceCell::new(),
            tasks: AsyncMutex::new(Vec::new()),
        };

        let stalled_shared = Arc::clone(&shared);
        let payload = json!({"blob": "x".repeat(1024 * 1024)});
        let write_task = tokio::spawn(async move {
            let _ = stalled_shared.writer.write_json(&payload).await;
        });
        tokio::time::sleep(Duration::from_millis(50)).await;

        let proof = tokio::time::timeout(Duration::from_secs(3), session.close())
            .await
            .expect("close() must not block indefinitely on stalled writer")
            .expect("close() returns ExitProof");
        assert!(proof.pgid.is_some());
        assert_eq!(proof.pgid_empty, PgidEmptyStatus::Empty);

        let _ = tokio::time::timeout(Duration::from_secs(2), write_task).await;
    }

    #[tokio::test]
    async fn send_turn_on_closed_stdin_emits_no_turn_started() {
        use dolgorae_driver_runtime::spawn_process_group;
        use tokio::process::Command;

        let mut cmd = Command::new("sh");
        cmd.args(["-c", "exit 0"]);
        let (process, _stdio) = spawn_process_group(&mut cmd).expect("spawn exit");
        let (event_tx, mut event_rx) = event_channel(16);
        let shared = Arc::new(SessionShared {
            writer: SharedNdjsonWriter::closed("simulated closed stdin"),
            rpc: RpcCorrelator::new(),
            pending: StdMutex::new(HashMap::new()),
            active_turn: StdMutex::new(None),
            effort: StdMutex::new(EffortState::default()),
            emit_mu: AsyncMutex::new(()),
            submitting: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            event_tx,
            workspace: PathBuf::from("/tmp"),
            access: AccessMode::ReadOnly,
            approval_policy: ApprovalPolicy::AutoDeny,
            stderr_tail: StderrTail::new(),
        });
        let session = AgySession {
            provider_session_id: "sess-closed-stdin".to_owned(),
            supports_close: false,
            session_caps: SessionCapabilities::default(),
            effective_settings: EffectiveSettings::default(),
            events: None,
            shared: Arc::clone(&shared),
            process,
            close_rpc_done: OnceCell::new(),
            tasks: AsyncMutex::new(Vec::new()),
        };

        let err = session
            .send_turn(TurnInput {
                text: "hello".to_owned(),
                effort: None,
                attachments: Vec::new(),
                output_schema_override: None,
            })
            .await
            .expect_err("write to closed stdin must fail");
        assert!(matches!(err, DriverError::ProcessExited(_)));
        assert!(
            event_rx.try_recv().is_err(),
            "failed submission write must emit zero TurnStarted/TurnCompleted events"
        );
        assert!(
            shared.turn().is_none(),
            "failed submission write must release active_turn reservation"
        );
        let _ = session.close().await;
    }

    #[tokio::test]
    async fn session_scoped_update_and_unwritten_turn_never_emit_turn_started() {
        let (event_tx, mut event_rx) = event_channel(16);
        let shared = Arc::new(SessionShared {
            writer: SharedNdjsonWriter::closed("simulated closed stdin"),
            rpc: RpcCorrelator::new(),
            pending: StdMutex::new(HashMap::new()),
            active_turn: StdMutex::new(None),
            effort: StdMutex::new(EffortState::default()),
            emit_mu: AsyncMutex::new(()),
            submitting: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            event_tx,
            workspace: PathBuf::from("/tmp"),
            access: AccessMode::ReadOnly,
            approval_policy: ApprovalPolicy::AutoDeny,
            stderr_tail: StderrTail::new(),
        });
        let (outcome_tx, _outcome_rx) = oneshot::channel();
        let (_write_tx, write_rx) = oneshot::channel();
        *shared.turn() = Some(ActiveTurn {
            turn_id: "turn-unwritten".to_owned(),
            prompt_rpc_key: "1".to_owned(),
            accumulated_text: String::new(),
            fallback_text: None,
            written: false,
            started_emitted: false,
            cancelling: false,
            submit_outcome: Some(outcome_tx),
            write_done: Some(write_rx),
        });
        // Even a turn-scoped chunk or session-scoped update while `written == false` must NOT emit TurnStarted.
        handle_notification(
            &shared,
            "session/update",
            &json!({"update": {"sessionUpdate": "available_commands_update", "availableCommands": []}}),
        )
        .await;
        handle_notification(
            &shared,
            "session/update",
            &json!({"update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "early"}}}),
        )
        .await;
        let mut events = Vec::new();
        while let Ok(ev) = event_rx.try_recv() {
            events.push(ev);
        }
        assert!(
            !events
                .iter()
                .any(|e| matches!(e, NormalizedEvent::TurnStarted { .. })),
            "unwritten turn must never emit TurnStarted: {events:?}"
        );
    }

    #[tokio::test]
    async fn prompt_completion_cancels_remaining_pending_permissions_before_turn_completed() {
        let (event_tx, mut event_rx) = event_channel(16);
        let shared = Arc::new(SessionShared {
            writer: SharedNdjsonWriter::closed("test stdin closed"),
            rpc: RpcCorrelator::new(),
            pending: StdMutex::new(HashMap::new()),
            active_turn: StdMutex::new(None),
            effort: StdMutex::new(EffortState::default()),
            emit_mu: AsyncMutex::new(()),
            submitting: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            event_tx,
            workspace: PathBuf::from("/tmp"),
            access: AccessMode::ReadOnly,
            approval_policy: ApprovalPolicy::Interactive,
            stderr_tail: StderrTail::new(),
        });
        *shared.turn() = Some(ActiveTurn {
            turn_id: "turn-race".to_owned(),
            prompt_rpc_key: "99".to_owned(),
            accumulated_text: String::new(),
            fallback_text: None,
            written: true,
            started_emitted: true,
            cancelling: true,
            submit_outcome: None,
            write_done: None,
        });
        shared.pending().insert(
            "perm-1".to_owned(),
            PendingPerm {
                interaction_id: "perm-1".to_owned(),
                turn_id: "turn-race".to_owned(),
                native_rpc_id: json!(77),
                option_by_decision: HashMap::new(),
            },
        );

        handle_rpc_response(&shared, "99", Ok(json!({"stopReason": "cancelled"}))).await;

        assert!(shared.pending().is_empty());
        let mut events = Vec::new();
        while let Ok(ev) = event_rx.try_recv() {
            events.push(ev);
        }
        let res_pos = events
            .iter()
            .position(|e| {
                matches!(
                    e,
                    NormalizedEvent::InteractionResolved {
                        interaction_id,
                        decision_id: None,
                        ..
                    } if interaction_id == "perm-1"
                )
            })
            .expect("orphan pending permission must emit InteractionResolved(None)");
        let done_pos = events
            .iter()
            .position(|e| {
                matches!(
                    e,
                    NormalizedEvent::TurnCompleted {
                        status: TurnTerminalStatus::Interrupted,
                        ..
                    }
                )
            })
            .expect("TurnCompleted(Interrupted)");
        assert!(
            res_pos < done_pos,
            "InteractionResolved(None) must precede TurnCompleted"
        );
    }
}
