//! Live Grok ACP stdio session lifecycle, concurrent NDJSON routing, and supervised PGID teardown.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use dolgorae_driver_runtime::*;
use dolgorae_spi::*;
use serde_json::{Value, json};
use tokio::process::{ChildStdin, ChildStdout};
use tokio::sync::{Mutex as AsyncMutex, OnceCell, oneshot};
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::DRIVER_ID;
use crate::launch::CLOSE_GRACE;
use crate::protocol::*;
use crate::translate::*;

pub(crate) const RPC_TIMEOUT: Duration = Duration::from_secs(30);
const CLOSE_RPC_TIMEOUT: Duration = Duration::from_secs(3);
const TASK_JOIN_TIMEOUT: Duration = Duration::from_millis(200);
const SUBMIT_ACCEPT_WINDOW: Duration = Duration::from_millis(80);

#[derive(Debug, Default)]
pub(crate) struct EffortState {
    pub(crate) supported: bool,
    pub(crate) baseline: Option<String>,
    pub(crate) current: Option<String>,
}

#[derive(Default)]
pub(crate) struct ActiveTurn {
    pub(crate) turn_id: String,
    pub(crate) prompt_rpc_key: String,
    pub(crate) accumulated_text: String,
    pub(crate) fallback_text: Option<String>,
    pub(crate) written: bool,
    pub(crate) started_emitted: bool,
    pub(crate) cancelling: bool,
    pub(crate) saw_denial: bool,
    pub(crate) tool_meta: HashMap<String, (String, String)>,
    pub(crate) submit_outcome: Option<oneshot::Sender<Result<(), DriverError>>>,
    pub(crate) write_done: Option<oneshot::Receiver<bool>>,
}

struct SubmitGuard<'a>(&'a AtomicBool);
impl Drop for SubmitGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

struct PendingTurnGuard<'a>(&'a SessionShared, String, bool);
impl Drop for PendingTurnGuard<'_> {
    fn drop(&mut self) {
        if self.2 {
            let mut active = self.0.turn();
            if active.as_ref().is_some_and(|t| t.turn_id == self.1) {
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

pub(crate) struct SessionShared {
    pub(crate) writer: SharedNdjsonWriter<ChildStdin>,
    pub(crate) rpc: RpcCorrelator,
    pub(crate) pending: StdMutex<PendingInteractionTable<PendingPermState>>,
    pub(crate) active_turn: StdMutex<Option<ActiveTurn>>,
    pub(crate) effort: StdMutex<EffortState>,
    pub(crate) first_turn_preamble: StdMutex<Option<String>>,
    pub(crate) emit_mu: AsyncMutex<()>,
    pub(crate) submitting: AtomicBool,
    pub(crate) closed: AtomicBool,
    pub(crate) event_tx: EventSender,
    pub(crate) workspace: PathBuf,
    pub(crate) access: AccessMode,
    pub(crate) approval_policy: ApprovalPolicy,
    pub(crate) native_tools: Option<NativeToolGroup>,
    pub(crate) allowed_mcp_servers: Vec<String>,
    pub(crate) read_roots: Vec<PathBuf>,
    pub(crate) stderr_tail: StderrTail,
}

fn lock<T>(m: &StdMutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl SessionShared {
    fn pending(&self) -> MutexGuard<'_, PendingInteractionTable<PendingPermState>> {
        lock(&self.pending)
    }
    fn turn(&self) -> MutexGuard<'_, Option<ActiveTurn>> {
        lock(&self.active_turn)
    }
    pub(crate) fn init_effort(&self, supported: bool, baseline: Option<String>) {
        *lock(&self.effort) = EffortState {
            supported,
            baseline: baseline.clone(),
            current: baseline,
        };
    }
    async fn emit_unlocked(&self, ev: NormalizedEvent) {
        let _ = self.event_tx.send(ev).await;
    }
    async fn emit_turn_started_if_needed(&self, turn: &mut ActiveTurn) {
        if let Some(turn_id) = mark_turn_started(turn) {
            self.emit_unlocked(NormalizedEvent::TurnStarted { turn_id })
                .await;
        }
    }
    async fn ensure_turn_started_locked(&self) -> bool {
        let rx = self
            .turn()
            .as_mut()
            .filter(|t| !t.written)
            .and_then(|t| t.write_done.take());
        if let Some(rx) = rx
            && rx.await.unwrap_or(false)
            && let Some(t) = self.turn().as_mut()
        {
            t.written = true;
        }
        let tid = self.turn().as_mut().and_then(mark_turn_started);
        if let Some(turn_id) = tid {
            self.emit_unlocked(NormalizedEvent::TurnStarted { turn_id })
                .await;
            return true;
        }
        false
    }
    async fn cancel_pending_unlocked(
        &self,
        drained: Vec<(String, PendingInteractionEntry<PendingPermState>)>,
    ) {
        for (iid, p) in drained {
            let _ = self
                .reply_result(p.state.native_rpc_id, perm_outcome(None))
                .await;
            self.emit_unlocked(NormalizedEvent::interaction_resolved(iid, p.turn_id, None))
                .await;
        }
    }
    async fn reply_result(&self, id: Value, result: Value) -> Result<(), DriverError> {
        self.writer
            .write_json(&json!({"jsonrpc": "2.0", "id": id, "result": result}))
            .await
    }
    pub(crate) async fn set_effort(
        &self,
        sid: &str,
        effort: &str,
        strict: bool,
    ) -> Result<Option<String>, DriverError> {
        let p = json!({"sessionId": sid, "configId": "reasoning_effort", "value": effort});
        let req = |id| self.write_rpc_req(id, "session/set_config_option", p.clone());
        match self
            .rpc
            .call_raw("session/set_config_option", RPC_TIMEOUT, req)
            .await?
        {
            Ok(res) => {
                let applied = extract_effort_current_value(&res);
                lock(&self.effort).current = applied.clone();
                Ok(applied)
            }
            Err(e) if matches!(e.get("code").and_then(Value::as_i64), Some(-32601 | -32602)) => {
                if strict {
                    Err(DriverError::InvalidConfig(format!(
                        "rejected effort '{effort}'"
                    )))
                } else {
                    Ok(None)
                }
            }
            Err(e) => {
                lock(&self.effort).current = None;
                Err(classify_rpc_error("session/set_config_option", &e))
            }
        }
    }
    async fn write_rpc_req(&self, id: u64, method: &str, params: Value) -> Result<(), DriverError> {
        self.writer
            .write_json(&json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))
            .await
    }
    async fn reconcile_turn_effort(
        &self,
        sid: &str,
        req: Option<&str>,
    ) -> Result<Option<bool>, DriverError> {
        let (sup, base, cur) = {
            let st = lock(&self.effort);
            (st.supported, st.baseline.clone(), st.current.clone())
        };
        let Some(req) = req else {
            if sup
                && cur != base
                && let Some(b) = base.as_deref()
            {
                let _ = self.set_effort(sid, b, false).await?;
            }
            return Ok(None);
        };
        if !sup {
            return Ok(Some(false));
        }
        if cur.as_deref() == Some(req) {
            return Ok(Some(true));
        }
        Ok(Some(
            self.set_effort(sid, req, false)
                .await?
                .is_some_and(|a| a.eq_ignore_ascii_case(req)),
        ))
    }
    pub(crate) async fn rpc(&self, m: &str, p: Value) -> Result<Value, DriverError> {
        self.send_rpc(m, p, RPC_TIMEOUT).await
    }
    pub(crate) async fn send_rpc(
        &self,
        m: &str,
        p: Value,
        t: Duration,
    ) -> Result<Value, DriverError> {
        let req = |id| self.write_rpc_req(id, m, p.clone());
        self.rpc
            .call_raw(m, t, req)
            .await?
            .map_err(|e| classify_rpc_error(m, &e))
    }
    async fn dispatch_frame(&self, frame: JsonRpcFrame) {
        use JsonRpcFrame as F;
        match frame {
            F::Response { id, result } => self.handle_rpc_response(&id, result).await,
            F::Notification { method, params } => self.handle_notification(&method, &params).await,
            F::ServerRequest {
                raw_id,
                key,
                method,
                params,
            } => {
                self.handle_server_request(raw_id, key, &method, &params)
                    .await
            }
            F::Unrecognized(v) => {
                let _g = self.emit_mu.lock().await;
                self.emit_unlocked(NormalizedEvent::unknown("acp.unrecognized_frame", Some(v)))
                    .await;
            }
        }
    }
    async fn handle_rpc_response(&self, id: &str, result: Result<Value, Value>) {
        if !self.turn().as_ref().is_some_and(|t| t.prompt_rpc_key == id) {
            self.rpc.resolve(id, result);
            return;
        }
        let _g = self.emit_mu.lock().await;
        let completed = {
            let mut active = self.turn();
            active
                .as_ref()
                .is_some_and(|t| t.prompt_rpc_key == id)
                .then(|| active.take())
                .flatten()
        };
        let Some(mut turn) = completed else {
            drop(_g);
            self.rpc.resolve(id, result);
            return;
        };
        let orphans = self.pending().drain_for_turn(&turn.turn_id);
        match result {
            Err(err_val) => {
                let err = classify_rpc_error("session/prompt", &err_val);
                self.cancel_pending_unlocked(orphans).await;
                if !turn.started_emitted
                    && let Some(tx) = turn.submit_outcome.take()
                {
                    let _ = tx.send(Err(err));
                    return;
                }
                let msg = err.to_string();
                let ev = NormalizedEvent::error(
                    Some(turn.turn_id.clone()),
                    msg.clone(),
                    false,
                    err.kind(),
                    err.native_code().map(str::to_owned),
                );
                self.emit_unlocked(ev).await;
                let done = NormalizedEvent::turn_completed(
                    turn.turn_id,
                    TurnTerminalStatus::Failed,
                    Some(msg),
                );
                self.emit_unlocked(done).await;
            }
            Ok(res) => {
                turn.written = true;
                self.emit_turn_started_if_needed(&mut turn).await;
                self.cancel_pending_unlocked(orphans).await;
                let text = (!turn.accumulated_text.is_empty())
                    .then_some(turn.accumulated_text)
                    .or_else(|| turn.fallback_text.filter(|t| !t.is_empty()))
                    .or_else(|| extract_prompt_response_text(&res));
                if let Some(t) = text {
                    let ev =
                        NormalizedEvent::assistant_message(turn.turn_id.clone(), None, t, None);
                    self.emit_unlocked(ev).await;
                }
                let metrics = extract_usage_metrics(&res);
                if metrics != UsageMetrics::default() {
                    let ev = NormalizedEvent::Usage {
                        turn_id: Some(turn.turn_id.clone()),
                        metrics,
                    };
                    self.emit_unlocked(ev).await;
                }
                let has_cat = res
                    .pointer("/_meta/cancellationCategory")
                    .and_then(Value::as_str)
                    .is_some();
                let st = map_stop_reason(
                    json_str(&res, &["stopReason"]),
                    turn.cancelling,
                    turn.saw_denial,
                    has_cat,
                );
                self.emit_unlocked(NormalizedEvent::turn_completed(turn.turn_id, st, None))
                    .await;
            }
        }
    }
    async fn handle_notification(&self, method: &str, params: &Value) {
        if method.starts_with("_x.ai/") {
            return;
        }
        let _g = self.emit_mu.lock().await;
        let scoped = !matches!(
            json_str(params.get("update").unwrap_or(params), &["sessionUpdate"]),
            Some(
                "available_commands_update"
                    | "session_info_update"
                    | "config_option_update"
                    | "current_mode_update"
            )
        );
        if matches!(method, "error" | "session/error") || (method == "session/update" && scoped) {
            self.ensure_turn_started_locked().await;
        }
        let ev = match method {
            "session/update" => {
                let mut active = self.turn();
                let (tid, tb, fb, tm) = active.as_mut().map_or((None, None, None, None), |t| {
                    (
                        Some(t.turn_id.as_str()),
                        Some(&mut t.accumulated_text),
                        Some(&mut t.fallback_text),
                        Some(&mut t.tool_meta),
                    )
                });
                map_session_update(params, tid, &self.allowed_mcp_servers, tb, fb, tm)
            }
            "error" | "session/error" => {
                let tid = self.turn().as_ref().map(|t| t.turn_id.clone());
                Some(map_error_event(params, tid.as_deref()))
            }
            _ => Some(NormalizedEvent::unknown(
                format!("acp.notification.{method}"),
                Some(params.clone()),
            )),
        };
        if let Some(ev) = ev {
            self.emit_unlocked(ev).await;
        }
    }
    fn check_open(&self) -> Result<(), DriverError> {
        if self.closed.load(Ordering::Acquire) || self.rpc.is_closed() {
            return Err(DriverError::ProcessExited("session is closed".into()));
        }
        Ok(())
    }
    async fn handle_server_request(&self, id: Value, key: String, method: &str, params: &Value) {
        let _g = self.emit_mu.lock().await;
        if method != "session/request_permission" {
            let err = json!({"jsonrpc": "2.0", "id": id, "error": {"code": -32601, "message": format!("unsupported client method '{method}'")}});
            let _ = self.writer.write_json(&err).await;
            self.emit_unlocked(NormalizedEvent::unknown(
                format!("acp.request.{method}"),
                Some(params.clone()),
            ))
            .await;
            return;
        }
        self.ensure_turn_started_locked().await;
        let (tid, cancelling) = self.turn().as_ref().map_or_else(
            || (String::new(), false),
            |t| (t.turn_id.clone(), t.cancelling),
        );
        if cancelling {
            let _ = self.reply_result(id, perm_outcome(None)).await;
            return;
        }
        let p = parse_permission_request(params, &self.allowed_mcp_servers);
        if !p.is_url_elicit
            && is_mcp_allow_rule_match(&p.kind, &self.allowed_mcp_servers)
            && let Some((_, opt)) = p.allow_once_decision.as_ref()
        {
            let _ = self.reply_result(id, perm_outcome(Some(opt))).await;
            return;
        }
        let decision = self.decide_permission(&p);
        let iid = Uuid::now_v7().to_string();
        let is_ask = matches!(decision, AutoDecision::Ask);
        if is_ask {
            let mut allowed: Vec<String> =
                p.decisions.iter().map(|d| d.decision_id.clone()).collect();
            allowed.extend(["cancel".into(), "cancelled".into()]);
            self.pending().insert(
                iid.clone(),
                PendingInteractionEntry {
                    wire_key: key,
                    turn_id: tid.clone(),
                    allowed_decisions: allowed,
                    state: PendingPermState {
                        native_rpc_id: id.clone(),
                        option_by_decision: p.option_by_decision,
                    },
                },
            );
        }
        let mut req = InteractionRequest::new(
            iid.clone(),
            tid.clone(),
            p.kind,
            p.original_kind,
            p.title,
            p.decisions,
        );
        (req.protected, req.response_schema) = (p.protected, p.response_schema);
        self.emit_unlocked(NormalizedEvent::InteractionRequested { request: req })
            .await;
        if is_ask {
            return;
        }
        let chosen = if matches!(decision, AutoDecision::Allow) {
            p.allow_once_decision
        } else {
            if let Some(t) = self.turn().as_mut() {
                t.saw_denial = true;
            }
            p.deny_decision
        };
        let (opt_id, dec_id) = chosen.map_or((None, None), |(d, n)| (Some(n), Some(d)));
        let _ = self.reply_result(id, perm_outcome(opt_id.as_deref())).await;
        self.emit_unlocked(NormalizedEvent::interaction_resolved(iid, tid, dec_id))
            .await;
    }
    fn decide_permission(&self, p: &ParsedPermission) -> AutoDecision {
        let blocked = (matches!(&p.kind, InteractionKind::FileChangeApproval { changes, .. } if changes_touch_any_root(&self.workspace, changes, &self.read_roots)))
            .then_some("writes to read_roots are denied")
            .or_else(|| (self.access == AccessMode::ReadOnly && p.is_mode_change).then_some("mode switching denied under read_only"))
            .or_else(|| (self.native_tools == Some(NativeToolGroup::None) && !matches!(p.kind, InteractionKind::McpElicitation { .. })).then_some("tool_surface=none denies native tools"))
            .or_else(|| (self.native_tools == Some(NativeToolGroup::WorkspaceFiles) && matches!(p.kind, InteractionKind::CommandApproval { .. })).then_some("tool_surface=workspace_files denies shell"));
        if let Some(reason) = blocked {
            return AutoDecision::Deny {
                reason: reason.into(),
            };
        }
        if p.is_read_request
            && self.approval_policy == ApprovalPolicy::AutoApproveScoped
            && !self.read_roots.is_empty()
            && !p.target_paths.is_empty()
            && p.target_paths
                .iter()
                .all(|t| path_within_any_root(&self.workspace, Path::new(t), &self.read_roots))
        {
            return AutoDecision::Allow;
        }
        let kind = canonicalize_interaction_paths(&self.workspace, &p.kind);
        evaluate_interaction(
            &kind,
            self.access,
            self.approval_policy,
            &self.workspace,
            false,
        )
    }
}

/// Active Grok Build CLI v2.0 ACP session over `grok agent --no-leader stdio`.
pub struct GrokSession {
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
impl DriverSession for GrokSession {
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
        let busy = || DriverError::InvalidConfig("another turn is already active".into());
        if self.shared.submitting.swap(true, Ordering::SeqCst) {
            return Err(busy());
        }
        let _submit = SubmitGuard(&self.shared.submitting);
        if self.shared.turn().is_some() {
            return Err(busy());
        }
        let sid = &self.provider_session_id;
        let effort_applied = self
            .shared
            .reconcile_turn_effort(sid, input.effort.as_deref())
            .await?;

        let turn_id = Uuid::now_v7().to_string();
        let rpc_id = self.shared.rpc.next_id();
        let (outcome_tx, mut outcome_rx) = oneshot::channel();
        let (write_tx, write_rx) = oneshot::channel();
        {
            let mut active = self.shared.turn();
            self.shared.check_open()?;
            if active.is_some() {
                return Err(busy());
            }
            *active = Some(ActiveTurn {
                turn_id: turn_id.clone(),
                prompt_rpc_key: rpc_id.to_string(),
                submit_outcome: Some(outcome_tx),
                write_done: Some(write_rx),
                ..Default::default()
            });
        }
        let mut guard = PendingTurnGuard(&self.shared, turn_id.clone(), true);
        let preamble = lock(&self.shared.first_turn_preamble).take();
        let body = build_turn_prompt_text(&input);
        let text = preamble
            .as_ref()
            .map_or(body.clone(), |pre| format!("{pre}\n\n{body}"));
        let p = json!({"sessionId": sid, "prompt": [{"type": "text", "text": text}]});
        if let Err(err) = self.shared.write_rpc_req(rpc_id, "session/prompt", p).await {
            if let Some(pre) = preamble {
                *lock(&self.shared.first_turn_preamble) = Some(pre);
            }
            drop(guard);
            let _ = write_tx.send(false);
            return Err(err);
        }
        if let Some(t) = self.shared.turn().as_mut().filter(|t| t.turn_id == turn_id) {
            t.written = true;
        }
        guard.2 = false;
        let _ = write_tx.send(true);
        let ack = TurnAck {
            turn_id,
            effort_applied,
        };
        match tokio::time::timeout(SUBMIT_ACCEPT_WINDOW, &mut outcome_rx).await {
            Ok(Ok(Ok(()))) | Ok(Err(_)) => Ok(ack),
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
            self.shared.pending().drain_for_turn(turn_id)
        };
        let notif = json!({"jsonrpc": "2.0", "method": "session/cancel", "params": {"sessionId": self.provider_session_id}});
        let res = self.shared.writer.write_json(&notif).await;
        self.shared.cancel_pending_unlocked(drained).await;
        res
    }

    async fn answer_interaction(&self, answer: InteractionAnswer) -> Result<(), DriverError> {
        let _g = self.shared.emit_mu.lock().await;
        let (rpc_id, tid, opt_id, dec_id) = {
            let e = self
                .shared
                .pending()
                .take_valid(&answer.interaction_id, &answer.decision_id)?;
            let (opt, dec) = match e.state.option_by_decision.get(&answer.decision_id) {
                Some(o) => (Some(o.clone()), Some(answer.decision_id)),
                None => (None, None),
            };
            (e.state.native_rpc_id, e.turn_id, opt, dec)
        };
        if dec_id
            .as_deref()
            .is_none_or(|d| d.starts_with("deny") || d.starts_with("cancel"))
            && let Some(t) = self.shared.turn().as_mut()
        {
            t.saw_denial = true;
        }
        let res = self
            .shared
            .reply_result(rpc_id, perm_outcome(opt_id.as_deref()))
            .await;
        let resolved = res.is_ok().then_some(dec_id).flatten();
        let ev = NormalizedEvent::interaction_resolved(answer.interaction_id, tid, resolved);
        self.shared.emit_unlocked(ev).await;
        res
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

impl Drop for GrokSession {
    fn drop(&mut self) {
        self.shared.closed.store(true, Ordering::SeqCst);
        self.shared.writer.try_close();
        if let Ok(mut tasks) = self.tasks.try_lock() {
            tasks.drain(..).for_each(|h| h.abort());
        }
    }
}

pub(crate) async fn run_stdout_reader(stdout: ChildStdout, shared: Arc<SessionShared>) {
    read_jsonrpc_stream(stdout, DEFAULT_MAX_LINE_BYTES, DRIVER_ID, |frame| {
        let s = Arc::clone(&shared);
        async move { s.dispatch_frame(frame).await }
    })
    .await;

    shared.rpc.fail_all();
    shared.pending().clear();
    let reason = Some(if shared.closed.load(Ordering::Acquire) {
        "session closed".into()
    } else if let Some(tail) = shared.stderr_tail.last_line() {
        format!("ACP process exited unexpectedly: {tail}")
    } else {
        "ACP process exited unexpectedly".into()
    });
    let _g = shared.emit_mu.lock().await;
    let orphaned = shared.turn().take();
    if let Some(mut turn) = orphaned {
        let written = turn.written
            || match turn.write_done.take() {
                Some(rx) => rx.await.unwrap_or(false),
                None => false,
            };
        if written {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn active_turn_defaults_to_clean_state() {
        let t = ActiveTurn::default();
        assert!(!t.written && !t.cancelling && !t.saw_denial);
    }
}
