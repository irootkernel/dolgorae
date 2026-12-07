//! Live ACP stdio session lifecycle, concurrent NDJSON routing, and supervised PGID teardown.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use dolgorae_driver_runtime::*;
use dolgorae_spi::*;
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::process::{ChildStdin, ChildStdout};
use tokio::sync::{Mutex as AsyncMutex, OnceCell, oneshot};
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::DRIVER_ID;
use crate::launch::CLOSE_GRACE;
use crate::protocol::*;
use crate::translate::*;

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

fn is_turn_scoped_update(params: &Value) -> bool {
    let u = params.get("update").unwrap_or(params);
    let kind = json_str(u, &["sessionUpdate"]);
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

pub(crate) struct SessionShared<W = ChildStdin> {
    pub(crate) writer: SharedNdjsonWriter<W>,
    pub(crate) rpc: RpcCorrelator,
    pub(crate) pending: StdMutex<PendingInteractionTable<PendingPermState>>,
    pub(crate) active_turn: StdMutex<Option<ActiveTurn>>,
    pub(crate) effort: StdMutex<EffortState>,
    pub(crate) emit_mu: AsyncMutex<()>,
    pub(crate) submitting: AtomicBool,
    pub(crate) closed: AtomicBool,
    pub(crate) event_tx: EventSender,
    pub(crate) workspace: PathBuf,
    pub(crate) access: AccessMode,
    pub(crate) read_only: bool,
    pub(crate) approval_policy: ApprovalPolicy,
    pub(crate) native_tools: Option<NativeToolGroup>,
    pub(crate) allowed_mcp_servers: Vec<String>,
    pub(crate) read_roots: Vec<PathBuf>,
    pub(crate) stderr_tail: StderrTail,
}

impl<W: AsyncWrite + Unpin + Send> SessionShared<W> {
    fn pending(&self) -> MutexGuard<'_, PendingInteractionTable<PendingPermState>> {
        self.pending.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn turn(&self) -> MutexGuard<'_, Option<ActiveTurn>> {
        self.active_turn.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn effort_state(&self) -> MutexGuard<'_, EffortState> {
        self.effort.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn busy() -> DriverError {
        DriverError::InvalidConfig("another turn is already active".into())
    }
    pub(crate) fn init_effort(&self, supported: bool, baseline: Option<String>) {
        let mut st = self.effort_state();
        st.supported = supported;
        st.baseline = baseline.clone();
        st.current = baseline;
    }
    async fn emit_unlocked(&self, ev: NormalizedEvent) {
        let _ = self.event_tx.send(ev).await;
    }
    async fn emit(&self, ev: NormalizedEvent) {
        let _g = self.emit_mu.lock().await;
        self.emit_unlocked(ev).await;
    }
    async fn emit_turn_started_if_needed(&self, turn: &mut ActiveTurn) {
        if let Some(turn_id) = mark_turn_started(turn) {
            self.emit_unlocked(NormalizedEvent::TurnStarted { turn_id })
                .await;
        }
    }
    async fn ensure_turn_started_locked(&self) -> bool {
        let rx = {
            self.turn()
                .as_mut()
                .filter(|t| !t.written)
                .and_then(|t| t.write_done.take())
        };
        if let Some(rx) = rx
            && rx.await.unwrap_or(false)
            && let Some(t) = self.turn().as_mut()
        {
            t.written = true;
        }
        let tid = { self.turn().as_mut().and_then(mark_turn_started) };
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
    ) -> Result<String, EffortRpcError> {
        let p = json!({"sessionId": sid, "configId": "thought_level", "value": effort});
        let req = |id| self.write_rpc_req(id, "session/set_config_option", p.clone());
        match self
            .rpc
            .call_raw("session/set_config_option", RPC_TIMEOUT, req)
            .await
            .map_err(EffortRpcError::Fatal)?
        {
            Ok(res) => {
                Ok(extract_thought_level_current_value(&res).unwrap_or_else(|| effort.to_owned()))
            }
            Err(e) if matches!(e.get("code").and_then(Value::as_i64), Some(-32601 | -32602)) => {
                Err(EffortRpcError::Ignorable)
            }
            Err(e) => Err(EffortRpcError::Fatal(classify_rpc_error(
                "session/set_config_option",
                &e,
            ))),
        }
    }
    async fn write_rpc_req(&self, id: u64, method: &str, params: Value) -> Result<(), DriverError> {
        let f = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        self.writer.write_json(&f).await
    }
    async fn apply_effort(&self, sid: &str, val: &str) -> Result<Option<String>, DriverError> {
        match self.set_effort(sid, val).await {
            Ok(a) => {
                self.effort_state().current = Some(a.clone());
                Ok(Some(a))
            }
            Err(EffortRpcError::Ignorable) => Ok(None),
            Err(EffortRpcError::Fatal(e)) => {
                self.effort_state().current = None;
                Err(e)
            }
        }
    }
    async fn reconcile_turn_effort(
        &self,
        sid: &str,
        req: Option<&str>,
    ) -> Result<Option<bool>, DriverError> {
        let (sup, base, cur) = {
            let st = self.effort_state();
            (st.supported, st.baseline.clone(), st.current.clone())
        };
        let Some(req) = req else {
            if sup
                && cur != base
                && let Some(b) = base.as_deref()
            {
                let _ = self.apply_effort(sid, b).await?;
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
            self.apply_effort(sid, req)
                .await?
                .is_some_and(|a| a.eq_ignore_ascii_case(req)),
        ))
    }
    pub(crate) async fn rpc(&self, method: &str, params: Value) -> Result<Value, DriverError> {
        self.send_rpc(method, params, RPC_TIMEOUT).await
    }
    pub(crate) async fn send_rpc(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, DriverError> {
        let req = |id| self.write_rpc_req(id, method, params.clone());
        match self.rpc.call_raw(method, timeout, req).await? {
            Ok(v) => Ok(v),
            Err(e) => Err(classify_rpc_error(method, &e)),
        }
    }
    async fn dispatch_frame(&self, frame: JsonRpcFrame) {
        match frame {
            JsonRpcFrame::Response { id, result } => self.handle_rpc_response(&id, result).await,
            JsonRpcFrame::Notification { method, params } => {
                self.handle_notification(&method, &params).await
            }
            JsonRpcFrame::ServerRequest {
                raw_id,
                key,
                method,
                params,
            } => {
                self.handle_server_request(raw_id, key, &method, &params)
                    .await
            }
            JsonRpcFrame::Unrecognized(v) => {
                self.emit(NormalizedEvent::unknown("acp.unrecognized_frame", Some(v)))
                    .await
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
                self.emit_unlocked(NormalizedEvent::turn_completed(
                    turn.turn_id,
                    TurnTerminalStatus::Failed,
                    Some(msg),
                ))
                .await;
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
                    self.emit_unlocked(NormalizedEvent::assistant_message(
                        turn.turn_id.clone(),
                        None,
                        t,
                        None,
                    ))
                    .await;
                }
                if res.get("usage").is_some() {
                    let metrics = extract_usage_metrics(&res);
                    if metrics != UsageMetrics::default() {
                        self.emit_unlocked(NormalizedEvent::Usage {
                            turn_id: Some(turn.turn_id.clone()),
                            metrics,
                        })
                        .await;
                    }
                }
                let st = map_stop_reason(json_str(&res, &["stopReason"]));
                self.emit_unlocked(NormalizedEvent::turn_completed(turn.turn_id, st, None))
                    .await;
            }
        }
    }
    async fn handle_notification(&self, method: &str, params: &Value) {
        let _g = self.emit_mu.lock().await;
        if matches!(method, "error" | "session/error")
            || (method == "session/update" && is_turn_scoped_update(params))
        {
            self.ensure_turn_started_locked().await;
        }
        let ev = match method {
            "session/update" => {
                let mut active = self.turn();
                let (tid, tb, fb) = match active.as_mut() {
                    Some(t) => (
                        Some(t.turn_id.as_str()),
                        Some(&mut t.accumulated_text),
                        Some(&mut t.fallback_text),
                    ),
                    None => (None, None, None),
                };
                map_session_update(params, tid, &self.allowed_mcp_servers, tb, fb)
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
            let msg = format!("unsupported client method '{method}'");
            let err =
                json!({"jsonrpc": "2.0", "id": id, "error": {"code": -32601, "message": msg}});
            let _ = self.writer.write_json(&err).await;
            let ev =
                NormalizedEvent::unknown(format!("acp.request.{method}"), Some(params.clone()));
            self.emit_unlocked(ev).await;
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
        let mut allowed: Vec<String> = p.decisions.iter().map(|d| d.decision_id.clone()).collect();
        allowed.extend(["cancel".into(), "cancelled".into()]);
        let mut req = InteractionRequest::new(
            iid.clone(),
            tid.clone(),
            p.kind,
            p.original_kind,
            p.title,
            p.decisions,
        );
        req.protected = p.protected;
        req.response_schema = p.response_schema;
        let is_ask = matches!(decision, AutoDecision::Ask);
        if is_ask {
            let state = PendingPermState {
                native_rpc_id: id.clone(),
                option_by_decision: p.option_by_decision,
            };
            let entry = PendingInteractionEntry {
                wire_key: key,
                turn_id: tid.clone(),
                allowed_decisions: allowed,
                state,
            };
            self.pending().insert(iid.clone(), entry);
        }
        self.emit_unlocked(NormalizedEvent::InteractionRequested { request: req })
            .await;
        if is_ask {
            return;
        }
        let chosen = if matches!(decision, AutoDecision::Allow) {
            p.allow_once_decision
        } else {
            p.deny_decision
        };
        let (opt_id, dec_id) = chosen.map_or((None, None), |(d, n)| (Some(n), Some(d)));
        let _ = self.reply_result(id, perm_outcome(opt_id.as_deref())).await;
        let ev = NormalizedEvent::interaction_resolved(iid, tid, dec_id);
        self.emit_unlocked(ev).await;
    }
    fn decide_permission(&self, p: &crate::translate::ParsedPermission) -> AutoDecision {
        let access = if self.read_only {
            AccessMode::ReadOnly
        } else {
            self.access
        };
        if let InteractionKind::FileChangeApproval { ref changes, .. } = p.kind
            && changes_touch_any_root(&self.workspace, changes, &self.read_roots)
        {
            return AutoDecision::Deny {
                reason: "writes to read_roots are denied".into(),
            };
        }
        if access == AccessMode::ReadOnly && p.is_mode_change {
            return AutoDecision::Deny {
                reason: "mode switching denied under read_only".into(),
            };
        }
        if self.native_tools == Some(NativeToolGroup::None)
            && !matches!(p.kind, InteractionKind::McpElicitation { .. })
        {
            return AutoDecision::Deny {
                reason: "tool_surface=none denies native tools".into(),
            };
        }
        if self.native_tools == Some(NativeToolGroup::WorkspaceFiles)
            && matches!(p.kind, InteractionKind::CommandApproval { .. })
        {
            return AutoDecision::Deny {
                reason: "tool_surface=workspace_files denies shell".into(),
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
        evaluate_interaction(&kind, access, self.approval_policy, &self.workspace, false)
    }
}

/// Active Agy ACP session over a dedicated `--process-per-session` child.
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
    pub(crate) isolated_config_dir: Option<PathBuf>,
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
        self.shared.check_open()?;
        if self.shared.submitting.swap(true, Ordering::SeqCst) {
            return Err(SessionShared::<ChildStdin>::busy());
        }
        let _submit = SubmitGuard(&self.shared.submitting);
        if self.shared.turn().is_some() {
            return Err(SessionShared::<ChildStdin>::busy());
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
                return Err(SessionShared::<ChildStdin>::busy());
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
        let mut guard = PendingTurnGuard {
            shared: &self.shared,
            turn_id: turn_id.clone(),
            armed: true,
        };
        let text = build_turn_prompt_text(&input);
        let p = json!({"sessionId": sid, "prompt": [{"type": "text", "text": text}]});
        if let Err(err) = self.shared.write_rpc_req(rpc_id, "session/prompt", p).await {
            drop(guard);
            let _ = write_tx.send(false);
            return Err(err);
        }
        if let Some(t) = self.shared.turn().as_mut().filter(|t| t.turn_id == turn_id) {
            t.written = true;
        }
        guard.armed = false;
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
        let res = self
            .shared
            .reply_result(rpc_id, perm_outcome(opt_id.as_deref()))
            .await;
        let resolved = res.is_ok().then_some(dec_id).flatten();
        self.shared
            .emit_unlocked(NormalizedEvent::interaction_resolved(
                answer.interaction_id,
                tid,
                resolved,
            ))
            .await;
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
        self.remove_isolated_dir();
        Ok(proof)
    }
}

impl Drop for AgySession {
    fn drop(&mut self) {
        self.shared.closed.store(true, Ordering::SeqCst);
        self.shared.writer.try_close();
        if let Ok(mut tasks) = self.tasks.try_lock() {
            tasks.drain(..).for_each(|h| h.abort());
        }
        self.remove_isolated_dir();
    }
}

impl AgySession {
    fn remove_isolated_dir(&self) {
        if let Some(ref dir) = self.isolated_config_dir {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

pub(crate) async fn run_stdout_reader(stdout: ChildStdout, shared: Arc<SessionShared>) {
    run_stdout_reader_with_limit(stdout, shared, DEFAULT_MAX_LINE_BYTES).await;
}

async fn run_stdout_reader_with_limit<
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin + Send + 'static,
>(
    stdout: R,
    shared: Arc<SessionShared<W>>,
    max_line_bytes: usize,
) {
    read_jsonrpc_stream(stdout, max_line_bytes, DRIVER_ID, |frame| {
        let s = Arc::clone(&shared);
        async move { s.dispatch_frame(frame).await }
    })
    .await;

    shared.rpc.fail_all();
    shared.pending().clear();
    let reason = Some(if shared.closed.load(Ordering::Acquire) {
        "session closed".to_owned()
    } else if let Some(tail) = shared.stderr_tail.last_line() {
        format!("ACP process exited unexpectedly: {tail}")
    } else {
        "ACP process exited unexpectedly".to_owned()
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
    use dolgorae_spi::event_channel;
    use std::collections::HashMap;
    use tokio::io::AsyncReadExt;

    fn test_shared<W>(
        writer: SharedNdjsonWriter<W>,
        event_tx: EventSender,
        policy: ApprovalPolicy,
    ) -> Arc<SessionShared<W>> {
        Arc::new(SessionShared {
            writer,
            rpc: RpcCorrelator::new(),
            pending: StdMutex::new(PendingInteractionTable::default()),
            active_turn: StdMutex::new(None),
            effort: StdMutex::new(EffortState::default()),
            emit_mu: AsyncMutex::new(()),
            submitting: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            event_tx,
            workspace: PathBuf::from("/tmp"),
            access: AccessMode::ReadOnly,
            read_only: true,
            approval_policy: policy,
            native_tools: None,
            allowed_mcp_servers: Vec::new(),
            read_roots: Vec::new(),
            stderr_tail: StderrTail::new(),
        })
    }

    #[tokio::test]
    async fn stdout_reader_skips_oversize_line_and_processes_subsequent_frame() {
        let (event_tx, mut event_rx) = event_channel(16);
        let shared = test_shared(
            SharedNdjsonWriter::<ChildStdin>::closed("test stdin closed"),
            event_tx,
            ApprovalPolicy::AutoDeny,
        );
        let oversize = format!("{{\"noise\":\"{}\"}}\n", "x".repeat(300));
        let valid = "{\"jsonrpc\":\"2.0\",\"method\":\"session/update\",\"params\":{\"update\":{\"sessionUpdate\":\"agent_message_chunk\",\"content\":{\"type\":\"text\",\"text\":\"recovered\"}}}}\n";
        run_stdout_reader_with_limit(format!("{oversize}{valid}").as_bytes(), shared, 256).await;

        let mut events = Vec::new();
        while let Some(ev) = event_rx.recv().await {
            events.push(ev);
        }
        assert!(events.iter().any(
            |e| matches!(e, NormalizedEvent::TextDelta { delta, .. } if delta == "recovered")
        ));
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
        let shared = test_shared(
            SharedNdjsonWriter::new(stdio.stdin, "test stdin closed"),
            event_tx,
            ApprovalPolicy::AutoDeny,
        );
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
            isolated_config_dir: None,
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
        let shared = test_shared(
            SharedNdjsonWriter::closed("simulated closed stdin"),
            event_tx,
            ApprovalPolicy::AutoDeny,
        );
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
            isolated_config_dir: None,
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
        assert!(event_rx.try_recv().is_err());
        assert!(shared.turn().is_none());
        let _ = session.close().await;
    }

    #[tokio::test]
    async fn session_scoped_update_and_write_done_ordering_prevent_pre_start_events() {
        let (event_tx, mut event_rx) = event_channel(16);
        let shared = test_shared(
            SharedNdjsonWriter::<ChildStdin>::closed("simulated closed stdin"),
            event_tx,
            ApprovalPolicy::AutoDeny,
        );
        let (outcome_tx, _outcome_rx) = oneshot::channel();
        let (write_tx, write_rx) = oneshot::channel();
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
        shared.handle_notification("session/update", &json!({"update": {"sessionUpdate": "available_commands_update", "availableCommands": []}})).await;
        let _ = write_tx.send(false);
        shared.handle_notification("session/update", &json!({"update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "early"}}})).await;
        let mut events = Vec::new();
        while let Ok(ev) = event_rx.try_recv() {
            events.push(ev);
        }
        assert!(
            !events
                .iter()
                .any(|e| matches!(e, NormalizedEvent::TurnStarted { .. }))
        );

        // Concurrent write completion emits TurnStarted strictly before TextDelta.
        let (outcome_tx2, _outcome_rx2) = oneshot::channel();
        let (write_tx2, write_rx2) = oneshot::channel();
        *shared.turn() = Some(ActiveTurn {
            turn_id: "turn-race-write".to_owned(),
            prompt_rpc_key: "2".to_owned(),
            accumulated_text: String::new(),
            fallback_text: None,
            written: false,
            started_emitted: false,
            cancelling: false,
            submit_outcome: Some(outcome_tx2),
            write_done: Some(write_rx2),
        });
        let shared_c = Arc::clone(&shared);
        let h = tokio::spawn(async move {
            shared_c.handle_notification("session/update", &json!({"update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "ordered"}}})).await;
        });
        tokio::time::sleep(Duration::from_millis(10)).await;
        let _ = write_tx2.send(true);
        h.await.expect("handle_notification");
        let mut ordered = Vec::new();
        while let Ok(ev) = event_rx.try_recv() {
            ordered.push(ev);
        }
        assert!(matches!(
            ordered.as_slice(),
            [NormalizedEvent::TurnStarted { turn_id }, NormalizedEvent::TextDelta { delta, .. }]
                if turn_id == "turn-race-write" && delta == "ordered"
        ));
    }

    #[tokio::test]
    async fn answer_interaction_emits_resolved_none_on_reply_failure() {
        use dolgorae_driver_runtime::spawn_process_group;
        use tokio::process::Command;

        let mut cmd = Command::new("sh");
        cmd.args(["-c", "exit 0"]);
        let (process, _stdio) = spawn_process_group(&mut cmd).expect("spawn exit");
        let (event_tx, mut event_rx) = event_channel(8);
        let shared = test_shared(
            SharedNdjsonWriter::closed("stdin closed"),
            event_tx,
            ApprovalPolicy::Interactive,
        );
        shared.pending().insert(
            "int-fail".to_owned(),
            PendingInteractionEntry {
                wire_key: "55".to_owned(),
                turn_id: "turn-1".to_owned(),
                allowed_decisions: vec!["allow_once".to_owned()],
                state: PendingPermState {
                    native_rpc_id: json!(55),
                    option_by_decision: HashMap::from([("allow_once".into(), "allow".into())]),
                },
            },
        );
        let session = AgySession {
            provider_session_id: "sess-reply-fail".to_owned(),
            supports_close: false,
            session_caps: SessionCapabilities::default(),
            effective_settings: EffectiveSettings::default(),
            events: None,
            shared: Arc::clone(&shared),
            process,
            close_rpc_done: OnceCell::new(),
            tasks: AsyncMutex::new(Vec::new()),
            isolated_config_dir: None,
        };
        let err = session
            .answer_interaction(InteractionAnswer {
                interaction_id: "int-fail".to_owned(),
                decision_id: "allow_once".to_owned(),
                answers: std::collections::BTreeMap::new(),
                payload: None,
            })
            .await
            .expect_err("reply on closed stdin must fail");
        assert!(matches!(err, DriverError::ProcessExited(_)));
        assert!(matches!(
            event_rx.try_recv(),
            Ok(NormalizedEvent::InteractionResolved { interaction_id, decision_id: None, .. }) if interaction_id == "int-fail"
        ));
        let _ = session.close().await;
    }

    #[tokio::test]
    async fn prompt_completion_cancels_remaining_pending_permissions_before_turn_completed() {
        let (event_tx, mut event_rx) = event_channel(16);
        let (writer_end, mut reader_end) = tokio::io::duplex(4096);
        let shared = test_shared(
            SharedNdjsonWriter::new(writer_end, "test stdin closed"),
            event_tx,
            ApprovalPolicy::Interactive,
        );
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
            PendingInteractionEntry {
                wire_key: "77".to_owned(),
                turn_id: "turn-race".to_owned(),
                allowed_decisions: vec!["allow_once".to_owned()],
                state: PendingPermState {
                    native_rpc_id: json!(77),
                    option_by_decision: HashMap::new(),
                },
            },
        );

        shared
            .handle_rpc_response("99", Ok(json!({"stopReason": "cancelled"})))
            .await;
        shared.writer.close().await;

        let mut wire = String::new();
        reader_end
            .read_to_string(&mut wire)
            .await
            .expect("read wire");
        let reply: Value = serde_json::from_str(wire.trim()).expect("valid json reply");
        assert_eq!(reply["id"], json!(77));
        assert_eq!(reply["result"]["outcome"]["outcome"], json!("cancelled"));

        assert!(shared.pending().is_empty());
        let mut events = Vec::new();
        while let Ok(ev) = event_rx.try_recv() {
            events.push(ev);
        }
        let res_pos = events.iter().position(|e| matches!(e, NormalizedEvent::InteractionResolved { interaction_id, decision_id: None, .. } if interaction_id == "perm-1")).expect("InteractionResolved(None)");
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
        assert!(res_pos < done_pos);
    }
}
