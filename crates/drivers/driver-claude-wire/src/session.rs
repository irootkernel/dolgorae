//! Active Claude Code `stream-json` subprocess session lifecycle and event pump.

use crate::launch::{CLOSE_GRACE, McpConfigGuard, is_usage_billed_key_source};
use crate::protocol::*;
use crate::translate::*;
use async_trait::async_trait;
use dolgorae_driver_runtime::*;
use dolgorae_spi::*;
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard};
use std::time::Duration;
use tokio::process::{ChildStdin, ChildStdout};
use tokio::sync::{Mutex as AsyncMutex, oneshot};
use tokio::task::JoinHandle;
use tracing::{debug, warn};
use uuid::Uuid;
const TASK_JOIN_TIMEOUT: Duration = Duration::from_millis(200);
const SUBMIT_ACCEPT_WINDOW: Duration = Duration::from_millis(80);
pub(crate) fn lock_std<T>(m: &StdMutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}
pub(crate) struct PendingPermState {
    pub(crate) native_id: String,
    pub(crate) original_input: Value,
    pub(crate) q_meta: Option<Vec<(String, String, bool)>>,
    pub(crate) deny_info: (String, String, DeniedToolRequest),
}
#[derive(Default)]
pub(crate) struct ActiveTurn {
    pub(crate) turn_id: String,
    pub(crate) streamed_text: String,
    pub(crate) assistant_text: String,
    pub(crate) interrupted: bool,
    pub(crate) written: bool,
    pub(crate) started_emitted: bool,
    pub(crate) tool_calls: HashMap<String, ActiveToolCall>,
    pub(crate) denied_tools: HashMap<String, (String, DeniedToolRequest)>,
    pub(crate) submit_outcome: Option<oneshot::Sender<Result<(), DriverError>>>,
    pub(crate) write_done: Option<oneshot::Receiver<bool>>,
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
pub(crate) struct SharedState {
    pub(crate) writer: SharedNdjsonWriter<ChildStdin>,
    pub(crate) event_tx: EventSender,
    pub(crate) emit_mu: AsyncMutex<()>,
    pub(crate) workspace: PathBuf,
    pub(crate) access: AccessMode,
    pub(crate) restricted: bool,
    pub(crate) web_search_decoupled: bool,
    pub(crate) approval_policy: ApprovalPolicy,
    pub(crate) read_roots: Vec<PathBuf>,
    pub(crate) allowed_mcp_servers: Vec<String>,
    pub(crate) session_output_schema: Option<Value>,
    pub(crate) session_id: StdMutex<String>,
    pub(crate) effective_settings: StdMutex<EffectiveSettings>,
    pub(crate) active_turn: StdMutex<Option<ActiveTurn>>,
    pub(crate) pending: StdMutex<PendingInteractionTable<PendingPermState>>,
    pub(crate) control_waiters:
        StdMutex<HashMap<String, oneshot::Sender<Result<Value, DriverError>>>>,
    pub(crate) sid_tx: StdMutex<Option<oneshot::Sender<String>>>,
    pub(crate) submitting: AtomicBool,
    pub(crate) closed: AtomicBool,
    pub(crate) stderr_tail: StderrTail,
    pub(crate) process: SupervisedProcess,
    pub(crate) mcp_config: McpConfigGuard,
}
struct SendGuard<'a>(&'a SharedState, Option<String>);
impl Drop for SendGuard<'_> {
    fn drop(&mut self) {
        if let Some(tid) = self.1.take() {
            let mut a = lock_std(&self.0.active_turn);
            if a.as_ref().is_some_and(|t| t.turn_id == tid) {
                *a = None;
            }
        }
        self.0.submitting.store(false, Ordering::SeqCst);
    }
}
impl SharedState {
    fn check_open(&self) -> Result<(), DriverError> {
        (!self.closed.load(Ordering::Acquire))
            .then_some(())
            .ok_or_else(|| DriverError::ProcessExited("session closed".into()))
    }
    fn active_tid(&self) -> Option<String> {
        lock_std(&self.active_turn)
            .as_ref()
            .map(|t| t.turn_id.clone())
    }
    async fn emit_u(&self, ev: NormalizedEvent) {
        let _ = self.event_tx.send(ev).await;
    }
    async fn emit_all(&self, evs: Vec<NormalizedEvent>) {
        for ev in evs {
            let _ = self.event_tx.send(ev).await;
        }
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
    pub(crate) async fn control_rpc(
        &self,
        sub: &str,
        timeout: Duration,
    ) -> Result<Value, DriverError> {
        let req_id = Uuid::now_v7().to_string();
        let (tx, rx) = oneshot::channel();
        lock_std(&self.control_waiters).insert(req_id.clone(), tx);
        if let Err(err) = self
            .write_frame(&encode_control_request(&req_id, sub))
            .await
        {
            lock_std(&self.control_waiters).remove(&req_id);
            return Err(err);
        }
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(DriverError::ProcessExited(format!(
                "claude exited during {sub}"
            ))),
            Err(_) => {
                lock_std(&self.control_waiters).remove(&req_id);
                Err(DriverError::Timeout(format!("claude {sub} timed out")))
            }
        }
    }
    async fn ensure_started(&self) -> bool {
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
        let Some(turn_id) = lock_std(&self.active_turn)
            .as_mut()
            .and_then(mark_turn_started)
        else {
            return false;
        };
        self.emit_u(NormalizedEvent::TurnStarted { turn_id }).await;
        true
    }
    async fn resolve_orphaned(&self, tid: &str) {
        let drained = lock_std(&self.pending).drain_for_turn(tid);
        for (iid, e) in drained {
            self.emit_u(NormalizedEvent::interaction_resolved(iid, e.turn_id, None))
                .await;
        }
    }
    async fn start_taken_turn(&self, turn: &mut ActiveTurn) {
        self.resolve_orphaned(&turn.turn_id).await;
        turn.written = true;
        if let Some(turn_id) = mark_turn_started(turn) {
            self.emit_u(NormalizedEvent::TurnStarted { turn_id }).await;
        }
    }
    pub(crate) fn close_io(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.writer.try_close();
    }
}
pub struct ClaudeSession {
    pub(crate) provider_session_id: String,
    pub(crate) session_caps: SessionCapabilities,
    pub(crate) events: Option<EventReceiver>,
    pub(crate) shared: Arc<SharedState>,
    pub(crate) tasks: AsyncMutex<Vec<JoinHandle<()>>>,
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
        lock_std(&self.shared.effective_settings).clone()
    }
    fn take_events(&mut self) -> Option<EventReceiver> {
        self.events.take()
    }
    async fn send_turn(&self, input: TurnInput) -> Result<TurnAck, DriverError> {
        let s = &self.shared;
        s.check_open()?;
        if let (Some(b), Some(o)) = (&s.session_output_schema, &input.output_schema_override)
            && o != b
        {
            return Err(DriverError::InvalidConfig(
                "output_schema_override conflicts with session-level output_schema".into(),
            ));
        }
        let with_schema =
            s.session_output_schema.is_none() && input.output_schema_override.is_some();
        let busy = || DriverError::InvalidConfig("another turn is already active".into());
        if s.submitting.swap(true, Ordering::SeqCst) {
            return Err(busy());
        }
        let mut guard = SendGuard(s, None);
        let (tid, sid) = (Uuid::now_v7().to_string(), lock_std(&s.session_id).clone());
        let ((otx, mut orx), (wtx, wrx)) = (oneshot::channel(), oneshot::channel());
        {
            let mut active = lock_std(&s.active_turn);
            s.check_open()?;
            if active.is_some() {
                return Err(busy());
            }
            *active = Some(ActiveTurn {
                turn_id: tid.clone(),
                submit_outcome: Some(otx),
                write_done: Some(wrx),
                ..Default::default()
            });
        }
        guard.1 = Some(tid.clone());
        if let Err(err) = s
            .write_frame(&encode_user_turn(&sid, &input, with_schema))
            .await
        {
            let _ = wtx.send(false);
            return Err(err);
        }
        if let Some(t) = lock_std(&s.active_turn)
            .as_mut()
            .filter(|t| t.turn_id == tid)
        {
            t.written = true;
        }
        guard.1 = None;
        let _ = wtx.send(true);
        let ack = TurnAck {
            turn_id: tid,
            effort_applied: input.effort.as_ref().map(|_| false),
        };
        match tokio::time::timeout(SUBMIT_ACCEPT_WINDOW, &mut orx).await {
            Ok(Ok(Ok(()))) => Ok(ack),
            Ok(Ok(Err(err))) => Err(err),
            Ok(Err(_)) => Err(DriverError::ProcessExited(
                "session closed before turn accepted".into(),
            )),
            Err(_) => {
                let _g = s.emit_mu.lock().await;
                if s.ensure_started().await {
                    return Ok(ack);
                }
                drop(_g);
                orx.try_recv()
                    .ok()
                    .and_then(Result::err)
                    .map_or(Ok(ack), Err)
            }
        }
    }
    async fn interrupt_turn(&self, turn_id: &str) -> Result<(), DriverError> {
        let s = &self.shared;
        s.check_open()?;
        let _g = s.emit_mu.lock().await;
        let active_id = {
            let mut a = lock_std(&s.active_turn);
            let t = a
                .as_mut()
                .ok_or_else(|| DriverError::InvalidConfig("no active turn to interrupt".into()))?;
            if !turn_id.is_empty() && t.turn_id != turn_id {
                return Err(DriverError::InvalidConfig(format!(
                    "turn '{turn_id}' is not active '{}'",
                    t.turn_id
                )));
            }
            t.interrupted = true;
            t.turn_id.clone()
        };
        let res = s
            .write_frame(&encode_control_request(
                &Uuid::now_v7().to_string(),
                "interrupt",
            ))
            .await;
        if res.is_err()
            && let Some(t) = lock_std(&s.active_turn)
                .as_mut()
                .filter(|t| t.turn_id == active_id)
        {
            t.interrupted = false;
        }
        res
    }
    async fn answer_interaction(&self, ans: InteractionAnswer) -> Result<(), DriverError> {
        let s = &self.shared;
        let _g = s.emit_mu.lock().await;
        let e = lock_std(&s.pending).take_valid(&ans.interaction_id, &ans.decision_id)?;
        let resp = match ans.decision_id.as_str() {
            ALLOW_ONCE | SUBMIT => {
                let u =
                    build_updated_input(&e.state.original_input, e.state.q_meta.as_deref(), &ans);
                encode_allow_response(&e.state.native_id, &u)
            }
            DENY_ONCE | DENY_SESSION | CANCEL => {
                let (tuid, tname, mut d) = e.state.deny_info;
                if let Some(turn) = lock_std(&s.active_turn).as_mut() {
                    d.reason = Some("denied by caller".into());
                    turn.denied_tools.insert(tuid, (tname, d));
                }
                encode_deny_response(&e.state.native_id, "denied by caller")
            }
            o => return Err(DriverError::InvalidConfig(format!("bad decision '{o}'"))),
        };
        let res = s.write_frame(&resp).await;
        let dec = res.is_ok().then_some(ans.decision_id);
        s.emit_u(NormalizedEvent::interaction_resolved(
            ans.interaction_id,
            e.turn_id,
            dec,
        ))
        .await;
        res
    }
    async fn close(&self) -> Result<ExitProof, DriverError> {
        self.shared.close_io();
        let proof = self.shared.process.shutdown(CLOSE_GRACE).await;
        let mut tasks = self.tasks.lock().await;
        if !tasks.is_empty() {
            join_or_abort_tasks(&mut tasks, TASK_JOIN_TIMEOUT).await;
        }
        self.shared.mcp_config.cleanup();
        Ok(proof)
    }
}
impl Drop for ClaudeSession {
    fn drop(&mut self) {
        self.shared.close_io();
        if let Ok(mut tasks) = self.tasks.try_lock() {
            tasks.drain(..).for_each(|h| h.abort());
        }
        self.shared.mcp_config.cleanup();
    }
}
pub(crate) async fn run_stdout_reader(stdout: ChildStdout, s: Arc<SharedState>) {
    let mut lines = NdjsonReader::with_max_line_bytes(stdout, DEFAULT_MAX_LINE_BYTES);
    let (mut err_msg, mut fatal_proto) = (None, None);
    loop {
        match lines.next_line().await {
            Ok(Some(raw)) if raw.trim().is_empty() => continue,
            Ok(Some(raw)) => match serde_json::from_str::<Value>(raw.trim()) {
                Ok(frame) => {
                    if let Some(reason) = handle_frame(&s, frame).await {
                        err_msg = Some(reason);
                        break;
                    }
                }
                Err(err) => {
                    warn!(error = %err, "ignoring malformed claude stdout frame");
                    let _g = s.emit_mu.lock().await;
                    s.emit_u(NormalizedEvent::unknown(
                        "malformed_json",
                        Some(Value::String(raw.trim().into())),
                    ))
                    .await;
                }
            },
            Ok(None) => break,
            Err(DriverError::Protocol(err)) => {
                warn!(error = %err, "fatal claude stdout framing error");
                fatal_proto = Some(err);
                break;
            }
            Err(e) => {
                err_msg = Some(format!("stdout read error: {e}"));
                break;
            }
        }
    }
    for (_, tx) in lock_std(&s.control_waiters).drain() {
        let err = fatal_proto.clone().map_or_else(
            || DriverError::ProcessExited("claude exited".into()),
            DriverError::Protocol,
        );
        let _ = tx.send(Err(err));
    }
    let was_closed = s.closed.swap(true, Ordering::SeqCst);
    let reason = err_msg
        .or_else(|| was_closed.then(|| "session closed".into()))
        .or_else(|| {
            fatal_proto
                .as_ref()
                .map(|e| format!("stdout framing error: {e}"))
        })
        .or_else(|| {
            s.stderr_tail
                .last_line()
                .map(|t| format!("claude exited: {t}"))
        })
        .unwrap_or_else(|| "claude process exited unexpectedly".into());
    let _g = s.emit_mu.lock().await;
    let active = lock_std(&s.active_turn).take();
    if let Some(mut turn) = active {
        s.resolve_orphaned(&turn.turn_id).await;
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
                s.emit_u(NormalizedEvent::error(
                    Some(turn.turn_id.clone()),
                    perr,
                    false,
                    DriverErrorKind::Protocol,
                    Some("framing_error".into()),
                ))
                .await;
            }
            s.emit_u(NormalizedEvent::turn_completed(
                turn.turn_id,
                TurnTerminalStatus::Failed,
                Some(reason.clone()),
            ))
            .await;
        }
    }
    s.resolve_orphaned("").await;
    s.emit_u(NormalizedEvent::SessionClosed {
        reason: Some(reason),
    })
    .await;
}
async fn handle_frame(s: &SharedState, frame: Value) -> Option<String> {
    use NormalizedEvent as Ev;
    match json_str(&frame, &["type"]).unwrap_or("untagged") {
        "system" if json_str(&frame, &["subtype"]) == Some("init") => {
            if let Some(sid) = json_str(&frame, &["session_id"]).filter(|v| !v.is_empty()) {
                *lock_std(&s.session_id) = sid.into();
                if let Some(tx) = lock_std(&s.sid_tx).take() {
                    let _ = tx.send(sid.into());
                }
            }
            if let Some(src) =
                is_usage_billed_key_source(json_str(&frame, &["apiKeySource", "api_key_source"]))
            {
                lock_std(&s.effective_settings).auth_mode =
                    EffectiveAuthMode::provider_reported(AuthMode::UsageBilled);
                s.close_io();
                let _ = s.process.shutdown(CLOSE_GRACE).await;
                s.mcp_config.cleanup();
                let _g = s.emit_mu.lock().await;
                let msg = "usage-billed authentication detected post-creation".to_owned();
                let active = lock_std(&s.active_turn).take();
                let tid = match active {
                    Some(mut turn) => {
                        s.start_taken_turn(&mut turn).await;
                        Some(turn.turn_id)
                    }
                    None => None,
                };
                s.emit_u(Ev::error(
                    tid.clone(),
                    msg.clone(),
                    false,
                    DriverErrorKind::Auth,
                    Some(src),
                ))
                .await;
                if let Some(id) = tid {
                    s.emit_u(Ev::turn_completed(
                        id,
                        TurnTerminalStatus::Failed,
                        Some(msg),
                    ))
                    .await;
                }
                return Some("usage_billed detected post-creation".into());
            }
            reconcile_init_settings(s, &frame);
        }
        "keep_alive" | "system" => {}
        "control_response" => handle_control_response(s, &frame),
        "control_request" => handle_control_request(s, frame).await,
        "control_cancel_request" => {
            let _g = s.emit_mu.lock().await;
            let fb = s.active_tid().unwrap_or_default();
            let resolved = json_str(&frame, &["request_id"])
                .and_then(|nid| lock_std(&s.pending).resolve_by_wire_key(nid, &fb));
            if let Some((i, t)) = resolved {
                s.emit_u(Ev::interaction_resolved(i, t, None)).await;
            }
        }
        "stream_event" => {
            if let Some((item_id, delta)) = parse_stream_text_delta(&frame) {
                let _g = s.emit_mu.lock().await;
                s.ensure_started().await;
                let active = lock_std(&s.active_turn).as_mut().map(|t| {
                    t.streamed_text.push_str(&delta);
                    t.turn_id.clone()
                });
                if let Some(turn_id) = active {
                    s.emit_u(Ev::TextDelta {
                        turn_id,
                        item_id,
                        delta,
                    })
                    .await;
                }
            }
        }
        "assistant" | "user" | "error" => {
            let _g = s.emit_mu.lock().await;
            s.ensure_started().await;
            let evs = match json_str(&frame, &["type"]) {
                Some("error") => vec![parse_error_frame(&frame, s.active_tid())],
                Some("assistant") => lock_std(&s.active_turn)
                    .as_mut()
                    .map_or_else(Vec::new, |t| {
                        let (txt, evs) =
                            parse_assistant_blocks(&frame, &t.turn_id, &mut t.tool_calls);
                        if !txt.is_empty() {
                            if !t.assistant_text.is_empty() {
                                t.assistant_text.push('\n');
                            }
                            t.assistant_text.push_str(&txt);
                        }
                        evs
                    }),
                _ => lock_std(&s.active_turn)
                    .as_mut()
                    .map_or_else(Vec::new, |t| {
                        parse_user_tool_results(
                            &frame,
                            &t.turn_id,
                            &t.tool_calls,
                            &mut t.denied_tools,
                        )
                    }),
            };
            s.emit_all(evs).await;
        }
        "result" => {
            if let Some(sid) = json_str_owned(&frame, &["session_id"]).filter(|v| !v.is_empty()) {
                *lock_std(&s.session_id) = sid;
            }
            let _g = s.emit_mu.lock().await;
            let mut turn = lock_std(&s.active_turn).take()?;
            if json_bool(&frame, &["is_error"])
                && !turn.started_emitted
                && !turn.interrupted
                && let Some(tx) = turn.submit_outcome.take()
                && tx
                    .send(Err(classify_frame_error(&frame, "turn rejected")))
                    .is_ok()
            {
                s.resolve_orphaned(&turn.turn_id).await;
                return None;
            }
            s.start_taken_turn(&mut turn).await;
            let mut evs = flush_denied_tool_activities(
                &turn.turn_id,
                &mut turn.denied_tools,
                &turn.tool_calls,
            );
            let fb = if turn.assistant_text.is_empty() {
                &turn.streamed_text
            } else {
                &turn.assistant_text
            };
            evs.extend(parse_result_events(
                &frame,
                &turn.turn_id,
                fb,
                turn.interrupted,
            ));
            s.emit_all(evs).await;
        }
        other => {
            let et = other.to_owned();
            debug!(event_type = %et, "forwarding unknown claude wire frame");
            let _g = s.emit_mu.lock().await;
            s.emit_u(Ev::unknown(et, Some(frame))).await;
        }
    }
    None
}
fn reconcile_init_settings(s: &SharedState, frame: &Value) {
    let mut eff = lock_std(&s.effective_settings);
    if let Some(m) = json_str(frame, &["model"]).filter(|v| !v.is_empty()) {
        eff.model = EffectiveSetting::provider_reported(m.to_owned());
    }
    if let Some(pm) = json_str(frame, &["permissionMode"]).filter(|v| !v.is_empty()) {
        eff.approval_behavior = EffectiveSetting::for_approval_with_mcp(
            s.approval_policy,
            Some(pm.to_owned()),
            McpAllowEnforcer::Provider,
        );
    }
    let init_tools = json_arr(frame, "tools");
    let has = |n: &str| init_tools.iter().any(|v| v.as_str() == Some(n));
    let (ws_bad, bash, wf) = (
        eff.web_search.value == Some(false) && has("WebSearch"),
        s.restricted && has("Bash"),
        s.restricted && has("WebFetch"),
    );
    let uv = SettingEvidence::Unverified;
    if ws_bad {
        warn!("claude system/init exposed WebSearch despite web_search=false");
        eff.web_search = EffectiveSetting::unverified(Some(true));
    }
    let net_bad = (ws_bad && !s.web_search_decoupled) || bash || wf;
    if net_bad && eff.network_access.value == Some(false) {
        eff.network_access.evidence = uv;
    }
    if net_bad && s.restricted && eff.tool_surface.value.is_some() {
        eff.tool_surface.evidence = uv;
    }
    if bash {
        warn!("claude system/init exposed Bash under restricted mode");
        if eff.write_scope.value.is_some() {
            eff.write_scope.evidence = uv;
        }
        if eff.read_scope.value == Some(ReadScope::WorkspaceOnly) {
            eff.read_scope.evidence = uv;
        }
        if eff.read_roots.value.as_ref().is_some_and(|r| !r.is_empty()) {
            eff.read_roots.evidence = uv;
        }
    }
    let g = &mut eff.config_isolation.group_1;
    if let Some(g1) = g.value.as_mut().filter(|v| v.isolated) {
        let plug_leak = json_arr(frame, "plugins").iter().any(|p| {
            json_str(p, &["path"]) != Some("builtin")
                && !json_str(p, &["source"]).is_some_and(|x| x.ends_with("@builtin"))
        }) || init_tools
            .iter()
            .any(|t| t.as_str().is_some_and(|x| x.starts_with("mcp__claude_ai_")));
        let mcp_leak = json_arr(frame, "mcp_servers").iter().any(|m| {
            json_str(m, &["name"]).is_some_and(|n| {
                n != INTERNAL_MAILBOX_MCP_SERVER && !s.allowed_mcp_servers.iter().any(|a| a == n)
            })
        });
        if plug_leak || mcp_leak {
            g.evidence = uv;
            (g1.isolated, g1.plugins_removed, g1.user_mcp_servers_removed) =
                (false, !plug_leak, !mcp_leak);
        }
    }
    if let Some(ref mut attached) = eff.mcp_servers.value {
        for srv in attached.iter_mut().filter(|srv| srv.tool_count == 0) {
            let pfx = format!("mcp__{}__", srv.name);
            srv.tool_count = init_tools
                .iter()
                .filter_map(Value::as_str)
                .filter(|t| t.starts_with(&pfx))
                .count();
        }
    }
}
fn handle_control_response(s: &SharedState, frame: &Value) {
    let Some((resp, tx)) = frame.get("response").and_then(|r| {
        lock_std(&s.control_waiters)
            .remove(json_str(r, &["request_id"])?)
            .map(|tx| (r, tx))
    }) else {
        return;
    };
    if json_str(resp, &["subtype"]) == Some("error") {
        let msg = json_str(resp, &["error"]).unwrap_or("control request rejected");
        let _ = tx.send(Err(DriverError::Protocol(format!("control failed: {msg}"))));
        return;
    }
    let body = resp.get("response").cloned().unwrap_or(Value::Null);
    if let Some(sid) = json_str(&body, &["session_id"]).filter(|v| !v.is_empty()) {
        *lock_std(&s.session_id) = sid.to_owned();
    }
    let _ = tx.send(Ok(body));
}
async fn handle_control_request(s: &SharedState, frame: Value) {
    use NormalizedEvent as Ev;
    let (Some(native_id), Some(req)) = (
        json_str(&frame, &["request_id"]).map(str::to_owned),
        frame.get("request"),
    ) else {
        return;
    };
    let sub = json_str(req, &["subtype"]).unwrap_or("unknown");
    if sub != "can_use_tool" {
        let msg = format!("unsupported control_request subtype: {sub}");
        let _ = s
            .write_frame(&encode_error_control_response(&native_id, &msg))
            .await;
        let _g = s.emit_mu.lock().await;
        s.emit_u(Ev::unknown("control_request", Some(frame))).await;
        return;
    }
    let _g = s.emit_mu.lock().await;
    s.ensure_started().await;
    let tool = json_str(req, &["tool_name"]).unwrap_or("unknown");
    let orig = req
        .get("input")
        .cloned()
        .unwrap_or_else(|| Value::Object(Map::new()));
    let reason = json_str(req, &["decision_reason"]).map(str::to_owned);
    let is_url = json_str(req, &["mode"]) == Some("url");
    let req_schema = req
        .get("requestedSchema")
        .or_else(|| req.get("requested_schema"))
        .filter(|v| v.is_object())
        .cloned();
    let (iid, tid) = (
        Uuid::now_v7().to_string(),
        s.active_tid().unwrap_or_default(),
    );
    let mut built =
        build_interaction_request(iid.clone(), tid.clone(), tool, &orig, reason.clone());
    if let Some(sc) = req_schema {
        if let InteractionKind::McpElicitation {
            requested_schema: r,
            ..
        } = &mut built.request.kind
        {
            *r = Some(sc.clone());
        }
        built.request.response_schema = Some(sc);
    }
    if !is_url && is_mcp_allow_rule_match(&built.request.kind, &s.allowed_mcp_servers) {
        let _ = s
            .write_frame(&encode_allow_response(&native_id, &orig))
            .await;
        return;
    }
    let eval_k = canonicalize_interaction_paths(&s.workspace, &built.request.kind);
    let dec = if let InteractionKind::FileChangeApproval { changes, .. } = &built.request.kind
        && changes_touch_any_root(&s.workspace, changes, &s.read_roots)
    {
        AutoDecision::Deny {
            reason: "writes to read_roots are denied".into(),
        }
    } else {
        evaluate_interaction(&eval_k, s.access, s.approval_policy, &s.workspace, false)
    };
    let tuid = json_str(req, &["tool_use_id"])
        .filter(|v| !v.is_empty())
        .map_or_else(|| format!("denied-{iid}"), str::to_owned);
    let denied_tpl = build_denied_tool_request(tool, &built.request.title, &orig, reason);
    let is_ask = matches!(dec, AutoDecision::Ask);
    if is_ask {
        let state = PendingPermState {
            native_id: native_id.clone(),
            original_input: orig.clone(),
            q_meta: built.q_meta,
            deny_info: (tuid.clone(), tool.to_owned(), denied_tpl.clone()),
        };
        lock_std(&s.pending).insert(
            iid.clone(),
            PendingInteractionEntry {
                wire_key: native_id.clone(),
                turn_id: tid.clone(),
                allowed_decisions: built.allowed_decisions,
                state,
            },
        );
    }
    s.emit_u(Ev::InteractionRequested {
        request: built.request,
    })
    .await;
    let (reply, dec_id) = match dec {
        AutoDecision::Ask => return,
        AutoDecision::Allow => (encode_allow_response(&native_id, &orig), ALLOW_ONCE),
        AutoDecision::Deny { reason } => {
            if let Some(turn) = lock_std(&s.active_turn).as_mut() {
                let mut d = denied_tpl;
                d.reason = Some(reason.clone());
                turn.denied_tools.insert(tuid, (tool.to_owned(), d));
            }
            (encode_deny_response(&native_id, &reason), DENY_ONCE)
        }
    };
    let _ = s.write_frame(&reply).await;
    s.emit_u(Ev::interaction_resolved(iid, tid, Some(dec_id.into())))
        .await;
}
