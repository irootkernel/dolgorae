//! Active `codex app-server --stdio` session lifecycle, NDJSON event pump, and
//! interactive approval evaluation.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use dolgorae_driver_runtime::{
    DEFAULT_MAX_LINE_BYTES, JsonRpcFrame, NdjsonReader, RpcCorrelator, SharedNdjsonWriter,
    StderrTail, SupervisedProcess, join_or_abort_tasks, json_str, parse_jsonrpc_line, rpc_id_key,
};
use dolgorae_spi::{
    AccessMode, ApprovalPolicy, AutoDecision, DriverError, DriverSession, EventReceiver,
    EventSender, ExitProof, FileChangeEntry, InteractionAnswer, InteractionKind, NormalizedEvent,
    SessionCapabilities, TurnAck, TurnInput, TurnTerminalStatus, evaluate_interaction,
};
use serde_json::{Value, json};
use tokio::io::AsyncRead;
use tokio::process::{ChildStdin, ChildStdout};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

use crate::DRIVER_ID;
use crate::launch::CLOSE_GRACE;
use crate::protocol::{
    NativePendingKind, PendingInteraction, build_reply, build_turn_start_params,
};
use crate::translate::{
    classify_rpc_error, extract_changes, map_notification, map_server_request,
    requests_filesystem_write,
};

const RPC_TIMEOUT: Duration = Duration::from_secs(30);
const TASK_JOIN_TIMEOUT: Duration = Duration::from_millis(200);

#[derive(Default)]
pub(crate) struct SessionState {
    pub(crate) pending: HashMap<String, PendingInteraction>,
    pub(crate) cached_changes: HashMap<String, Vec<FileChangeEntry>>,
    pub(crate) active_turn: Option<String>,
    pub(crate) last_completed_turn: Option<String>,
    pub(crate) in_flight_turn_start: Option<String>,
    pub(crate) reader_closed: bool,
}

pub(crate) struct SharedState {
    pub(crate) writer: SharedNdjsonWriter<ChildStdin>,
    pub(crate) rpc: RpcCorrelator,
    pub(crate) state: Mutex<SessionState>,
    pub(crate) stderr_tail: StderrTail,
    pub(crate) expect_schema: AtomicBool,
    pub(crate) submitting: AtomicBool,
}

struct SubmitGuard<'a>(&'a AtomicBool);
impl Drop for SubmitGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

fn extract_turn_id(res: &Value) -> Option<String> {
    res.get("turn")
        .and_then(|t| json_str(t, &["id"]))
        .or_else(|| json_str(res, &["turnId"]))
        .map(str::to_owned)
}

impl SharedState {
    pub(crate) async fn write_frame(&self, frame: &Value) -> Result<(), DriverError> {
        self.writer.write_json(frame).await
    }

    pub(crate) async fn send_rpc(&self, method: &str, params: Value) -> Result<Value, DriverError> {
        match self
            .rpc
            .call_raw(method, RPC_TIMEOUT, |id| async move {
                self.write_frame(&json!({ "id": id, "method": method, "params": params }))
                    .await
            })
            .await?
        {
            Ok(val) => Ok(val),
            Err(err) => Err(classify_rpc_error(method, &err)),
        }
    }
}

pub(crate) struct ReaderContext {
    pub(crate) shared: Arc<SharedState>,
    pub(crate) event_tx: EventSender,
    pub(crate) workspace: PathBuf,
    pub(crate) access: AccessMode,
    pub(crate) policy: ApprovalPolicy,
}

impl ReaderContext {
    async fn emit(&self, ev: NormalizedEvent) {
        let _ = self.event_tx.send(ev).await;
    }
}

/// Active `codex app-server --stdio` session.
pub struct CodexSession {
    pub(crate) provider_session_id: String,
    pub(crate) session_caps: SessionCapabilities,
    pub(crate) session_effort: Option<String>,
    pub(crate) session_schema: Option<Value>,
    pub(crate) shared: Arc<SharedState>,
    pub(crate) event_tx: EventSender,
    pub(crate) event_rx: Option<EventReceiver>,
    pub(crate) process: SupervisedProcess,
    pub(crate) closed: AtomicBool,
    pub(crate) tasks_joined: AtomicBool,
    pub(crate) tasks: Mutex<Vec<JoinHandle<()>>>,
}

#[async_trait]
impl DriverSession for CodexSession {
    fn provider_session_id(&self) -> &str {
        &self.provider_session_id
    }

    fn session_capabilities(&self) -> SessionCapabilities {
        self.session_caps.clone()
    }

    fn take_events(&mut self) -> Option<EventReceiver> {
        self.event_rx.take()
    }

    async fn send_turn(&self, input: TurnInput) -> Result<TurnAck, DriverError> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(DriverError::ProcessExited("codex session closed".into()));
        }
        let effort_applied = input.effort.as_ref().map(|_| true);
        let effort = input.effort.as_deref().or(self.session_effort.as_deref());
        let schema = input
            .output_schema_override
            .as_ref()
            .or(self.session_schema.as_ref());
        let (rpc_id, pending) = {
            let mut st = self.shared.state.lock().await;
            if st.reader_closed || self.shared.rpc.is_closed() {
                return Err(DriverError::ProcessExited("codex stdout closed".into()));
            }
            if st.active_turn.is_some() || self.shared.submitting.swap(true, Ordering::SeqCst) {
                return Err(DriverError::Cancelled);
            }
            let (id, pending) = self.shared.rpc.register_id();
            st.in_flight_turn_start = Some(pending.key().to_owned());
            self.shared
                .expect_schema
                .store(schema.is_some(), Ordering::SeqCst);
            (id, pending)
        };
        let _submit_guard = SubmitGuard(&self.shared.submitting);
        let params = build_turn_start_params(&self.provider_session_id, &input, effort, schema);
        let frame = json!({ "id": rpc_id, "method": "turn/start", "params": params });
        let rpc_res = match self.shared.write_frame(&frame).await {
            Ok(()) => match pending.wait_raw("turn/start", RPC_TIMEOUT).await {
                Ok(Ok(val)) => Ok(val),
                Ok(Err(err)) => Err(classify_rpc_error("turn/start", &err)),
                Err(err) => Err(err),
            },
            Err(err) => Err(err),
        };
        let res = match rpc_res {
            Ok(val) => val,
            Err(err) => {
                self.shared.state.lock().await.in_flight_turn_start = None;
                return Err(err);
            }
        };
        let turn_id = extract_turn_id(&res)
            .ok_or_else(|| DriverError::Protocol("turn/start missing turn id".into()))?;
        let mut st = self.shared.state.lock().await;
        if st.active_turn.is_none() && st.last_completed_turn.as_deref() != Some(turn_id.as_str()) {
            st.active_turn = Some(turn_id.clone());
        }
        Ok(TurnAck {
            turn_id,
            effort_applied,
        })
    }

    async fn interrupt_turn(&self, turn_id: &str) -> Result<(), DriverError> {
        let p = json!({ "threadId": self.provider_session_id, "turnId": turn_id });
        self.shared.send_rpc("turn/interrupt", p).await?;
        Ok(())
    }

    async fn answer_interaction(&self, a: InteractionAnswer) -> Result<(), DriverError> {
        let pending = {
            let mut st = self.shared.state.lock().await;
            let Some(e) = st.pending.get(&a.interaction_id) else {
                return Err(DriverError::InvalidConfig(format!(
                    "interaction '{}' not pending",
                    a.interaction_id
                )));
            };
            if !e.allowed.contains(&a.decision_id) {
                return Err(DriverError::InvalidConfig(format!(
                    "invalid decision '{}'",
                    a.decision_id
                )));
            }
            st.pending.remove(&a.interaction_id).expect("checked")
        };
        let reply = build_reply(&pending, &a.decision_id, &a.answers, a.payload.as_ref());
        self.shared.write_frame(&reply).await?;
        let _ = self
            .event_tx
            .send(NormalizedEvent::InteractionResolved {
                interaction_id: a.interaction_id,
                turn_id: pending.turn_id,
                decision_id: Some(a.decision_id),
            })
            .await;
        Ok(())
    }

    async fn close(&self) -> Result<ExitProof, DriverError> {
        if !self.closed.swap(true, Ordering::SeqCst) {
            self.shared.writer.try_close();
        }
        let proof = self.process.shutdown(CLOSE_GRACE).await;
        if !self.tasks_joined.swap(true, Ordering::SeqCst) {
            join_or_abort_tasks(&mut *self.tasks.lock().await, TASK_JOIN_TIMEOUT).await;
        }
        Ok(proof)
    }
}

impl Drop for CodexSession {
    fn drop(&mut self) {
        if !self.closed.swap(true, Ordering::SeqCst) {
            self.shared.writer.try_close();
        }
        if !self.tasks_joined.swap(true, Ordering::SeqCst)
            && let Ok(mut tasks) = self.tasks.try_lock()
        {
            for h in tasks.drain(..) {
                h.abort();
            }
        }
    }
}

pub(crate) async fn run_stdout_reader(stdout: ChildStdout, ctx: ReaderContext) {
    run_stdout_reader_with_limit(stdout, ctx, DEFAULT_MAX_LINE_BYTES).await;
}

async fn run_stdout_reader_with_limit<R: AsyncRead + Unpin>(
    stdout: R,
    ctx: ReaderContext,
    max_line_bytes: usize,
) {
    let mut reader = NdjsonReader::with_max_line_bytes(stdout, max_line_bytes);
    loop {
        let line = match reader.next_line().await {
            Ok(Some(line)) => line,
            Ok(None) => break,
            Err(DriverError::Protocol(msg)) => {
                tracing::warn!(driver = DRIVER_ID, error = %msg, "stdout framing error; skipping line");
                continue;
            }
            Err(err) => {
                tracing::warn!(driver = DRIVER_ID, error = %err, "stdout io error");
                break;
            }
        };
        let t = line.trim();
        if t.is_empty() {
            continue;
        }
        let Ok(frame) = parse_jsonrpc_line(t) else {
            tracing::warn!(driver = DRIVER_ID, "malformed json line");
            continue;
        };
        match frame {
            JsonRpcFrame::Response { id, result } => {
                {
                    let mut st = ctx.shared.state.lock().await;
                    if st.in_flight_turn_start.as_deref() == Some(id.as_str()) {
                        st.in_flight_turn_start = None;
                        if let Ok(ref val) = result
                            && let Some(tid) = extract_turn_id(val)
                            && st.last_completed_turn.as_deref() != Some(tid.as_str())
                        {
                            st.active_turn = Some(tid);
                        }
                    }
                }
                ctx.shared.rpc.resolve(&id, result);
            }
            JsonRpcFrame::ServerRequest {
                raw_id,
                key,
                method,
                params,
            } => {
                handle_server_request(&ctx, raw_id, key, &method, &params).await;
            }
            JsonRpcFrame::Notification { method, params } => {
                handle_notification(&ctx, &method, &params).await;
            }
            JsonRpcFrame::Unrecognized(val) => {
                ctx.emit(NormalizedEvent::Unknown {
                    event_type: "unrecognized_frame".into(),
                    payload: Some(val),
                })
                .await;
            }
        }
    }
    ctx.shared.rpc.fail_all();
    let open_turn = {
        let mut st = ctx.shared.state.lock().await;
        st.reader_closed = true;
        st.in_flight_turn_start = None;
        st.pending.clear();
        st.cached_changes.clear();
        let open = st.active_turn.take();
        if let Some(ref tid) = open {
            st.last_completed_turn = Some(tid.clone());
        }
        open
    };
    let reason = ctx
        .shared
        .stderr_tail
        .last_line()
        .or_else(|| Some("codex stdout closed".into()));
    if let Some(turn_id) = open_turn {
        ctx.emit(NormalizedEvent::TurnCompleted {
            turn_id,
            status: TurnTerminalStatus::Failed,
            error: reason.clone(),
        })
        .await;
    }
    ctx.emit(NormalizedEvent::SessionClosed { reason }).await;
}

async fn handle_server_request(
    ctx: &ReaderContext,
    raw_id: Value,
    key: String,
    method: &str,
    params: &Value,
) {
    let (active, cached) = {
        let st = ctx.shared.state.lock().await;
        let c = (method == "item/fileChange/requestApproval")
            .then(|| {
                json_str(params, &["itemId", "item_id"])
                    .and_then(|id| st.cached_changes.get(id).cloned())
            })
            .flatten();
        (st.active_turn.clone(), c)
    };

    let Some((request, pending)) = map_server_request(
        raw_id.clone(),
        key,
        method,
        params,
        active.as_deref(),
        cached,
    ) else {
        let err = json!({ "id": raw_id, "error": { "code": -32601, "message": "unsupported server request" } });
        let _ = ctx.shared.write_frame(&err).await;
        ctx.emit(NormalizedEvent::Unknown {
            event_type: method.into(),
            payload: Some(params.clone()),
        })
        .await;
        return;
    };

    let (iid, tid) = (request.interaction_id.clone(), request.turn_id.clone());
    let ro_perm = ctx.access == AccessMode::ReadOnly
        && matches!(pending.native_kind, NativePendingKind::Permissions(ref p) if requests_filesystem_write(p));
    let mut decision = if ro_perm {
        AutoDecision::Deny {
            reason: "workspace access is read_only".into(),
        }
    } else {
        evaluate_interaction(&request.kind, ctx.access, ctx.policy, &ctx.workspace, false)
    };
    if matches!(decision, AutoDecision::Allow)
        && let Some(root) = json_str(params, &["grantRoot", "grant_root"])
    {
        let chk = InteractionKind::FileChangeApproval {
            changes: vec![FileChangeEntry {
                path: root.into(),
                move_path: None,
                kind: "grant_root".into(),
                unified_diff: None,
            }],
            reason: None,
        };
        decision = evaluate_interaction(&chk, ctx.access, ctx.policy, &ctx.workspace, false);
    }

    match decision {
        AutoDecision::Allow | AutoDecision::Deny { .. } => {
            let did = if matches!(decision, AutoDecision::Allow) {
                "allow_once"
            } else {
                "deny_once"
            };
            ctx.emit(NormalizedEvent::InteractionRequested { request })
                .await;
            let _ = ctx
                .shared
                .write_frame(&build_reply(&pending, did, &BTreeMap::new(), None))
                .await;
            ctx.emit(NormalizedEvent::InteractionResolved {
                interaction_id: iid,
                turn_id: tid,
                decision_id: Some(did.into()),
            })
            .await;
        }
        AutoDecision::Ask => {
            ctx.shared.state.lock().await.pending.insert(iid, pending);
            ctx.emit(NormalizedEvent::InteractionRequested { request })
                .await;
        }
    }
}

async fn handle_notification(ctx: &ReaderContext, method: &str, params: &Value) {
    if method == "serverRequest/resolved" {
        if let Some(key) = params
            .get("requestId")
            .or_else(|| params.get("id"))
            .and_then(rpc_id_key)
        {
            let resolved = {
                let mut st = ctx.shared.state.lock().await;
                let iid = st
                    .pending
                    .iter()
                    .find(|(_, p)| p.key == key)
                    .map(|(k, _)| k.clone());
                iid.map(|id| {
                    let tid = st
                        .pending
                        .remove(&id)
                        .map(|p| p.turn_id)
                        .or_else(|| json_str(params, &["turnId", "turn_id"]).map(Into::into))
                        .unwrap_or_else(|| "unknown".into());
                    (id, tid)
                })
            };
            if let Some((interaction_id, turn_id)) = resolved {
                ctx.emit(NormalizedEvent::InteractionResolved {
                    interaction_id,
                    turn_id,
                    decision_id: None,
                })
                .await;
            }
        }
        return;
    }

    let active = {
        let mut st = ctx.shared.state.lock().await;
        let item = params.get("item").unwrap_or(params);
        let id = json_str(item, &["id", "itemId", "item_id"]);
        match method {
            "item/started" if json_str(item, &["type"]) == Some("fileChange") => {
                if let Some(id) = id {
                    let changes = extract_changes(item);
                    if !changes.is_empty() {
                        st.cached_changes.insert(id.into(), changes);
                    }
                }
            }
            "item/completed" => {
                if let Some(id) = id {
                    st.cached_changes.remove(id);
                }
            }
            "turn/started" => {
                let tid = params
                    .get("turn")
                    .and_then(|t| json_str(t, &["id"]))
                    .or_else(|| json_str(params, &["turnId"]));
                if let Some(t) = tid {
                    st.active_turn = Some(t.into());
                }
            }
            _ => {}
        }
        st.active_turn.clone()
    };

    let expect = ctx.shared.expect_schema.load(Ordering::SeqCst);
    if let Some(event) = map_notification(method, params, active.as_deref(), expect) {
        if let NormalizedEvent::TurnCompleted { ref turn_id, .. } = event {
            let mut st = ctx.shared.state.lock().await;
            st.last_completed_turn = Some(turn_id.clone());
            if st.active_turn.as_deref() == Some(turn_id.as_str()) {
                st.active_turn = None;
            }
            st.cached_changes.clear();
        }
        let _ = ctx.event_tx.send(event).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dolgorae_spi::event_channel;

    #[tokio::test]
    async fn stdout_reader_skips_oversize_line_and_processes_subsequent_frame() {
        let (event_tx, mut event_rx) = event_channel(16);
        let shared = Arc::new(SharedState {
            writer: SharedNdjsonWriter::closed("test stdin closed"),
            rpc: RpcCorrelator::new(),
            state: Mutex::new(SessionState::default()),
            stderr_tail: StderrTail::new(),
            expect_schema: AtomicBool::new(false),
            submitting: AtomicBool::new(false),
        });
        let ctx = ReaderContext {
            shared,
            event_tx,
            workspace: PathBuf::from("/tmp"),
            access: AccessMode::ReadOnly,
            policy: ApprovalPolicy::AutoDeny,
        };

        let oversize = format!("{{\"noise\":\"{}\"}}\n", "x".repeat(200));
        let valid = "{\"method\":\"item/agentMessage/delta\",\"params\":{\"turnId\":\"t1\",\"delta\":\"recovered\"}}\n";
        let stream = format!("{oversize}{valid}");

        run_stdout_reader_with_limit(stream.as_bytes(), ctx, 128).await;

        let mut events = Vec::new();
        while let Some(ev) = event_rx.recv().await {
            events.push(ev);
        }
        assert!(events.iter().any(|e| matches!(
            e,
            NormalizedEvent::TextDelta { turn_id, delta, .. }
                if turn_id == "t1" && delta == "recovered"
        )));
        assert!(matches!(
            events.last(),
            Some(NormalizedEvent::SessionClosed { .. })
        ));
    }
}
