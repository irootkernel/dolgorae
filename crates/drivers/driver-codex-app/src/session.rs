//! Active `codex app-server --stdio` session lifecycle, NDJSON event pump, and
//! interactive approval evaluation.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use dolgorae_driver_runtime::{json_str as js, *};
use dolgorae_spi::{NormalizedEvent as Ev, *};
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
    pub(crate) event_tx: EventSender,
    pub(crate) workspace: PathBuf,
    pub(crate) access: AccessMode,
    pub(crate) policy: ApprovalPolicy,
    pub(crate) expect_schema: AtomicBool,
    pub(crate) submitting: AtomicBool,
}

struct SubmitGuard<'a>(&'a AtomicBool);
impl Drop for SubmitGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

fn turn_id_from(res: &Value) -> Option<String> {
    res.get("turn")
        .and_then(|t| js(t, &["id"]))
        .or_else(|| js(res, &["turnId"]))
        .map(str::to_owned)
}

impl SharedState {
    pub(crate) async fn write_frame(&self, frame: &Value) -> Result<(), DriverError> {
        self.writer.write_json(frame).await
    }

    pub(crate) async fn send_rpc(&self, method: &str, params: Value) -> Result<Value, DriverError> {
        let req = |id| async move {
            self.write_frame(&json!({ "id": id, "method": method, "params": params }))
                .await
        };
        let raw = self.rpc.call_raw(method, RPC_TIMEOUT, req).await?;
        raw.map_err(|e| classify_rpc_error(method, &e))
    }

    async fn emit(&self, ev: Ev) {
        let _ = self.event_tx.send(ev).await;
    }
}

/// Active `codex app-server --stdio` session.
pub struct CodexSession {
    pub(crate) provider_session_id: String,
    pub(crate) session_caps: SessionCapabilities,
    pub(crate) effective_settings: EffectiveSettings,
    pub(crate) session_effort: Option<String>,
    pub(crate) session_schema: Option<Value>,
    pub(crate) shared: Arc<SharedState>,
    pub(crate) event_rx: Option<EventReceiver>,
    pub(crate) process: SupervisedProcess,
    pub(crate) closed: AtomicBool,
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

    fn effective_settings(&self) -> EffectiveSettings {
        self.effective_settings.clone()
    }

    fn take_events(&mut self) -> Option<EventReceiver> {
        self.event_rx.take()
    }

    async fn send_turn(&self, input: TurnInput) -> Result<TurnAck, DriverError> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(DriverError::ProcessExited("codex session closed".into()));
        }
        let effort_applied = input.effort.as_ref().map(|_| true);
        let eff = input.effort.as_deref().or(self.session_effort.as_deref());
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
            let (id, p) = self.shared.rpc.register_id();
            st.in_flight_turn_start = Some(p.key().to_owned());
            self.shared
                .expect_schema
                .store(schema.is_some(), Ordering::SeqCst);
            (id, p)
        };
        let _guard = SubmitGuard(&self.shared.submitting);
        let params = build_turn_start_params(&self.provider_session_id, &input, eff, schema);
        let frame = json!({ "id": rpc_id, "method": "turn/start", "params": params });
        let rpc_res = match self.shared.write_frame(&frame).await {
            Ok(()) => pending
                .wait_raw("turn/start", RPC_TIMEOUT)
                .await
                .and_then(|r| r.map_err(|e| classify_rpc_error("turn/start", &e))),
            Err(e) => Err(e),
        };
        let res = match rpc_res {
            Ok(v) => v,
            Err(e) => {
                self.shared.state.lock().await.in_flight_turn_start = None;
                return Err(e);
            }
        };
        let turn_id = turn_id_from(&res)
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
                let m = format!("interaction '{}' not pending", a.interaction_id);
                return Err(DriverError::InvalidConfig(m));
            };
            if !e.allowed.contains(&a.decision_id) {
                let m = format!("invalid decision '{}'", a.decision_id);
                return Err(DriverError::InvalidConfig(m));
            }
            st.pending.remove(&a.interaction_id).expect("checked")
        };
        let reply = build_reply(&pending, &a.decision_id, &a.answers, a.payload.as_ref());
        self.shared.write_frame(&reply).await?;
        let ev = Ev::interaction_resolved(a.interaction_id, pending.turn_id, Some(a.decision_id));
        self.shared.emit(ev).await;
        Ok(())
    }

    async fn close(&self) -> Result<ExitProof, DriverError> {
        if !self.closed.swap(true, Ordering::SeqCst) {
            self.shared.writer.try_close();
        }
        let proof = self.process.shutdown(CLOSE_GRACE).await;
        let mut tasks = self.tasks.lock().await;
        if !tasks.is_empty() {
            join_or_abort_tasks(&mut tasks, TASK_JOIN_TIMEOUT).await;
        }
        Ok(proof)
    }
}

impl Drop for CodexSession {
    fn drop(&mut self) {
        if !self.closed.swap(true, Ordering::SeqCst) {
            self.shared.writer.try_close();
        }
        if let Ok(mut tasks) = self.tasks.try_lock() {
            tasks.drain(..).for_each(|h| h.abort());
        }
    }
}

pub(crate) async fn run_stdout_reader(stdout: ChildStdout, shared: Arc<SharedState>) {
    run_stdout_reader_with_limit(stdout, shared, DEFAULT_MAX_LINE_BYTES).await;
}

async fn run_stdout_reader_with_limit<R: AsyncRead + Unpin>(
    stdout: R,
    shared: Arc<SharedState>,
    max_line_bytes: usize,
) {
    let mut reader = NdjsonReader::with_max_line_bytes(stdout, max_line_bytes);
    loop {
        let line = match reader.next_line().await {
            Ok(Some(l)) => l,
            Ok(None) => break,
            Err(DriverError::Protocol(m)) => {
                tracing::warn!(driver = DRIVER_ID, error = %m, "stdout framing error");
                continue;
            }
            Err(e) => {
                tracing::warn!(driver = DRIVER_ID, error = %e, "stdout io error");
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
                let mut st = shared.state.lock().await;
                if st.in_flight_turn_start.as_deref() == Some(id.as_str()) {
                    st.in_flight_turn_start = None;
                    if let Ok(ref v) = result
                        && let Some(tid) = turn_id_from(v)
                        && st.last_completed_turn.as_deref() != Some(tid.as_str())
                    {
                        st.active_turn = Some(tid);
                    }
                }
                drop(st);
                shared.rpc.resolve(&id, result);
            }
            JsonRpcFrame::ServerRequest {
                raw_id,
                key,
                method,
                params,
            } => {
                handle_server_request(&shared, raw_id, key, &method, &params).await;
            }
            JsonRpcFrame::Notification { method, params } => {
                handle_notification(&shared, &method, &params).await;
            }
            JsonRpcFrame::Unrecognized(v) => {
                shared
                    .emit(Ev::unknown("unrecognized_frame", Some(v)))
                    .await;
            }
        }
    }
    shared.rpc.fail_all();
    let open = {
        let mut st = shared.state.lock().await;
        (st.reader_closed, st.in_flight_turn_start) = (true, None);
        st.pending.clear();
        st.cached_changes.clear();
        let open = st.active_turn.take();
        if let Some(ref tid) = open {
            st.last_completed_turn = Some(tid.clone());
        }
        open
    };
    let tail = shared.stderr_tail.last_line();
    let reason = tail.or_else(|| Some("codex stdout closed".into()));
    if let Some(tid) = open {
        shared
            .emit(Ev::turn_completed(
                tid,
                TurnTerminalStatus::Failed,
                reason.clone(),
            ))
            .await;
    }
    shared.emit(Ev::SessionClosed { reason }).await;
}

async fn handle_server_request(
    shared: &SharedState,
    raw_id: Value,
    key: String,
    method: &str,
    params: &Value,
) {
    let (active, cached) = {
        let st = shared.state.lock().await;
        let id = (method == "item/fileChange/requestApproval")
            .then(|| js(params, &["itemId", "item_id"]))
            .flatten();
        (
            st.active_turn.clone(),
            id.and_then(|i| st.cached_changes.get(i).cloned()),
        )
    };
    let mapped = map_server_request(
        raw_id.clone(),
        key,
        method,
        params,
        active.as_deref(),
        cached,
    );
    let Some((req, pending)) = mapped else {
        let err = json!({ "id": raw_id, "error": { "code": -32601, "message": "unsupported" } });
        let _ = shared.write_frame(&err).await;
        shared.emit(Ev::unknown(method, Some(params.clone()))).await;
        return;
    };
    let (iid, tid) = (req.interaction_id.clone(), req.turn_id.clone());
    let ro_perm = shared.access == AccessMode::ReadOnly
        && matches!(pending.native_kind, NativePendingKind::Permissions(ref p) if requests_filesystem_write(p));
    let mut dec = if ro_perm {
        AutoDecision::Deny {
            reason: "workspace access is read_only".into(),
        }
    } else {
        evaluate_interaction(
            &req.kind,
            shared.access,
            shared.policy,
            &shared.workspace,
            false,
        )
    };
    if matches!(dec, AutoDecision::Allow)
        && let Some(rt) = js(params, &["grantRoot", "grant_root"])
    {
        let entry = FileChangeEntry::new(rt, None, "grant_root", None);
        let chk = InteractionKind::FileChangeApproval {
            changes: vec![entry],
            reason: None,
        };
        dec = evaluate_interaction(&chk, shared.access, shared.policy, &shared.workspace, false);
    }
    match dec {
        AutoDecision::Allow | AutoDecision::Deny { .. } => {
            let did = if matches!(dec, AutoDecision::Allow) {
                "allow_once"
            } else {
                "deny_once"
            };
            shared.emit(Ev::InteractionRequested { request: req }).await;
            let reply = build_reply(&pending, did, &BTreeMap::new(), None);
            let _ = shared.write_frame(&reply).await;
            shared
                .emit(Ev::interaction_resolved(iid, tid, Some(did.into())))
                .await;
        }
        AutoDecision::Ask => {
            shared.state.lock().await.pending.insert(iid, pending);
            shared.emit(Ev::InteractionRequested { request: req }).await;
        }
    }
}

async fn handle_notification(shared: &SharedState, method: &str, params: &Value) {
    if method == "serverRequest/resolved" {
        let key = params
            .get("requestId")
            .or_else(|| params.get("id"))
            .and_then(rpc_id_key);
        if let Some(key) = key {
            let mut st = shared.state.lock().await;
            let iid = st
                .pending
                .iter()
                .find(|(_, p)| p.key == key)
                .map(|(k, _)| k.clone());
            let resolved = iid.map(|id| {
                let fb = js(params, &["turnId", "turn_id"]).unwrap_or("unknown");
                let tid = st
                    .pending
                    .remove(&id)
                    .map_or_else(|| fb.into(), |p| p.turn_id);
                (id, tid)
            });
            drop(st);
            if let Some((iid, tid)) = resolved {
                shared.emit(Ev::interaction_resolved(iid, tid, None)).await;
            }
        }
        return;
    }
    let active = {
        let mut st = shared.state.lock().await;
        let item = params.get("item").unwrap_or(params);
        let id = js(item, &["id", "itemId", "item_id"]);
        if method == "item/started" && js(item, &["type"]) == Some("fileChange") {
            if let Some(id) = id {
                let ch = extract_changes(item);
                if !ch.is_empty() {
                    st.cached_changes.insert(id.into(), ch);
                }
            }
        } else if method == "item/completed" {
            if let Some(id) = id {
                st.cached_changes.remove(id);
            }
        } else if method == "turn/started"
            && let Some(t) = turn_id_from(params)
        {
            st.active_turn = Some(t);
        }
        st.active_turn.clone()
    };
    let expect = shared.expect_schema.load(Ordering::SeqCst);
    if let Some(ev) = map_notification(method, params, active.as_deref(), expect) {
        if let Ev::TurnCompleted { ref turn_id, .. } = ev {
            let mut st = shared.state.lock().await;
            st.last_completed_turn = Some(turn_id.clone());
            if st.active_turn.as_deref() == Some(turn_id.as_str()) {
                st.active_turn = None;
            }
            st.cached_changes.clear();
        }
        shared.emit(ev).await;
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
            event_tx,
            workspace: PathBuf::from("/tmp"),
            access: AccessMode::ReadOnly,
            policy: ApprovalPolicy::AutoDeny,
            expect_schema: AtomicBool::new(false),
            submitting: AtomicBool::new(false),
        });
        let oversize = format!("{{\"noise\":\"{}\"}}\n", "x".repeat(200));
        let valid = "{\"method\":\"item/agentMessage/delta\",\"params\":{\"turnId\":\"t1\",\"delta\":\"recovered\"}}\n";
        run_stdout_reader_with_limit(format!("{oversize}{valid}").as_bytes(), shared, 128).await;

        let mut events = Vec::new();
        while let Some(ev) = event_rx.recv().await {
            events.push(ev);
        }
        assert!(events.iter().any(|e| matches!(
            e,
            Ev::TextDelta { turn_id, delta, .. } if turn_id == "t1" && delta == "recovered"
        )));
        assert!(matches!(events.last(), Some(Ev::SessionClosed { .. })));
    }
}
