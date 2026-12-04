//! Active `codex app-server --stdio` session lifecycle, NDJSON event pump, and
//! interactive approval evaluation.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use dolgorae_driver_runtime::{
    DEFAULT_MAX_LINE_BYTES, JsonRpcFrame, PendingInteractionTable, RpcCorrelator,
    SharedNdjsonWriter, StderrTail, SupervisedProcess, TurnLifecycleState, join_or_abort_tasks,
    json_str, read_jsonrpc_stream, rpc_id_key,
};
use dolgorae_spi::*;
use serde_json::{Value, json};
use tokio::io::AsyncRead;
use tokio::process::{ChildStdin, ChildStdout};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

use crate::DRIVER_ID;
use crate::launch::CLOSE_GRACE;
use crate::protocol::{NativePendingKind, PendingState, build_reply, build_turn_start_params};
use crate::translate::{
    classify_rpc_error, extract_changes, map_notification, map_server_request,
    requests_filesystem_write,
};

const RPC_TIMEOUT: Duration = Duration::from_secs(30);
const TASK_JOIN_TIMEOUT: Duration = Duration::from_millis(200);

#[derive(Default)]
pub(crate) struct SessionState {
    pub(crate) pending: PendingInteractionTable<PendingState>,
    pub(crate) cached_changes: HashMap<String, Vec<FileChangeEntry>>,
    pub(crate) turns: TurnLifecycleState,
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
    pub(crate) allowed_mcp_servers: Vec<String>,
    pub(crate) expect_schema: AtomicBool,
    pub(crate) submitting: AtomicBool,
}

struct SubmitGuard<'a>(&'a AtomicBool);
impl Drop for SubmitGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

fn turn_id_from(value: &Value) -> Option<String> {
    value
        .get("turn")
        .and_then(|t| json_str(t, &["id"]))
        .or_else(|| json_str(value, &["turnId"]))
        .map(str::to_owned)
}

impl SharedState {
    pub(crate) async fn write_frame(&self, frame: &Value) -> Result<(), DriverError> {
        self.writer.write_json(frame).await
    }

    pub(crate) async fn send_rpc(&self, method: &str, params: Value) -> Result<Value, DriverError> {
        let req = |id| async move {
            let frame = json!({ "id": id, "method": method, "params": params });
            self.write_frame(&frame).await
        };
        let raw = self.rpc.call_raw(method, RPC_TIMEOUT, req).await?;
        raw.map_err(|err| classify_rpc_error(method, &err))
    }

    async fn emit(&self, event: NormalizedEvent) {
        let _ = self.event_tx.send(event).await;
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

impl CodexSession {
    fn close_stdin(&self) {
        if !self.closed.swap(true, Ordering::SeqCst) {
            self.shared.writer.try_close();
        }
    }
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
        let effort = input.effort.as_deref().or(self.session_effort.as_deref());
        let schema = input
            .output_schema_override
            .as_ref()
            .or(self.session_schema.as_ref());
        let (rpc_id, pending) = {
            let mut st = self.shared.state.lock().await;
            if st.turns.reader_closed || self.shared.rpc.is_closed() {
                return Err(DriverError::ProcessExited("codex stdout closed".into()));
            }
            if st.turns.active_turn.is_some() || self.shared.submitting.swap(true, Ordering::SeqCst)
            {
                return Err(DriverError::Cancelled);
            }
            let (id, wait) = self.shared.rpc.register_id();
            st.turns.in_flight_start = Some(wait.key().to_owned());
            self.shared
                .expect_schema
                .store(schema.is_some(), Ordering::SeqCst);
            (id, wait)
        };
        let _guard = SubmitGuard(&self.shared.submitting);
        let params = build_turn_start_params(&self.provider_session_id, &input, effort, schema);
        let frame = json!({ "id": rpc_id, "method": "turn/start", "params": params });
        let rpc_res = match self.shared.write_frame(&frame).await {
            Ok(()) => pending
                .wait_raw("turn/start", RPC_TIMEOUT)
                .await
                .and_then(|res| res.map_err(|err| classify_rpc_error("turn/start", &err))),
            Err(err) => Err(err),
        };
        let res = match rpc_res {
            Ok(val) => val,
            Err(err) => {
                self.shared.state.lock().await.turns.in_flight_start = None;
                return Err(err);
            }
        };
        let turn_id = turn_id_from(&res)
            .ok_or_else(|| DriverError::Protocol("turn/start missing turn id".into()))?;
        let mut st = self.shared.state.lock().await;
        st.turns.activate_if_open(turn_id.clone());
        Ok(TurnAck {
            turn_id,
            effort_applied,
        })
    }

    async fn interrupt_turn(&self, turn_id: &str) -> Result<(), DriverError> {
        let params = json!({ "threadId": self.provider_session_id, "turnId": turn_id });
        self.shared.send_rpc("turn/interrupt", params).await?;
        Ok(())
    }

    async fn answer_interaction(&self, answer: InteractionAnswer) -> Result<(), DriverError> {
        let pending = {
            let mut st = self.shared.state.lock().await;
            st.pending
                .take_valid(&answer.interaction_id, &answer.decision_id)?
        };
        let reply = build_reply(
            &pending.state,
            &answer.decision_id,
            &answer.answers,
            answer.payload.as_ref(),
        );
        self.shared.write_frame(&reply).await?;
        let ev = NormalizedEvent::interaction_resolved(
            answer.interaction_id,
            pending.turn_id,
            Some(answer.decision_id),
        );
        self.shared.emit(ev).await;
        Ok(())
    }

    async fn close(&self) -> Result<ExitProof, DriverError> {
        self.close_stdin();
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
        self.close_stdin();
        if let Ok(mut tasks) = self.tasks.try_lock() {
            tasks.drain(..).for_each(|handle| handle.abort());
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
    read_jsonrpc_stream(stdout, max_line_bytes, DRIVER_ID, |frame| {
        let shared = Arc::clone(&shared);
        async move { dispatch_frame(&shared, frame).await }
    })
    .await;

    shared.rpc.fail_all();
    let open_turn = {
        let mut st = shared.state.lock().await;
        st.pending.clear();
        st.cached_changes.clear();
        st.turns.on_reader_closed()
    };
    let reason = shared
        .stderr_tail
        .last_line()
        .or_else(|| Some("codex stdout closed".into()));
    if let Some(tid) = open_turn {
        let ev = NormalizedEvent::turn_completed(tid, TurnTerminalStatus::Failed, reason.clone());
        shared.emit(ev).await;
    }
    shared.emit(NormalizedEvent::SessionClosed { reason }).await;
}

async fn dispatch_frame(shared: &SharedState, frame: JsonRpcFrame) {
    match frame {
        JsonRpcFrame::Response { id, result } => {
            let tid = result.as_ref().ok().and_then(turn_id_from);
            let mut st = shared.state.lock().await;
            st.turns.record_start_response(&id, tid);
            drop(st);
            shared.rpc.resolve(&id, result);
        }
        JsonRpcFrame::ServerRequest {
            raw_id,
            key,
            method,
            params,
        } => {
            handle_server_request(shared, raw_id, key, &method, &params).await;
        }
        JsonRpcFrame::Notification { method, params } => {
            handle_notification(shared, &method, &params).await;
        }
        JsonRpcFrame::Unrecognized(val) => {
            shared
                .emit(NormalizedEvent::unknown("unrecognized_frame", Some(val)))
                .await;
        }
    }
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
        let item_id = (method == "item/fileChange/requestApproval")
            .then(|| json_str(params, &["itemId", "item_id"]))
            .flatten();
        (
            st.turns.active_turn.clone(),
            item_id.and_then(|id| st.cached_changes.get(id).cloned()),
        )
    };
    let Some((req, pending)) = map_server_request(
        raw_id.clone(),
        key,
        method,
        params,
        active.as_deref(),
        cached,
    ) else {
        let err = json!({ "id": raw_id, "error": { "code": -32601, "message": "unsupported" } });
        let _ = shared.write_frame(&err).await;
        shared
            .emit(NormalizedEvent::unknown(method, Some(params.clone())))
            .await;
        return;
    };
    // `allow` rule (`specs` §13.6): answer approval-only MCP requests silently without
    // surfacing a user interaction or inserting into pending state. URL and form-input
    // elicitations always follow the session's normal approval policy.
    let is_url_elicit = params.get("mode").and_then(Value::as_str) == Some("url");
    if !is_url_elicit && is_mcp_allow_rule_match(&req.kind, &shared.allowed_mcp_servers) {
        let reply = build_reply(&pending.state, "allow_once", &BTreeMap::new(), None);
        let _ = shared.write_frame(&reply).await;
        return;
    }
    let (iid, tid) = (req.interaction_id.clone(), req.turn_id.clone());
    let ro_perm = shared.access == AccessMode::ReadOnly
        && matches!(pending.state.native_kind, NativePendingKind::Permissions(ref p) if requests_filesystem_write(p));
    let mut decision = if ro_perm {
        AutoDecision::Deny {
            reason: "workspace access is read_only".into(),
        }
    } else if is_url_elicit {
        evaluate_interaction(
            &req.kind,
            shared.access,
            shared.policy,
            &shared.workspace,
            false,
        )
    } else {
        evaluate_interaction_with_mcp_allow(
            &req.kind,
            shared.access,
            shared.policy,
            &shared.workspace,
            false,
            &shared.allowed_mcp_servers,
        )
    };
    if matches!(decision, AutoDecision::Allow)
        && let Some(root) = json_str(params, &["grantRoot", "grant_root"])
    {
        let check = InteractionKind::FileChangeApproval {
            changes: vec![FileChangeEntry::new(root, None, "grant_root", None)],
            reason: None,
        };
        decision = evaluate_interaction(
            &check,
            shared.access,
            shared.policy,
            &shared.workspace,
            false,
        );
    }
    match decision {
        AutoDecision::Allow | AutoDecision::Deny { .. } => {
            let did = if matches!(decision, AutoDecision::Allow) {
                "allow_once"
            } else {
                "deny_once"
            };
            shared
                .emit(NormalizedEvent::InteractionRequested { request: req })
                .await;
            let reply = build_reply(&pending.state, did, &BTreeMap::new(), None);
            let _ = shared.write_frame(&reply).await;
            let ev = NormalizedEvent::interaction_resolved(iid, tid, Some(did.into()));
            shared.emit(ev).await;
        }
        AutoDecision::Ask => {
            shared.state.lock().await.pending.insert(iid, pending);
            shared
                .emit(NormalizedEvent::InteractionRequested { request: req })
                .await;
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
            let fallback = json_str(params, &["turnId", "turn_id"]).unwrap_or("unknown");
            let mut st = shared.state.lock().await;
            let resolved = st.pending.resolve_by_wire_key(&key, fallback);
            drop(st);
            if let Some((iid, tid)) = resolved {
                shared
                    .emit(NormalizedEvent::interaction_resolved(iid, tid, None))
                    .await;
            }
        }
        return;
    }
    let active = {
        let mut st = shared.state.lock().await;
        let item = params.get("item").unwrap_or(params);
        let id = json_str(item, &["id", "itemId", "item_id"]);
        if method == "item/started" && json_str(item, &["type"]) == Some("fileChange") {
            if let Some(id) = id {
                let changes = extract_changes(item);
                if !changes.is_empty() {
                    st.cached_changes.insert(id.into(), changes);
                }
            }
        } else if method == "item/completed" {
            if let Some(id) = id {
                st.cached_changes.remove(id);
            }
        } else if method == "turn/started"
            && let Some(tid) = turn_id_from(params)
        {
            st.turns.active_turn = Some(tid);
        }
        st.turns.active_turn.clone()
    };
    let expect_schema = shared.expect_schema.load(Ordering::SeqCst);
    if let Some(event) = map_notification(method, params, active.as_deref(), expect_schema) {
        if let NormalizedEvent::TurnCompleted { ref turn_id, .. } = event {
            let mut st = shared.state.lock().await;
            st.turns.on_turn_completed(turn_id);
            st.cached_changes.clear();
        }
        shared.emit(event).await;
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
            allowed_mcp_servers: Vec::new(),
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
            NormalizedEvent::TextDelta { turn_id, delta, .. } if turn_id == "t1" && delta == "recovered"
        )));
        assert!(matches!(
            events.last(),
            Some(NormalizedEvent::SessionClosed { .. })
        ));
    }
}
