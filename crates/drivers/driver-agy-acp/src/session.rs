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
    TurnAck, TurnInput, TurnTerminalStatus, UsageMetrics, evaluate_interaction,
};
use serde_json::{Value, json};
use tokio::io::AsyncRead;
use tokio::process::{ChildStdin, ChildStdout};
use tokio::sync::{Mutex as AsyncMutex, OnceCell};
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::DRIVER_ID;
use crate::launch::CLOSE_GRACE;
use crate::protocol::{PendingPerm, build_turn_prompt_text, format_rpc_error, perm_outcome};
use crate::translate::{
    extract_usage_metrics, map_session_update, map_stop_reason, parse_permission_request,
};

pub(crate) const RPC_TIMEOUT: Duration = Duration::from_secs(30);
const CLOSE_RPC_TIMEOUT: Duration = Duration::from_millis(500);
const TASK_JOIN_TIMEOUT: Duration = Duration::from_millis(200);

pub(crate) struct ActiveTurn {
    pub(crate) turn_id: String,
    pub(crate) prompt_rpc_key: String,
    pub(crate) accumulated_text: String,
}

pub(crate) struct SessionShared {
    pub(crate) writer: SharedNdjsonWriter<ChildStdin>,
    pub(crate) rpc: RpcCorrelator,
    pub(crate) pending: StdMutex<HashMap<String, PendingPerm>>,
    pub(crate) active_turn: StdMutex<Option<ActiveTurn>>,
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

    async fn emit(&self, event: NormalizedEvent) {
        let _ = self.event_tx.send(event).await;
    }

    async fn reply_result(&self, id: Value, result: Value) -> Result<(), DriverError> {
        self.write_frame(&json!({"jsonrpc": "2.0", "id": id, "result": result}))
            .await
    }

    async fn emit_resolved(
        &self,
        interaction_id: String,
        turn_id: String,
        decision_id: Option<String>,
    ) {
        self.emit(NormalizedEvent::InteractionResolved {
            interaction_id,
            turn_id,
            decision_id,
        })
        .await;
    }

    pub(crate) async fn set_effort(&self, sid: &str, effort: &str) -> Result<(), DriverError> {
        let p = json!({"sessionId": sid, "configId": "thought_level", "value": effort});
        self.send_rpc("session/set_config_option", p, RPC_TIMEOUT)
            .await?;
        Ok(())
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
            Err(err) => Err(DriverError::Protocol(format_rpc_error(&err))),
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
///
/// ACP executes without an OS command sandbox (`os_sandboxed = false`):
/// `AccessMode::ReadOnly` switches the agent to an advertised read-only/ask
/// mode (`read-only`/`read_only`/`ask`/`default`, never `plan`/`auto`/`accept-edits`)
/// via `session/set_mode` (failing closed if none is advertised), hard-denies
/// `FileChangeApproval` and mode-switching requests under every policy, and
/// leaves user-level Agy permission settings ("per your permission settings")
/// as a residual risk backed by driver-side `evaluate_interaction` hard-deny.
/// `AutoApproveScoped` denies commands and never falls back to `allow_always`.
pub struct AgySession {
    pub(crate) provider_session_id: String,
    pub(crate) supports_close: bool,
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
        if let Some(effort) = input.effort.as_deref() {
            self.shared
                .set_effort(&self.provider_session_id, effort)
                .await?;
        }

        let turn_id = Uuid::now_v7().to_string();
        let rpc_id = self.shared.rpc.next_id();
        {
            let mut active = self.shared.turn();
            if active.is_some() {
                return Err(DriverError::InvalidConfig(
                    "another turn is already active".to_owned(),
                ));
            }
            *active = Some(ActiveTurn {
                turn_id: turn_id.clone(),
                prompt_rpc_key: rpc_id.to_string(),
                accumulated_text: String::new(),
            });
        }

        self.shared
            .emit(NormalizedEvent::TurnStarted {
                turn_id: turn_id.clone(),
            })
            .await;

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
            let mut active = self.shared.turn();
            if active.as_ref().is_some_and(|t| t.turn_id == turn_id) {
                *active = None;
            }
            return Err(err);
        }
        Ok(TurnAck::new(turn_id))
    }

    async fn interrupt_turn(&self, _turn_id: &str) -> Result<(), DriverError> {
        if self.shared.closed.load(Ordering::Acquire) || self.shared.rpc.is_closed() {
            return Err(DriverError::ProcessExited("session is closed".to_owned()));
        }
        let notif = json!({
            "jsonrpc": "2.0",
            "method": "session/cancel",
            "params": {"sessionId": self.provider_session_id},
        });
        self.shared.write_frame(&notif).await?;

        let drained: Vec<PendingPerm> = self.shared.pending().drain().map(|(_, v)| v).collect();
        for p in drained {
            let _ = self
                .shared
                .reply_result(p.native_rpc_id, perm_outcome(None))
                .await;
            self.shared
                .emit_resolved(p.interaction_id, p.turn_id, None)
                .await;
        }
        Ok(())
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
            .emit_resolved(answer.interaction_id, turn_id, decision_id)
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

    let orphaned = shared.turn().take();
    if let Some(turn) = orphaned {
        shared
            .emit(NormalizedEvent::TurnCompleted {
                turn_id: turn.turn_id,
                status: TurnTerminalStatus::Failed,
                error: reason.clone(),
            })
            .await;
    }
    shared.emit(NormalizedEvent::SessionClosed { reason }).await;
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
                .emit(NormalizedEvent::Unknown {
                    event_type: "acp.unrecognized_frame".to_owned(),
                    payload: Some(val),
                })
                .await;
        }
    }
}

async fn handle_rpc_response(shared: &SessionShared, id: &str, result: Result<Value, Value>) {
    let completed = {
        let mut active = shared.turn();
        active
            .as_ref()
            .is_some_and(|t| t.prompt_rpc_key == id)
            .then(|| active.take())
            .flatten()
    };

    if let Some(turn) = completed {
        match result {
            Err(err_val) => {
                shared
                    .emit(NormalizedEvent::TurnCompleted {
                        turn_id: turn.turn_id,
                        status: TurnTerminalStatus::Failed,
                        error: Some(format_rpc_error(&err_val)),
                    })
                    .await;
            }
            Ok(res) => {
                if !turn.accumulated_text.is_empty() {
                    shared
                        .emit(NormalizedEvent::AssistantMessage {
                            turn_id: turn.turn_id.clone(),
                            item_id: None,
                            text: turn.accumulated_text,
                            structured_output: None,
                        })
                        .await;
                }
                if res.get("usage").is_some() {
                    let m = extract_usage_metrics(&res);
                    if m != UsageMetrics::default() {
                        shared
                            .emit(NormalizedEvent::Usage {
                                turn_id: Some(turn.turn_id.clone()),
                                metrics: m,
                            })
                            .await;
                    }
                }
                shared
                    .emit(NormalizedEvent::TurnCompleted {
                        turn_id: turn.turn_id,
                        status: map_stop_reason(json_str(&res, &["stopReason"])),
                        error: None,
                    })
                    .await;
            }
        }
        return;
    }

    shared.rpc.resolve(id, result);
}

async fn handle_notification(shared: &SessionShared, method: &str, params: &Value) {
    let event = if method == "session/update" {
        let mut active = shared.turn();
        match active.as_mut() {
            Some(t) => map_session_update(params, Some(&t.turn_id), Some(&mut t.accumulated_text)),
            None => map_session_update(params, None, None),
        }
    } else {
        NormalizedEvent::Unknown {
            event_type: format!("acp.notification.{method}"),
            payload: Some(params.clone()),
        }
    };
    shared.emit(event).await;
}

async fn handle_server_request(shared: &SessionShared, id: Value, method: &str, params: &Value) {
    if method != "session/request_permission" {
        let reply = json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {"code": -32601, "message": format!("unsupported client method '{method}'")},
        });
        let _ = shared.write_frame(&reply).await;
        shared
            .emit(NormalizedEvent::Unknown {
                event_type: format!("acp.request.{method}"),
                payload: Some(params.clone()),
            })
            .await;
        return;
    }

    let turn_id = shared
        .turn()
        .as_ref()
        .map(|t| t.turn_id.clone())
        .unwrap_or_default();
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
    let request = InteractionRequest {
        interaction_id: interaction_id.clone(),
        turn_id: turn_id.clone(),
        kind: parsed.kind,
        original_kind: parsed.original_kind,
        title: parsed.title,
        decisions: parsed.decisions,
        protected: false,
        response_schema: None,
        max_response_bytes: None,
    };

    if matches!(decision, AutoDecision::Ask) {
        shared.pending().insert(
            interaction_id,
            PendingPerm {
                interaction_id: request.interaction_id.clone(),
                turn_id,
                native_rpc_id: id,
                option_by_decision: parsed.option_by_decision,
            },
        );
        shared
            .emit(NormalizedEvent::InteractionRequested { request })
            .await;
        return;
    }

    shared
        .emit(NormalizedEvent::InteractionRequested { request })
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
        .emit_resolved(interaction_id, turn_id, decision_id)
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
            effective_settings: EffectiveSettings::default(),
            events: Some(event_rx),
            shared: Arc::clone(&shared),
            process,
            close_rpc_done: OnceCell::new(),
            tasks: AsyncMutex::new(Vec::new()),
        };

        // Hold SharedNdjsonWriter's async lock in an undrained pipe write so send_rpc
        // cannot acquire the writer before CLOSE_RPC_TIMEOUT elapses.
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
}
