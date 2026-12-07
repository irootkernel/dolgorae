//! Active Claude Code `stream-json` subprocess session lifecycle and event pump.
//!
//! ## Process Group Teardown & `setsid` Caveat
//!
//! The child runs in its own process group (`SupervisedProcess` via
//! `dolgorae-driver-runtime::spawn_process_group`). `close()` closes stdin,
//! awaits shared `SupervisedProcess::shutdown` (`SIGTERM` -> grace -> `SIGKILL`
//! and `PGID` emptiness check) returning a real `ExitProof` to concurrent and
//! idempotent callers, joins/aborts background tasks, and removes the `0600`/`0700`
//! MCP config. `Drop` never blocks: it removes the MCP config, closes stdin,
//! aborts tasks, and delegates PGID teardown to `SupervisedProcess`'s single
//! shared background reaper thread. Descendants calling `setsid()` escape the
//! process group.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use dolgorae_driver_runtime::{
    DEFAULT_MAX_LINE_BYTES, NdjsonReader, SharedNdjsonWriter, StderrTail, SupervisedProcess,
    join_or_abort_tasks, json_str,
};
use dolgorae_spi::{
    AccessMode, ApprovalPolicy, AutoDecision, DriverError, DriverSession, EffectiveSettings,
    EventReceiver, EventSender, ExitProof, InteractionAnswer, NormalizedEvent, TurnAck, TurnInput,
    evaluate_interaction,
};
use serde_json::{Map, Value};
use tokio::process::{ChildStdin, ChildStdout};
use tokio::sync::{Mutex as AsyncMutex, oneshot};
use tokio::task::JoinHandle;
use tracing::{debug, warn};
use uuid::Uuid;

use crate::launch::{CLOSE_GRACE, McpConfigGuard};
use crate::protocol::{
    ALLOW_ONCE, CANCEL, DENY_ONCE, DENY_SESSION, encode_allow_response, encode_control_request,
    encode_deny_response, encode_error_control_response, encode_user_turn, parse_stream_text_delta,
};
use crate::translate::{
    build_interaction_request, parse_assistant_blocks, parse_result_events, parse_user_tool_results,
};

const TASK_JOIN_TIMEOUT: Duration = Duration::from_millis(200);

pub(crate) fn lock_std<T>(m: &StdMutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

pub(crate) struct PendingInteraction {
    pub(crate) interaction_id: String,
    pub(crate) native_id: String,
    pub(crate) turn_id: String,
    pub(crate) original_input: Value,
}

#[derive(Default)]
pub(crate) struct ActiveTurn {
    pub(crate) turn_id: String,
    pub(crate) streamed_text: String,
    pub(crate) assistant_text: String,
    pub(crate) interrupted: bool,
    pub(crate) tool_names: HashMap<String, String>,
}

pub(crate) struct InitHandshake {
    pub(crate) request_id: String,
    pub(crate) responder: Option<oneshot::Sender<Result<Option<String>, String>>>,
    pub(crate) sid_tx: Option<oneshot::Sender<String>>,
}

pub(crate) struct SharedState {
    pub(crate) writer: SharedNdjsonWriter<ChildStdin>,
    pub(crate) event_tx: EventSender,
    pub(crate) workspace: PathBuf,
    pub(crate) access: AccessMode,
    pub(crate) approval_policy: ApprovalPolicy,
    pub(crate) session_id: StdMutex<String>,
    pub(crate) active_turn: StdMutex<Option<ActiveTurn>>,
    pub(crate) pending: StdMutex<HashMap<String, PendingInteraction>>,
    pub(crate) closed: AtomicBool,
    pub(crate) stderr_tail: StderrTail,
}

impl SharedState {
    async fn emit(&self, event: NormalizedEvent) {
        let _ = self.event_tx.send(event).await;
    }

    pub(crate) async fn write_frame(&self, frame: &Value) -> Result<(), DriverError> {
        self.writer.write_json(frame).await
    }
}

/// Running Claude Code `stream-json` session implementing `DriverSession`.
pub struct ClaudeSession {
    pub(crate) provider_session_id: String,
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

    fn effective_settings(&self) -> EffectiveSettings {
        self.effective_settings.clone()
    }

    fn take_events(&mut self) -> Option<EventReceiver> {
        self.events.take()
    }

    async fn send_turn(&self, input: TurnInput) -> Result<TurnAck, DriverError> {
        if self.shared.closed.load(Ordering::SeqCst) {
            return Err(DriverError::ProcessExited("session closed".to_owned()));
        }
        let turn_id = Uuid::now_v7().to_string();
        let sid = lock_std(&self.shared.session_id).clone();
        *lock_std(&self.shared.active_turn) = Some(ActiveTurn {
            turn_id: turn_id.clone(),
            ..ActiveTurn::default()
        });

        self.shared
            .emit(NormalizedEvent::TurnStarted {
                turn_id: turn_id.clone(),
            })
            .await;

        let frame = encode_user_turn(&sid, &input);
        if let Err(err) = self.shared.write_frame(&frame).await {
            let mut active = lock_std(&self.shared.active_turn);
            if active.as_ref().is_some_and(|t| t.turn_id == turn_id) {
                *active = None;
            }
            return Err(err);
        }
        Ok(TurnAck::new(turn_id))
    }

    async fn interrupt_turn(&self, turn_id: &str) -> Result<(), DriverError> {
        if self.shared.closed.load(Ordering::SeqCst) {
            return Err(DriverError::ProcessExited("session closed".to_owned()));
        }
        if let Some(turn) = lock_std(&self.shared.active_turn).as_mut()
            && turn.turn_id == turn_id
        {
            turn.interrupted = true;
        }
        let frame = encode_control_request(&Uuid::now_v7().to_string(), "interrupt");
        self.shared.write_frame(&frame).await
    }

    async fn answer_interaction(&self, answer: InteractionAnswer) -> Result<(), DriverError> {
        let entry = lock_std(&self.shared.pending).remove(&answer.interaction_id);
        let Some(p) = entry else {
            return Err(DriverError::InvalidConfig(format!(
                "unknown or already resolved interaction_id: {}",
                answer.interaction_id
            )));
        };

        let response = match answer.decision_id.as_str() {
            ALLOW_ONCE => encode_allow_response(&p.native_id, &p.original_input),
            DENY_ONCE | DENY_SESSION | CANCEL => {
                encode_deny_response(&p.native_id, "denied by caller")
            }
            other => {
                lock_std(&self.shared.pending).insert(p.interaction_id.clone(), p);
                return Err(DriverError::InvalidConfig(format!(
                    "unsupported decision_id '{other}'"
                )));
            }
        };

        self.shared.write_frame(&response).await?;
        self.shared
            .emit(NormalizedEvent::InteractionResolved {
                interaction_id: answer.interaction_id,
                turn_id: p.turn_id,
                decision_id: Some(answer.decision_id),
            })
            .await;
        Ok(())
    }

    async fn close(&self) -> Result<ExitProof, DriverError> {
        self.shared.closed.store(true, Ordering::SeqCst);
        self.shared.writer.try_close();
        let proof = self.process.shutdown(CLOSE_GRACE).await;
        self.shared.writer.try_close();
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
    let mut read_err = None;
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
                        let ev = NormalizedEvent::Unknown {
                            event_type: "malformed_json".to_owned(),
                            payload: Some(Value::String(trimmed.to_owned())),
                        };
                        shared.emit(ev).await;
                    }
                }
            }
            Ok(None) => break,
            Err(DriverError::Protocol(err)) => {
                warn!(error = %err, "ignoring claude stdout framing error");
                let ev = NormalizedEvent::Unknown {
                    event_type: "framing_error".to_owned(),
                    payload: Some(Value::String(err)),
                };
                shared.emit(ev).await;
            }
            Err(e) => {
                read_err = Some(e.to_string());
                break;
            }
        }
    }

    if let Some(tx) = hs.responder.take() {
        let _ = tx.send(Err("stdout closed before initialize".to_owned()));
    }
    lock_std(&shared.pending).clear();
    let reason = if shared.closed.load(Ordering::SeqCst) {
        "session closed".to_owned()
    } else if let Some(err) = read_err {
        format!("stdout read error: {err}")
    } else if let Some(tail) = shared.stderr_tail.last_line() {
        format!("claude process exited: {tail}")
    } else {
        "claude process exited unexpectedly".to_owned()
    };
    shared
        .emit(NormalizedEvent::SessionClosed {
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
                *lock_std(&shared.session_id) = sid.to_owned();
                if let Some(tx) = hs.sid_tx.take() {
                    let _ = tx.send(sid.to_owned());
                }
            }
        }
        "control_response" => handle_init_response(shared, hs, &frame),
        "control_request" => handle_control_request(shared, frame).await,
        "control_cancel_request" => {
            let removed = json_str(&frame, &["request_id"]).and_then(|nid| {
                let mut map = lock_std(&shared.pending);
                let key = map
                    .iter()
                    .find(|(_, v)| v.native_id == nid)
                    .map(|(k, _)| k.clone())?;
                map.remove(&key)
            });
            if let Some(p) = removed {
                let ev = NormalizedEvent::InteractionResolved {
                    interaction_id: p.interaction_id,
                    turn_id: p.turn_id,
                    decision_id: None,
                };
                shared.emit(ev).await;
            }
        }
        "stream_event" => {
            if let Some((item_id, delta)) = parse_stream_text_delta(&frame) {
                let turn_id = lock_std(&shared.active_turn).as_mut().map(|t| {
                    t.streamed_text.push_str(&delta);
                    t.turn_id.clone()
                });
                if let Some(turn_id) = turn_id {
                    let ev = NormalizedEvent::TextDelta {
                        turn_id,
                        item_id,
                        delta,
                    };
                    shared.emit(ev).await;
                }
            }
        }
        "assistant" => {
            let events = lock_std(&shared.active_turn)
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
            for ev in events {
                shared.emit(ev).await;
            }
        }
        "user" => {
            let events = lock_std(&shared.active_turn)
                .as_ref()
                .map_or_else(Vec::new, |t| {
                    parse_user_tool_results(&frame, &t.turn_id, &t.tool_names)
                });
            for ev in events {
                shared.emit(ev).await;
            }
        }
        "result" => {
            if let Some(sid) = json_str(&frame, &["session_id"]).filter(|s| !s.is_empty()) {
                *lock_std(&shared.session_id) = sid.to_owned();
            }
            let finished = lock_std(&shared.active_turn).take();
            if let Some(t) = finished {
                let fb = if !t.assistant_text.is_empty() {
                    t.assistant_text.as_str()
                } else {
                    t.streamed_text.as_str()
                };
                for ev in parse_result_events(&frame, &t.turn_id, fb, t.interrupted) {
                    shared.emit(ev).await;
                }
            }
        }
        other => {
            debug!(event_type = other, "forwarding unknown claude wire frame");
            let ev = NormalizedEvent::Unknown {
                event_type: other.to_owned(),
                payload: Some(frame),
            };
            shared.emit(ev).await;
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
        let _ = tx.send(Err(msg.to_owned()));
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
        let ev = NormalizedEvent::Unknown {
            event_type: "control_request".to_owned(),
            payload: Some(frame),
        };
        shared.emit(ev).await;
        return;
    }

    let tool_name = json_str(req, &["tool_name"]).unwrap_or("unknown");
    let orig_input = req
        .get("input")
        .cloned()
        .unwrap_or_else(|| Value::Object(Map::new()));
    let reason = json_str(req, &["decision_reason"]).map(str::to_owned);
    let interaction_id = Uuid::now_v7().to_string();
    let turn_id = lock_std(&shared.active_turn)
        .as_ref()
        .map(|t| t.turn_id.clone())
        .unwrap_or_default();
    let spi_req = build_interaction_request(
        interaction_id.clone(),
        turn_id.clone(),
        tool_name,
        &orig_input,
        reason,
    );

    // Claude stream-json runs without an OS sandbox (`os_sandboxed = false`):
    // ReadOnly + Interactive relies on human approval for Bash while hard-denying
    // FileChangeApproval; AutoApproveScoped denies all unsandboxed commands.
    let decision = evaluate_interaction(
        &spi_req.kind,
        shared.access,
        shared.approval_policy,
        &shared.workspace,
        false,
    );

    match decision {
        AutoDecision::Ask => {
            lock_std(&shared.pending).insert(
                interaction_id.clone(),
                PendingInteraction {
                    interaction_id,
                    native_id,
                    turn_id,
                    original_input: orig_input,
                },
            );
            shared
                .emit(NormalizedEvent::InteractionRequested { request: spi_req })
                .await;
        }
        AutoDecision::Allow | AutoDecision::Deny { .. } => {
            shared
                .emit(NormalizedEvent::InteractionRequested { request: spi_req })
                .await;
            let (reply, dec_id) = match decision {
                AutoDecision::Allow => (encode_allow_response(&native_id, &orig_input), ALLOW_ONCE),
                AutoDecision::Deny { reason } => {
                    (encode_deny_response(&native_id, &reason), DENY_ONCE)
                }
                AutoDecision::Ask => unreachable!(),
            };
            let _ = shared.write_frame(&reply).await;
            let ev = NormalizedEvent::InteractionResolved {
                interaction_id,
                turn_id,
                decision_id: Some(dec_id.to_owned()),
            };
            shared.emit(ev).await;
        }
    }
}
