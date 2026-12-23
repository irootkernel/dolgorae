#![cfg(feature = "test-support")]
//! Provider-neutral fake driver, fault-injection stub, and failure-preserving
//! short-path temporary directory shared across Dolgorae v2 test suites.

use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::Value;
use tokio::sync::{Mutex as AsyncMutex, Notify, watch};

use crate::{
    AgentDriver, AutoDecision, DecisionKind, DriverCapabilities, DriverError, DriverErrorKind,
    DriverFeatures, DriverSession, EffectiveSettings, EventReceiver, EventSender, ExitProof,
    InteractionAnswer, InteractionRequest, NormalizedEvent, OutputSchemaSupport, ResumeSpec,
    SessionCapabilities, SessionSpec, SettingScope, TurnAck, TurnInput, TurnTerminalStatus,
    UsageMetrics, evaluate_interaction, event_channel,
};

const DEFAULT_DRIVER_ID: &str = "fake-driver";
const DEFAULT_EVENT_CAPACITY: usize = 64;
const MAX_TEMP_LABEL_LEN: usize = 20;
const STDERR_TAIL_LINES: usize = 40;

static TEMP_SEQ: AtomicU64 = AtomicU64::new(1);

/// Cloneable error descriptor converted into [`DriverError`] on fault injection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FaultError {
    Unavailable(String),
    InvalidConfig(String),
    Protocol(String),
    ProcessExited(String),
    Cancelled,
    Timeout(String),
    Unsupported(String),
    Classified {
        kind: DriverErrorKind,
        message: String,
        native_code: Option<String>,
    },
}

impl FaultError {
    pub fn auth(message: impl Into<String>) -> Self {
        Self::Classified {
            kind: DriverErrorKind::Auth,
            message: message.into(),
            native_code: None,
        }
    }

    pub fn rate_limit(message: impl Into<String>) -> Self {
        Self::Classified {
            kind: DriverErrorKind::RateLimit,
            message: message.into(),
            native_code: None,
        }
    }

    pub fn quota(message: impl Into<String>) -> Self {
        Self::Classified {
            kind: DriverErrorKind::Quota,
            message: message.into(),
            native_code: None,
        }
    }

    pub fn unsupported(message: impl Into<String>) -> Self {
        Self::Unsupported(message.into())
    }

    pub fn process_exited(message: impl Into<String>) -> Self {
        Self::ProcessExited(message.into())
    }

    pub fn timeout(message: impl Into<String>) -> Self {
        Self::Timeout(message.into())
    }

    pub fn into_driver_error(self) -> DriverError {
        match self {
            Self::Unavailable(msg) => DriverError::Unavailable(msg),
            Self::InvalidConfig(msg) => DriverError::InvalidConfig(msg),
            Self::Protocol(msg) => DriverError::Protocol(msg),
            Self::ProcessExited(msg) => DriverError::ProcessExited(msg),
            Self::Cancelled => DriverError::Cancelled,
            Self::Timeout(msg) => DriverError::Timeout(msg),
            Self::Unsupported(msg) => DriverError::Unsupported(msg),
            Self::Classified {
                kind,
                message,
                native_code,
            } => DriverError::classified(kind, message, native_code),
        }
    }
}

impl From<FaultError> for DriverError {
    fn from(value: FaultError) -> Self {
        value.into_driver_error()
    }
}

/// Composable fault-injection configuration for [`FakeDriver`] and [`FakeSessionHandle`].
#[derive(Debug, Clone, Default)]
pub struct FaultStub {
    pub probe_error: Option<FaultError>,
    pub probe_unavailable: Option<String>,
    pub start_error: Option<FaultError>,
    pub resume_error: Option<FaultError>,
    pub send_turn_error: Option<FaultError>,
    pub hang_before_turn_started: Option<Arc<Notify>>,
    pub eof_after_turn_started: Option<String>,
    pub answer_error: Option<FaultError>,
    pub interrupt_error: Option<FaultError>,
    pub close_error: Option<FaultError>,
}

/// Completion payload emitted after an interaction resolves in a scripted turn.
#[derive(Debug, Clone, Default)]
pub struct ScriptedFollowUp {
    pub text: Option<String>,
    pub structured_output: Option<Value>,
    pub usage: Option<UsageMetrics>,
}

/// Deterministic behavior executed by a [`FakeSessionHandle`] on `send_turn`.
#[derive(Debug, Clone, Default)]
pub enum TurnScript {
    /// Emits nothing automatically; the test drives events directly via [`FakeSessionHandle`].
    #[default]
    Manual,
    /// Emits `TurnStarted`, optional deltas/tools/message/usage, and `TurnCompleted(Completed)`.
    AutoComplete {
        deltas: Vec<String>,
        text: Option<String>,
        structured_output: Option<Value>,
        tool_activities: Vec<NormalizedEvent>,
        usage: Option<UsageMetrics>,
    },
    /// Optionally emits `TurnStarted` and leaves the turn open until interrupted or finished.
    HoldOpen { emit_turn_started: bool },
    /// Emits `TurnStarted` and an `InteractionRequest`, pausing until answered (or auto-decided).
    WaitForInteraction {
        request: Box<InteractionRequest>,
        follow_up: ScriptedFollowUp,
        respect_approval_policy: bool,
    },
    /// Emits an explicit sequence of raw normalized events in order.
    RawEvents { events: Vec<NormalizedEvent> },
}

impl TurnScript {
    /// Convenience constructor for a turn that immediately completes with a message.
    pub fn complete_with_text(text: impl Into<String>) -> Self {
        Self::AutoComplete {
            deltas: Vec::new(),
            text: Some(text.into()),
            structured_output: None,
            tool_activities: Vec::new(),
            usage: None,
        }
    }

    /// Convenience constructor for a turn that immediately completes with structured JSON.
    pub fn complete_with_json(text: impl Into<String>, structured_output: Value) -> Self {
        Self::AutoComplete {
            deltas: Vec::new(),
            text: Some(text.into()),
            structured_output: Some(structured_output),
            tool_activities: Vec::new(),
            usage: None,
        }
    }

    /// Convenience constructor for a turn that requests an interaction before completing.
    pub fn wait_for_interaction(
        request: InteractionRequest,
        follow_up: ScriptedFollowUp,
        respect_approval_policy: bool,
    ) -> Self {
        Self::WaitForInteraction {
            request: Box::new(request),
            follow_up,
            respect_approval_policy,
        }
    }
}

/// Read-only point-in-time snapshot of a [`FakeSessionHandle`]'s observed state.
#[derive(Debug, Clone)]
pub struct FakeSessionSnapshot {
    pub provider_session_id: String,
    pub turn_count: usize,
    pub answer_count: usize,
    pub interrupt_count: usize,
    pub close_count: usize,
    pub closed: bool,
    pub active_turn_id: Option<String>,
    pub pending_interaction_ids: Vec<String>,
}

/// Read-only point-in-time snapshot of a [`FakeDriver`]'s observed state.
#[derive(Debug, Clone)]
pub struct FakeDriverSnapshot {
    pub probe_count: usize,
    pub start_count: usize,
    pub resume_count: usize,
    pub session_count: usize,
}

#[derive(Debug)]
struct PendingInteraction {
    request: InteractionRequest,
    follow_up: Option<ScriptedFollowUp>,
}

struct SessionInner {
    provider_session_id: String,
    spec: SessionSpec,
    event_tx: Option<EventSender>,
    session_caps: SessionCapabilities,
    effective_settings: EffectiveSettings,
    exit_proof: ExitProof,
    effort_applied: Option<bool>,
    faults: FaultStub,
    default_script: TurnScript,
    script_queue: VecDeque<TurnScript>,
    resolve_pending_on_interrupt: bool,
    resolve_pending_on_close: bool,
    turn_inputs: Vec<(String, TurnInput)>,
    answers: Vec<(String, InteractionAnswer)>,
    interrupted_turns: Vec<String>,
    close_count: usize,
    closed: bool,
    active_turn_id: Option<String>,
    pending_interactions: BTreeMap<String, PendingInteraction>,
}

impl SessionInner {
    fn snapshot(&self) -> FakeSessionSnapshot {
        FakeSessionSnapshot {
            provider_session_id: self.provider_session_id.clone(),
            turn_count: self.turn_inputs.len(),
            answer_count: self.answers.len(),
            interrupt_count: self.interrupted_turns.len(),
            close_count: self.close_count,
            closed: self.closed,
            active_turn_id: self.active_turn_id.clone(),
            pending_interaction_ids: self.pending_interactions.keys().cloned().collect(),
        }
    }

    fn apply_event_state(&mut self, event: &NormalizedEvent) {
        match event {
            NormalizedEvent::TurnStarted { turn_id } => {
                self.active_turn_id = Some(turn_id.clone());
            }
            NormalizedEvent::InteractionRequested { request } => {
                self.pending_interactions
                    .entry(request.interaction_id.clone())
                    .or_insert_with(|| PendingInteraction {
                        request: request.clone(),
                        follow_up: None,
                    });
            }
            NormalizedEvent::InteractionResolved { interaction_id, .. } => {
                self.pending_interactions.remove(interaction_id);
            }
            NormalizedEvent::TurnCompleted { turn_id, .. } => {
                if self.active_turn_id.as_deref() == Some(turn_id.as_str()) {
                    self.active_turn_id = None;
                }
                self.pending_interactions
                    .retain(|_, p| p.request.turn_id != *turn_id);
            }
            NormalizedEvent::SessionClosed { .. } => {
                self.closed = true;
                self.active_turn_id = None;
                self.event_tx = None;
            }
            _ => {}
        }
    }

    fn drain_pending_for_turn(&mut self, turn_id: &str) -> Vec<NormalizedEvent> {
        let ids: Vec<String> = self
            .pending_interactions
            .iter()
            .filter(|(_, p)| p.request.turn_id == turn_id)
            .map(|(id, _)| id.clone())
            .collect();
        let mut events = Vec::with_capacity(ids.len());
        for id in ids {
            self.pending_interactions.remove(&id);
            events.push(NormalizedEvent::interaction_resolved(
                id,
                turn_id.to_owned(),
                None,
            ));
        }
        events
    }

    fn drain_all_pending(&mut self) -> Vec<NormalizedEvent> {
        let entries = std::mem::take(&mut self.pending_interactions);
        entries
            .into_iter()
            .map(|(id, pending)| {
                NormalizedEvent::interaction_resolved(id, pending.request.turn_id, None)
            })
            .collect()
    }
}

/// Shared observer and controller handle for a session created by [`FakeDriver`].
#[derive(Clone)]
pub struct FakeSessionHandle {
    provider_session_id: String,
    inner: Arc<Mutex<SessionInner>>,
    turn_seq: Arc<AtomicU64>,
    event_lock: Arc<AsyncMutex<()>>,
    state_tx: watch::Sender<u64>,
}

struct TurnReservationGuard {
    handle: FakeSessionHandle,
    turn_id: String,
    armed: bool,
}

impl Drop for TurnReservationGuard {
    fn drop(&mut self) {
        if self.armed {
            let mut guard = self.handle.inner.lock().expect("fake session lock");
            if guard.active_turn_id.as_deref() == Some(self.turn_id.as_str()) {
                guard.active_turn_id = None;
            }
            drop(guard);
            self.handle.bump();
        }
    }
}

impl FakeSessionHandle {
    fn bump(&self) {
        self.state_tx.send_modify(|rev| *rev += 1);
    }

    pub fn provider_session_id(&self) -> &str {
        &self.provider_session_id
    }

    pub fn snapshot(&self) -> FakeSessionSnapshot {
        self.inner.lock().expect("fake session lock").snapshot()
    }

    pub fn turn_inputs(&self) -> Vec<(String, TurnInput)> {
        self.inner
            .lock()
            .expect("fake session lock")
            .turn_inputs
            .clone()
    }

    pub fn answers(&self) -> Vec<(String, InteractionAnswer)> {
        self.inner
            .lock()
            .expect("fake session lock")
            .answers
            .clone()
    }

    pub fn interrupted_turns(&self) -> Vec<String> {
        self.inner
            .lock()
            .expect("fake session lock")
            .interrupted_turns
            .clone()
    }

    pub fn close_count(&self) -> usize {
        self.inner.lock().expect("fake session lock").close_count
    }

    pub fn is_closed(&self) -> bool {
        self.inner.lock().expect("fake session lock").closed
    }

    pub fn active_turn_id(&self) -> Option<String> {
        self.inner
            .lock()
            .expect("fake session lock")
            .active_turn_id
            .clone()
    }

    pub fn pending_interactions(&self) -> Vec<InteractionRequest> {
        self.inner
            .lock()
            .expect("fake session lock")
            .pending_interactions
            .values()
            .map(|p| p.request.clone())
            .collect()
    }

    pub fn set_faults(&self, faults: FaultStub) {
        self.inner.lock().expect("fake session lock").faults = faults;
    }

    pub fn update_faults(&self, f: impl FnOnce(&mut FaultStub)) {
        let mut guard = self.inner.lock().expect("fake session lock");
        f(&mut guard.faults);
    }

    pub fn set_exit_proof(&self, proof: ExitProof) {
        self.inner.lock().expect("fake session lock").exit_proof = proof;
    }

    pub fn set_effort_applied(&self, effort_applied: Option<bool>) {
        self.inner.lock().expect("fake session lock").effort_applied = effort_applied;
    }

    pub fn set_default_turn_script(&self, script: TurnScript) {
        self.inner.lock().expect("fake session lock").default_script = script;
    }

    pub fn enqueue_turn_script(&self, script: TurnScript) {
        self.inner
            .lock()
            .expect("fake session lock")
            .script_queue
            .push_back(script);
    }

    pub fn set_resolve_pending_on_interrupt(&self, resolve: bool) {
        self.inner
            .lock()
            .expect("fake session lock")
            .resolve_pending_on_interrupt = resolve;
    }

    pub fn set_resolve_pending_on_close(&self, resolve: bool) {
        self.inner
            .lock()
            .expect("fake session lock")
            .resolve_pending_on_close = resolve;
    }

    /// Emits a normalized event while keeping internal turn/interaction/close state coherent.
    pub async fn emit_event(&self, event: NormalizedEvent) -> Result<(), DriverError> {
        let _event_guard = self.event_lock.lock().await;
        self.emit_event_locked(event).await
    }

    async fn emit_event_locked(&self, event: NormalizedEvent) -> Result<(), DriverError> {
        let tx = {
            let mut guard = self.inner.lock().expect("fake session lock");
            let tx = guard.event_tx.clone().ok_or_else(|| {
                DriverError::ProcessExited("fake session event channel closed".into())
            })?;
            guard.apply_event_state(&event);
            tx
        };
        let res = tx
            .send(event)
            .await
            .map_err(|_| DriverError::ProcessExited("fake session event receiver dropped".into()));
        self.bump();
        res
    }

    async fn emit_sequence_locked(&self, events: Vec<NormalizedEvent>) -> Result<(), DriverError> {
        for event in events {
            self.emit_event_locked(event).await?;
        }
        Ok(())
    }

    /// Emits `TurnStarted` for `turn_id` and records it as the active turn.
    pub async fn start_turn_event(&self, turn_id: impl Into<String>) -> Result<(), DriverError> {
        self.emit_event(NormalizedEvent::TurnStarted {
            turn_id: turn_id.into(),
        })
        .await
    }

    /// Registers a pending interaction and emits `InteractionRequested`.
    pub async fn request_interaction(
        &self,
        request: InteractionRequest,
    ) -> Result<(), DriverError> {
        let _event_guard = self.event_lock.lock().await;
        {
            let mut guard = self.inner.lock().expect("fake session lock");
            if guard.closed {
                return Err(DriverError::ProcessExited("fake session closed".into()));
            }
            guard.pending_interactions.insert(
                request.interaction_id.clone(),
                PendingInteraction {
                    request: request.clone(),
                    follow_up: None,
                },
            );
        }
        self.emit_event_locked(NormalizedEvent::InteractionRequested { request })
            .await
    }

    /// Emits `TurnCompleted` and clears the active turn if it matches `turn_id`.
    pub async fn finish_turn(
        &self,
        turn_id: impl Into<String>,
        status: TurnTerminalStatus,
        error: Option<String>,
    ) -> Result<(), DriverError> {
        self.emit_event(NormalizedEvent::turn_completed(
            turn_id.into(),
            status,
            error,
        ))
        .await
    }

    /// Simulates unexpected EOF: emits `InteractionResolved(None)` (if configured),
    /// then `TurnCompleted(Failed)`, strictly before `SessionClosed`, and drops the sender.
    pub async fn trigger_eof(&self, reason: Option<String>) -> Result<(), DriverError> {
        let _event_guard = self.event_lock.lock().await;
        let (tx, events) = {
            let mut guard = self.inner.lock().expect("fake session lock");
            if guard.closed {
                return Ok(());
            }
            let msg = reason
                .clone()
                .unwrap_or_else(|| "unexpected end of stream".to_owned());
            let mut events = Vec::new();
            if guard.resolve_pending_on_close {
                events.extend(guard.drain_all_pending());
            } else {
                guard.pending_interactions.clear();
            }
            if let Some(turn_id) = guard.active_turn_id.take() {
                events.push(NormalizedEvent::turn_completed(
                    turn_id,
                    TurnTerminalStatus::Failed,
                    Some(msg),
                ));
            }
            events.push(NormalizedEvent::SessionClosed { reason });
            let tx = guard.event_tx.take();
            guard.closed = true;
            (tx, events)
        };
        if let Some(tx) = tx {
            for ev in events {
                let _ = tx.send(ev).await;
            }
        }
        self.bump();
        Ok(())
    }

    /// Awaits until `predicate` matches the session snapshot without polling sleeps.
    pub async fn wait_until(&self, mut predicate: impl FnMut(&FakeSessionSnapshot) -> bool) {
        let mut rx = self.state_tx.subscribe();
        loop {
            let snap = self.snapshot();
            if predicate(&snap) {
                return;
            }
            if rx.changed().await.is_err() {
                return;
            }
        }
    }

    pub async fn wait_for_turn(&self, min_count: usize) -> (String, TurnInput) {
        let target = min_count.max(1);
        self.wait_until(|s| s.turn_count >= target).await;
        self.turn_inputs()[target - 1].clone()
    }

    pub async fn wait_for_answer(&self, min_count: usize) -> (String, InteractionAnswer) {
        let target = min_count.max(1);
        self.wait_until(|s| s.answer_count >= target).await;
        self.answers()[target - 1].clone()
    }

    pub async fn wait_for_interrupt(&self, min_count: usize) -> String {
        let target = min_count.max(1);
        self.wait_until(|s| s.interrupt_count >= target).await;
        self.interrupted_turns()[target - 1].clone()
    }

    pub async fn wait_for_pending_interaction(&self, interaction_id: &str) {
        self.wait_until(|s| {
            s.pending_interaction_ids
                .iter()
                .any(|id| id == interaction_id)
        })
        .await;
    }

    pub async fn wait_for_closed(&self) {
        self.wait_until(|s| s.closed).await;
    }

    fn build_follow_up_events(turn_id: &str, follow_up: ScriptedFollowUp) -> Vec<NormalizedEvent> {
        let mut events = Vec::new();
        if follow_up.text.is_some() || follow_up.structured_output.is_some() {
            events.push(NormalizedEvent::assistant_message(
                turn_id.to_owned(),
                Some(format!("msg-{turn_id}")),
                follow_up.text.unwrap_or_default(),
                follow_up.structured_output,
            ));
        }
        if let Some(metrics) = follow_up.usage {
            events.push(NormalizedEvent::Usage {
                turn_id: Some(turn_id.to_owned()),
                metrics,
            });
        }
        events.push(NormalizedEvent::turn_completed(
            turn_id.to_owned(),
            TurnTerminalStatus::Completed,
            None,
        ));
        events
    }
}

struct FakeDriverSession {
    handle: FakeSessionHandle,
    event_rx: Mutex<Option<EventReceiver>>,
}

#[allow(clippy::double_must_use)]
#[async_trait]
impl DriverSession for FakeDriverSession {
    fn provider_session_id(&self) -> &str {
        self.handle.provider_session_id()
    }

    fn session_capabilities(&self) -> SessionCapabilities {
        self.handle
            .inner
            .lock()
            .expect("fake session lock")
            .session_caps
            .clone()
    }

    fn effective_settings(&self) -> EffectiveSettings {
        self.handle
            .inner
            .lock()
            .expect("fake session lock")
            .effective_settings
            .clone()
    }

    fn take_events(&mut self) -> Option<EventReceiver> {
        self.event_rx.lock().expect("event_rx lock").take()
    }

    async fn send_turn(&self, input: TurnInput) -> Result<TurnAck, DriverError> {
        let (turn_id, hang_notify) = {
            let mut guard = self.handle.inner.lock().expect("fake session lock");
            if let Some(err) = guard.faults.send_turn_error.clone() {
                return Err(err.into_driver_error());
            }
            if guard.closed {
                return Err(DriverError::ProcessExited("fake session closed".into()));
            }
            if let Some(active) = &guard.active_turn_id {
                return Err(DriverError::InvalidConfig(format!(
                    "turn '{active}' is already active"
                )));
            }
            let seq = self.handle.turn_seq.fetch_add(1, Ordering::Relaxed) + 1;
            let turn_id = format!("turn-{seq}");
            guard.turn_inputs.push((turn_id.clone(), input));
            guard.active_turn_id = Some(turn_id.clone());
            (turn_id, guard.faults.hang_before_turn_started.clone())
        };
        let mut reservation = TurnReservationGuard {
            handle: self.handle.clone(),
            turn_id: turn_id.clone(),
            armed: true,
        };
        self.handle.bump();

        if let Some(notify) = hang_notify {
            notify.notified().await;
        }

        let _event_guard = self.handle.event_lock.lock().await;
        let (eof_after_turn_started, effort_applied, spec, selected_script, tx) = {
            let mut guard = self.handle.inner.lock().expect("fake session lock");
            if let Some(err) = guard.faults.send_turn_error.clone() {
                return Err(err.into_driver_error());
            }
            if guard.closed {
                return Err(DriverError::ProcessExited("fake session closed".into()));
            }
            let selected = guard
                .script_queue
                .pop_front()
                .unwrap_or_else(|| guard.default_script.clone());
            (
                guard.faults.eof_after_turn_started.clone(),
                guard.effort_applied,
                guard.spec.clone(),
                selected,
                guard.event_tx.clone(),
            )
        };
        reservation.armed = false;

        if let Some(reason) = eof_after_turn_started {
            let (eof_tx, events) = {
                let mut guard = self.handle.inner.lock().expect("fake session lock");
                let mut events = Vec::new();
                if guard.resolve_pending_on_close {
                    events.extend(guard.drain_all_pending());
                } else {
                    guard.pending_interactions.clear();
                }
                events.push(NormalizedEvent::TurnStarted {
                    turn_id: turn_id.clone(),
                });
                events.push(NormalizedEvent::turn_completed(
                    turn_id.clone(),
                    TurnTerminalStatus::Failed,
                    Some(reason.clone()),
                ));
                events.push(NormalizedEvent::SessionClosed {
                    reason: Some(reason),
                });
                guard.active_turn_id = None;
                guard.closed = true;
                (guard.event_tx.take(), events)
            };
            if let Some(tx) = eof_tx.or(tx) {
                for ev in events {
                    let _ = tx.send(ev).await;
                }
            }
            self.handle.bump();
            return Ok(TurnAck {
                turn_id,
                effort_applied,
            });
        }

        if let Some(tx) = tx {
            match selected_script {
                TurnScript::Manual => {}
                TurnScript::HoldOpen { emit_turn_started } => {
                    if emit_turn_started {
                        let _ = tx
                            .send(NormalizedEvent::TurnStarted {
                                turn_id: turn_id.clone(),
                            })
                            .await;
                    }
                }
                TurnScript::AutoComplete {
                    deltas,
                    text,
                    structured_output,
                    tool_activities,
                    usage,
                } => {
                    let mut events = Vec::new();
                    events.push(NormalizedEvent::TurnStarted {
                        turn_id: turn_id.clone(),
                    });
                    for delta in deltas {
                        events.push(NormalizedEvent::text_delta(
                            turn_id.clone(),
                            Some(format!("msg-{turn_id}")),
                            delta,
                        ));
                    }
                    events.extend(tool_activities);
                    if text.is_some() || structured_output.is_some() {
                        events.push(NormalizedEvent::assistant_message(
                            turn_id.clone(),
                            Some(format!("msg-{turn_id}")),
                            text.unwrap_or_default(),
                            structured_output,
                        ));
                    }
                    if let Some(metrics) = usage {
                        events.push(NormalizedEvent::Usage {
                            turn_id: Some(turn_id.clone()),
                            metrics,
                        });
                    }
                    events.push(NormalizedEvent::turn_completed(
                        turn_id.clone(),
                        TurnTerminalStatus::Completed,
                        None,
                    ));
                    {
                        let mut guard = self.handle.inner.lock().expect("fake session lock");
                        guard.active_turn_id = None;
                    }
                    for ev in events {
                        let _ = tx.send(ev).await;
                    }
                    self.handle.bump();
                }
                TurnScript::WaitForInteraction {
                    mut request,
                    follow_up,
                    respect_approval_policy,
                } => {
                    let request = {
                        request.turn_id = turn_id.clone();
                        *request
                    };
                    let decision = if respect_approval_policy {
                        evaluate_interaction(
                            &request.kind,
                            spec.access,
                            spec.approval_policy,
                            &spec.workspace,
                            false,
                        )
                    } else {
                        AutoDecision::Ask
                    };
                    match decision {
                        AutoDecision::Ask => {
                            {
                                let mut guard =
                                    self.handle.inner.lock().expect("fake session lock");
                                guard.pending_interactions.insert(
                                    request.interaction_id.clone(),
                                    PendingInteraction {
                                        request: request.clone(),
                                        follow_up: Some(follow_up),
                                    },
                                );
                            }
                            let _ = tx
                                .send(NormalizedEvent::TurnStarted {
                                    turn_id: turn_id.clone(),
                                })
                                .await;
                            let _ = tx
                                .send(NormalizedEvent::InteractionRequested { request })
                                .await;
                            self.handle.bump();
                        }
                        AutoDecision::Allow => {
                            let allow_id = request
                                .decisions
                                .iter()
                                .find(|d| {
                                    matches!(
                                        d.kind,
                                        DecisionKind::AllowOnce | DecisionKind::AllowSession
                                    )
                                })
                                .map(|d| d.decision_id.clone());
                            let mut events = vec![
                                NormalizedEvent::TurnStarted {
                                    turn_id: turn_id.clone(),
                                },
                                NormalizedEvent::InteractionRequested {
                                    request: request.clone(),
                                },
                                NormalizedEvent::interaction_resolved(
                                    request.interaction_id,
                                    turn_id.clone(),
                                    allow_id,
                                ),
                            ];
                            events.extend(FakeSessionHandle::build_follow_up_events(
                                &turn_id, follow_up,
                            ));
                            {
                                let mut guard =
                                    self.handle.inner.lock().expect("fake session lock");
                                guard.active_turn_id = None;
                            }
                            for ev in events {
                                let _ = tx.send(ev).await;
                            }
                            self.handle.bump();
                        }
                        AutoDecision::Deny { .. } => {
                            let deny_id = request
                                .decisions
                                .iter()
                                .find(|d| d.kind == DecisionKind::DenyOnce)
                                .or_else(|| {
                                    request
                                        .decisions
                                        .iter()
                                        .find(|d| d.kind == DecisionKind::DenySession)
                                })
                                .map(|d| d.decision_id.clone());
                            let mut events = vec![
                                NormalizedEvent::TurnStarted {
                                    turn_id: turn_id.clone(),
                                },
                                NormalizedEvent::InteractionRequested {
                                    request: request.clone(),
                                },
                                NormalizedEvent::interaction_resolved(
                                    request.interaction_id,
                                    turn_id.clone(),
                                    deny_id,
                                ),
                            ];
                            events.extend(FakeSessionHandle::build_follow_up_events(
                                &turn_id, follow_up,
                            ));
                            {
                                let mut guard =
                                    self.handle.inner.lock().expect("fake session lock");
                                guard.active_turn_id = None;
                            }
                            for ev in events {
                                let _ = tx.send(ev).await;
                            }
                            self.handle.bump();
                        }
                    }
                }
                TurnScript::RawEvents { events } => {
                    let _ = self.handle.emit_sequence_locked(events).await;
                }
            }
        }

        Ok(TurnAck {
            turn_id,
            effort_applied,
        })
    }

    async fn interrupt_turn(&self, turn_id: &str) -> Result<(), DriverError> {
        let _event_guard = self.handle.event_lock.lock().await;
        let (tx, events) = {
            let mut guard = self.handle.inner.lock().expect("fake session lock");
            if let Some(err) = guard.faults.interrupt_error.clone() {
                return Err(err.into_driver_error());
            }
            guard.interrupted_turns.push(turn_id.to_owned());
            let mut events = Vec::new();
            if guard.active_turn_id.as_deref() == Some(turn_id) {
                if guard.resolve_pending_on_interrupt {
                    events.extend(guard.drain_pending_for_turn(turn_id));
                }
                guard.active_turn_id = None;
                events.push(NormalizedEvent::turn_completed(
                    turn_id.to_owned(),
                    TurnTerminalStatus::Interrupted,
                    None,
                ));
            }
            (guard.event_tx.clone(), events)
        };
        if let Some(tx) = tx {
            for ev in events {
                let _ = tx.send(ev).await;
            }
        }
        self.handle.bump();
        Ok(())
    }

    async fn answer_interaction(&self, answer: InteractionAnswer) -> Result<(), DriverError> {
        let _event_guard = self.handle.event_lock.lock().await;
        let (tx, events) = {
            let mut guard = self.handle.inner.lock().expect("fake session lock");
            if let Some(err) = guard.faults.answer_error.clone() {
                return Err(err.into_driver_error());
            }
            if guard.closed {
                return Err(DriverError::ProcessExited("fake session closed".into()));
            }
            let pending = guard
                .pending_interactions
                .remove(&answer.interaction_id)
                .ok_or_else(|| {
                    DriverError::InvalidConfig(format!(
                        "unknown or already resolved interaction '{}'",
                        answer.interaction_id
                    ))
                })?;
            let turn_id = pending.request.turn_id;
            let decision_id = answer.decision_id.clone();
            let interaction_id = answer.interaction_id.clone();
            guard.answers.push((interaction_id.clone(), answer));
            let mut events = vec![NormalizedEvent::interaction_resolved(
                interaction_id,
                turn_id.clone(),
                Some(decision_id),
            )];
            if let Some(follow_up) = pending.follow_up {
                if guard.active_turn_id.as_deref() == Some(turn_id.as_str()) {
                    guard.active_turn_id = None;
                }
                events.extend(FakeSessionHandle::build_follow_up_events(
                    &turn_id, follow_up,
                ));
            }
            (guard.event_tx.clone(), events)
        };
        if let Some(tx) = tx {
            for ev in events {
                let _ = tx.send(ev).await;
            }
        }
        self.handle.bump();
        Ok(())
    }

    async fn close(&self) -> Result<ExitProof, DriverError> {
        let _event_guard = self.handle.event_lock.lock().await;
        let (tx, events, proof) = {
            let mut guard = self.handle.inner.lock().expect("fake session lock");
            if let Some(err) = guard.faults.close_error.clone() {
                return Err(err.into_driver_error());
            }
            guard.close_count += 1;
            let proof = guard.exit_proof;
            if guard.closed {
                drop(guard);
                self.handle.bump();
                return Ok(proof);
            }
            let mut events = Vec::new();
            if guard.resolve_pending_on_close {
                events.extend(guard.drain_all_pending());
            } else {
                guard.pending_interactions.clear();
            }
            if let Some(turn_id) = guard.active_turn_id.take() {
                events.push(NormalizedEvent::turn_completed(
                    turn_id,
                    TurnTerminalStatus::Interrupted,
                    None,
                ));
            }
            events.push(NormalizedEvent::SessionClosed {
                reason: Some("closed".to_owned()),
            });
            guard.closed = true;
            (guard.event_tx.take(), events, proof)
        };
        if let Some(tx) = tx {
            for ev in events {
                let _ = tx.send(ev).await;
            }
        }
        self.handle.bump();
        Ok(proof)
    }
}

struct DriverConfig {
    capabilities: DriverCapabilities,
    default_session_caps: SessionCapabilities,
    next_session_caps: Option<SessionCapabilities>,
    default_effective_settings: EffectiveSettings,
    next_effective_settings: Option<EffectiveSettings>,
    default_exit_proof: ExitProof,
    next_exit_proof: Option<ExitProof>,
    default_effort_applied: Option<bool>,
    next_effort_applied: Option<Option<bool>>,
    event_capacity: usize,
    faults: FaultStub,
    default_script: TurnScript,
    script_queue: VecDeque<TurnScript>,
    resolve_pending_on_interrupt: bool,
    resolve_pending_on_close: bool,
    started_specs: Vec<SessionSpec>,
    resumed_specs: Vec<ResumeSpec>,
    started_sessions: Vec<FakeSessionHandle>,
    resumed_sessions: Vec<FakeSessionHandle>,
    sessions: Vec<FakeSessionHandle>,
}

/// Deterministic, provider-neutral in-memory [`AgentDriver`] for tests.
pub struct FakeDriver {
    driver_id: &'static str,
    probe_count: AtomicUsize,
    session_seq: AtomicU64,
    turn_seq: Arc<AtomicU64>,
    supports_caller_mcp_attach_verification: AtomicBool,
    config: Mutex<DriverConfig>,
    state_tx: watch::Sender<u64>,
}

impl FakeDriver {
    /// Creates a new fake driver with default ID `"fake-driver"` and full capabilities.
    pub fn new() -> Arc<Self> {
        Self::with_id(DEFAULT_DRIVER_ID)
    }

    /// Creates a new fake driver with a custom static driver identifier.
    pub fn with_id(driver_id: &'static str) -> Arc<Self> {
        let features = DriverFeatures {
            output_schema: OutputSchemaSupport::NativePerTurn,
            model_scope: SettingScope::PerTurn,
            effort_scope: SettingScope::PerTurn,
            interactive_approval: Some(true),
            mcp_injection: Some(true),
            resume: Some(true),
            non_persistent_history: Some(false),
            read_roots: Some(false),
            web_tool_mode: crate::WebToolMode::None,
            workspace_file_deletion: Some(false),
            caller_mcp_attach_verification: Some(true),
        };
        let capabilities = DriverCapabilities::from_features(
            driver_id,
            Some("1.0.0".to_owned()),
            true,
            None,
            Some("1.0.0"),
            features,
        );
        let (state_tx, _rx) = watch::channel(0u64);
        Arc::new(Self {
            driver_id,
            probe_count: AtomicUsize::new(0),
            session_seq: AtomicU64::new(0),
            turn_seq: Arc::new(AtomicU64::new(0)),
            supports_caller_mcp_attach_verification: AtomicBool::new(true),
            config: Mutex::new(DriverConfig {
                capabilities,
                default_session_caps: SessionCapabilities::per_turn_native(true, None),
                next_session_caps: None,
                default_effective_settings: EffectiveSettings::default(),
                next_effective_settings: None,
                default_exit_proof: ExitProof::unknown(),
                next_exit_proof: None,
                default_effort_applied: None,
                next_effort_applied: None,
                event_capacity: DEFAULT_EVENT_CAPACITY,
                faults: FaultStub::default(),
                default_script: TurnScript::Manual,
                script_queue: VecDeque::new(),
                resolve_pending_on_interrupt: true,
                resolve_pending_on_close: true,
                started_specs: Vec::new(),
                resumed_specs: Vec::new(),
                started_sessions: Vec::new(),
                resumed_sessions: Vec::new(),
                sessions: Vec::new(),
            }),
            state_tx,
        })
    }

    fn bump(&self) {
        self.state_tx.send_modify(|rev| *rev += 1);
    }

    pub fn snapshot(&self) -> FakeDriverSnapshot {
        let guard = self.config.lock().expect("fake driver lock");
        FakeDriverSnapshot {
            probe_count: self.probe_count.load(Ordering::Relaxed),
            start_count: guard.started_specs.len(),
            resume_count: guard.resumed_specs.len(),
            session_count: guard.sessions.len(),
        }
    }

    pub fn set_capabilities(&self, capabilities: DriverCapabilities) {
        self.config.lock().expect("fake driver lock").capabilities = capabilities;
    }

    pub fn update_capabilities(&self, f: impl FnOnce(&mut DriverCapabilities)) {
        let mut guard = self.config.lock().expect("fake driver lock");
        f(&mut guard.capabilities);
    }

    pub fn set_available(&self, available: bool, reason: Option<String>) {
        let mut guard = self.config.lock().expect("fake driver lock");
        guard.capabilities.available = available;
        guard.capabilities.unavailable_reason = reason;
    }

    pub fn set_default_session_capabilities(&self, caps: SessionCapabilities) {
        self.config
            .lock()
            .expect("fake driver lock")
            .default_session_caps = caps;
    }

    pub fn set_next_session_capabilities(&self, caps: SessionCapabilities) {
        self.config
            .lock()
            .expect("fake driver lock")
            .next_session_caps = Some(caps);
    }

    pub fn set_default_effective_settings(&self, settings: EffectiveSettings) {
        self.config
            .lock()
            .expect("fake driver lock")
            .default_effective_settings = settings;
    }

    pub fn set_next_effective_settings(&self, settings: EffectiveSettings) {
        self.config
            .lock()
            .expect("fake driver lock")
            .next_effective_settings = Some(settings);
    }

    pub fn set_default_exit_proof(&self, proof: ExitProof) {
        self.config
            .lock()
            .expect("fake driver lock")
            .default_exit_proof = proof;
    }

    pub fn set_next_exit_proof(&self, proof: ExitProof) {
        self.config
            .lock()
            .expect("fake driver lock")
            .next_exit_proof = Some(proof);
    }

    pub fn set_default_effort_applied(&self, effort_applied: Option<bool>) {
        self.config
            .lock()
            .expect("fake driver lock")
            .default_effort_applied = effort_applied;
    }

    pub fn set_next_effort_applied(&self, effort_applied: Option<bool>) {
        self.config
            .lock()
            .expect("fake driver lock")
            .next_effort_applied = Some(effort_applied);
    }

    pub fn set_supports_caller_mcp_attach_verification(&self, supported: bool) {
        self.supports_caller_mcp_attach_verification
            .store(supported, Ordering::Relaxed);
    }

    pub fn set_event_channel_capacity(&self, capacity: usize) {
        self.config.lock().expect("fake driver lock").event_capacity = capacity.max(1);
    }

    pub fn set_faults(&self, faults: FaultStub) {
        self.config.lock().expect("fake driver lock").faults = faults;
    }

    pub fn update_faults(&self, f: impl FnOnce(&mut FaultStub)) {
        let mut guard = self.config.lock().expect("fake driver lock");
        f(&mut guard.faults);
    }

    pub fn set_default_turn_script(&self, script: TurnScript) {
        self.config.lock().expect("fake driver lock").default_script = script;
    }

    pub fn enqueue_turn_script(&self, script: TurnScript) {
        self.config
            .lock()
            .expect("fake driver lock")
            .script_queue
            .push_back(script);
    }

    pub fn set_resolve_pending_on_interrupt(&self, resolve: bool) {
        self.config
            .lock()
            .expect("fake driver lock")
            .resolve_pending_on_interrupt = resolve;
    }

    pub fn set_resolve_pending_on_close(&self, resolve: bool) {
        self.config
            .lock()
            .expect("fake driver lock")
            .resolve_pending_on_close = resolve;
    }

    pub fn probe_count(&self) -> usize {
        self.probe_count.load(Ordering::Relaxed)
    }

    pub fn started_specs(&self) -> Vec<SessionSpec> {
        self.config
            .lock()
            .expect("fake driver lock")
            .started_specs
            .clone()
    }

    pub fn resumed_specs(&self) -> Vec<ResumeSpec> {
        self.config
            .lock()
            .expect("fake driver lock")
            .resumed_specs
            .clone()
    }

    pub fn sessions(&self) -> Vec<FakeSessionHandle> {
        self.config
            .lock()
            .expect("fake driver lock")
            .sessions
            .clone()
    }

    pub fn try_last_session(&self) -> Option<FakeSessionHandle> {
        self.config
            .lock()
            .expect("fake driver lock")
            .sessions
            .last()
            .cloned()
    }

    pub fn last_session(&self) -> FakeSessionHandle {
        self.try_last_session()
            .expect("expected at least one fake session")
    }

    pub async fn wait_until(&self, mut predicate: impl FnMut(&FakeDriverSnapshot) -> bool) {
        let mut rx = self.state_tx.subscribe();
        loop {
            let snap = self.snapshot();
            if predicate(&snap) {
                return;
            }
            if rx.changed().await.is_err() {
                return;
            }
        }
    }

    pub async fn wait_for_probe(&self, min_count: usize) {
        let target = min_count.max(1);
        self.wait_until(|s| s.probe_count >= target).await;
    }

    pub async fn wait_for_start(&self, min_count: usize) -> FakeSessionHandle {
        let target = min_count.max(1);
        self.wait_until(|s| s.start_count >= target).await;
        self.config
            .lock()
            .expect("fake driver lock")
            .started_sessions[target - 1]
            .clone()
    }

    pub async fn wait_for_resume(&self, min_count: usize) -> FakeSessionHandle {
        let target = min_count.max(1);
        self.wait_until(|s| s.resume_count >= target).await;
        self.config
            .lock()
            .expect("fake driver lock")
            .resumed_sessions[target - 1]
            .clone()
    }

    pub async fn wait_for_session(&self, min_count: usize) -> FakeSessionHandle {
        let target = min_count.max(1);
        self.wait_until(|s| s.session_count >= target).await;
        self.sessions()[target - 1].clone()
    }

    fn build_session(
        &self,
        provider_session_id: String,
        spec: SessionSpec,
        is_resume: bool,
        resume_spec: Option<ResumeSpec>,
    ) -> Result<Box<dyn DriverSession>, DriverError> {
        let (handle, rx) = {
            let mut guard = self.config.lock().expect("fake driver lock");
            let err = if is_resume {
                guard.faults.resume_error.clone()
            } else {
                guard.faults.start_error.clone()
            };
            if let Some(fault) = err {
                return Err(fault.into_driver_error());
            }
            let (tx, rx) = event_channel(guard.event_capacity);
            let session_caps = guard
                .next_session_caps
                .take()
                .unwrap_or_else(|| guard.default_session_caps.clone());
            let effective_settings = guard
                .next_effective_settings
                .take()
                .unwrap_or_else(|| guard.default_effective_settings.clone());
            let exit_proof = guard
                .next_exit_proof
                .take()
                .unwrap_or(guard.default_exit_proof);
            let effort_applied = guard
                .next_effort_applied
                .take()
                .unwrap_or(guard.default_effort_applied);
            let script_queue = std::mem::take(&mut guard.script_queue);
            let default_script = guard.default_script.clone();
            let faults = guard.faults.clone();
            let resolve_pending_on_interrupt = guard.resolve_pending_on_interrupt;
            let resolve_pending_on_close = guard.resolve_pending_on_close;

            let (state_tx, _rx) = watch::channel(0u64);
            let handle = FakeSessionHandle {
                provider_session_id: provider_session_id.clone(),
                inner: Arc::new(Mutex::new(SessionInner {
                    provider_session_id,
                    spec: spec.clone(),
                    event_tx: Some(tx),
                    session_caps,
                    effective_settings,
                    exit_proof,
                    effort_applied,
                    faults,
                    default_script,
                    script_queue,
                    resolve_pending_on_interrupt,
                    resolve_pending_on_close,
                    turn_inputs: Vec::new(),
                    answers: Vec::new(),
                    interrupted_turns: Vec::new(),
                    close_count: 0,
                    closed: false,
                    active_turn_id: None,
                    pending_interactions: BTreeMap::new(),
                })),
                turn_seq: Arc::clone(&self.turn_seq),
                event_lock: Arc::new(AsyncMutex::new(())),
                state_tx,
            };
            if let Some(resume) = resume_spec {
                guard.resumed_specs.push(resume);
                guard.resumed_sessions.push(handle.clone());
            } else {
                guard.started_specs.push(spec);
                guard.started_sessions.push(handle.clone());
            }
            guard.sessions.push(handle.clone());
            (handle, rx)
        };
        self.bump();
        Ok(Box::new(FakeDriverSession {
            handle,
            event_rx: Mutex::new(Some(rx)),
        }))
    }
}

#[allow(clippy::double_must_use)]
#[async_trait]
impl AgentDriver for FakeDriver {
    fn driver_id(&self) -> &'static str {
        self.driver_id
    }

    fn supports_caller_mcp_attach_verification(&self) -> bool {
        self.supports_caller_mcp_attach_verification
            .load(Ordering::Relaxed)
    }

    async fn probe(&self) -> Result<DriverCapabilities, DriverError> {
        self.probe_count.fetch_add(1, Ordering::Relaxed);
        let res = {
            let guard = self.config.lock().expect("fake driver lock");
            if let Some(err) = guard.faults.probe_error.clone() {
                Err(err.into_driver_error())
            } else if let Some(reason) = guard.faults.probe_unavailable.clone() {
                let mut caps = guard.capabilities.clone();
                caps.available = false;
                caps.unavailable_reason = Some(reason);
                Ok(caps)
            } else {
                Ok(guard.capabilities.clone())
            }
        };
        self.bump();
        res
    }

    async fn start_session(
        &self,
        spec: SessionSpec,
    ) -> Result<Box<dyn DriverSession>, DriverError> {
        let seq = self.session_seq.fetch_add(1, Ordering::Relaxed) + 1;
        let prov_id = format!("prov-sess-{seq}");
        self.build_session(prov_id, spec, false, None)
    }

    async fn resume_session(
        &self,
        spec: ResumeSpec,
    ) -> Result<Box<dyn DriverSession>, DriverError> {
        let session_spec = SessionSpec {
            workspace: spec.workspace.clone(),
            role_instructions: spec.role_instructions.clone(),
            model: spec.model.clone(),
            effort: spec.effort.clone(),
            access: spec.access,
            approval_policy: spec.approval_policy,
            output_schema: spec.output_schema.clone(),
            mcp_servers: spec.mcp_servers.clone(),
            env: spec.env.clone(),
            constraints: spec.constraints.clone(),
        };
        let prov_id = spec.provider_session_id.clone();
        self.build_session(prov_id, session_spec, true, Some(spec))
    }
}

/// Short-path failure-preserving temporary directory safe for macOS Unix domain sockets.
///
/// On Unix, creates `0700` directories directly under `/tmp/dgt-<label>-<pid>-<seq>` so
/// `<dir>/run/dolgorae.sock` stays well under the 104-byte socket path limit. Passing tests
/// remove the directory automatically on `Drop`; panicking tests or runs with
/// `DOLGORAE_TEST_KEEP_ARTIFACTS=1` preserve it and emit one diagnostic summary to stderr.
pub struct TestTempDir {
    path: PathBuf,
    keep: bool,
}

impl TestTempDir {
    pub fn new(label: &str) -> Self {
        assert!(
            !label.is_empty() && label.len() <= MAX_TEMP_LABEL_LEN,
            "TestTempDir label must be 1..={MAX_TEMP_LABEL_LEN} bytes, got {:?}",
            label
        );
        assert!(
            !label.contains(['/', '\\', '\0']) && !label.contains(".."),
            "TestTempDir label must not contain path separators or '..', got {:?}",
            label
        );

        #[cfg(unix)]
        let base = PathBuf::from("/tmp");
        #[cfg(not(unix))]
        let base = std::env::temp_dir();

        let pid = std::process::id();
        for _ in 0..100 {
            let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
            let dir = base.join(format!("dgt-{label}-{pid}-{seq}"));
            match fs::create_dir(&dir) {
                Ok(()) => {
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::PermissionsExt;
                        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))
                            .expect("chmod 0700 TestTempDir");
                    }
                    return Self {
                        path: dir,
                        keep: false,
                    };
                }
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(err) => panic!("create TestTempDir {}: {err}", dir.display()),
            }
        }
        panic!("failed to allocate unique TestTempDir for label '{label}'");
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn join(&self, rel: impl AsRef<Path>) -> PathBuf {
        self.path.join(rel)
    }

    /// Marks this directory to remain on disk when dropped.
    pub fn keep(&mut self) {
        self.keep = true;
    }

    fn collect_diagnostics(&self) -> (Vec<PathBuf>, Vec<(PathBuf, Vec<String>)>) {
        let mut interesting = Vec::new();
        let mut stderr_logs = Vec::new();
        let mut dirs = vec![self.path.clone()];
        if let Ok(entries) = fs::read_dir(&self.path) {
            for entry in entries.flatten() {
                let p = entry.path();
                if p.is_dir() {
                    dirs.push(p);
                }
            }
        }
        for dir in dirs {
            let Ok(entries) = fs::read_dir(&dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let p = entry.path();
                if !p.is_file() {
                    continue;
                }
                let Some(name) = p.file_name().and_then(|n| n.to_str()) else {
                    continue;
                };
                if name == "state.db" || name.ends_with(".jsonl") {
                    interesting.push(p.clone());
                }
                if name == "daemon-stderr.log"
                    && let Ok(bytes) = fs::read(&p)
                {
                    let text = String::from_utf8_lossy(&bytes);
                    let all_lines: Vec<String> = text.lines().map(str::to_owned).collect();
                    let start = all_lines.len().saturating_sub(STDERR_TAIL_LINES);
                    stderr_logs.push((p, all_lines[start..].to_vec()));
                }
            }
        }
        interesting.sort();
        stderr_logs.sort_by(|a, b| a.0.cmp(&b.0));
        (interesting, stderr_logs)
    }
}

fn should_preserve_temp_dir(keep_flag: bool, panicking: bool, env_keep: bool) -> bool {
    keep_flag || panicking || env_keep
}

impl Drop for TestTempDir {
    fn drop(&mut self) {
        let env_keep = std::env::var_os("DOLGORAE_TEST_KEEP_ARTIFACTS").is_some_and(|v| v == "1");
        let panicking = std::thread::panicking();
        if should_preserve_temp_dir(self.keep, panicking, env_keep) {
            let reason = if panicking {
                "panic"
            } else if env_keep {
                "DOLGORAE_TEST_KEEP_ARTIFACTS=1"
            } else {
                "keep"
            };
            let (files, logs) = self.collect_diagnostics();
            let mut msg = format!(
                "\n[dolgorae test artifact preserved ({reason})]\n  dir: {}\n",
                self.path.display()
            );
            if !files.is_empty() {
                msg.push_str("  files:\n");
                for file in files {
                    msg.push_str(&format!("    - {}\n", file.display()));
                }
            }
            for (log_path, tail) in logs {
                msg.push_str(&format!(
                    "  {} (last {} lines):\n",
                    log_path.display(),
                    tail.len()
                ));
                for line in tail {
                    msg.push_str(&format!("    {line}\n"));
                }
            }
            eprintln!("{msg}");
            return;
        }
        let _ = fs::remove_dir_all(&self.path);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        AccessMode, ApprovalPolicy, DecisionOption, InteractionKind, LeaderExitStatus,
        PgidEmptyStatus,
    };
    use serde_json::json;

    fn sample_spec(workspace: &Path) -> SessionSpec {
        SessionSpec {
            workspace: workspace.to_path_buf(),
            role_instructions: None,
            model: None,
            effort: None,
            access: AccessMode::WorkspaceWrite,
            approval_policy: ApprovalPolicy::Interactive,
            output_schema: None,
            mcp_servers: Vec::new(),
            env: BTreeMap::new(),
            constraints: Default::default(),
        }
    }

    fn sample_turn(text: &str) -> TurnInput {
        TurnInput {
            text: text.to_owned(),
            effort: None,
            attachments: Vec::new(),
            output_schema_override: None,
        }
    }

    fn sample_interaction(id: &str) -> InteractionRequest {
        InteractionRequest::new(
            id,
            "turn-placeholder",
            InteractionKind::CommandApproval {
                command: vec!["echo".into(), "ok".into()],
                cwd: None,
                reason: Some("test".into()),
            },
            "command_approval",
            "Approve echo",
            DecisionOption::list(&[
                ("allow_once", "Allow", DecisionKind::AllowOnce),
                ("deny_once", "Deny", DecisionKind::DenyOnce),
            ]),
        )
    }

    #[tokio::test]
    async fn fake_driver_lifecycle_invariants_and_observers() {
        let drv = FakeDriver::new();
        drv.set_next_exit_proof(ExitProof {
            pgid: Some(777),
            leader_exit: LeaderExitStatus::Code { code: 0 },
            pgid_empty: PgidEmptyStatus::Empty,
        });
        drv.set_next_effort_applied(Some(true));

        let drv_for_wait = Arc::clone(&drv);
        let probe_waiter = tokio::spawn(async move { drv_for_wait.wait_for_probe(1).await });
        let caps = drv.probe().await.expect("probe");
        assert!(caps.available);
        assert_eq!(caps.driver_id, "fake-driver");
        assert_eq!(drv.probe_count(), 1);
        probe_waiter.await.expect("join probe waiter");

        let ws = TestTempDir::new("fd-ws");
        let mut sess = drv
            .start_session(sample_spec(ws.path()))
            .await
            .expect("start");
        let handle = drv.wait_for_start(1).await;
        let mut rx = sess.take_events().expect("take events");
        assert_eq!(sess.provider_session_id(), "prov-sess-1");

        // Scripted AutoComplete turn.
        handle.enqueue_turn_script(TurnScript::complete_with_json("done", json!({"ok": true})));
        let ack = sess.send_turn(sample_turn("hello")).await.expect("turn 1");
        assert_eq!(ack.turn_id, "turn-1");
        assert_eq!(ack.effort_applied, Some(true));
        let (tid, input) = handle.wait_for_turn(1).await;
        assert_eq!(tid, "turn-1");
        assert_eq!(input.text, "hello");
        assert!(matches!(
            rx.recv().await,
            Some(NormalizedEvent::TurnStarted { turn_id }) if turn_id == "turn-1"
        ));
        assert!(matches!(
            rx.recv().await,
            Some(NormalizedEvent::AssistantMessage {
                structured_output: Some(_),
                ..
            })
        ));
        assert!(matches!(
            rx.recv().await,
            Some(NormalizedEvent::TurnCompleted {
                status: TurnTerminalStatus::Completed,
                ..
            })
        ));

        // Overlapping active turn must be rejected with InvalidConfig.
        handle.enqueue_turn_script(TurnScript::wait_for_interaction(
            sample_interaction("int-1"),
            ScriptedFollowUp {
                text: Some("after approval".into()),
                ..ScriptedFollowUp::default()
            },
            false,
        ));
        let ack2 = sess.send_turn(sample_turn("second")).await.expect("turn 2");
        assert_eq!(ack2.turn_id, "turn-2");
        handle.wait_for_pending_interaction("int-1").await;
        assert!(matches!(
            sess.send_turn(sample_turn("overlap")).await,
            Err(DriverError::InvalidConfig(_))
        ));

        // Unknown interaction ID must be rejected with InvalidConfig.
        assert!(matches!(
            sess.answer_interaction(InteractionAnswer {
                interaction_id: "missing".into(),
                decision_id: "allow_once".into(),
                answers: BTreeMap::new(),
                payload: None,
            })
            .await,
            Err(DriverError::InvalidConfig(_))
        ));

        // Answering pending interaction resolves it and completes turn 2.
        sess.answer_interaction(InteractionAnswer {
            interaction_id: "int-1".into(),
            decision_id: "allow_once".into(),
            answers: BTreeMap::new(),
            payload: None,
        })
        .await
        .expect("answer int-1");
        let (answered_id, _) = handle.wait_for_answer(1).await;
        assert_eq!(answered_id, "int-1");
        // Already-resolved interaction must be rejected on repeat answer.
        assert!(matches!(
            sess.answer_interaction(InteractionAnswer {
                interaction_id: "int-1".into(),
                decision_id: "allow_once".into(),
                answers: BTreeMap::new(),
                payload: None,
            })
            .await,
            Err(DriverError::InvalidConfig(_))
        ));

        // Interrupt resolves open pending interaction with None and completes turn as Interrupted.
        handle.enqueue_turn_script(TurnScript::wait_for_interaction(
            sample_interaction("int-2"),
            ScriptedFollowUp::default(),
            false,
        ));
        let ack3 = sess.send_turn(sample_turn("third")).await.expect("turn 3");
        sess.interrupt_turn(&ack3.turn_id).await.expect("interrupt");
        assert_eq!(handle.wait_for_interrupt(1).await, "turn-3");
        let mut saw_resolved_none = false;
        let mut saw_interrupted = false;
        while let Ok(ev) = rx.try_recv() {
            match ev {
                NormalizedEvent::InteractionResolved {
                    interaction_id,
                    decision_id: None,
                    ..
                } if interaction_id == "int-2" => saw_resolved_none = true,
                NormalizedEvent::TurnCompleted {
                    turn_id,
                    status: TurnTerminalStatus::Interrupted,
                    ..
                } if turn_id == "turn-3" => saw_interrupted = true,
                _ => {}
            }
        }
        assert!(saw_resolved_none && saw_interrupted);

        // Close returns configured ExitProof and closes session cleanly.
        let proof = sess.close().await.expect("close");
        handle.wait_for_closed().await;
        assert_eq!(proof.pgid, Some(777));
        assert_eq!(proof.pgid_empty, PgidEmptyStatus::Empty);

        // Resume preserves provider_session_id, continues turn IDs monotonically (F3),
        // and records separate started/resumed handles (F6).
        let resumed = drv
            .resume_session(ResumeSpec {
                provider_session_id: "prov-sess-1".into(),
                workspace: ws.path().to_path_buf(),
                role_instructions: None,
                model: None,
                effort: None,
                access: AccessMode::ReadOnly,
                approval_policy: ApprovalPolicy::AutoDeny,
                output_schema: None,
                mcp_servers: Vec::new(),
                env: BTreeMap::new(),
                constraints: Default::default(),
            })
            .await
            .expect("resume");
        assert_eq!(resumed.provider_session_id(), "prov-sess-1");
        assert_eq!(drv.resumed_specs().len(), 1);
        let resumed_handle = drv.wait_for_resume(1).await;
        assert_eq!(resumed_handle.provider_session_id(), "prov-sess-1");
        let ack_after_resume = resumed
            .send_turn(sample_turn("fourth"))
            .await
            .expect("turn 4 after resume");
        assert_eq!(ack_after_resume.turn_id, "turn-4");

        // Starting another session after a resume still returns the right started handle.
        let sess2 = drv
            .start_session(sample_spec(ws.path()))
            .await
            .expect("start second");
        let handle2 = drv.wait_for_start(2).await;
        assert_eq!(handle2.provider_session_id(), sess2.provider_session_id());
        assert_eq!(handle2.provider_session_id(), "prov-sess-2");
    }

    #[tokio::test]
    async fn fault_stub_covers_probe_start_hang_and_eof_ordering() {
        let drv = FakeDriver::new();

        // probe_unavailable
        drv.update_faults(|f| f.probe_unavailable = Some("cli missing".into()));
        let caps = drv.probe().await.expect("unavailable caps");
        assert!(!caps.available);
        assert_eq!(caps.unavailable_reason.as_deref(), Some("cli missing"));

        // start_error classified
        drv.update_faults(|f| {
            f.probe_unavailable = None;
            f.start_error = Some(FaultError::auth("expired login"));
        });
        let ws = TestTempDir::new("fault-ws");
        let err = match drv.start_session(sample_spec(ws.path())).await {
            Ok(_) => panic!("expected auth error"),
            Err(err) => err,
        };
        assert_eq!(err.kind(), DriverErrorKind::Auth);

        // hang_before_turn_started + eof_after_turn_started ordering
        let gate = Arc::new(Notify::new());
        drv.set_faults(FaultStub {
            hang_before_turn_started: Some(Arc::clone(&gate)),
            eof_after_turn_started: Some("pipe closed".into()),
            ..FaultStub::default()
        });
        let mut sess = drv
            .start_session(sample_spec(ws.path()))
            .await
            .expect("start");
        let mut rx = sess.take_events().expect("events");
        let unblock = tokio::spawn(async move {
            tokio::task::yield_now().await;
            gate.notify_one();
        });
        let ack = sess.send_turn(sample_turn("boom")).await.expect("ack");
        unblock.await.expect("join unblock");
        assert_eq!(ack.turn_id, "turn-1");

        let mut events = Vec::new();
        while let Some(ev) = rx.recv().await {
            events.push(ev);
        }
        assert!(matches!(
            events.as_slice(),
            [
                NormalizedEvent::TurnStarted { .. },
                NormalizedEvent::TurnCompleted {
                    status: TurnTerminalStatus::Failed,
                    ..
                },
                NormalizedEvent::SessionClosed { .. },
            ]
        ));
    }

    #[tokio::test]
    async fn auto_deny_policy_resolves_scripted_interaction_with_deny_id_and_follow_up() {
        let drv = FakeDriver::new();
        drv.set_default_turn_script(TurnScript::wait_for_interaction(
            sample_interaction("int-deny"),
            ScriptedFollowUp {
                text: Some("denied cleanly".into()),
                ..ScriptedFollowUp::default()
            },
            true,
        ));
        let ws = TestTempDir::new("deny-ws");
        let mut spec = sample_spec(ws.path());
        spec.approval_policy = ApprovalPolicy::AutoDeny;
        let mut sess = drv.start_session(spec).await.expect("start");
        let mut rx = sess.take_events().expect("events");
        sess.send_turn(sample_turn("run")).await.expect("turn");

        let mut events = Vec::new();
        for _ in 0..5 {
            events.push(rx.recv().await.expect("event"));
        }
        assert!(matches!(
            &events[2],
            NormalizedEvent::InteractionResolved {
                decision_id: Some(id),
                ..
            } if id == "deny_once"
        ));
        assert!(matches!(
            &events[3],
            NormalizedEvent::AssistantMessage { text, .. } if text == "denied cleanly"
        ));
        assert!(matches!(
            &events[4],
            NormalizedEvent::TurnCompleted {
                status: TurnTerminalStatus::Completed,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn hang_reserves_turn_and_drop_releases_reservation() {
        let drv = FakeDriver::new();
        let gate = Arc::new(Notify::new());
        drv.set_faults(FaultStub {
            hang_before_turn_started: Some(Arc::clone(&gate)),
            ..FaultStub::default()
        });
        let ws = TestTempDir::new("hang-res");
        let sess: Arc<Box<dyn DriverSession>> = Arc::new(
            drv.start_session(sample_spec(ws.path()))
                .await
                .expect("start"),
        );
        let handle = drv.last_session();

        let sess_first = Arc::clone(&sess);
        let first = tokio::spawn(async move { sess_first.send_turn(sample_turn("first")).await });
        let (tid, _) = handle.wait_for_turn(1).await;
        assert_eq!(tid, "turn-1");
        assert_eq!(handle.active_turn_id().as_deref(), Some("turn-1"));

        // Overlapping turn while first is hanging MUST be rejected with InvalidConfig.
        assert!(matches!(
            sess.send_turn(sample_turn("overlap")).await,
            Err(DriverError::InvalidConfig(_))
        ));

        // Cancelling the hanging send_turn future releases the reservation.
        first.abort();
        let _ = first.await;
        handle.wait_until(|s| s.active_turn_id.is_none()).await;

        // Next turn succeeds after clearing hang gate.
        handle.update_faults(|f| f.hang_before_turn_started = None);
        let ack = sess.send_turn(sample_turn("retry")).await.expect("retry");
        assert_eq!(ack.turn_id, "turn-2");
    }

    #[tokio::test]
    async fn close_after_eof_wakes_waiter_and_eof_orders_events() {
        let drv = FakeDriver::new();
        let ws = TestTempDir::new("eof-close");
        let mut sess = drv
            .start_session(sample_spec(ws.path()))
            .await
            .expect("start");
        let handle = drv.last_session();
        let mut rx = sess.take_events().expect("events");

        handle
            .start_turn_event("turn-eof")
            .await
            .expect("start turn");
        handle
            .request_interaction(InteractionRequest::new(
                "int-eof",
                "turn-eof",
                InteractionKind::CommandApproval {
                    command: vec!["true".into()],
                    cwd: None,
                    reason: None,
                },
                "command_approval",
                "Approve",
                DecisionOption::list(&[("deny_once", "Deny", DecisionKind::DenyOnce)]),
            ))
            .await
            .expect("request interaction");

        handle
            .trigger_eof(Some("stream lost".into()))
            .await
            .expect("trigger eof");
        let mut events = Vec::new();
        while let Some(ev) = rx.recv().await {
            events.push(ev);
        }
        assert!(matches!(
            events.as_slice(),
            [
                NormalizedEvent::TurnStarted { .. },
                NormalizedEvent::InteractionRequested { .. },
                NormalizedEvent::InteractionResolved {
                    interaction_id,
                    decision_id: None,
                    ..
                },
                NormalizedEvent::TurnCompleted {
                    status: TurnTerminalStatus::Failed,
                    ..
                },
                NormalizedEvent::SessionClosed { .. },
            ] if interaction_id == "int-eof"
        ));

        // Waiter registered before close() on already-EOF'd session MUST wake up (F4).
        let waiter_handle = handle.clone();
        let waiter = tokio::spawn(async move {
            waiter_handle.wait_until(|s| s.close_count >= 1).await;
        });
        tokio::task::yield_now().await;
        sess.close().await.expect("close after eof");
        waiter.await.expect("close waiter woke up");
        assert_eq!(handle.close_count(), 1);
    }

    #[tokio::test]
    async fn finish_turn_clears_pending_interactions_for_that_turn() {
        let drv = FakeDriver::new();
        let ws = TestTempDir::new("fin-clear");
        let sess = drv
            .start_session(sample_spec(ws.path()))
            .await
            .expect("start");
        let handle = drv.last_session();
        handle.enqueue_turn_script(TurnScript::wait_for_interaction(
            sample_interaction("int-stale"),
            ScriptedFollowUp {
                text: Some("should never emit".into()),
                ..ScriptedFollowUp::default()
            },
            false,
        ));
        let ack = sess.send_turn(sample_turn("go")).await.expect("turn");
        handle.wait_for_pending_interaction("int-stale").await;
        handle
            .finish_turn(ack.turn_id, TurnTerminalStatus::Completed, None)
            .await
            .expect("finish turn");
        assert!(handle.pending_interactions().is_empty());
        assert!(matches!(
            sess.answer_interaction(InteractionAnswer {
                interaction_id: "int-stale".into(),
                decision_id: "allow_once".into(),
                answers: BTreeMap::new(),
                payload: None,
            })
            .await,
            Err(DriverError::InvalidConfig(_))
        ));
    }

    #[test]
    fn test_temp_dir_socket_length_cleanup_and_panic_retention() {
        let env_keep = std::env::var_os("DOLGORAE_TEST_KEEP_ARTIFACTS").is_some_and(|v| v == "1");
        assert!(!should_preserve_temp_dir(false, false, false));
        assert!(should_preserve_temp_dir(true, false, false));
        assert!(should_preserve_temp_dir(false, true, false));
        assert!(should_preserve_temp_dir(false, false, true));

        let normal_path;
        {
            let dir = TestTempDir::new("sockcheck");
            normal_path = dir.path().to_path_buf();
            assert!(normal_path.exists());
            #[cfg(unix)]
            {
                let run_dir = dir.join("run");
                fs::create_dir_all(&run_dir).expect("create run dir");
                let sock_path = run_dir.join("dolgorae.sock");
                let sock_bytes = sock_path.to_string_lossy().len();
                assert!(
                    sock_bytes < 104,
                    "socket path too long ({sock_bytes}): {}",
                    sock_path.display()
                );
                let listener = std::os::unix::net::UnixListener::bind(&sock_path)
                    .expect("bind unix socket inside TestTempDir");
                drop(listener);
            }
        }
        if !should_preserve_temp_dir(false, false, env_keep) {
            assert!(
                !normal_path.exists(),
                "passing TestTempDir must be removed on Drop"
            );
        }

        // Non-UTF-8 daemon-stderr.log is read lossily without dropping the tail (F10).
        let diag_dir = TestTempDir::new("diag-utf8");
        fs::write(
            diag_dir.join("daemon-stderr.log"),
            b"ok-line\nbad-\xff-\xfe-bytes\nfinal-line\n",
        )
        .expect("write non-utf8 stderr log");
        let (_, logs) = diag_dir.collect_diagnostics();
        assert_eq!(logs.len(), 1);
        assert_eq!(logs[0].1.len(), 3);
        assert_eq!(logs[0].1[0], "ok-line");
        assert!(logs[0].1[1].contains('\u{FFFD}'));
        assert_eq!(logs[0].1[2], "final-line");
        drop(diag_dir);

        let path_slot = Arc::new(Mutex::new(None));
        let path_slot_inner = Arc::clone(&path_slot);
        let result = std::panic::catch_unwind(move || {
            let dir = TestTempDir::new("paniccheck");
            fs::write(dir.join("state.db"), b"db").expect("write state.db");
            fs::write(dir.join("daemon-stderr.log"), "line1\nline2\n").expect("write stderr log");
            *path_slot_inner.lock().expect("slot") = Some(dir.path().to_path_buf());
            panic!("intentional test panic for retention check");
        });
        assert!(result.is_err());
        let preserved = path_slot
            .lock()
            .expect("slot")
            .take()
            .expect("preserved path recorded");
        assert!(
            preserved.exists(),
            "panicking TestTempDir must be preserved on Drop: {}",
            preserved.display()
        );
        fs::remove_dir_all(&preserved).expect("clean up test-created preserved dir");
        assert!(!preserved.exists());
    }
}
