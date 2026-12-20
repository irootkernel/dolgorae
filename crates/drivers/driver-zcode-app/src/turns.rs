//! The one turn that a session can run, and which ZCode messages belong to it.
//!
//! `session/send` carries Dolgorae's turn id as `inputId`, and ZCode repeats it in the events that
//! start and end the turn. Only these events connect a ZCode turn to a Dolgorae turn, so late
//! events, turns that ZCode starts by itself, and messages without a turn never do.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};

use tokio::sync::oneshot;

use crate::translate::TurnProgress;

pub(crate) struct ActiveTurn {
    pub(crate) progress: TurnProgress,
    /// JSON-RPC id of `session/send`, as the reader sees it in the response.
    pub(crate) send_key: String,
    /// Role instructions that were sent with this turn.
    pub(crate) preamble: Option<String>,
    /// ZCode took the turn: it accepted `session/send`, or already sent an event of the turn.
    pub(crate) accepted: bool,
    pub(crate) cancelling: bool,
    /// JSON-RPC id of the `session/stop` that the user's interrupt sent.
    pub(crate) stop_key: Option<String>,
    /// ZCode's own turn id.
    native_id: Option<String>,
    /// Set once `TurnStarted` was emitted. Shared, because the reader may remove the turn before
    /// `send_turn()` looks.
    started: Arc<AtomicBool>,
    /// Ends together with the `send_turn()` call that submitted the turn.
    caller: Weak<()>,
    /// Closed when the turn leaves the slot.
    ended: Option<oneshot::Sender<()>>,
}

impl ActiveTurn {
    pub(crate) fn new(
        turn_id: String,
        send_key: String,
        preamble: Option<String>,
        started: Arc<AtomicBool>,
        caller: Weak<()>,
    ) -> Self {
        Self {
            progress: TurnProgress::new(turn_id),
            send_key,
            preamble,
            accepted: false,
            cancelling: false,
            stop_key: None,
            native_id: None,
            started,
            caller,
            ended: None,
        }
    }

    pub(crate) fn is_started(&self) -> bool {
        self.started.load(Ordering::SeqCst)
    }

    /// `send_turn()` ended without a result, so nobody knows this turn. It emits nothing and gets
    /// no approval, but it keeps the slot until ZCode reports its outcome.
    fn is_abandoned(&self) -> bool {
        !self.is_started() && self.caller.strong_count() == 0
    }
}

/// What to do with an approval or question request.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RequestClaim {
    /// Belongs to the active turn, whose Dolgorae id this is.
    Owned(String),
    /// ZCode sent it again. The reply to the first copy settles all of them.
    Repeated,
    Foreign,
}

#[derive(Default)]
pub(crate) struct TurnSlot {
    pub(crate) active: Option<ActiveTurn>,
    /// Requests of the whole session that were already shown or answered.
    seen_requests: HashSet<String>,
}

impl TurnSlot {
    /// Decides whether an event belongs to the active turn. If it does, ZCode took the turn.
    pub(crate) fn claim_event(
        &mut self,
        event_type: &str,
        native_turn: Option<&str>,
        input_id: Option<&str>,
    ) -> bool {
        let Some(turn) = self.active.as_mut() else {
            return false;
        };
        // A turn that fails while ZCode prepares it ends without `turn.started`.
        let names_input = matches!(
            event_type,
            "turn.started" | "turn.completed" | "turn.failed"
        );
        if names_input && input_id == Some(turn.progress.turn_id.as_str()) {
            turn.native_id = native_turn.map(str::to_owned);
        } else if native_turn.is_none() || native_turn != turn.native_id.as_deref() {
            return false;
        }
        turn.accepted = true;
        true
    }

    /// Decides whether a request belongs to the active turn. A subagent has its own turn id, so
    /// its requests only need a turn that is running.
    pub(crate) fn claim_request(
        &mut self,
        request_id: &str,
        native_turn: Option<&str>,
        from_subagent: bool,
    ) -> RequestClaim {
        let Some(turn) = self
            .active
            .as_ref()
            .filter(|turn| !turn.cancelling && !turn.is_abandoned())
        else {
            return RequestClaim::Foreign;
        };
        let owned = match turn.native_id.as_deref() {
            Some(native) => from_subagent || native_turn == Some(native),
            None => false,
        };
        if !owned {
            return RequestClaim::Foreign;
        }
        if !self.seen_requests.insert(request_id.to_owned()) {
            return RequestClaim::Repeated;
        }
        RequestClaim::Owned(turn.progress.turn_id.clone())
    }

    /// Returns the id of an accepted turn for which `TurnStarted` is now due, once.
    pub(crate) fn start(&mut self) -> Option<String> {
        self.active
            .as_ref()
            .filter(|turn| turn.accepted && !turn.is_abandoned())
            .filter(|turn| !turn.started.swap(true, Ordering::SeqCst))
            .map(|turn| turn.progress.turn_id.clone())
    }

    /// Returns the id of the turn that the `session/stop` with this JSON-RPC id was for.
    pub(crate) fn stopped_by(&self, rpc_id: &str) -> Option<String> {
        self.active
            .as_ref()
            .filter(|turn| turn.stop_key.as_deref() == Some(rpc_id))
            .map(|turn| turn.progress.turn_id.clone())
    }

    /// Frees the slot if it still holds this turn, the user knows the turn, and ZCode never
    /// connected it to a turn of its own.
    pub(crate) fn end_unbound(&mut self, turn_id: &str) -> bool {
        self.active
            .take_if(|turn| {
                turn.progress.turn_id == turn_id && turn.native_id.is_none() && turn.is_started()
            })
            .is_some()
    }

    /// Marks the turn as unknown to any caller, if it still holds the slot. The receiver resolves
    /// when the slot is free again.
    pub(crate) fn abandon(&mut self, turn_id: &str) -> Option<oneshot::Receiver<()>> {
        let turn = self
            .active
            .as_mut()
            .filter(|turn| turn.progress.turn_id == turn_id)?;
        let (ended, receiver) = oneshot::channel();
        turn.caller = Weak::new();
        turn.ended = Some(ended);
        Some(receiver)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Fixture {
        turns: TurnSlot,
        caller: Option<Arc<()>>,
    }

    /// A submitted turn `own`, to which ZCode has not reacted yet.
    fn submitted() -> Fixture {
        let caller = Arc::new(());
        let turn = ActiveTurn::new(
            "own".into(),
            "1".into(),
            None,
            Arc::default(),
            Arc::downgrade(&caller),
        );
        Fixture {
            turns: TurnSlot {
                active: Some(turn),
                ..TurnSlot::default()
            },
            caller: Some(caller),
        }
    }

    fn running() -> Fixture {
        let mut fixture = submitted();
        let turns = &mut fixture.turns;
        assert!(turns.claim_event("turn.started", Some("n1"), Some("own")));
        assert_eq!(turns.start().as_deref(), Some("own"));
        fixture
    }

    #[test]
    fn only_events_of_the_submitted_turn_prove_that_zcode_took_it() {
        let mut turns = submitted().turns;
        for (event, native, input) in [
            ("session.updated", None, None),
            ("session.updated", Some("n0"), None),
            ("turn.started", Some("n0"), None),
            ("turn.started", Some("n0"), Some("older")),
            ("turn.completed", Some("n0"), Some("older")),
            // ZCode queued the input behind a turn of its own.
            ("turn.steerQueued", Some("n0"), Some("own")),
        ] {
            assert!(!turns.claim_event(event, native, input), "{event}");
        }
        assert!(!turns.active.as_ref().unwrap().accepted);

        assert!(turns.claim_event("turn.started", Some("n1"), Some("own")));
        assert!(turns.active.as_ref().unwrap().accepted);
        assert!(turns.claim_event("model.streaming", Some("n1"), None));
        assert!(!turns.claim_event("model.streaming", Some("n0"), None));
        assert!(!turns.claim_event("session.updated", None, None));
    }

    #[test]
    fn turn_that_fails_before_it_starts_is_recognized() {
        for event in ["turn.failed", "turn.completed"] {
            let mut turns = submitted().turns;
            assert!(turns.claim_event(event, Some("n1"), Some("own")));
        }
    }

    #[test]
    fn requests_need_the_running_turn_or_a_subagent_and_count_once() {
        use RequestClaim::{Foreign, Repeated};
        let owned = || RequestClaim::Owned("own".into());
        let mut early = submitted();
        assert_eq!(early.turns.claim_request("r", Some("n1"), false), Foreign);
        assert_eq!(early.turns.claim_request("r", Some("c1"), true), Foreign);

        let mut turns = running().turns;
        assert_eq!(turns.claim_request("r1", Some("n0"), false), Foreign);
        assert_eq!(turns.claim_request("r1", None, false), Foreign);
        assert_eq!(turns.claim_request("r1", Some("n1"), false), owned());
        assert_eq!(turns.claim_request("r1", Some("n1"), false), Repeated);
        assert_eq!(turns.claim_request("r2", Some("c1"), true), owned());

        turns.active = running().turns.active;
        assert_eq!(turns.claim_request("r2", Some("c1"), true), Repeated);
        turns.active.as_mut().unwrap().cancelling = true;
        assert_eq!(turns.claim_request("r3", Some("n1"), false), Foreign);
    }

    #[test]
    fn dropped_submission_keeps_the_slot_but_stays_invisible() {
        let mut fixture = submitted();
        fixture.caller = None;
        let turns = &mut fixture.turns;
        assert!(turns.claim_event("turn.started", Some("n1"), Some("own")));
        assert_eq!(turns.start(), None);
        assert_eq!(
            turns.claim_request("r1", Some("n1"), false),
            RequestClaim::Foreign
        );
        let mut ended = turns.abandon("own").expect("still active");
        assert!(
            ended
                .try_recv()
                .is_err_and(|e| e == oneshot::error::TryRecvError::Empty)
        );
        turns.active = None;
        assert!(
            ended
                .try_recv()
                .is_err_and(|e| e == oneshot::error::TryRecvError::Closed)
        );
        assert!(turns.abandon("own").is_none());
    }

    #[test]
    fn started_turn_survives_the_end_of_its_submission() {
        let mut fixture = running();
        fixture.caller = None;
        assert_eq!(
            fixture.turns.claim_request("r1", Some("n1"), false),
            RequestClaim::Owned("own".into())
        );
    }
}
