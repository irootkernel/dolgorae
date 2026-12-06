//! Provider-neutral streaming session turn lifecycle and pending-interaction state helpers.

use std::collections::HashMap;

use dolgorae_spi::DriverError;

/// Tracks active/completed turns and reader closure for streaming driver sessions.
#[derive(Debug, Default)]
pub struct TurnLifecycleState {
    pub active_turn: Option<String>,
    pub last_completed_turn: Option<String>,
    pub in_flight_start: Option<String>,
    pub reader_closed: bool,
}

impl TurnLifecycleState {
    /// Records an active turn ID from an in-flight start response when not already completed.
    pub fn record_start_response(&mut self, request_key: &str, turn_id: Option<String>) {
        if self.in_flight_start.as_deref() == Some(request_key) {
            self.in_flight_start = None;
            if let Some(tid) = turn_id
                && self.last_completed_turn.as_deref() != Some(tid.as_str())
            {
                self.active_turn = Some(tid);
            }
        }
    }

    /// Marks `turn_id` active if no active turn exists and it has not already completed.
    pub fn activate_if_open(&mut self, turn_id: String) {
        if self.active_turn.is_none()
            && self.last_completed_turn.as_deref() != Some(turn_id.as_str())
        {
            self.active_turn = Some(turn_id);
        }
    }

    /// Records completion of `turn_id` and clears `active_turn` when matching.
    pub fn on_turn_completed(&mut self, turn_id: &str) {
        self.last_completed_turn = Some(turn_id.to_owned());
        if self.active_turn.as_deref() == Some(turn_id) {
            self.active_turn = None;
        }
    }

    /// Marks the stdout reader closed and returns any unfinished active turn ID.
    pub fn on_reader_closed(&mut self) -> Option<String> {
        self.reader_closed = true;
        self.in_flight_start = None;
        let open = self.active_turn.take();
        if let Some(ref tid) = open {
            self.last_completed_turn = Some(tid.clone());
        }
        open
    }
}

/// One in-flight interactive request owned privately by a driver session.
#[derive(Debug)]
pub struct PendingInteractionEntry<T> {
    pub wire_key: String,
    pub turn_id: String,
    pub allowed_decisions: Vec<String>,
    pub state: T,
}

/// Manages in-flight interactive requests with opaque ID lookup, decision validation, and wire-key resolution.
#[derive(Debug)]
pub struct PendingInteractionTable<T>(HashMap<String, PendingInteractionEntry<T>>);

impl<T> Default for PendingInteractionTable<T> {
    fn default() -> Self {
        Self(HashMap::new())
    }
}

impl<T> PendingInteractionTable<T> {
    pub fn insert(&mut self, interaction_id: String, entry: PendingInteractionEntry<T>) {
        self.0.insert(interaction_id, entry);
    }

    pub fn take_valid(
        &mut self,
        interaction_id: &str,
        decision_id: &str,
    ) -> Result<PendingInteractionEntry<T>, DriverError> {
        let entry = self.0.get(interaction_id).ok_or_else(|| {
            DriverError::InvalidConfig(format!("interaction '{interaction_id}' not pending"))
        })?;
        if !entry.allowed_decisions.iter().any(|d| d == decision_id) {
            return Err(DriverError::InvalidConfig(format!(
                "invalid decision '{decision_id}'"
            )));
        }
        Ok(self.0.remove(interaction_id).expect("checked"))
    }

    pub fn resolve_by_wire_key(
        &mut self,
        wire_key: &str,
        fallback_turn: &str,
    ) -> Option<(String, String)> {
        let iid = self
            .0
            .iter()
            .find(|(_, p)| p.wire_key == wire_key)?
            .0
            .clone();
        let tid = self
            .0
            .remove(&iid)
            .map_or_else(|| fallback_turn.to_owned(), |p| p.turn_id);
        Some((iid, tid))
    }

    pub fn drain_for_turn(&mut self, turn_id: &str) -> Vec<(String, PendingInteractionEntry<T>)> {
        let ids: Vec<String> = self
            .0
            .iter()
            .filter(|(_, p)| turn_id.is_empty() || p.turn_id == turn_id)
            .map(|(k, _)| k.clone())
            .collect();
        ids.into_iter()
            .filter_map(|k| self.0.remove(&k).map(|v| (k, v)))
            .collect()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn clear(&mut self) {
        self.0.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn turn_lifecycle_tracks_start_completion_and_reader_eof() {
        let mut turns = TurnLifecycleState {
            in_flight_start: Some("req-1".into()),
            ..Default::default()
        };
        turns.record_start_response("req-1", Some("t1".into()));
        assert_eq!(turns.active_turn.as_deref(), Some("t1"));
        assert!(turns.in_flight_start.is_none());

        turns.on_turn_completed("t1");
        assert!(turns.active_turn.is_none());
        assert_eq!(turns.last_completed_turn.as_deref(), Some("t1"));

        // Duplicate late activation of an already completed turn is ignored.
        turns.activate_if_open("t1".into());
        assert!(turns.active_turn.is_none());

        // Reader EOF returns unfinished active turn and marks reader_closed.
        turns.activate_if_open("t2".into());
        assert_eq!(turns.on_reader_closed().as_deref(), Some("t2"));
        assert!(turns.reader_closed);
        assert!(turns.active_turn.is_none());
        assert_eq!(turns.last_completed_turn.as_deref(), Some("t2"));
    }

    #[test]
    fn pending_interaction_table_validates_decisions_and_resolves_by_wire_key() {
        let mut table = PendingInteractionTable::default();
        table.insert(
            "int-1".into(),
            PendingInteractionEntry {
                wire_key: "42".into(),
                turn_id: "t1".into(),
                allowed_decisions: vec!["allow_once".into(), "deny_once".into()],
                state: "payload-1",
            },
        );
        assert!(table.take_valid("missing", "allow_once").is_err());
        assert!(table.take_valid("int-1", "invalid").is_err());
        let taken = table.take_valid("int-1", "allow_once").expect("valid");
        assert_eq!(taken.state, "payload-1");
        assert!(table.take_valid("int-1", "allow_once").is_err());

        table.insert(
            "int-2".into(),
            PendingInteractionEntry {
                wire_key: "99".into(),
                turn_id: "t2".into(),
                allowed_decisions: vec!["deny_once".into()],
                state: "payload-2",
            },
        );
        assert_eq!(
            table.resolve_by_wire_key("99", "fallback"),
            Some(("int-2".into(), "t2".into()))
        );
        assert_eq!(table.resolve_by_wire_key("99", "fallback"), None);
        assert!(table.is_empty());

        table.insert(
            "int-3".into(),
            PendingInteractionEntry {
                wire_key: "100".into(),
                turn_id: "t3".into(),
                allowed_decisions: vec!["deny_once".into()],
                state: "p3",
            },
        );
        table.insert(
            "int-4".into(),
            PendingInteractionEntry {
                wire_key: "101".into(),
                turn_id: "t4".into(),
                allowed_decisions: vec!["deny_once".into()],
                state: "p4",
            },
        );
        let drained = table.drain_for_turn("t3");
        assert_eq!(drained.len(), 1);
        assert_eq!(drained[0].0, "int-3");
        assert!(!table.is_empty());
        assert_eq!(table.drain_for_turn("").len(), 1);
        assert!(table.is_empty());
    }
}
