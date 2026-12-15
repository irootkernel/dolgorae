//! Deterministic provider-neutral session activity status vocabulary and state machine.
//!
//! Strictly separate from session lifecycle `SessionStatus` (`active`, `idle`,
//! `closed`, `failed`) with zero terminal or PTY dependencies.

use std::collections::BTreeSet;
use std::fmt;

use dolgorae_spi::{DriverErrorKind, InteractionKind};
use serde::{Deserialize, Serialize};

use crate::error::CoreError;

/// Provider-neutral high-level activity state of a session (`specs` §12.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActivityState {
    /// Session has no active turn and has not yet completed a turn in this generation.
    #[default]
    Idle,
    /// Session is actively executing a turn without blocking conditions.
    Working,
    /// Session completed its latest turn cleanly (persists deterministically until next turn/error/resume).
    Done,
    /// Session is blocked awaiting operator or external resolution (`blocked_kind` is present).
    Blocked,
    /// Session has an unrecovered turn or session failure.
    Error,
}

impl ActivityState {
    /// Canonical snake_case string representation stored in SQLite and emitted over the wire.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Working => "working",
            Self::Done => "done",
            Self::Blocked => "blocked",
            Self::Error => "error",
        }
    }

    /// Parses a persisted snake_case state string.
    pub fn parse_str(s: &str) -> Result<Self, CoreError> {
        match s {
            "idle" => Ok(Self::Idle),
            "working" => Ok(Self::Working),
            "done" => Ok(Self::Done),
            "blocked" => Ok(Self::Blocked),
            "error" => Ok(Self::Error),
            other => Err(CoreError::internal(format!(
                "invalid persisted activity_state '{other}'"
            ))),
        }
    }
}

impl fmt::Display for ActivityState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Specific reason a session is in [`ActivityState::Blocked`] (`specs` §12.1).
///
/// Concurrent blocker precedence is strictly:
/// `auth > quota > rate_limit > question > permission`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActivityBlockedKind {
    /// Authentication required or expired.
    Auth,
    /// Provider usage quota exhausted.
    Quota,
    /// Provider rate limit blocking progress.
    RateLimit,
    /// Pending user question interaction.
    Question,
    /// Pending approval, permission, MCP elicitation, or unsupported interaction.
    Permission,
}

impl ActivityBlockedKind {
    /// Canonical snake_case string representation.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Auth => "auth",
            Self::Quota => "quota",
            Self::RateLimit => "rate_limit",
            Self::Question => "question",
            Self::Permission => "permission",
        }
    }

    /// Parses a persisted snake_case blocked kind string.
    pub fn parse_str(s: &str) -> Result<Self, CoreError> {
        match s {
            "auth" => Ok(Self::Auth),
            "quota" => Ok(Self::Quota),
            "rate_limit" => Ok(Self::RateLimit),
            "question" => Ok(Self::Question),
            "permission" => Ok(Self::Permission),
            other => Err(CoreError::internal(format!(
                "invalid persisted activity_blocked_kind '{other}'"
            ))),
        }
    }

    /// Deterministic precedence rank (smaller number = higher priority).
    pub fn precedence(&self) -> u8 {
        match self {
            Self::Auth => 0,
            Self::Quota => 1,
            Self::RateLimit => 2,
            Self::Question => 3,
            Self::Permission => 4,
        }
    }
}

impl fmt::Display for ActivityBlockedKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Provider-neutral activity status reported for a session (`specs` §12).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ActivityStatus {
    /// Current activity state.
    pub state: ActivityState,
    /// Present ONLY when `state == ActivityState::Blocked`; omitted otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked_kind: Option<ActivityBlockedKind>,
}

impl Default for ActivityStatus {
    fn default() -> Self {
        Self::idle()
    }
}

impl ActivityStatus {
    /// Fresh or resumed session before its first turn.
    pub const fn idle() -> Self {
        Self {
            state: ActivityState::Idle,
            blocked_kind: None,
        }
    }

    /// Active turn running with no blocking conditions.
    pub const fn working() -> Self {
        Self {
            state: ActivityState::Working,
            blocked_kind: None,
        }
    }

    /// Session completed its latest turn cleanly.
    pub const fn done() -> Self {
        Self {
            state: ActivityState::Done,
            blocked_kind: None,
        }
    }

    /// Session is blocked awaiting operator or external resolution.
    pub const fn blocked(kind: ActivityBlockedKind) -> Self {
        Self {
            state: ActivityState::Blocked,
            blocked_kind: Some(kind),
        }
    }

    /// Session has an unrecovered turn or session failure.
    pub const fn error() -> Self {
        Self {
            state: ActivityState::Error,
            blocked_kind: None,
        }
    }

    /// Reconstructs a validated [`ActivityStatus`] from persisted SQLite columns.
    pub fn from_db(state_str: &str, blocked_kind_str: Option<&str>) -> Result<Self, CoreError> {
        let state = ActivityState::parse_str(state_str)?;
        let blocked_kind = blocked_kind_str
            .map(ActivityBlockedKind::parse_str)
            .transpose()?;
        match state {
            ActivityState::Blocked => Ok(Self {
                state,
                blocked_kind: Some(blocked_kind.unwrap_or(ActivityBlockedKind::Permission)),
            }),
            _ => Ok(Self {
                state,
                blocked_kind: None,
            }),
        }
    }
}

impl fmt::Display for ActivityStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (self.state, self.blocked_kind) {
            (ActivityState::Blocked, Some(kind)) => write!(f, "blocked/{kind}"),
            (state, _) => f.write_str(state.as_str()),
        }
    }
}

/// Minimal durable internal tracker persisted alongside a session row so
/// deterministic derivation remains exact even when older `session_events` are
/// pruned by retention limits.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ActivityTracker {
    /// Active non-retried classified blocking errors (`auth`, `quota`, `rate_limit`).
    #[serde(default)]
    pub blocking_errors: BTreeSet<ActivityBlockedKind>,
    /// True once at least one turn completed cleanly in the current session generation.
    #[serde(default)]
    pub has_clean_turn: bool,
    /// True when an unrecovered turn or session failure remains active.
    #[serde(default)]
    pub unrecovered_error: bool,
}

impl ActivityTracker {
    /// Clears active blocking errors and marks a newly started turn cleanly.
    pub(crate) fn on_turn_started(&mut self) {
        self.blocking_errors.clear();
        self.unrecovered_error = false;
    }

    /// Records a classified provider error. Retried errors (`will_retry == true`)
    /// leave activity state unchanged.
    pub(crate) fn on_classified_error(&mut self, kind: DriverErrorKind, will_retry: bool) {
        if will_retry {
            return;
        }
        if let Some(blocked) = blocked_kind_for_error_kind(kind) {
            self.blocking_errors.insert(blocked);
        } else {
            self.unrecovered_error = true;
        }
    }

    /// Updates tracker on clean turn completion (`completed`, `completed_after_denial`,
    /// or `interrupted` without an unrecovered error).
    pub(crate) fn on_turn_completed_clean(&mut self) {
        self.blocking_errors.clear();
        if !self.unrecovered_error {
            self.has_clean_turn = true;
        }
    }

    /// Updates tracker on terminal turn failure (`failed`, including core schema mismatch).
    pub(crate) fn on_turn_failed(&mut self) {
        self.blocking_errors.clear();
        self.unrecovered_error = true;
    }

    /// Updates tracker on explicit clean session close.
    ///
    /// Retains `done`, `idle`, or `error`; transitions `working` or `blocked` to `done`.
    pub(crate) fn on_clean_close(&mut self, current: ActivityStatus) {
        self.blocking_errors.clear();
        match current.state {
            ActivityState::Working | ActivityState::Blocked => {
                self.unrecovered_error = false;
                self.has_clean_turn = true;
            }
            ActivityState::Done => {
                self.unrecovered_error = false;
                self.has_clean_turn = true;
            }
            ActivityState::Idle => {
                self.unrecovered_error = false;
                self.has_clean_turn = false;
            }
            ActivityState::Error => {
                self.unrecovered_error = true;
            }
        }
    }

    /// Updates tracker on unexpected session failure or submission timeout.
    pub(crate) fn on_session_failed(&mut self) {
        self.blocking_errors.clear();
        self.unrecovered_error = true;
    }

    /// Updates tracker on daemon startup recovery, graceful shutdown detach, or
    /// failed active-session resume rollback (`interrupted_unknown`).
    ///
    /// Clears all blocking errors and clean-turn marker so the detached session
    /// settles to `error` (if an unrecovered failure exists) or `idle` otherwise.
    pub(crate) fn on_session_detached(&mut self) {
        self.blocking_errors.clear();
        self.has_clean_turn = false;
    }

    /// Resets tracker when a session is resumed into a fresh generation (`idle`).
    pub(crate) fn on_session_resumed(&mut self) {
        self.blocking_errors.clear();
        self.unrecovered_error = false;
        self.has_clean_turn = false;
    }
}

/// Maps a pending interaction kind to its `activity_status` blocked kind (`specs` §12.2).
pub(crate) fn blocked_kind_for_interaction_kind(kind: &InteractionKind) -> ActivityBlockedKind {
    match kind {
        InteractionKind::UserQuestion { .. } => ActivityBlockedKind::Question,
        InteractionKind::CommandApproval { .. }
        | InteractionKind::FileChangeApproval { .. }
        | InteractionKind::PermissionRequest { .. }
        | InteractionKind::McpElicitation { .. }
        | InteractionKind::Unsupported { .. } => ActivityBlockedKind::Permission,
    }
}

/// Maps a serialized `interactions.kind_json` column to its blocked kind.
pub(crate) fn blocked_kind_for_interaction_json(kind_json: &str) -> ActivityBlockedKind {
    match serde_json::from_str::<InteractionKind>(kind_json) {
        Ok(kind) => blocked_kind_for_interaction_kind(&kind),
        Err(_) => ActivityBlockedKind::Permission,
    }
}

/// Maps a classified [`DriverErrorKind`] to a blocking kind when it awaits operator action.
pub(crate) fn blocked_kind_for_error_kind(kind: DriverErrorKind) -> Option<ActivityBlockedKind> {
    match kind {
        DriverErrorKind::Auth => Some(ActivityBlockedKind::Auth),
        DriverErrorKind::Quota => Some(ActivityBlockedKind::Quota),
        DriverErrorKind::RateLimit => Some(ActivityBlockedKind::RateLimit),
        _ => None,
    }
}

/// Pure deterministic derivation of [`ActivityStatus`] (`specs` §12.2).
///
/// Precedence:
/// 1. Highest-precedence active blocker (`auth > quota > rate_limit > question > permission`)
/// 2. `error` if an unrecovered failure remains
/// 3. `working` if a turn is currently running
/// 4. `done` if at least one turn completed cleanly in the session generation
/// 5. `idle` otherwise
pub(crate) fn derive_activity_status(
    tracker: &ActivityTracker,
    pending_interaction_kinds: &[ActivityBlockedKind],
    has_running_turn: bool,
) -> ActivityStatus {
    if let Some(highest) = tracker
        .blocking_errors
        .iter()
        .copied()
        .chain(pending_interaction_kinds.iter().copied())
        .min_by_key(ActivityBlockedKind::precedence)
    {
        return ActivityStatus::blocked(highest);
    }
    if tracker.unrecovered_error {
        return ActivityStatus::error();
    }
    if has_running_turn {
        return ActivityStatus::working();
    }
    if tracker.has_clean_turn {
        return ActivityStatus::done();
    }
    ActivityStatus::idle()
}

#[cfg(test)]
mod tests {
    use super::*;
    use dolgorae_spi::UserQuestionItem;
    use serde_json::Value;

    #[test]
    fn activity_status_serializes_without_blocked_kind_unless_blocked() {
        for status in [
            ActivityStatus::idle(),
            ActivityStatus::working(),
            ActivityStatus::done(),
            ActivityStatus::error(),
        ] {
            let val = serde_json::to_value(status).expect("serialize");
            assert!(
                val.get("blocked_kind").is_none(),
                "non-blocked status {status} must omit blocked_kind: {val}"
            );
        }

        let blocked = ActivityStatus::blocked(ActivityBlockedKind::RateLimit);
        let val = serde_json::to_value(blocked).expect("serialize blocked");
        assert_eq!(val["state"], "blocked");
        assert_eq!(val["blocked_kind"], "rate_limit");
        assert_eq!(blocked.to_string(), "blocked/rate_limit");
    }

    #[test]
    fn concurrent_blocker_precedence_is_strict() {
        let mut tracker = ActivityTracker::default();
        // Permission alone -> permission
        assert_eq!(
            derive_activity_status(&tracker, &[ActivityBlockedKind::Permission], true),
            ActivityStatus::blocked(ActivityBlockedKind::Permission)
        );
        // Question beats permission
        assert_eq!(
            derive_activity_status(
                &tracker,
                &[
                    ActivityBlockedKind::Permission,
                    ActivityBlockedKind::Question
                ],
                true
            ),
            ActivityStatus::blocked(ActivityBlockedKind::Question)
        );
        // RateLimit beats question & permission
        tracker.on_classified_error(DriverErrorKind::RateLimit, false);
        assert_eq!(
            derive_activity_status(
                &tracker,
                &[
                    ActivityBlockedKind::Permission,
                    ActivityBlockedKind::Question
                ],
                true
            ),
            ActivityStatus::blocked(ActivityBlockedKind::RateLimit)
        );
        // Quota beats rate_limit
        tracker.on_classified_error(DriverErrorKind::Quota, false);
        assert_eq!(
            derive_activity_status(&tracker, &[ActivityBlockedKind::Question], true),
            ActivityStatus::blocked(ActivityBlockedKind::Quota)
        );
        // Auth beats quota & everything else
        tracker.on_classified_error(DriverErrorKind::Auth, false);
        assert_eq!(
            derive_activity_status(
                &tracker,
                &[
                    ActivityBlockedKind::Permission,
                    ActivityBlockedKind::Question
                ],
                true
            ),
            ActivityStatus::blocked(ActivityBlockedKind::Auth)
        );

        // Removing higher blockers falls back deterministically in exact order
        tracker.blocking_errors.remove(&ActivityBlockedKind::Auth);
        assert_eq!(
            derive_activity_status(&tracker, &[ActivityBlockedKind::Permission], true),
            ActivityStatus::blocked(ActivityBlockedKind::Quota)
        );
        tracker.blocking_errors.remove(&ActivityBlockedKind::Quota);
        assert_eq!(
            derive_activity_status(&tracker, &[ActivityBlockedKind::Permission], true),
            ActivityStatus::blocked(ActivityBlockedKind::RateLimit)
        );
        tracker
            .blocking_errors
            .remove(&ActivityBlockedKind::RateLimit);
        assert_eq!(
            derive_activity_status(&tracker, &[ActivityBlockedKind::Permission], true),
            ActivityStatus::blocked(ActivityBlockedKind::Permission)
        );
        // Clearing final blocker restores working when turn is running
        assert_eq!(
            derive_activity_status(&tracker, &[], true),
            ActivityStatus::working()
        );
    }

    #[test]
    fn clearing_blockers_falls_through_error_working_done_idle() {
        // Unrecovered error beats running turn and clean turn once blockers clear
        let tracker_err = ActivityTracker {
            blocking_errors: BTreeSet::new(),
            has_clean_turn: true,
            unrecovered_error: true,
        };
        assert_eq!(
            derive_activity_status(&tracker_err, &[], true),
            ActivityStatus::error()
        );

        // Running turn beats clean turn
        let tracker_clean = ActivityTracker {
            blocking_errors: BTreeSet::new(),
            has_clean_turn: true,
            unrecovered_error: false,
        };
        assert_eq!(
            derive_activity_status(&tracker_clean, &[], true),
            ActivityStatus::working()
        );
        assert_eq!(
            derive_activity_status(&tracker_clean, &[], false),
            ActivityStatus::done()
        );

        // Fresh/cleared without clean turn -> idle
        assert_eq!(
            derive_activity_status(&ActivityTracker::default(), &[], false),
            ActivityStatus::idle()
        );
    }

    #[test]
    fn retried_errors_do_not_block_or_fail() {
        let mut tracker = ActivityTracker::default();
        tracker.on_classified_error(DriverErrorKind::Auth, true);
        tracker.on_classified_error(DriverErrorKind::Timeout, true);
        assert_eq!(
            derive_activity_status(&tracker, &[], true),
            ActivityStatus::working()
        );

        tracker.on_classified_error(DriverErrorKind::Protocol, false);
        assert_eq!(
            derive_activity_status(&tracker, &[], true),
            ActivityStatus::error()
        );
    }

    #[test]
    fn clean_close_and_detach_follow_spec_rules() {
        // Working -> clean close -> done
        let mut t = ActivityTracker::default();
        t.on_clean_close(ActivityStatus::working());
        assert_eq!(
            derive_activity_status(&t, &[], false),
            ActivityStatus::done()
        );

        // Blocked -> clean close -> done
        let mut t2 = ActivityTracker::default();
        t2.on_classified_error(DriverErrorKind::Auth, false);
        t2.on_clean_close(ActivityStatus::blocked(ActivityBlockedKind::Auth));
        assert_eq!(
            derive_activity_status(&t2, &[], false),
            ActivityStatus::done()
        );

        // Idle -> clean close -> retains idle
        let mut t3 = ActivityTracker::default();
        t3.on_clean_close(ActivityStatus::idle());
        assert_eq!(
            derive_activity_status(&t3, &[], false),
            ActivityStatus::idle()
        );

        // Error -> clean close -> retains error
        let mut t4 = ActivityTracker {
            unrecovered_error: true,
            ..Default::default()
        };
        t4.on_clean_close(ActivityStatus::error());
        assert_eq!(
            derive_activity_status(&t4, &[], false),
            ActivityStatus::error()
        );

        // Detach without failure -> idle; detach with unrecovered failure -> error
        let mut t5 = ActivityTracker {
            has_clean_turn: true,
            ..Default::default()
        };
        t5.on_classified_error(DriverErrorKind::Quota, false);
        t5.on_session_detached();
        assert_eq!(
            derive_activity_status(&t5, &[], false),
            ActivityStatus::idle()
        );

        let mut t6 = ActivityTracker {
            unrecovered_error: true,
            ..Default::default()
        };
        t6.on_session_detached();
        assert_eq!(
            derive_activity_status(&t6, &[], false),
            ActivityStatus::error()
        );
    }

    #[test]
    fn interaction_kind_mapping_covers_all_variants() {
        assert_eq!(
            blocked_kind_for_interaction_kind(&InteractionKind::UserQuestion {
                questions: vec![UserQuestionItem {
                    id: "q1".to_owned(),
                    header: None,
                    question: "Proceed?".to_owned(),
                    options: Vec::new(),
                    allows_other: true,
                    is_secret: false,
                }]
            }),
            ActivityBlockedKind::Question
        );
        for kind in [
            InteractionKind::CommandApproval {
                command: vec!["ls".to_owned()],
                cwd: None,
                reason: None,
            },
            InteractionKind::FileChangeApproval {
                changes: Vec::new(),
                reason: None,
            },
            InteractionKind::PermissionRequest {
                permissions: vec!["write".to_owned()],
                reason: None,
            },
            InteractionKind::McpElicitation {
                server_name: "srv".to_owned(),
                message: "msg".to_owned(),
                requested_schema: None,
            },
            InteractionKind::Unsupported {
                original_kind: "custom".to_owned(),
                reason: None,
                payload: Value::Null,
            },
        ] {
            assert_eq!(
                blocked_kind_for_interaction_kind(&kind),
                ActivityBlockedKind::Permission
            );
        }
    }
}
