//! Domain models, strict decimal `Cursor`, and API/MCP contract types.

use std::collections::BTreeMap;
use std::fmt;
use std::ops::{Deref, DerefMut};
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use dolgorae_spi::{
    AccessMode, ApprovalPolicy, AttachmentRef, DecisionOption, DriverCapabilities,
    EffectiveSetting, EffectiveSettings, ExitProof, InteractionKind, SessionConstraints,
};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

use crate::activity::ActivityStatus;
use crate::error::CoreError;
use crate::{MAX_ARTIFACT_BYTES, MAX_INLINE_BYTES, MAX_PAGE_BYTES, MAX_RECEIVE_BYTES};

/// Default maximum delegation nesting depth.
pub const DEFAULT_MAX_DELEGATION_DEPTH: u8 = 3;

/// Hard upper bound for `SessionPolicy.max_delegation_depth`.
pub const HARD_MAX_DELEGATION_DEPTH: u8 = 8;

/// Default maximum durable events retained per session before pruning.
pub const DEFAULT_MAX_RETAINED_EVENTS: u64 = 10_000;

/// Default maximum mailbox messages stored per session (`specs` §14.4).
pub const DEFAULT_MAX_MAILBOX_MESSAGES_PER_SESSION: u64 = 256;

/// Default maximum mailbox message body size in UTF-8 bytes (1 MiB; `specs` §14.4).
pub const DEFAULT_MAX_MAILBOX_MESSAGE_BYTES: usize = 1_048_576;

/// Classification of a durable mailbox message (`specs` §14.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MailboxMessageKind {
    #[default]
    Message,
    Note,
    Instruction,
    Result,
    Alert,
}

impl MailboxMessageKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Message => "message",
            Self::Note => "note",
            Self::Instruction => "instruction",
            Self::Result => "result",
            Self::Alert => "alert",
        }
    }

    pub fn parse_str(s: &str) -> Result<Self, CoreError> {
        match s {
            "message" => Ok(Self::Message),
            "note" => Ok(Self::Note),
            "instruction" => Ok(Self::Instruction),
            "result" => Ok(Self::Result),
            "alert" => Ok(Self::Alert),
            other => Err(CoreError::bad_request(format!(
                "invalid mailbox message kind '{other}'"
            ))),
        }
    }

    pub(crate) fn parse_db_str(s: &str) -> Result<Self, CoreError> {
        Self::parse_str(s)
            .map_err(|_| CoreError::internal(format!("invalid mailbox message kind '{s}'")))
    }
}

/// Sender attribution separating host-posted messages from self and peer actors (`specs` §14.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MailboxSenderKind {
    #[default]
    Host,
    #[serde(rename = "self")]
    Self_,
    Actor,
}

impl MailboxSenderKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Host => "host",
            Self::Self_ => "self",
            Self::Actor => "actor",
        }
    }

    pub fn parse_str(s: &str) -> Result<Self, CoreError> {
        match s {
            "host" => Ok(Self::Host),
            "self" => Ok(Self::Self_),
            "actor" => Ok(Self::Actor),
            other => Err(CoreError::bad_request(format!(
                "invalid mailbox sender_kind '{other}'"
            ))),
        }
    }

    pub(crate) fn parse_db_str(s: &str) -> Result<Self, CoreError> {
        Self::parse_str(s)
            .map_err(|_| CoreError::internal(format!("invalid mailbox sender_kind '{s}'")))
    }
}

/// Opt-in mailbox tool surface profile for a session (`specs` §14.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MailboxToolProfile {
    #[default]
    None,
    SelfOnly,
    Full,
}

impl MailboxToolProfile {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::SelfOnly => "self_only",
            Self::Full => "full",
        }
    }

    pub fn parse_str(s: &str) -> Result<Self, CoreError> {
        match s {
            "none" => Ok(Self::None),
            "self_only" => Ok(Self::SelfOnly),
            "full" => Ok(Self::Full),
            other => Err(CoreError::bad_request(format!(
                "invalid mailbox_tools profile '{other}'"
            ))),
        }
    }

    pub(crate) fn parse_db_str(s: &str) -> Result<Self, CoreError> {
        Self::parse_str(s)
            .map_err(|_| CoreError::internal(format!("invalid mailbox_tool_profile '{s}'")))
    }
}

/// Session-level effective settings combining driver-reported settings with
/// core-owned `mailbox_output_available` (`specs` §13.1 #12, §14.4).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionEffectiveSettings {
    #[serde(flatten)]
    pub driver: EffectiveSettings,
    #[serde(default)]
    pub mailbox_output_available: EffectiveSetting<bool>,
}

impl Deref for SessionEffectiveSettings {
    type Target = EffectiveSettings;

    fn deref(&self) -> &Self::Target {
        &self.driver
    }
}

impl DerefMut for SessionEffectiveSettings {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.driver
    }
}

impl From<EffectiveSettings> for SessionEffectiveSettings {
    fn from(driver: EffectiveSettings) -> Self {
        Self {
            driver,
            mailbox_output_available: EffectiveSetting::default(),
        }
    }
}

/// Canonical unsigned 64-bit decimal cursor (`^(0|[1-9][0-9]*)$`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Cursor(pub u64);

impl Cursor {
    pub fn parse(raw: &str) -> Result<Self, CoreError> {
        if raw.is_empty() {
            return Err(CoreError::bad_request("cursor must not be empty"));
        }
        let bytes = raw.as_bytes();
        if bytes.len() > 1 && bytes[0] == b'0' {
            return Err(CoreError::bad_request(format!(
                "cursor '{raw}' must not have leading zeros"
            )));
        }
        if !bytes.iter().all(|b| b.is_ascii_digit()) {
            return Err(CoreError::bad_request(format!(
                "cursor '{raw}' must contain only ASCII digits"
            )));
        }
        let val = raw
            .parse::<u64>()
            .map_err(|_| CoreError::bad_request(format!("cursor '{raw}' overflows u64")))?;
        Ok(Self(val))
    }

    pub fn value(self) -> u64 {
        self.0
    }
}

impl fmt::Display for Cursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl Serialize for Cursor {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0.to_string())
    }
}

impl<'de> Deserialize<'de> for Cursor {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::parse(&raw).map_err(serde::de::Error::custom)
    }
}

/// Normative size bounds reported by `/v2/capabilities`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SizeBounds {
    pub max_inline_bytes: usize,
    pub max_artifact_bytes: usize,
    pub max_page_bytes: usize,
    pub max_receive_bytes: usize,
}

impl Default for SizeBounds {
    fn default() -> Self {
        Self {
            max_inline_bytes: MAX_INLINE_BYTES,
            max_artifact_bytes: MAX_ARTIFACT_BYTES,
            max_page_bytes: MAX_PAGE_BYTES,
            max_receive_bytes: MAX_RECEIVE_BYTES,
        }
    }
}

/// Normative correlation-context capabilities reported by `/v2/capabilities` (ADR-003).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContextRefsCapabilities {
    pub supported: bool,
    pub max_refs: usize,
    pub max_ref_bytes: usize,
    pub max_env_bytes: usize,
    pub max_exported_external_refs: usize,
    pub env_var: String,
    pub header: String,
}

impl Default for ContextRefsCapabilities {
    fn default() -> Self {
        Self {
            supported: true,
            max_refs: crate::context::MAX_CONTEXT_REFS,
            max_ref_bytes: crate::context::MAX_CONTEXT_REF_BYTES,
            max_env_bytes: crate::context::MAX_AQUARIUM_CONTEXT_BYTES,
            max_exported_external_refs: crate::context::MAX_EXPORTED_EXTERNAL_REFS,
            env_var: crate::context::AQUARIUM_CONTEXT_ENV.to_owned(),
            header: crate::context::AQUARIUM_CONTEXT_HEADER.to_owned(),
        }
    }
}

/// Daemon capability probe snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapabilitiesSnapshot {
    pub api_version: String,
    pub bounds: SizeBounds,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_refs: Option<ContextRefsCapabilities>,
    pub drivers: Vec<DriverCapabilities>,
}

/// Immutable reference to a content-addressed artifact.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactRef {
    pub artifact_id: String,
    pub sha256: String,
    pub media_type: String,
    pub byte_len: u64,
}

/// Delegation & collaboration policy inherited by a root session tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionPolicy {
    #[serde(default = "default_max_delegation_depth")]
    pub max_delegation_depth: u8,
    #[serde(default = "default_allow_actor_collaboration")]
    pub allow_actor_collaboration: bool,
}

fn default_max_delegation_depth() -> u8 {
    DEFAULT_MAX_DELEGATION_DEPTH
}

fn default_allow_actor_collaboration() -> bool {
    true
}

impl Default for SessionPolicy {
    fn default() -> Self {
        Self {
            max_delegation_depth: DEFAULT_MAX_DELEGATION_DEPTH,
            allow_actor_collaboration: true,
        }
    }
}

impl SessionPolicy {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.max_delegation_depth > HARD_MAX_DELEGATION_DEPTH {
            return Err(CoreError::bad_request(format!(
                "max_delegation_depth {} exceeds hard cap {}",
                self.max_delegation_depth, HARD_MAX_DELEGATION_DEPTH
            )));
        }
        Ok(())
    }
}

/// Origin of a resolved Role / Persona definition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoleSource {
    Workspace,
    UserGlobal,
}

/// Summary of a Role / Persona definition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoleSummary {
    pub name: String,
    pub source: RoleSource,
    #[serde(default)]
    pub driver: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub effort: Option<String>,
    pub access: AccessMode,
    pub approval_policy: ApprovalPolicy,
    pub snapshot_sha256: String,
}

/// Full Role / Persona definition including Markdown instructions.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RoleDetail {
    #[serde(flatten)]
    pub summary: RoleSummary,
    pub instructions: String,
    #[serde(default)]
    pub output_schema: Option<Value>,
}

/// Lifecycle state of a durable session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionStatus {
    Active,
    Idle,
    Closed,
    Failed,
}

impl SessionStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Idle => "idle",
            Self::Closed => "closed",
            Self::Failed => "failed",
        }
    }

    pub fn parse_str(s: &str) -> Result<Self, CoreError> {
        match s {
            "active" => Ok(Self::Active),
            "idle" => Ok(Self::Idle),
            "closed" => Ok(Self::Closed),
            "failed" => Ok(Self::Failed),
            other => Err(CoreError::internal(format!(
                "invalid session status '{other}'"
            ))),
        }
    }
}

/// Inline instruction bundle supplied at session creation in place of a role file (`specs` §14.3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InlineInstructions {
    pub name: String,
    pub text: String,
}

fn default_true() -> bool {
    true
}

/// Request to start a root session or delegated child actor.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CreateSessionRequest {
    pub workspace: PathBuf,
    pub driver: Option<String>,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub inline_instructions: Option<InlineInstructions>,
    #[serde(default)]
    pub parent_session_id: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub effort: Option<String>,
    #[serde(default)]
    pub access: Option<AccessMode>,
    #[serde(default)]
    pub approval_policy: Option<ApprovalPolicy>,
    #[serde(default)]
    pub output_schema: Option<Value>,
    #[serde(default)]
    pub allow_delegation: bool,
    #[serde(default)]
    pub mailbox_tools: Option<MailboxToolProfile>,
    #[serde(default)]
    pub policy: Option<SessionPolicy>,
    #[serde(default)]
    pub context_refs: Vec<String>,
    #[serde(default)]
    pub constraints: SessionConstraints,
    #[serde(default)]
    pub mcp_servers: Vec<dolgorae_spi::McpServerInjection>,
    #[serde(default = "default_true")]
    pub require_mcp_attach_verification: bool,
}

/// Request to resume an idle/detached session.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResumeSessionRequest {
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub effort: Option<String>,
    #[serde(default)]
    pub access: Option<AccessMode>,
    #[serde(default)]
    pub approval_policy: Option<ApprovalPolicy>,
}

/// Coherent session snapshot with monotonic stamp invariants.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionSnapshot {
    pub session_id: String,
    pub root_session_id: String,
    #[serde(default)]
    pub parent_session_id: Option<String>,
    pub depth: u8,
    pub policy: SessionPolicy,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instruction_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instruction_sha256: Option<String>,
    pub driver: String,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub effort: Option<String>,
    pub workspace: String,
    pub status: SessionStatus,
    #[serde(default)]
    pub activity_status: ActivityStatus,
    pub access: AccessMode,
    pub approval_policy: ApprovalPolicy,
    pub session_generation: u64,
    pub revision: u64,
    pub head_cursor: Cursor,
    pub interaction_revision: u64,
    #[serde(default)]
    pub active_turn_id: Option<String>,
    pub pending_interaction_count: u64,
    #[serde(default)]
    pub context_refs: Vec<String>,
    #[serde(default)]
    pub mailbox_tools: MailboxToolProfile,
    #[serde(default)]
    pub effective_settings: SessionEffectiveSettings,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_proof: Option<ExitProof>,
}

/// Explicit confirmation payload returned after permanently purging a closed session (`specs` §14.2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PurgeSessionResponse {
    pub session_id: String,
    pub purged: bool,
    pub purged_at: String,
    pub deleted_events: u64,
    pub deleted_turns: u64,
    pub deleted_interactions: u64,
    pub deleted_mailbox_messages: u64,
    pub deleted_artifacts: u64,
    pub preserved_shared_artifacts: u64,
}

/// Filter for listing sessions.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SessionFilter {
    pub parent_session_id: Option<String>,
    pub root_session_id: Option<String>,
    pub status: Option<SessionStatus>,
    pub workspace: Option<String>,
    pub context_ref: Option<String>,
}

/// Request to submit a turn to an active session.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SubmitTurnRequest {
    pub text: String,
    #[serde(default)]
    pub effort: Option<String>,
    #[serde(default)]
    pub attachments: Vec<AttachmentRef>,
    #[serde(default)]
    pub output_schema_override: Option<Value>,
}

/// Turn acceptance envelope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnAccepted {
    pub session_id: String,
    pub turn_id: String,
    pub revision: u64,
    pub head_cursor: Cursor,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort_applied: Option<bool>,
}

/// Persisted lifecycle status of a turn record (`specs` §14.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnRecordStatus {
    Running,
    Completed,
    CompletedAfterDenial,
    Interrupted,
    InterruptedUnknown,
    Failed,
    Unknown,
}

impl TurnRecordStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Completed => "completed",
            Self::CompletedAfterDenial => "completed_after_denial",
            Self::Interrupted => "interrupted",
            Self::InterruptedUnknown => "interrupted_unknown",
            Self::Failed => "failed",
            Self::Unknown => "unknown",
        }
    }

    pub fn parse_str(s: &str) -> Result<Self, CoreError> {
        match s {
            "running" => Ok(Self::Running),
            "completed" => Ok(Self::Completed),
            "completed_after_denial" => Ok(Self::CompletedAfterDenial),
            "interrupted" => Ok(Self::Interrupted),
            "interrupted_unknown" => Ok(Self::InterruptedUnknown),
            "failed" => Ok(Self::Failed),
            "unknown" => Ok(Self::Unknown),
            other => Err(CoreError::internal(format!(
                "invalid turn status '{other}'"
            ))),
        }
    }
}

/// Status-only turn record omitting prompt text and assistant output bodies (`specs` §14.1).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TurnRecord {
    pub turn_id: String,
    pub session_id: String,
    pub session_generation: u64,
    pub status: TurnRecordStatus,
    pub created_at: String,
    #[serde(default)]
    pub completed_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_details: Option<Value>,
    pub denied_interactions_count: u64,
    #[serde(default)]
    pub delivered_mailbox_message_ids: Vec<String>,
}

/// Listing response for status-only turn records of a session (`specs` §14.1).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TurnListResponse {
    pub session_id: String,
    pub revision: u64,
    pub head_cursor: Cursor,
    pub turns: Vec<TurnRecord>,
}

/// Final post-denial assistant output attached to `TurnResult` (`specs` §14.1).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TurnAssistantOutput {
    pub cursor: Cursor,
    pub created_at: String,
    #[serde(default)]
    pub item_id: Option<String>,
    #[serde(default)]
    pub inline_text: Option<String>,
    #[serde(default)]
    pub artifact: Option<ArtifactRef>,
    #[serde(default)]
    pub structured_output: Option<Value>,
    #[serde(default)]
    pub structured_output_omitted: bool,
    #[serde(default)]
    pub schema_validation: Option<SchemaValidationResult>,
}

/// Single-turn status record and bounded final assistant output (`specs` §14.1).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TurnResult {
    pub session_id: String,
    pub revision: u64,
    pub head_cursor: Cursor,
    pub turn: TurnRecord,
    #[serde(default)]
    pub assistant_message: Option<TurnAssistantOutput>,
    #[serde(default)]
    pub assistant_output_pruned: bool,
}

/// Durable timeline item.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TimelineItem {
    pub cursor: Cursor,
    #[serde(default)]
    pub turn_id: Option<String>,
    pub kind: String,
    pub created_at: String,
    #[serde(default)]
    pub inline_text: Option<String>,
    #[serde(default)]
    pub payload: Option<Value>,
    #[serde(default)]
    pub artifact: Option<ArtifactRef>,
}

/// Bounded timeline page separating `highest_cursor` from opaque `next_page_token`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TimelinePage {
    pub session_id: String,
    pub revision: u64,
    pub head_cursor: Cursor,
    pub highest_cursor: Cursor,
    #[serde(default)]
    pub next_page_token: Option<String>,
    pub items: Vec<TimelineItem>,
}

/// Lifecycle state of a persisted interaction record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InteractionStatus {
    Pending,
    Resolved,
    Expired,
}

impl InteractionStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Resolved => "resolved",
            Self::Expired => "expired",
        }
    }

    pub fn parse_str(s: &str) -> Result<Self, CoreError> {
        match s {
            "pending" => Ok(Self::Pending),
            "resolved" => Ok(Self::Resolved),
            "expired" => Ok(Self::Expired),
            other => Err(CoreError::internal(format!(
                "invalid interaction status '{other}'"
            ))),
        }
    }
}

/// Persisted interaction record with nested `kind` matching OpenAPI `InteractionRecord.kind`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InteractionRecord {
    pub interaction_id: String,
    pub turn_id: String,
    pub session_generation: u64,
    pub interaction_revision: u64,
    pub session_revision: u64,
    pub kind: InteractionKind,
    pub original_kind: String,
    pub title: String,
    pub decisions: Vec<DecisionOption>,
    pub protected: bool,
    #[serde(default)]
    pub response_schema: Option<Value>,
    #[serde(default)]
    pub max_response_bytes: Option<usize>,
    pub status: InteractionStatus,
}

/// Listing response for session interactions with current revision stamp.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InteractionList {
    pub session_revision: u64,
    pub interaction_revision: u64,
    pub head_cursor: Cursor,
    pub interactions: Vec<InteractionRecord>,
}

/// Optimistic-concurrency interaction answer request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AnswerInteractionRequest {
    pub turn_id: String,
    pub session_generation: u64,
    pub expected_interaction_revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_session_revision: Option<u64>,
    pub decision_id: String,
    #[serde(default)]
    pub answers: BTreeMap<String, Vec<String>>,
    #[serde(default)]
    pub payload: Option<Value>,
}

/// Resolution acknowledgement for an answered interaction.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AnswerInteractionResponse {
    pub interaction_id: String,
    pub status: InteractionStatus,
    pub session_revision: u64,
    pub interaction_revision: u64,
    pub head_cursor: Cursor,
}

/// Durable mailbox entry with automatic artifact spill for >256 KiB bodies.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MailboxMessage {
    pub message_id: String,
    pub cursor: Cursor,
    pub session_id: String,
    #[serde(default)]
    pub from_session_id: Option<String>,
    #[serde(default)]
    pub kind: MailboxMessageKind,
    #[serde(default)]
    pub sender_kind: MailboxSenderKind,
    #[serde(default)]
    pub subject: Option<String>,
    #[serde(default)]
    pub inline_body: Option<String>,
    #[serde(default)]
    pub artifact: Option<ArtifactRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivered_in_turn_id: Option<String>,
    pub created_at: String,
}

/// Request to deliver a durable mailbox message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PostMailboxRequest {
    #[serde(default)]
    pub from_session_id: Option<String>,
    #[serde(default)]
    pub kind: MailboxMessageKind,
    #[serde(default)]
    pub subject: Option<String>,
    pub body: String,
    #[serde(default)]
    pub artifact_ids: Vec<String>,
}

/// Paginated mailbox listing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MailboxPage {
    pub highest_cursor: Cursor,
    #[serde(default)]
    pub next_page_token: Option<String>,
    pub messages: Vec<MailboxMessage>,
}

/// Wait join semantics across multiple target sessions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WaitMode {
    Any,
    All,
}

/// Request to wait on one or more target sessions with cycle detection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WaitSessionsRequest {
    #[serde(default)]
    pub waiter_session_id: Option<String>,
    #[serde(alias = "target_session_ids")]
    pub session_ids: Vec<String>,
    #[serde(default = "default_wait_mode")]
    pub mode: WaitMode,
    #[serde(default = "default_wait_timeout_ms")]
    pub timeout_ms: u64,
}

fn default_wait_mode() -> WaitMode {
    WaitMode::All
}

fn default_wait_timeout_ms() -> u64 {
    30_000
}

/// Wait completion outcome matching `openapi-v2.yaml`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WaitSessionsResponse {
    pub completed_session_ids: Vec<String>,
    pub timed_out: bool,
    pub sessions: Vec<SessionSnapshot>,
}

/// Single-writer lease on a canonical workspace path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriterLease {
    pub workspace: String,
    pub holder_session_id: String,
    pub acquired_at: String,
}

/// Result of core-side JSON Schema validation for non-native drivers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaValidationResult {
    pub validated: bool,
    #[serde(default)]
    pub errors: Vec<String>,
}

/// Authenticated scope of a child/delegating actor carrying `DOLGORAE_ACTOR_TOKEN`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActorScope {
    pub session_id: String,
    pub root_session_id: String,
    pub access: AccessMode,
    pub workspace: PathBuf,
    pub mailbox_tool_profile: MailboxToolProfile,
}

/// Caller authorization context passed into every `CoreEngine` method.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallerContext {
    ExternalHost,
    ScopedActor(ActorScope),
}

/// Event pushed over live session broadcast channels and replayed from SQLite.
///
/// Durable events have `cursor: Some(Cursor)`; ephemeral live-only events
/// (`text_delta`, `tool_delta`, `heartbeat`) and `refresh_required` have `cursor: None`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SessionEvent {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<Cursor>,
    pub event_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    pub created_at: String,
    pub payload: Value,
}

/// Result of replaying durable events after a caller's `Last-Event-ID`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ReplayResult {
    Events(Vec<SessionEvent>),
    RefreshRequired { scopes: Vec<String> },
}

/// Explicit configuration for `CoreEngine` (never reads `HOME` env var).
#[derive(Debug, Clone)]
pub struct CoreConfig {
    pub home_dir: PathBuf,
    pub max_retained_events_per_session: u64,
    pub max_mailbox_messages_per_session: u64,
    pub max_mailbox_message_bytes: usize,
    pub event_broadcast_capacity: usize,
    pub mcp_bin_path: Option<PathBuf>,
    pub socket_path: Option<PathBuf>,
}

impl CoreConfig {
    pub fn new(home_dir: PathBuf) -> Self {
        Self {
            home_dir,
            max_retained_events_per_session: DEFAULT_MAX_RETAINED_EVENTS,
            max_mailbox_messages_per_session: DEFAULT_MAX_MAILBOX_MESSAGES_PER_SESSION,
            max_mailbox_message_bytes: DEFAULT_MAX_MAILBOX_MESSAGE_BYTES,
            event_broadcast_capacity: 256,
            mcp_bin_path: None,
            socket_path: None,
        }
    }
}

/// Formats the current UTC wall-clock timestamp as RFC 3339 (`YYYY-MM-DDTHH:MM:SSZ`).
pub fn now_rfc3339() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    format_unix_rfc3339(secs)
}

pub(crate) fn format_unix_rfc3339(secs: u64) -> String {
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    let hour = rem / 3_600;
    let min = (rem % 3_600) / 60;
    let sec = rem % 60;

    // Civil date from days since 1970-01-01 (Howard Hinnant algorithm).
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { y + 1 } else { y };

    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{min:02}:{sec:02}Z")
}

/// Validates RFC 3339 date-time strings (`YYYY-MM-DDTHH:MM:SS[.frac](Z|+HH:MM|-HH:MM)`).
pub(crate) fn is_valid_rfc3339(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() < 20 {
        return false;
    }
    let parse_u32 = |slice: &[u8]| -> Option<u32> {
        if slice.is_empty() || !slice.iter().all(u8::is_ascii_digit) {
            return None;
        }
        std::str::from_utf8(slice).ok()?.parse::<u32>().ok()
    };
    if b[4] != b'-'
        || b[7] != b'-'
        || !matches!(b[10], b'T' | b't')
        || b[13] != b':'
        || b[16] != b':'
    {
        return false;
    }
    let (Some(year), Some(month), Some(day), Some(hour), Some(min), Some(sec)) = (
        parse_u32(&b[0..4]),
        parse_u32(&b[5..7]),
        parse_u32(&b[8..10]),
        parse_u32(&b[11..13]),
        parse_u32(&b[14..16]),
        parse_u32(&b[17..19]),
    ) else {
        return false;
    };
    if !(1..=12).contains(&month) || hour > 23 || min > 59 || sec > 60 {
        return false;
    }
    let leap = (year.is_multiple_of(4) && !year.is_multiple_of(100)) || year.is_multiple_of(400);
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return false,
    };
    if day == 0 || day > max_day {
        return false;
    }
    let mut i = 19;
    if i < b.len() && b[i] == b'.' {
        i += 1;
        let frac_start = i;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        if i == frac_start {
            return false;
        }
    }
    let tz = &b[i..];
    if tz == b"Z" || tz == b"z" {
        return true;
    }
    if tz.len() == 6 && matches!(tz[0], b'+' | b'-') && tz[3] == b':' {
        let (Some(tzh), Some(tzm)) = (parse_u32(&tz[1..3]), parse_u32(&tz[4..6])) else {
            return false;
        };
        return tzh <= 23 && tzm <= 59;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::is_valid_rfc3339;

    #[test]
    fn rfc3339_validator_requires_t_separator_and_valid_dates() {
        assert!(is_valid_rfc3339("2026-12-04T12:00:00Z"));
        assert!(is_valid_rfc3339("2026-12-04t12:00:00.250+09:00"));
        assert!(is_valid_rfc3339("2024-02-29T23:59:60-05:00"));
        assert!(!is_valid_rfc3339("2026-12-04 12:00:00Z"));
        assert!(!is_valid_rfc3339("2026-02-29T12:00:00Z"));
        assert!(!is_valid_rfc3339("not-a-timestamp"));
    }
}
