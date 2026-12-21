//! Core orchestration engine for Dolgorae v2.
//!
//! Owns Role/Persona catalogs, unified Session/Actor/Delegation state,
//! durable SQLite event log and mailbox storage, cursor/revision minting,
//! optimistic concurrency checks, and bounded artifact storage.

pub mod activity;
pub mod artifacts;
pub mod context;
pub mod engine;
pub mod error;
pub mod roles;
pub mod schema;
pub mod store;
pub mod types;

pub use dolgorae_spi::{
    AccessMode, AgentDriver, ApprovalBehaviorValue, ApprovalPolicy, AttachedMcpServer,
    AttachmentRef, AuthMode, Constraint, DecisionKind, DecisionOption, DeniedToolRequest,
    DriverBinaryIdentity, DriverCapabilities, DriverError, DriverErrorKind, DriverFeatures,
    DriverSession, EffectiveAuthMode, EffectiveSetting, EffectiveSettings, ExitProof,
    INTERNAL_MAILBOX_MCP_SERVER, InteractionAnswer, InteractionKind, InteractionRequest,
    LeaderExitStatus, McpAllowEnforcer, McpServerInjection, ModelDescriptor, NormalizedEvent,
    OutputSchemaReport, OutputSchemaSupport, PgidEmptyStatus, ReadScope, ResumeSpec,
    SessionCapabilities, SessionConstraints, SessionSpec, SettingEvidence, SettingScope,
    ToolActivityDetails, ToolActivityOutcome, ToolActivityStatus, TurnAck, TurnInput,
    TurnTerminalStatus, UsageMetrics, WebToolMode, WriteScope,
};

pub use activity::{ActivityBlockedKind, ActivityState, ActivityStatus};
pub use artifacts::ArtifactStore;
pub use context::{
    AQUARIUM_CONTEXT_ENV, AQUARIUM_CONTEXT_HEADER, ComposedAquariumContext, DOLGORAE_REF_PREFIX,
    MAX_AQUARIUM_CONTEXT_BYTES, MAX_CONTEXT_REF_BYTES, MAX_CONTEXT_REFS,
    MAX_EXPORTED_EXTERNAL_REFS, compose_aquarium_context, compose_aquarium_context_with_limits,
    is_dolgorae_ref, merge_body_and_header_context_refs, merge_cli_context_refs,
    merge_inherited_context_refs, normalize_workspace_filter, parse_aquarium_context_header,
    root_session_ref, session_ref, validate_context_ref, validate_explicit_context_refs,
};
pub use engine::CoreEngine;
pub use error::{CoreError, ErrorBody, ErrorCode, ErrorEnvelope};
pub use roles::{
    MAX_ROLE_FILE_BYTES, list_roles, load_role, parse_inline_instructions, parse_role_markdown,
    validate_role_name,
};
pub use schema::validate_json_schema;
pub use store::Store;
pub use types::{
    ActorScope, AnswerInteractionRequest, AnswerInteractionResponse, ArtifactRef, CallerContext,
    CapabilitiesSnapshot, ContextRefsCapabilities, CoreConfig, CreateSessionRequest, Cursor,
    DEFAULT_MAX_DELEGATION_DEPTH, DEFAULT_MAX_MAILBOX_MESSAGE_BYTES,
    DEFAULT_MAX_MAILBOX_MESSAGES_PER_SESSION, DEFAULT_MAX_RETAINED_EVENTS,
    HARD_MAX_DELEGATION_DEPTH, InlineInstructions, InteractionList, InteractionRecord,
    InteractionStatus, MailboxMessage, MailboxMessageKind, MailboxPage, MailboxSenderKind,
    MailboxToolProfile, PostMailboxRequest, PurgeSessionResponse, ReplayResult,
    ResumeSessionRequest, RoleDetail, RoleSource, RoleSummary, SchemaValidationResult,
    SessionEffectiveSettings, SessionEvent, SessionFilter, SessionPolicy, SessionSnapshot,
    SessionStatus, SizeBounds, SubmitTurnRequest, TimelineItem, TimelinePage, TurnAccepted,
    TurnAssistantOutput, TurnListResponse, TurnRecord, TurnRecordStatus, TurnResult, WaitMode,
    WaitSessionsRequest, WaitSessionsResponse, WriterLease, now_rfc3339,
};

/// Canonical inline payload ceiling (256 KiB).
pub const MAX_INLINE_BYTES: usize = 256 * 1024;

/// Canonical single artifact ceiling (64 MiB).
pub const MAX_ARTIFACT_BYTES: usize = 64 * 1024 * 1024;

/// Canonical timeline page payload ceiling (4 MiB).
pub const MAX_PAGE_BYTES: usize = 4 * 1024 * 1024;

/// Canonical HTTP request body ceiling (8 MiB).
pub const MAX_RECEIVE_BYTES: usize = 8 * 1024 * 1024;

/// Crate version reported by the v2 core engine.
pub const CORE_VERSION: &str = env!("CARGO_PKG_VERSION");

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::fs;
    use std::path::Path;

    #[test]
    fn size_bounds_match_v2_contract() {
        assert_eq!(MAX_INLINE_BYTES, 262_144);
        assert_eq!(MAX_ARTIFACT_BYTES, 67_108_864);
        assert_eq!(MAX_PAGE_BYTES, 4_194_304);
        assert_eq!(MAX_RECEIVE_BYTES, 8_388_608);
    }

    #[test]
    fn cursor_parse_enforces_canonical_decimal_u64() {
        assert_eq!(Cursor::parse("0").unwrap(), Cursor(0));
        assert_eq!(Cursor::parse("1").unwrap(), Cursor(1));
        assert_eq!(
            Cursor::parse("18446744073709551615").unwrap(),
            Cursor(u64::MAX)
        );

        for bad in [
            "",
            "00",
            "01",
            "-1",
            "+1",
            "1.0",
            "abc",
            "18446744073709551616",
        ] {
            let err = Cursor::parse(bad).unwrap_err();
            assert_eq!(
                err.code,
                ErrorCode::BadRequest,
                "expected BadRequest for {bad}"
            );
        }
    }

    #[test]
    fn json_schema_validator_handles_subset_rules() {
        let schema = json!({
            "type": "object",
            "required": ["ok", "items"],
            "additionalProperties": false,
            "properties": {
                "ok": { "const": true },
                "severity": { "enum": ["low", "high"] },
                "items": {
                    "type": "array",
                    "items": { "type": "integer" }
                }
            }
        });

        let ok = validate_json_schema(
            &schema,
            &json!({ "ok": true, "severity": "high", "items": [1, 2] }),
        );
        assert!(ok.validated, "unexpected errors: {:?}", ok.errors);

        let bad = validate_json_schema(
            &schema,
            &json!({ "ok": false, "severity": "critical", "items": ["x"], "extra": 1 }),
        );
        assert!(!bad.validated);
        assert!(
            bad.errors.len() >= 4,
            "expected multiple errors, got {:?}",
            bad.errors
        );
    }

    #[test]
    fn core_src_never_reads_home_env_or_dirs() {
        let src_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let forbidden = ["var(\"HOME\")", "var_os(\"HOME\")", "dirs::"];
        for entry in fs::read_dir(&src_dir).expect("read src dir") {
            let path = entry.expect("dir entry").path();
            if path.extension().and_then(|e| e.to_str()) != Some("rs") {
                continue;
            }
            let content = fs::read_to_string(&path).expect("read rs file");
            let prod_only = content.split("#[cfg(test)]").next().unwrap_or(&content);
            for needle in forbidden {
                assert!(
                    !prod_only.contains(needle),
                    "forbidden home lookup '{needle}' found in {}",
                    path.display()
                );
            }
        }
    }
}
