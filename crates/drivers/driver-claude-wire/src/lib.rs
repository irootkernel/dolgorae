//! Tier-1 structured driver for Claude Code (`stream-json` + `--permission-prompts host`).
//!
//! Uses `dolgorae-driver-runtime` for child env hygiene, bounded NDJSON framing,
//! PGID supervision/reaper teardown, and binary identity probing. Synthesizes UUID v7
//! `turn_id`s per turn, keeps MCP secrets in a `0600` file inside a `0700` temp dir
//! (never `--bare`), and evaluates `can_use_tool` with `os_sandboxed = false`.

mod launch;
mod protocol;
mod session;
mod translate;

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use dolgorae_driver_runtime::{
    absolutize_relative_binary, probe_version, resolve_binary, split_resume_spec,
};
use dolgorae_spi::*;
use uuid::Uuid;

pub use session::ClaudeSession;

use crate::launch::SessionMode;

/// Stable driver identifier for the Claude Code `stream-json` driver.
pub const DRIVER_ID: &str = "claude-wire";

/// Environment variable overriding the Claude Code executable path.
pub const CLAUDE_BIN_ENV: &str = "DOLGORAE_CLAUDE_BIN";

/// Plain list of live-verified Claude Code CLI versions (populated in `TASK-117`).
pub const QUALIFIED_VERSIONS: &[&str] = &[];

pub(crate) const PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// Structured capability declarations for `driver-claude-wire`.
pub fn driver_features() -> DriverFeatures {
    DriverFeatures {
        output_schema: OutputSchemaSupport::NativeSessionOnly,
        model_scope: SettingScope::Session,
        effort_scope: SettingScope::Session,
        interactive_approval: Some(true),
        mcp_injection: Some(true),
        resume: Some(true),
        non_persistent_history: Some(true),
        read_roots: Some(false),
        web_tool_mode: WebToolMode::SearchOnly,
        workspace_file_deletion: Some(false),
    }
}

/// Tier-1 structured driver for Claude Code `stream-json` wire protocol.
#[derive(Debug, Clone)]
pub struct ClaudeWireDriver {
    binary: PathBuf,
    probed_version: Arc<Mutex<Option<String>>>,
}

/// Convenience alias for `ClaudeWireDriver`.
pub type ClaudeDriver = ClaudeWireDriver;

impl Default for ClaudeWireDriver {
    fn default() -> Self {
        Self::new()
    }
}

impl ClaudeWireDriver {
    /// Resolves `DOLGORAE_CLAUDE_BIN` or falls back to `"claude"`.
    pub fn new() -> Self {
        Self::with_binary(resolve_binary(CLAUDE_BIN_ENV, "claude"))
    }

    /// Binds the driver to an explicit executable path (used for fake-stdio tests).
    pub fn with_binary(binary: PathBuf) -> Self {
        Self {
            binary: absolutize_relative_binary(binary),
            probed_version: Arc::new(Mutex::new(None)),
        }
    }
}

#[async_trait]
impl AgentDriver for ClaudeWireDriver {
    fn driver_id(&self) -> &'static str {
        DRIVER_ID
    }

    fn supports_caller_mcp_attach_verification(&self) -> bool {
        false
    }

    async fn probe(&self) -> Result<DriverCapabilities, DriverError> {
        let p = probe_version(&self.binary, PROBE_TIMEOUT).await;
        if let Some(ref ver) = p.cli_version {
            *self
                .probed_version
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = Some(ver.clone());
        }
        Ok(DriverCapabilities::from_features(
            DRIVER_ID,
            p.cli_version,
            p.available,
            p.unavailable_reason,
            QUALIFIED_VERSIONS,
            driver_features(),
        ))
    }

    async fn start_session(&self, s: SessionSpec) -> Result<Box<dyn DriverSession>, DriverError> {
        let mode = SessionMode::Start(Uuid::now_v7().to_string());
        Ok(Box::new(
            launch::launch_session(&self.binary, mode, &self.probed_version, s).await?,
        ))
    }

    async fn resume_session(&self, s: ResumeSpec) -> Result<Box<dyn DriverSession>, DriverError> {
        let (rid, spec) = split_resume_spec(s);
        let mode = SessionMode::Resume(rid);
        Ok(Box::new(
            launch::launch_session(&self.binary, mode, &self.probed_version, spec).await?,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn driver_id_is_claude_wire() {
        let driver = ClaudeWireDriver::new();
        assert_eq!(driver.driver_id(), "claude-wire");
        let alias = ClaudeDriver::with_binary(PathBuf::from("/nonexistent/claude"));
        assert_eq!(alias.driver_id(), "claude-wire");
        assert!(!driver.supports_caller_mcp_attach_verification());
    }

    #[tokio::test]
    #[allow(deprecated)]
    async fn probe_missing_binary_returns_unavailable_ok() {
        let driver = ClaudeWireDriver::with_binary(PathBuf::from("/nonexistent-dolgorae-claude"));
        let caps = driver.probe().await.expect("probe returns Ok");
        assert!(!caps.available);
        assert!(caps.unavailable_reason.is_some());
        assert_eq!(caps.driver_id, "claude-wire");
        assert!(caps.qualified_versions.is_empty());
        assert_eq!(caps.features, driver_features());
        assert!(caps.native_output_schema);
        assert!(caps.supports_effort);
        assert!(caps.supports_interactive_approval);
        assert!(caps.supports_mcp_injection);
        assert!(caps.supports_resume);
    }

    #[test]
    fn classify_error_matches_rate_limit_error_code_without_message_hint() {
        let (kind, code) = translate::classify_error(Some("rate_limit_error"), "Please slow down");
        assert_eq!(kind, dolgorae_spi::DriverErrorKind::RateLimit);
        assert_eq!(code.as_deref(), Some("rate_limit_error"));
    }

    #[test]
    fn classify_error_prefers_exact_code_and_handles_live_and_numeric_shapes() {
        use dolgorae_spi::DriverErrorKind;
        use serde_json::json;

        // Specific native code outranks misleading message text (F4).
        assert_eq!(
            translate::classify_error(Some("tool_loop_aborted"), "MCP server x: 401 Unauthorized"),
            (
                DriverErrorKind::ProviderErrorUnknown,
                Some("tool_loop_aborted".into())
            )
        );
        // Message text containing "timed out" never produces Timeout (F4).
        assert_eq!(
            translate::classify_error(None, "request timed out upstream"),
            (DriverErrorKind::ProviderErrorUnknown, None)
        );
        // Anthropic invalid_request_error with credit balance maps to Quota.
        assert_eq!(
            translate::classify_error(
                Some("invalid_request_error"),
                "Your credit balance is too low"
            ),
            (DriverErrorKind::Quota, Some("invalid_request_error".into()))
        );
        // Definite rejection frame never returns Timeout.
        let rej = translate::classify_frame_error(
            &json!({"subtype": "timeout", "is_error": true, "result": "timed out"}),
            "fallback",
        );
        assert_eq!(rej.kind(), DriverErrorKind::ProviderErrorUnknown);
        // Live-observed invalid API key result frame (subtype: "success", is_error: true).
        let live_key = json!({
            "type": "result",
            "subtype": "success",
            "is_error": true,
            "result": "Invalid API key · Fix external API key"
        });
        assert_eq!(translate::extract_error_code(&live_key), None);
        assert_eq!(
            translate::classify_frame_error(&live_key, "fallback").kind(),
            DriverErrorKind::Auth
        );
        // Numeric error code preserved and classified; empty error falls through to errors[] (F10).
        let num_frame = json!({"code": 429, "error": "", "errors": ["slow down"]});
        assert_eq!(
            translate::extract_error_code(&num_frame).as_deref(),
            Some("429")
        );
        assert_eq!(
            translate::extract_error_message(&num_frame).as_deref(),
            Some("slow down")
        );
        assert_eq!(
            translate::classify_frame_error(&num_frame, "fb").kind(),
            DriverErrorKind::RateLimit
        );
        // Empty is_error result falls back to default message in parse_result_events (F10).
        let evs = translate::parse_result_events(
            &json!({"subtype": "error_during_execution", "is_error": true, "result": ""}),
            "t-1",
            "",
            false,
        );
        assert!(evs.iter().any(|e| matches!(
            e,
            dolgorae_spi::NormalizedEvent::TurnCompleted {
                status: dolgorae_spi::TurnTerminalStatus::Failed,
                error: Some(msg),
                ..
            } if !msg.is_empty()
        )));
    }

    #[test]
    fn interaction_request_and_updated_input_preserve_tool_args_and_map_questions() {
        use dolgorae_spi::{InteractionAnswer, InteractionKind};
        use serde_json::json;
        use std::collections::BTreeMap;

        // AskUserQuestion: allows_other defaults true; answers keyed by question text (F1).
        let q_in = json!({
            "questions": [
                {"header": "DB", "question": "Which DB?", "options": [{"label": "Postgres"}], "multiSelect": false},
                {"header": "Tags", "question": "Pick tags?", "options": [{"label": "a"}, {"label": "b"}], "multiSelect": true}
            ]
        });
        let built_q = translate::build_interaction_request(
            "i-1".into(),
            "t-1".into(),
            "AskUserQuestion",
            &q_in,
            None,
        );
        assert!(built_q.is_user_question);
        match &built_q.request.kind {
            InteractionKind::UserQuestion { questions } => {
                assert_eq!(questions.len(), 2);
                assert!(questions[0].allows_other);
                assert_eq!(questions[0].id, "q-0");
            }
            other => panic!("expected UserQuestion, got {other:?}"),
        }
        let mut answers = BTreeMap::new();
        answers.insert("q-0".into(), vec!["Postgres".into()]);
        answers.insert("q-1".into(), vec!["a".into(), "b".into()]);
        let ans = InteractionAnswer {
            interaction_id: "i-1".into(),
            decision_id: "submit".into(),
            answers: answers.clone(),
            payload: Some(json!({"ignored": true})),
        };
        let upd_q = protocol::build_updated_input(
            &q_in,
            built_q.is_user_question,
            &built_q.question_meta,
            &ans,
        );
        assert_eq!(upd_q["answers"]["Which DB?"], json!("Postgres"));
        assert_eq!(upd_q["answers"]["Pick tags?"], json!(["a", "b"]));
        assert!(upd_q.get("elicitation_response").is_none());

        // Non-AskUserQuestion (Bash, mcp__*, PermissionRequest) echoes original input verbatim (F2, N1, N4).
        for (tool, orig) in [
            ("Bash", json!({"command": "echo hi"})),
            (
                "mcp__demo__ping",
                json!({"query": "status", "requestedSchema": {"type": "object"}}),
            ),
            ("WebSearch", json!({"query": "rust"})),
        ] {
            let built =
                translate::build_interaction_request("i-2".into(), "t-1".into(), tool, &orig, None);
            assert!(!built.is_user_question);
            assert!(built.request.response_schema.is_none());
            match tool {
                "Bash" => assert!(matches!(
                    built.request.kind,
                    InteractionKind::CommandApproval { .. }
                )),
                "mcp__demo__ping" => assert!(matches!(
                    built.request.kind,
                    InteractionKind::McpElicitation {
                        requested_schema: None,
                        ..
                    }
                )),
                "WebSearch" => assert!(matches!(
                    built.request.kind,
                    InteractionKind::PermissionRequest { .. }
                )),
                _ => unreachable!(),
            }
            let upd = protocol::build_updated_input(
                &orig,
                built.is_user_question,
                &built.question_meta,
                &ans,
            );
            assert_eq!(upd, orig, "tool {tool} must not mutate updatedInput");
        }
    }
}
