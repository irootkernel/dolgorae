//! Tier-1 structured driver for Claude Code (`stream-json` + `--permission-prompts host`).
//!
//! Uses `dolgorae-driver-runtime` for child environment hygiene, bounded NDJSON
//! framing, PGID supervision and shared reaper teardown, and binary identity probing.
//!
//! ## Synthesized `turn_id`
//!
//! Claude Code `stream-json` has no native per-turn identifier. This driver
//! synthesizes a UUID v7 `turn_id` on each `send_turn` and attaches it to all
//! emitted events until `result` completes that turn.
//!
//! ## Security & `ReadOnly` Policy Model
//!
//! - **Zero secrets in `argv`**: MCP server definitions (including
//!   `DOLGORAE_ACTOR_TOKEN`) live only in a `0600` file inside a `0700` private
//!   temporary directory passed to `--mcp-config <path>`, deleted on `close()`
//!   and `Drop`. `--bare` is never passed.
//! - **Unsandboxed evaluation (`os_sandboxed = false`)**: `can_use_tool` prompts
//!   are evaluated via `dolgorae_spi::evaluate_interaction(..., false)`. Under
//!   `ReadOnly`, the driver passes `--permission-mode manual` plus
//!   `--disallowedTools Edit Write NotebookEdit MultiEdit` (avoiding `plan` mode
//!   so review turns finish with `AssistantMessage`), hard-denies
//!   `FileChangeApproval` under every policy, relies on human approval for
//!   unsandboxed `Bash` under `ReadOnly + Interactive`, and denies unsandboxed
//!   commands under `AutoApproveScoped`.
//! - **Backpressure**: while a session is active, events are forwarded via
//!   `.send().await` without dropping; explicit `close()` (after the 200 ms task
//!   join grace) and `Drop` abort background reader tasks during teardown.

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
use dolgorae_spi::{
    AgentDriver, DriverCapabilities, DriverError, DriverSession, ResumeSpec, SessionSpec,
};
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

    #[allow(deprecated)]
    fn caps(
        cli_version: Option<String>,
        available: bool,
        unavailable_reason: Option<String>,
    ) -> DriverCapabilities {
        DriverCapabilities {
            driver_id: DRIVER_ID.to_owned(),
            cli_version,
            available,
            unavailable_reason,
            models: Vec::new(),
            qualified_versions: QUALIFIED_VERSIONS.iter().map(|v| (*v).to_owned()).collect(),
            features: Default::default(),
            supports_effort: true,
            supports_interactive_approval: true,
            native_output_schema: true,
            supports_mcp_injection: true,
            supports_resume: true,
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
        Ok(Self::caps(p.cli_version, p.available, p.unavailable_reason))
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
        assert!(caps.native_output_schema);
        assert!(caps.supports_effort);
        assert!(caps.supports_interactive_approval);
        assert!(caps.supports_mcp_injection);
        assert!(caps.supports_resume);
    }
}
