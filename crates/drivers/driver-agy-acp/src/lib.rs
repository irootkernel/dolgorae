//! Tier-1 structured driver for Agy ACP (`agy acp --stdio --process-per-session`).
//!
//! - Starts the bounded NDJSON stdout reader before `initialize` so interleaved
//!   `session/update` notifications during `session/new` never deadlock RPC waiters.
//! - Forwards events with bounded `.send().await` backpressure (never drops silently).
//! - Sends `mcpServers` (including `DOLGORAE_ACTOR_TOKEN`) exclusively over stdin
//!   JSON-RPC with `env` encoded as `[{"name": k, "value": v}]` (zero secrets in argv).
//! - Applies `dolgorae-driver-runtime` child environment hygiene (stripping provider
//!   API-key variables, `DOLGORAE_ACTOR_TOKEN`, and inherited `AQUARIUM_CONTEXT`).
//! - Advertises `native_output_schema = false`, injecting schema guidance via
//!   `_meta.antigravity.systemPrompt.append` and per-turn prompt text.
//! - Evaluates reverse `session/request_permission` via `dolgorae_spi::evaluate_interaction`
//!   with `os_sandboxed = false`: `ReadOnly` unconditionally hard-denies file mutations,
//!   `AutoApproveScoped` denies unsandboxed commands, and `ReadOnly + Interactive` treats
//!   the human caller as the approval authority for commands.
//! - Runs each session in its own process group (`process_group(0)`) supervised by
//!   `dolgorae-driver-runtime`: `close()` returns `ExitProof` after `SIGTERM` -> grace ->
//!   `SIGKILL`, and `Drop` hands teardown to the single shared background reaper thread.
//!   Grandchildren calling `setsid(2)` escape PGID signaling.

mod launch;
mod protocol;
mod session;
mod translate;

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use dolgorae_driver_runtime::{probe_version, resolve_binary, split_resume_spec};
use dolgorae_spi::{
    AgentDriver, DriverCapabilities, DriverError, DriverFeatures, DriverSession,
    OutputSchemaSupport, ResumeSpec, SessionSpec, SettingScope, WebToolMode,
};

pub use session::AgySession;

/// Stable driver identifier for the Agy ACP driver.
pub const DRIVER_ID: &str = "agy-acp";

/// Plain list of live-verified Agy CLI versions (populated in `TASK-114`).
pub const QUALIFIED_VERSIONS: &[&str] = &[];

/// Convenience alias for `AgyAcpDriver`.
pub type AgyDriver = AgyAcpDriver;

const PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// Driver implementation for `agy acp --stdio --process-per-session`.
#[derive(Debug, Clone)]
pub struct AgyAcpDriver {
    binary: PathBuf,
    probed_version: Arc<Mutex<Option<String>>>,
}

impl Default for AgyAcpDriver {
    fn default() -> Self {
        Self::new()
    }
}

impl AgyAcpDriver {
    /// Creates a driver using `DOLGORAE_AGY_BIN` if set and non-empty, or `"agy"`.
    pub fn new() -> Self {
        Self::with_binary(resolve_binary("DOLGORAE_AGY_BIN", "agy"))
    }

    /// Creates a driver targeting an explicit binary path (useful for testing).
    pub fn with_binary(binary: PathBuf) -> Self {
        Self {
            binary,
            probed_version: Arc::new(Mutex::new(None)),
        }
    }

    fn cached_version(&self) -> Option<String> {
        self.probed_version
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}

#[async_trait]
impl AgentDriver for AgyAcpDriver {
    fn driver_id(&self) -> &'static str {
        DRIVER_ID
    }

    fn supports_caller_mcp_attach_verification(&self) -> bool {
        false
    }

    async fn probe(&self) -> Result<DriverCapabilities, DriverError> {
        let probe = probe_version(&self.binary, PROBE_TIMEOUT).await;
        if let Some(ref version) = probe.cli_version {
            *self
                .probed_version
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = Some(version.clone());
        }
        Ok(DriverCapabilities::from_features(
            DRIVER_ID,
            probe.cli_version,
            probe.available,
            probe.unavailable_reason,
            QUALIFIED_VERSIONS,
            DriverFeatures {
                output_schema: OutputSchemaSupport::PromptValidated,
                model_scope: SettingScope::Session,
                effort_scope: SettingScope::Session,
                interactive_approval: Some(true),
                mcp_injection: Some(true),
                resume: Some(true),
                non_persistent_history: Some(false),
                read_roots: None,
                web_tool_mode: WebToolMode::SearchOnly,
                workspace_file_deletion: Some(false),
            },
        ))
    }

    async fn start_session(
        &self,
        spec: SessionSpec,
    ) -> Result<Box<dyn DriverSession>, DriverError> {
        let version = self.cached_version();
        Ok(Box::new(
            launch::launch_session(&self.binary, None, version, spec).await?,
        ))
    }

    async fn resume_session(
        &self,
        resume: ResumeSpec,
    ) -> Result<Box<dyn DriverSession>, DriverError> {
        let (resume_id, spec) = split_resume_spec(resume);
        let version = self.cached_version();
        Ok(Box::new(
            launch::launch_session(&self.binary, Some(resume_id), version, spec).await?,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn driver_id_and_alias_are_consistent() {
        let driver = AgyAcpDriver::with_binary(PathBuf::from("agy-custom"));
        assert_eq!(driver.driver_id(), "agy-acp");
        assert!(!driver.supports_caller_mcp_attach_verification());
        let alias = AgyDriver::with_binary(PathBuf::from("agy-custom"));
        assert_eq!(alias.driver_id(), "agy-acp");
    }
}
