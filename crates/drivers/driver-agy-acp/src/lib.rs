//! Tier-1 structured driver for Agy ACP (`agy acp --stdio --process-per-session`).
//!
//! Uses `dolgorae-driver-runtime` for child env hygiene, bounded NDJSON framing,
//! JSON-RPC correlation, PGID supervision/reaper, and binary identity probing.

mod launch;
mod protocol;
mod session;
mod translate;

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use dolgorae_driver_runtime::{
    ChildEnvPolicy, absolutize_relative_binary, probe_binary, resolve_binary, split_resume_spec,
};
use dolgorae_spi::{
    AgentDriver, DriverCapabilities, DriverError, DriverFeatures, DriverSession,
    OutputSchemaSupport, ResumeSpec, SessionSpec, SettingScope, WebToolMode,
};

pub use session::AgySession;

/// Stable driver identifier for the Agy ACP driver.
pub const DRIVER_ID: &str = "agy-acp";

/// Minimum live-verified Agy CLI version floor (`TASK-114`, `TASK-162`).
pub const MINIMUM_VERSION: Option<&str> = Some("1.6.2");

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
            binary: absolutize_relative_binary(binary),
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
        // Live `agy 1.5.25` omits `mcpServers` attach status from `session/new`
        // and silently accepts a nonexistent MCP binary, so CoreEngine must fail
        // closed pre-spawn for caller MCP verification.
        false
    }

    async fn probe(&self) -> Result<DriverCapabilities, DriverError> {
        let policy = ChildEnvPolicy::for_probe().deny_key("GOOGLE_GENAI_USE_VERTEXAI");
        let p = probe_binary(&self.binary, &["--version"], PROBE_TIMEOUT, &policy).await;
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
            MINIMUM_VERSION,
            DriverFeatures {
                output_schema: OutputSchemaSupport::PromptValidated,
                model_scope: SettingScope::Session,
                effort_scope: SettingScope::Session,
                interactive_approval: Some(true),
                mcp_injection: Some(true),
                resume: Some(true),
                non_persistent_history: Some(false),
                read_roots: Some(false),
                web_tool_mode: WebToolMode::SearchOnly,
                workspace_file_deletion: Some(false),
                caller_mcp_attach_verification: Some(false),
            },
        ))
    }

    async fn start_session(
        &self,
        spec: SessionSpec,
    ) -> Result<Box<dyn DriverSession>, DriverError> {
        let ver = self.cached_version();
        Ok(Box::new(
            launch::launch_session(&self.binary, None, ver, spec).await?,
        ))
    }

    async fn resume_session(
        &self,
        resume: ResumeSpec,
    ) -> Result<Box<dyn DriverSession>, DriverError> {
        let (rid, spec) = split_resume_spec(resume);
        let ver = self.cached_version();
        Ok(Box::new(
            launch::launch_session(&self.binary, Some(rid), ver, spec).await?,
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
