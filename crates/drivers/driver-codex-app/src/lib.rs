//! Tier-1 structured driver for Codex app-server (`codex app-server --stdio`).
//!
//! Organized in the five-module `ADR-002` layout (`lib`, `launch`, `protocol`,
//! `translate`, `session`) on top of `dolgorae-driver-runtime`.

mod launch;
mod protocol;
mod session;
mod translate;

use std::path::PathBuf;
use std::time::Duration;

use async_trait::async_trait;
use dolgorae_driver_runtime::{probe_version, resolve_binary, split_resume_spec};
use dolgorae_spi::{
    AgentDriver, DriverCapabilities, DriverError, DriverFeatures, DriverSession,
    OutputSchemaSupport, ResumeSpec, SessionSpec, SettingScope, WebToolMode,
};

pub use session::CodexSession;

/// Stable canonical driver identifier for Codex app-server.
pub const DRIVER_ID: &str = "codex-app";

const PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// Driver implementation for `codex app-server --stdio`.
#[derive(Debug, Clone)]
pub struct CodexAppDriver {
    binary: PathBuf,
}

/// Convenience alias for `CodexAppDriver`.
pub type CodexDriver = CodexAppDriver;

impl Default for CodexAppDriver {
    fn default() -> Self {
        Self::new()
    }
}

impl CodexAppDriver {
    pub fn new() -> Self {
        Self {
            binary: resolve_binary("DOLGORAE_CODEX_BIN", "codex"),
        }
    }

    pub fn with_binary(binary: PathBuf) -> Self {
        Self { binary }
    }
}

#[async_trait]
impl AgentDriver for CodexAppDriver {
    fn driver_id(&self) -> &'static str {
        DRIVER_ID
    }

    #[allow(deprecated)]
    async fn probe(&self) -> Result<DriverCapabilities, DriverError> {
        let probed = probe_version(&self.binary, PROBE_TIMEOUT).await;
        Ok(DriverCapabilities {
            driver_id: DRIVER_ID.into(),
            cli_version: probed.cli_version,
            available: probed.available,
            unavailable_reason: probed.unavailable_reason,
            models: Vec::new(),
            features: DriverFeatures {
                output_schema: OutputSchemaSupport::NativePerTurn,
                model_scope: SettingScope::PerTurn,
                effort_scope: SettingScope::PerTurn,
                interactive_approval: Some(true),
                mcp_injection: Some(true),
                resume: Some(true),
                non_persistent_history: Some(true),
                read_roots: Some(false),
                web_tool_mode: WebToolMode::Unknown,
                workspace_file_deletion: Some(true),
            },
            supports_effort: true,
            supports_interactive_approval: true,
            native_output_schema: true,
            supports_mcp_injection: true,
            supports_resume: true,
        })
    }

    async fn start_session(
        &self,
        spec: SessionSpec,
    ) -> Result<Box<dyn DriverSession>, DriverError> {
        Ok(Box::new(
            launch::launch_session(&self.binary, None, spec).await?,
        ))
    }

    async fn resume_session(&self, r: ResumeSpec) -> Result<Box<dyn DriverSession>, DriverError> {
        let (id, spec) = split_resume_spec(r);
        Ok(Box::new(
            launch::launch_session(&self.binary, Some(id), spec).await?,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn driver_id_is_codex_app() {
        assert_eq!(
            CodexAppDriver::with_binary(PathBuf::from("codex")).driver_id(),
            "codex-app"
        );
    }
}
