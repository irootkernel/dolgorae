//! Tier-1 structured driver for Codex app-server (`codex app-server --stdio`).

mod launch;
mod protocol;
mod session;
mod translate;

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use dolgorae_driver_runtime::{probe_version, resolve_binary, split_resume_spec};
use dolgorae_spi::*;

pub use session::CodexSession;

/// Stable canonical driver identifier for Codex app-server.
pub const DRIVER_ID: &str = "codex-app";

/// Plain list of live-verified Codex CLI versions (empty until `TASK-127`).
pub const QUALIFIED_VERSIONS: &[&str] = &[];

pub(crate) const PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// Driver implementation for `codex app-server --stdio`.
#[derive(Debug, Clone)]
pub struct CodexAppDriver {
    binary: PathBuf,
    probed_version: Arc<Mutex<Option<String>>>,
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
        Self::with_binary(resolve_binary("DOLGORAE_CODEX_BIN", "codex"))
    }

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
impl AgentDriver for CodexAppDriver {
    fn driver_id(&self) -> &'static str {
        DRIVER_ID
    }

    #[allow(deprecated)]
    async fn probe(&self) -> Result<DriverCapabilities, DriverError> {
        let p = probe_version(&self.binary, PROBE_TIMEOUT).await;
        if let Some(ref v) = p.cli_version {
            *self
                .probed_version
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = Some(v.clone());
        }
        Ok(DriverCapabilities {
            driver_id: DRIVER_ID.into(),
            cli_version: p.cli_version,
            available: p.available,
            unavailable_reason: p.unavailable_reason,
            models: Vec::new(),
            qualified_versions: QUALIFIED_VERSIONS.iter().map(|s| (*s).into()).collect(),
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
        let ver = self.cached_version();
        Ok(Box::new(
            launch::launch_session(&self.binary, None, ver, spec).await?,
        ))
    }

    async fn resume_session(&self, r: ResumeSpec) -> Result<Box<dyn DriverSession>, DriverError> {
        let (id, spec) = split_resume_spec(r);
        let ver = self.cached_version();
        Ok(Box::new(
            launch::launch_session(&self.binary, Some(id), ver, spec).await?,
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
