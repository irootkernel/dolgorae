//! Tier-1 structured driver for unified Grok Build CLI v2.0 (`grok agent --no-leader stdio`).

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

pub use session::GrokSession;

pub const DRIVER_ID: &str = "grok-acp";
pub const MINIMUM_VERSION: Option<&str> = Some("2.0.21");
pub type GrokDriver = GrokAcpDriver;
pub(crate) const PROBE_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) fn normalize_grok_version(raw: &str) -> Option<String> {
    let s = raw.trim();
    let rest = s
        .strip_prefix("grok ")
        .or_else(|| s.strip_prefix("Grok "))
        .unwrap_or(s);
    rest.split_whitespace()
        .next()
        .filter(|t| !t.is_empty())
        .map(str::to_owned)
}

#[derive(Debug, Clone)]
pub struct GrokAcpDriver {
    binary: PathBuf,
    resume_retry_backoff: Duration,
    probed_version: Arc<Mutex<Option<String>>>,
}

impl Default for GrokAcpDriver {
    fn default() -> Self {
        Self::new()
    }
}

impl GrokAcpDriver {
    pub fn new() -> Self {
        Self::with_binary(resolve_binary("DOLGORAE_GROK_BIN", "grok"))
    }
    pub fn with_binary(binary: PathBuf) -> Self {
        Self {
            binary: absolutize_relative_binary(binary),
            resume_retry_backoff: launch::DEFAULT_RESUME_RETRY_BACKOFF,
            probed_version: Arc::new(Mutex::new(None)),
        }
    }

    /// Shortens the `held_by_other_process` retry backoff on `session/resume` for tests.
    #[cfg(feature = "test-support")]
    pub fn with_resume_retry_backoff(mut self, backoff: Duration) -> Self {
        self.resume_retry_backoff = backoff;
        self
    }
}

#[async_trait]
impl AgentDriver for GrokAcpDriver {
    fn driver_id(&self) -> &'static str {
        DRIVER_ID
    }
    fn supports_caller_mcp_attach_verification(&self) -> bool {
        false
    }
    async fn probe(&self) -> Result<DriverCapabilities, DriverError> {
        let p = probe_binary(
            &self.binary,
            &["--version"],
            PROBE_TIMEOUT,
            &ChildEnvPolicy::for_probe(),
        )
        .await;
        let ver = p.cli_version.as_deref().and_then(normalize_grok_version);
        if let Some(ref v) = ver {
            *self
                .probed_version
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = Some(v.clone());
        }
        Ok(DriverCapabilities::from_features(
            DRIVER_ID,
            ver,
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
                web_tool_mode: WebToolMode::Unknown,
                workspace_file_deletion: Some(false),
                caller_mcp_attach_verification: Some(false),
            },
        ))
    }
    async fn start_session(
        &self,
        spec: SessionSpec,
    ) -> Result<Box<dyn DriverSession>, DriverError> {
        let ver = self
            .probed_version
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        Ok(Box::new(
            launch::launch_session(&self.binary, None, ver, self.resume_retry_backoff, spec)
                .await?,
        ))
    }
    async fn resume_session(
        &self,
        spec: ResumeSpec,
    ) -> Result<Box<dyn DriverSession>, DriverError> {
        let (sid, ss) = split_resume_spec(spec);
        let ver = self
            .probed_version
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        Ok(Box::new(
            launch::launch_session(&self.binary, Some(sid), ver, self.resume_retry_backoff, ss)
                .await?,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_grok_version_strips_prefix_and_metadata() {
        assert_eq!(
            normalize_grok_version("grok 2.0.21 (87734434fd21, public 1.0.112) [unified]")
                .as_deref(),
            Some("2.0.21")
        );
        assert_eq!(normalize_grok_version("2.0.21").as_deref(), Some("2.0.21"));
        assert_eq!(
            normalize_grok_version("grok 2.0.21-fake").as_deref(),
            Some("2.0.21-fake")
        );
        assert_eq!(normalize_grok_version("   "), None);
    }

    #[tokio::test]
    async fn probe_missing_binary_reports_unavailable_without_error() {
        let driver =
            GrokAcpDriver::with_binary(PathBuf::from("/nonexistent/dolgorae-missing-grok"));
        let caps = driver.probe().await.expect("probe returns capabilities");
        assert_eq!(caps.driver_id, DRIVER_ID);
        assert!(!caps.available);
        assert!(caps.unavailable_reason.is_some());
        assert_eq!(
            caps.features.output_schema,
            OutputSchemaSupport::PromptValidated
        );
        assert_eq!(caps.features.model_scope, SettingScope::Session);
        assert_eq!(caps.features.effort_scope, SettingScope::Session);
        assert_eq!(caps.features.resume, Some(true));
        assert_eq!(caps.features.non_persistent_history, Some(false));
        assert_eq!(caps.features.read_roots, Some(false));
        assert_eq!(caps.features.web_tool_mode, WebToolMode::Unknown);
    }

    #[test]
    fn resume_retry_backoff_defaults_and_overrides_via_test_support() {
        let driver =
            GrokAcpDriver::with_binary(PathBuf::from("/nonexistent/dolgorae-missing-grok"));
        assert_eq!(driver.resume_retry_backoff, Duration::from_millis(500));
        let fast = driver.with_resume_retry_backoff(Duration::from_millis(5));
        assert_eq!(fast.resume_retry_backoff, Duration::from_millis(5));
    }
}
