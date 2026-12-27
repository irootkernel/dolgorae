//! Tier-1 structured driver for the ZCode app-server (`zcode.cjs app-server --stdio`, `ADR-005`).
//!
//! The app-server does not log itself in: it asks its host for the Z.AI Individual Coding Plan
//! key before every model request. This crate therefore handles a provider credential.
//! `credentials` selects and holds the key, `decrypt` obtains it through the signed ZCode
//! executable, and `signature` checks that executable first. Every failure on that path is a
//! `DriverErrorKind::Auth` error, and there is no fallback.

mod catalog;
mod constraints;
mod credentials;
mod decrypt;
mod install;
mod interactions;
mod launch;
mod protocol;
mod redaction;
mod session;
mod signature;
mod translate;
mod turns;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use dolgorae_driver_runtime::split_resume_spec;
use dolgorae_spi::{
    AgentDriver, DriverBinaryIdentity, DriverCapabilities, DriverError, DriverFeatures,
    DriverSession, OutputSchemaSupport, ResumeSpec, SessionSpec, SettingScope, WebToolMode,
};

use crate::install::{ProbedVersion, ResolvedInstall};
use crate::signature::SignatureCheck;

pub use install::{APP_BUNDLE_ENV, BIN_ENV, ZcodeInstall};
pub use session::ZcodeSession;
#[cfg(feature = "test-support")]
pub use signature::ACCEPT_UNSIGNED_BUNDLE_ENV;

pub const DRIVER_ID: &str = "zcode-app";

/// Minimum live-verified ZCode CLI version floor (`TASK-151`).
pub const MINIMUM_VERSION: Option<&str> = Some("0.18.4");

/// Launches ZCode app-server sessions from a ZCode installation the user already has.
#[derive(Debug, Clone)]
pub struct ZcodeAppDriver {
    install: ZcodeInstall,
    signature: SignatureCheck,
    /// How long ZCode may take to accept a turn, or to end one whose `send_turn()` was dropped.
    answer_limit: Duration,
    /// How long `close()` waits for `session/close` before ending the process.
    close_limit: Duration,
    /// Last `--version` result, valid only while the hashed file is unchanged.
    version_cache: Arc<Mutex<Option<ProbedVersion>>>,
}

impl Default for ZcodeAppDriver {
    fn default() -> Self {
        Self::new()
    }
}

impl ZcodeAppDriver {
    /// Uses `DOLGORAE_ZCODE_BIN`, `DOLGORAE_ZCODE_APP_BUNDLE`, and `HOME` from the environment.
    pub fn new() -> Self {
        Self::with_install(ZcodeInstall::from_env())
    }

    pub fn with_install(install: ZcodeInstall) -> Self {
        Self {
            install,
            signature: SignatureCheck::configured(),
            answer_limit: session::ANSWER_LIMIT,
            close_limit: session::CLOSE_LIMIT,
            version_cache: Arc::new(Mutex::new(None)),
        }
    }

    /// Replaces the bundle signature check, so that offline tests can use a fake bundle.
    #[cfg(feature = "test-support")]
    pub fn accept_unsigned_bundle(mut self) -> Self {
        self.signature = SignatureCheck::accept_unsigned_bundle();
        self
    }

    /// Replaces the bundle signature check with a countable verifier for cache tests.
    #[cfg(feature = "test-support")]
    pub fn with_signature_verifier(
        mut self,
        verifier: impl Fn(&std::path::Path) -> Result<(), DriverError> + Send + Sync + 'static,
    ) -> Self {
        self.signature = SignatureCheck::custom(verifier);
        self
    }

    /// Shortens the time that tests with an unresponsive ZCode have to wait.
    #[cfg(feature = "test-support")]
    pub fn with_answer_limit(mut self, limit: Duration) -> Self {
        self.answer_limit = limit;
        self
    }

    /// Shortens how long `close()` waits for `session/close` before ending the process.
    #[cfg(feature = "test-support")]
    pub fn with_close_limit(mut self, limit: Duration) -> Self {
        self.close_limit = limit;
        self
    }

    /// Returns the identity of the launched program, running `--version` only when the hashed
    /// file changed since the last probe. An app update in place therefore forces a new check.
    async fn binary_identity(
        &self,
        install: &ResolvedInstall,
        known_sha256: Option<String>,
    ) -> Result<DriverBinaryIdentity, DriverError> {
        let sha256 = match known_sha256 {
            Some(digest) => digest,
            None => install.command.sha256().await?,
        };
        let cached = self
            .lock_version_cache()
            .as_ref()
            .filter(|probed| probed.sha256 == sha256)
            .map(|probed| probed.version.clone());
        let version = match cached {
            Some(version) => version,
            None => self.run_version_probe(install, sha256.clone()).await?,
        };
        Ok(install.command.identity(sha256, version))
    }

    async fn run_version_probe(
        &self,
        install: &ResolvedInstall,
        sha256: String,
    ) -> Result<String, DriverError> {
        let version = install.command.probe_version(&install.home).await?;
        *self.lock_version_cache() = Some(ProbedVersion {
            sha256,
            version: version.clone(),
        });
        Ok(version)
    }

    fn lock_version_cache(&self) -> std::sync::MutexGuard<'_, Option<ProbedVersion>> {
        self.version_cache.lock().unwrap_or_else(|e| e.into_inner())
    }

    async fn probe_installed_version(&self) -> Result<String, DriverError> {
        let install = match self.install.resolve() {
            Ok(install) => install,
            Err(err) => {
                self.signature.invalidate();
                return Err(err);
            }
        };
        let sha256 = if install.command.is_from_bundle() {
            match self.signature.verify(&install.bundle, None).await? {
                Some(digest) => digest,
                None => install.command.sha256().await?,
            }
        } else {
            install.command.sha256().await?
        };
        self.run_version_probe(&install, sha256).await
    }
}

#[async_trait]
impl AgentDriver for ZcodeAppDriver {
    fn driver_id(&self) -> &'static str {
        DRIVER_ID
    }

    /// `mcp/list` opens its own connection and says nothing about the session's, so attachment
    /// of caller-supplied servers cannot be verified (`ADR-005` Decision 9).
    fn supports_caller_mcp_attach_verification(&self) -> bool {
        false
    }

    /// Never fails, because one error would hide the other drivers from `dolgorae driver list`. A
    /// problem, also a failed signature check, is the reason why the driver is unavailable.
    async fn probe(&self) -> Result<DriverCapabilities, DriverError> {
        let (version, unavailable_reason) = match self.probe_installed_version().await {
            Ok(version) => (Some(version), None),
            Err(err) => (None, Some(err.to_string())),
        };
        Ok(DriverCapabilities::from_features(
            DRIVER_ID,
            version,
            unavailable_reason.is_none(),
            unavailable_reason,
            MINIMUM_VERSION,
            DriverFeatures {
                output_schema: OutputSchemaSupport::PromptValidated,
                model_scope: SettingScope::Session,
                effort_scope: SettingScope::Session,
                interactive_approval: Some(true),
                mcp_injection: Some(true),
                resume: Some(true),
                non_persistent_history: Some(false),
                read_roots: Some(true),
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
        Ok(Box::new(launch::launch_session(self, None, spec).await?))
    }

    async fn resume_session(
        &self,
        spec: ResumeSpec,
    ) -> Result<Box<dyn DriverSession>, DriverError> {
        let (session_id, spec) = split_resume_spec(spec);
        Ok(Box::new(
            launch::launch_session(self, Some(session_id), spec).await?,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn close_limit_defaults_and_overrides_via_test_support() {
        let driver = ZcodeAppDriver::with_install(ZcodeInstall {
            bin: None,
            app_bundle: None,
            home: None,
        });
        assert_eq!(driver.close_limit, Duration::from_secs(3));
        let fast = driver.with_close_limit(Duration::from_millis(25));
        assert_eq!(fast.close_limit, Duration::from_millis(25));
    }
}
