//! Checks the code signature of the ZCode bundle (`ADR-005` Decision 5).
//!
//! This is a mandatory sanity check, not a trust boundary: the app can still be replaced between
//! the check and the launch, and a process of the same user can already read what the user can.

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use dolgorae_spi::DriverError;
use tokio::process::Command;

use crate::credentials::auth_error;

const CODESIGN: &str = "/usr/bin/codesign";
const TIMEOUT: Duration = Duration::from_secs(10);

/// Pins the bundle identifier, the Apple Developer ID certificate chain, and the Team ID.
const REQUIREMENT: &str = concat!(
    "=identifier \"dev.zcode.app\"",
    " and anchor apple generic",
    " and certificate 1[field.1.2.840.113635.100.6.2.6] exists",
    " and certificate leaf[field.1.2.840.113635.100.6.1.13] exists",
    " and certificate leaf[subject.OU] = \"8A5X4JJ39T\"",
);

/// Test switch for a `dolgorae` binary that Cargo built with `test-support` for its end-to-end
/// tests. A normal build does not contain this name or the code that reads it.
#[cfg(feature = "test-support")]
pub const ACCEPT_UNSIGNED_BUNDLE_ENV: &str = "DOLGORAE_ZCODE_TEST_ACCEPT_UNSIGNED_BUNDLE";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SignatureCheck {
    Codesign,
    #[cfg(feature = "test-support")]
    AcceptUnsignedBundle,
}

impl SignatureCheck {
    /// The real check, unless a test build was told explicitly to accept a fake bundle.
    pub(crate) fn configured() -> Self {
        #[cfg(feature = "test-support")]
        if std::env::var_os(ACCEPT_UNSIGNED_BUNDLE_ENV).is_some_and(|v| v == "1") {
            return Self::AcceptUnsignedBundle;
        }
        Self::Codesign
    }

    pub(crate) async fn verify(self, bundle: &Path) -> Result<(), DriverError> {
        match self {
            Self::Codesign => run_codesign(bundle).await,
            #[cfg(feature = "test-support")]
            Self::AcceptUnsignedBundle => Ok(()),
        }
    }
}

async fn run_codesign(bundle: &Path) -> Result<(), DriverError> {
    // `--ignore-resources` must never be added: it accepted a modified `zcode.cjs`.
    let mut cmd = Command::new(CODESIGN);
    cmd.args(["--verify", "--strict", "-R", REQUIREMENT])
        .arg(bundle)
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    match tokio::time::timeout(TIMEOUT, cmd.status()).await {
        Ok(Ok(status)) if status.success() => Ok(()),
        Ok(Ok(_)) => Err(auth_error(
            "signature_check_failed",
            "the code signature check of the ZCode app bundle failed",
        )),
        Ok(Err(_)) => Err(auth_error(
            "signature_check_failed",
            "the code signature check of the ZCode app bundle could not run",
        )),
        Err(_) => Err(auth_error(
            "signature_check_failed",
            "the code signature check of the ZCode app bundle timed out",
        )),
    }
}
