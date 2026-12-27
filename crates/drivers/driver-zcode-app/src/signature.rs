//! Checks the code signature of the ZCode bundle (`ADR-005` Decision 5, amended by `ADR-006`
//! Decision 2) with an in-memory content-hashed [`BundleFingerprint`] cache.
//!
//! This is a mandatory sanity check, not a trust boundary: the app can still be replaced between
//! the check and the launch, and a process of the same user can already read what the user can.

use std::fmt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dolgorae_driver_runtime::sha256_file;
use dolgorae_spi::DriverError;
use tokio::process::Command;

use crate::credentials::auth_error;
use crate::install::AppBundle;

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

#[cfg(feature = "test-support")]
type VerifierFn = Arc<dyn Fn(&Path) -> Result<(), DriverError> + Send + Sync>;

/// Content-hashed identity of the signed ZCode bundle files used by Dolgorae.
#[derive(Debug, Clone, PartialEq, Eq)]
struct BundleFingerprint {
    root: PathBuf,
    executable_sha256: String,
    catalog_sha256: String,
    keyring_module_sha256: String,
    app_server_script_sha256: String,
}

impl BundleFingerprint {
    fn compute(bundle: &AppBundle, known_script_sha256: Option<String>) -> Option<Self> {
        let root = std::fs::canonicalize(&bundle.root).ok()?;
        let executable_sha256 = sha256_file(&bundle.executable).ok()?;
        let catalog_sha256 = sha256_file(&bundle.catalog).ok()?;
        let keyring_module_sha256 = sha256_file(&bundle.keyring_module).ok()?;
        let app_server_script_sha256 = match known_script_sha256 {
            Some(digest) => digest,
            None => sha256_file(&bundle.app_server_script).ok()?,
        };
        Some(Self {
            root,
            executable_sha256,
            catalog_sha256,
            keyring_module_sha256,
            app_server_script_sha256,
        })
    }
}

#[derive(Clone)]
enum SignatureMode {
    Codesign,
    #[cfg(feature = "test-support")]
    AcceptUnsignedBundle,
    #[cfg(feature = "test-support")]
    Custom(VerifierFn),
}

impl fmt::Debug for SignatureMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Codesign => f.write_str("Codesign"),
            #[cfg(feature = "test-support")]
            Self::AcceptUnsignedBundle => f.write_str("AcceptUnsignedBundle"),
            #[cfg(feature = "test-support")]
            Self::Custom(_) => f.write_str("Custom(<verifier>)"),
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct SignatureCheck {
    mode: SignatureMode,
    cache: Arc<Mutex<Option<BundleFingerprint>>>,
}

impl SignatureCheck {
    /// The real check, unless a test build was told explicitly to accept a fake bundle.
    pub(crate) fn configured() -> Self {
        #[cfg(feature = "test-support")]
        if std::env::var_os(ACCEPT_UNSIGNED_BUNDLE_ENV).is_some_and(|v| v == "1") {
            return Self::accept_unsigned_bundle();
        }
        Self {
            mode: SignatureMode::Codesign,
            cache: Arc::new(Mutex::new(None)),
        }
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn accept_unsigned_bundle() -> Self {
        Self {
            mode: SignatureMode::AcceptUnsignedBundle,
            cache: Arc::new(Mutex::new(None)),
        }
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn custom(
        verifier: impl Fn(&Path) -> Result<(), DriverError> + Send + Sync + 'static,
    ) -> Self {
        Self {
            mode: SignatureMode::Custom(Arc::new(verifier)),
            cache: Arc::new(Mutex::new(None)),
        }
    }

    pub(crate) fn invalidate(&self) {
        *self.cache.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }

    /// Recomputes the live content-hashed [`BundleFingerprint`] before reusing a cached pass.
    /// Clears the cache on any mismatch or unreadable file, runs verification, and caches the new
    /// fingerprint only when verification succeeds. Returns the `zcode.cjs` SHA-256 digest when
    /// available so callers can reuse it for binary identity.
    pub(crate) async fn verify(
        &self,
        bundle: &AppBundle,
        known_script_sha256: Option<String>,
    ) -> Result<Option<String>, DriverError> {
        let bundle_for_hash = bundle.clone();
        let live = tokio::task::spawn_blocking(move || {
            BundleFingerprint::compute(&bundle_for_hash, known_script_sha256)
        })
        .await
        .map_err(|_| DriverError::Cancelled)?;

        let script_sha256 = live.as_ref().map(|fp| fp.app_server_script_sha256.clone());
        {
            let mut cached = self.cache.lock().unwrap_or_else(|e| e.into_inner());
            if live.is_some() && *cached == live {
                return Ok(script_sha256);
            }
            *cached = None;
        }

        match &self.mode {
            SignatureMode::Codesign => run_codesign(&bundle.root).await?,
            #[cfg(feature = "test-support")]
            SignatureMode::AcceptUnsignedBundle => {}
            #[cfg(feature = "test-support")]
            SignatureMode::Custom(verifier) => verifier(&bundle.root)?,
        }

        if let Some(fp) = live {
            *self.cache.lock().unwrap_or_else(|e| e.into_inner()) = Some(fp);
        }
        Ok(script_sha256)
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
