//! Decrypts an `enc:v2:os:` credential through the signed ZCode executable (`ADR-005` Decision 5).
//!
//! The request goes in on stdin and the key comes back on stdout, both private pipes. `argv` holds
//! only a fixed script. The helper's stderr is discarded, also on failure.

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use dolgorae_spi::DriverError;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use zeroize::Zeroizing;

use crate::credentials::auth_error;
use crate::install::{AppBundle, RUN_AS_NODE_ENV};

const SCRIPT: &str = include_str!("decrypt_credential.js");
/// A locked Keychain or an unanswered macOS prompt must not block session creation for long.
const TIMEOUT: Duration = Duration::from_secs(10);
const MAX_KEY_BYTES: usize = 16 * 1024;

fn helper_error(step: &str) -> DriverError {
    auth_error("credential_decryption_failed", step)
}

/// One fixed text for each exit code of `decrypt_credential.js`.
fn error_for_exit_code(code: Option<i32>) -> DriverError {
    helper_error(match code {
        Some(10) => "the stored key is not a valid enc:v2:os value",
        Some(11) => "the decryption helper could not load the ZCode Keychain module",
        Some(12) => "the decryption helper could not read the Keychain item",
        Some(13) => "the Keychain item does not match the stored key",
        Some(14) => "the stored key could not be decrypted",
        _ => "the decryption helper failed",
    })
}

pub(crate) async fn decrypt_os_value(
    bundle: &AppBundle,
    home: &Path,
    credentials_path: &Path,
    value: &str,
) -> Result<Zeroizing<String>, DriverError> {
    let request = json!({
        "keyring": bundle.keyring_module,
        "credentialsPath": credentials_path,
        "value": value,
    })
    .to_string();

    let mut cmd = Command::new(&bundle.executable);
    // The environment is cleared, so `spec.env` and correlation variables never reach the helper.
    cmd.arg("-e")
        .arg(SCRIPT)
        .current_dir("/")
        .env_clear()
        .env(RUN_AS_NODE_ENV, "1")
        .env("HOME", home)
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);

    tokio::time::timeout(TIMEOUT, exchange(cmd, request.as_bytes()))
        .await
        .unwrap_or_else(|_| Err(helper_error("the decryption helper timed out")))
}

async fn exchange(mut cmd: Command, request: &[u8]) -> Result<Zeroizing<String>, DriverError> {
    let failed = || helper_error("the decryption helper failed");
    let mut child = cmd
        .spawn()
        .map_err(|_| helper_error("the decryption helper could not start"))?;
    let (Some(mut stdin), Some(stdout)) = (child.stdin.take(), child.stdout.take()) else {
        return Err(failed());
    };
    // A helper that exits early closes the pipe; its exit code below then names the failed step.
    let _ = stdin.write_all(request).await;
    drop(stdin);

    // The full capacity is reserved up front, so the buffer never moves and leaves a copy behind.
    let mut output = Zeroizing::new(Vec::with_capacity(MAX_KEY_BYTES + 1));
    stdout
        .take(MAX_KEY_BYTES as u64 + 1)
        .read_to_end(&mut output)
        .await
        .map_err(|_| failed())?;
    if output.len() > MAX_KEY_BYTES {
        return Err(failed());
    }
    let status = child.wait().await.map_err(|_| failed())?;
    if !status.success() {
        return Err(error_for_exit_code(status.code()));
    }
    std::str::from_utf8(&output)
        .map(|key| Zeroizing::new(key.to_owned()))
        .map_err(|_| failed())
}
