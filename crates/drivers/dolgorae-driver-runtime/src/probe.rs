//! Binary resolution (`PATH` lookup / environment override) and version probing.

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use tokio::process::Command;

use crate::env::ChildEnvPolicy;

/// Outcome of probing a local CLI binary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbeResult {
    pub available: bool,
    pub cli_version: Option<String>,
    pub unavailable_reason: Option<String>,
    pub resolved_path: Option<PathBuf>,
}

/// Resolves a binary path from `env_override` when set and non-empty, else `default_name`.
pub fn resolve_binary(env_override: &str, default_name: &str) -> PathBuf {
    std::env::var_os(env_override)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(default_name))
}

/// Resolves `binary` to an executable file, searching `PATH` for bare command names.
pub fn locate_binary_in_path(binary: &Path) -> Option<PathBuf> {
    if binary.as_os_str().is_empty() {
        return None;
    }
    if binary.components().count() > 1 || binary.is_absolute() {
        return is_executable_file(binary).then(|| binary.to_path_buf());
    }
    std::env::split_paths(&std::env::var_os("PATH")?)
        .map(|dir| dir.join(binary))
        .find(|p| is_executable_file(p))
}

fn is_executable_file(path: &Path) -> bool {
    std::fs::metadata(path).is_ok_and(|m| m.is_file() && (m.permissions().mode() & 0o111) != 0)
}

/// Probes `binary --version` under [`ChildEnvPolicy::for_probe()`].
pub async fn probe_version(binary: &Path, timeout: Duration) -> ProbeResult {
    probe_binary(
        binary,
        &["--version"],
        timeout,
        &ChildEnvPolicy::for_probe(),
    )
    .await
}

/// Probes `binary` with explicit `args`, timeout, and child environment policy.
pub async fn probe_binary(
    binary: &Path,
    args: &[&str],
    timeout: Duration,
    env_policy: &ChildEnvPolicy,
) -> ProbeResult {
    let resolved_path = locate_binary_in_path(binary);
    let mut cmd = Command::new(binary);
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    env_policy.apply_to_tokio(&mut cmd);

    let (available, cli_version, unavailable_reason) =
        match tokio::time::timeout(timeout, cmd.output()).await {
            Ok(Ok(out)) if out.status.success() => (
                true,
                first_non_empty(&out.stdout).or_else(|| first_non_empty(&out.stderr)),
                None,
            ),
            Ok(Ok(out)) => {
                let err = String::from_utf8_lossy(&out.stderr).trim().to_owned();
                let reason = if err.is_empty() {
                    format!("exit {}", out.status)
                } else {
                    err
                };
                (false, None, Some(reason))
            }
            Ok(Err(e)) => (
                false,
                None,
                Some(format!("exec '{}': {e}", binary.display())),
            ),
            Err(_) => (false, None, Some("probe timed out".into())),
        };
    ProbeResult {
        available,
        cli_version,
        unavailable_reason,
        resolved_path,
    }
}

fn first_non_empty(bytes: &[u8]) -> Option<String> {
    String::from_utf8_lossy(bytes)
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .map(str::to_owned)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_binary_falls_back_when_override_unset() {
        let resolved = resolve_binary("DOLGORAE_UNSET_PROBE_TEST_BIN_9999", "sample-cli");
        assert_eq!(resolved, PathBuf::from("sample-cli"));
    }

    #[test]
    fn locate_binary_in_path_finds_sh_and_rejects_missing() {
        assert!(locate_binary_in_path(Path::new("sh")).is_some());
        assert!(locate_binary_in_path(Path::new("/bin/sh")).is_some());
        assert!(locate_binary_in_path(Path::new("/nonexistent/dolgorae-no-such-bin")).is_none());
    }

    #[tokio::test]
    async fn probe_binary_reports_version_failure_missing_and_timeout() {
        let ok = probe_binary(
            Path::new("/bin/sh"),
            &["-c", "echo 'sample-cli 1.2.3'"],
            Duration::from_secs(2),
            &ChildEnvPolicy::for_probe(),
        )
        .await;
        assert!(ok.available);
        assert_eq!(ok.cli_version.as_deref(), Some("sample-cli 1.2.3"));
        assert!(ok.unavailable_reason.is_none());
        assert_eq!(ok.resolved_path, Some(PathBuf::from("/bin/sh")));

        let fail = probe_binary(
            Path::new("/bin/sh"),
            &["-c", "echo 'bad flag' >&2; exit 2"],
            Duration::from_secs(2),
            &ChildEnvPolicy::for_probe(),
        )
        .await;
        assert!(!fail.available);
        assert_eq!(fail.unavailable_reason.as_deref(), Some("bad flag"));

        let missing = probe_version(
            Path::new("/nonexistent/dolgorae-probe-missing-bin"),
            Duration::from_secs(2),
        )
        .await;
        assert!(!missing.available);
        assert!(missing.unavailable_reason.is_some());
        assert!(missing.resolved_path.is_none());

        let slow = probe_binary(
            Path::new("/bin/sh"),
            &["-c", "sleep 5"],
            Duration::from_millis(50),
            &ChildEnvPolicy::for_probe(),
        )
        .await;
        assert!(!slow.available);
        assert_eq!(slow.unavailable_reason.as_deref(), Some("probe timed out"));
    }
}
