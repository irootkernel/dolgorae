//! Binary resolution (`PATH` lookup / environment override) and version probing.

use std::fmt::Write as _;
use std::fs::File;
use std::io::{self, Read};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use dolgorae_spi::{DriverBinaryIdentity, EffectiveSetting};
use sha2::{Digest, Sha256};
use tokio::process::Command;

use crate::env::ChildEnvPolicy;

const SHA256_BUF_LEN: usize = 64 * 1024;

/// Outcome of probing a local CLI binary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbeResult {
    pub available: bool,
    pub cli_version: Option<String>,
    pub unavailable_reason: Option<String>,
    pub resolved_path: Option<PathBuf>,
}

/// Resolves a binary path from `env_override` when set and non-empty, else `default_name`.
///
/// Relative paths containing directory components (for example `./bin/tool`) are absolutized
/// against the current working directory so subprocess launches with `Command::current_dir(...)`
/// still resolve the intended executable.
pub fn resolve_binary(env_override: &str, default_name: &str) -> PathBuf {
    let raw = std::env::var_os(env_override)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(default_name));
    absolutize_relative_binary(raw)
}

/// Absolutizes relative binary paths with multiple path components while leaving bare command
/// names (for `PATH` lookup) and already-absolute paths unchanged.
pub fn absolutize_relative_binary(path: PathBuf) -> PathBuf {
    if !path.is_absolute() && path.components().count() > 1 {
        std::path::absolute(&path).unwrap_or(path)
    } else {
        path
    }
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
    let pol = ChildEnvPolicy::for_probe();
    probe_binary(binary, &["--version"], timeout, &pol).await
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
            Ok(Ok(o)) if o.status.success() => (
                true,
                first_non_empty(&o.stdout).or_else(|| first_non_empty(&o.stderr)),
                None,
            ),
            Ok(Ok(o)) => {
                let e = String::from_utf8_lossy(&o.stderr).trim().to_owned();
                let r = if e.is_empty() {
                    format!("exit {}", o.status)
                } else {
                    e
                };
                (false, None, Some(r))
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
        .find(|l| !l.is_empty())
        .map(str::to_owned)
}

/// Computes the streaming lowercase hex SHA-256 digest of a file using a 64 KiB buffer.
pub fn sha256_file(path: &Path) -> io::Result<String> {
    let (mut file, mut hasher, mut buf) = (File::open(path)?, Sha256::new(), [0u8; SHA256_BUF_LEN]);
    while let n @ 1.. = file.read(&mut buf)? {
        hasher.update(&buf[..n]);
    }
    let mut hex = String::with_capacity(64);
    for b in hasher.finalize() {
        let _ = write!(&mut hex, "{b:02x}");
    }
    Ok(hex)
}

fn extract_version_token(raw: &str) -> Option<&str> {
    raw.split(|c: char| c.is_whitespace() || c == '/')
        .find_map(|tok| {
            let clean = tok.trim_matches(|c: char| matches!(c, '(' | ')' | ',' | ';'));
            let trimmed = clean.strip_prefix(['v', 'V']).unwrap_or(clean);
            let starts_digit = trimmed.as_bytes().first().is_some_and(u8::is_ascii_digit);
            (starts_digit && trimmed.contains('.')).then_some(trimmed)
        })
}

fn parse_strict_semver(raw: &str) -> Option<(u64, u64, u64)> {
    let s = raw.trim();
    let mut it = s.strip_prefix(['v', 'V']).unwrap_or(s).split('.');
    let part = |p: &str| {
        (!p.is_empty()
            && !(p.len() > 1 && p.starts_with('0'))
            && p.bytes().all(|b| b.is_ascii_digit()))
        .then(|| p.parse::<u64>().ok())?
    };
    let ver = (part(it.next()?)?, part(it.next()?)?, part(it.next()?)?);
    it.next().is_none().then_some(ver)
}

/// Returns `true` when `version` extracts a strict `MAJOR.MINOR.PATCH` token `>= minimum_version`.
pub fn is_version_qualified(version: &str, minimum_version: Option<&str>) -> bool {
    minimum_version
        .and_then(parse_strict_semver)
        .is_some_and(|min_ver| {
            extract_version_token(version.trim())
                .and_then(parse_strict_semver)
                .is_some_and(|actual| actual >= min_ver)
        })
}

/// Computes resolved path, streaming SHA-256, version, and `qualified` without spawning a process.
pub async fn binary_identity_for_path(
    binary: &Path,
    version: Option<String>,
    minimum_version: Option<&str>,
) -> DriverBinaryIdentity {
    let canon = locate_binary_in_path(binary).map(|p| std::fs::canonicalize(&p).unwrap_or(p));
    let sha256 = match canon.clone() {
        Some(p) => tokio::task::spawn_blocking(move || sha256_file(&p).ok())
            .await
            .ok()
            .flatten(),
        None => None,
    };
    let qualified = version
        .as_deref()
        .is_some_and(|v| is_version_qualified(v, minimum_version));
    let path = canon.map(|p| p.to_string_lossy().into_owned());
    DriverBinaryIdentity {
        path,
        sha256,
        version,
        qualified,
    }
}

/// Probes `binary --version` and computes resolved path, streaming SHA-256, version, and `qualified`.
pub async fn probe_binary_identity(
    binary: &Path,
    timeout: Duration,
    minimum_version: Option<&str>,
) -> (ProbeResult, DriverBinaryIdentity) {
    let probed = probe_version(binary, timeout).await;
    let id = binary_identity_for_path(binary, probed.cli_version.clone(), minimum_version).await;
    (probed, id)
}

/// Wraps a [`DriverBinaryIdentity`] into an [`EffectiveSetting`].
pub fn binary_identity_setting(id: DriverBinaryIdentity) -> EffectiveSetting<DriverBinaryIdentity> {
    if id.path.is_some() && id.sha256.is_some() {
        EffectiveSetting::dolgorae_enforced(id)
    } else {
        EffectiveSetting::unverified(Some(id))
    }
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

    #[tokio::test]
    async fn sha256_and_probe_binary_identity_verify_digest_and_qualification() {
        let dir = std::env::temp_dir().join(format!("dolgorae-probe-id-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("mkdir");
        let script = dir.join("sample-bin.sh");
        let content = "#!/bin/sh\necho 'sample-cli 2.3.4'\n";
        std::fs::write(&script, content).expect("write script");
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).expect("chmod");

        let expected_sha = {
            let mut h = Sha256::new();
            h.update(content.as_bytes());
            h.finalize()
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        };
        assert_eq!(sha256_file(&script).expect("sha256"), expected_sha);

        let (probed, unqual) = probe_binary_identity(&script, Duration::from_secs(2), None).await;
        assert!(probed.available);
        assert_eq!(unqual.sha256.as_deref(), Some(expected_sha.as_str()));
        assert_eq!(unqual.version.as_deref(), Some("sample-cli 2.3.4"));
        assert!(!unqual.qualified);
        assert!(
            unqual
                .path
                .as_deref()
                .is_some_and(|p| p.ends_with("sample-bin.sh"))
        );
        assert_eq!(
            binary_identity_setting(unqual).evidence,
            dolgorae_spi::SettingEvidence::DolgoraeEnforced
        );

        let (_, qual_exact) =
            probe_binary_identity(&script, Duration::from_secs(2), Some("2.3.4")).await;
        assert!(qual_exact.qualified);
        let (_, qual_lower_floor) =
            probe_binary_identity(&script, Duration::from_secs(2), Some("2.3.0")).await;
        assert!(qual_lower_floor.qualified);
        let (_, unqual_higher_floor) =
            probe_binary_identity(&script, Duration::from_secs(2), Some("2.3.5")).await;
        assert!(!unqual_higher_floor.qualified);

        // Strict 3-part SemVer minimum floor matching across CLI & userAgent formats.
        assert!(is_version_qualified("codex-cli 0.179.0", Some("0.179.0")));
        assert!(is_version_qualified("codex-cli 0.179.1", Some("0.179.0")));
        assert!(is_version_qualified("codex-cli 0.180.0", Some("0.179.0")));
        assert!(is_version_qualified("codex-cli 1.0.0", Some("0.179.0")));
        assert!(!is_version_qualified("codex-cli 0.178.9", Some("0.179.0")));
        assert!(!is_version_qualified("codex-cli 0.172.0", Some("0.179.0")));
        assert!(is_version_qualified(
            "2.1.356 (Claude Code)",
            Some("2.1.356")
        ));
        assert!(is_version_qualified("agy 1.6.2", Some("1.6.2")));
        assert!(is_version_qualified("tool v0.179.0", Some("0.179.0")));
        assert!(is_version_qualified("tool 0.179.0", Some("v0.179.0")));
        assert!(is_version_qualified(
            "codex_cli_rs/0.179.0 (Mac OS 26.1.0)",
            Some("0.179.0")
        ));
        assert!(!is_version_qualified(
            "codex_cli_rs/0.179.0 (Mac OS 26.1.0)",
            Some("26.1.0")
        ));
        assert!(!is_version_qualified(
            "codex_cli_rs/0.179.0-fake (Mac OS 26.1.0)",
            Some("0.179.0")
        ));
        assert!(!is_version_qualified(
            "codex-cli 0.179.0-fake",
            Some("0.179.0")
        ));
        assert!(!is_version_qualified(
            "codex-cli 0.179.0-beta",
            Some("0.179.0")
        ));
        assert!(!is_version_qualified(
            "codex-cli 0.179.0+build1",
            Some("0.179.0")
        ));
        assert!(!is_version_qualified("codex-cli 0.179.01", Some("0.179.0")));
        assert!(!is_version_qualified("codex-cli 0.179", Some("0.179.0")));
        assert!(!is_version_qualified(
            "codex-cli 0.179.0.1",
            Some("0.179.0")
        ));
        assert!(!is_version_qualified(
            "codex-cli 0.179.0",
            Some("codex-cli 0.179.0")
        ));
        assert!(!is_version_qualified("codex-cli 0.179.0", Some("")));
        assert!(!is_version_qualified("codex-cli 0.179.0", None));

        // Multi-chunk streaming verification (> 64 KiB buffer boundary).
        let big = dir.join("big.bin");
        let big_bytes: Vec<u8> = (0..200_001usize).map(|i| ((i * 31) % 251) as u8).collect();
        std::fs::write(&big, &big_bytes).expect("write big file");
        let expected_big = {
            let mut h = Sha256::new();
            h.update(&big_bytes);
            h.finalize()
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        };
        assert_eq!(sha256_file(&big).expect("streaming sha256"), expected_big);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn absolutize_relative_binary_resolves_multi_component_relative_paths_only() {
        assert_eq!(
            absolutize_relative_binary(PathBuf::from("agy")),
            PathBuf::from("agy")
        );
        let abs = PathBuf::from("/usr/local/bin/agy");
        assert_eq!(absolutize_relative_binary(abs.clone()), abs);
        let cwd = std::env::current_dir().expect("cwd");
        assert_eq!(
            absolutize_relative_binary(PathBuf::from("./bin/agy")),
            cwd.join("bin/agy")
        );
        assert_eq!(
            absolutize_relative_binary(PathBuf::from("tools/fake-agy")),
            cwd.join("tools/fake-agy")
        );
    }

    #[test]
    #[ignore = "deploy-tier"]
    fn deploy_sha256_multi_megabyte_streaming_chunks() {
        const FILE_LEN: usize = 8 * 1024 * 1024 + 137;
        let dir = std::env::temp_dir().join(format!("dgt-probe-sha-stress-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("mkdir");
        let path = dir.join("payload.bin");
        let payload: Vec<u8> = (0..FILE_LEN)
            .map(|i| ((i.wrapping_mul(37)) ^ (i >> 8)) as u8)
            .collect();
        std::fs::write(&path, &payload).expect("write multi-mb payload");

        let mut expected = String::with_capacity(64);
        for b in Sha256::digest(&payload) {
            let _ = write!(&mut expected, "{b:02x}");
        }
        let actual = sha256_file(&path).expect("streaming sha256");
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(actual, expected);
    }
}
