//! Locates the ZCode installation, builds its child environment, and identifies the program that
//! Dolgorae launches (`ADR-005` Decisions 3 and 8).

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::time::Duration;

use dolgorae_driver_runtime::{
    ChildEnvPolicy, absolutize_relative_binary, is_version_qualified, locate_binary_in_path,
    probe_binary, sha256_file,
};
use dolgorae_spi::{DriverBinaryIdentity, DriverError};
use tokio::process::Command;

use crate::QUALIFIED_VERSIONS;

/// Names one executable that replaces the launched command. It is trusted: it runs without a
/// signature check and receives the Coding Plan key when it asks for it.
pub const BIN_ENV: &str = "DOLGORAE_ZCODE_BIN";
/// Names the `ZCode.app` bundle that supplies the command, the catalog, and the decryption helper.
pub const APP_BUNDLE_ENV: &str = "DOLGORAE_ZCODE_APP_BUNDLE";
/// Without this variable the same executable opens the Desktop GUI, so every spawn sets it.
pub(crate) const RUN_AS_NODE_ENV: &str = "ELECTRON_RUN_AS_NODE";

const DEFAULT_APP_BUNDLE: &str = "/Applications/ZCode.app";
const PROBE_TIMEOUT: Duration = Duration::from_secs(10);

const DENIED_ENV_KEYS: [&str; 7] = [
    "ANTHROPIC_AUTH_TOKEN",
    "ANTHROPIC_BASE_URL",
    "OPENAI_BASE_URL",
    "GOOGLE_GENERATIVE_AI_API_KEY",
    "AI_GATEWAY_API_KEY",
    "VERCEL_OIDC_TOKEN",
    "NODE_OPTIONS",
];
const DENIED_ENV_PREFIXES: [&str; 4] = ["ZCODE_", "ZAI_", "BIGMODEL_", "GLM_"];

/// Where to find ZCode. `None` means "not set"; a value that is set but unusable is an error.
#[derive(Debug, Clone, Default)]
pub struct ZcodeInstall {
    pub bin: Option<PathBuf>,
    pub app_bundle: Option<PathBuf>,
    /// Home directory that holds `.zcode/v2`; also the `HOME` of every ZCode child process.
    pub home: Option<PathBuf>,
}

impl ZcodeInstall {
    pub fn from_env() -> Self {
        let path = |name| std::env::var_os(name).map(PathBuf::from);
        Self {
            bin: path(BIN_ENV),
            app_bundle: path(APP_BUNDLE_ENV),
            home: path("HOME"),
        }
    }

    pub(crate) fn resolve(&self) -> Result<ResolvedInstall, DriverError> {
        let override_command = self
            .bin
            .as_deref()
            .map(LaunchCommand::from_override)
            .transpose()?;
        let bundle = AppBundle::locate(self.app_bundle.as_deref())?;
        let home = self
            .home
            .clone()
            .filter(|home| home.is_absolute())
            .ok_or_else(|| {
                DriverError::Unavailable("HOME is not set to an absolute path".into())
            })?;
        Ok(ResolvedInstall {
            command: override_command.unwrap_or_else(|| LaunchCommand::from_bundle(&bundle)),
            bundle,
            home,
        })
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ResolvedInstall {
    pub(crate) command: LaunchCommand,
    pub(crate) bundle: AppBundle,
    pub(crate) home: PathBuf,
}

/// Files that the driver uses inside `ZCode.app`.
#[derive(Debug, Clone)]
pub(crate) struct AppBundle {
    pub(crate) root: PathBuf,
    /// Electron launcher; also runs the decryption helper, because the Keychain item trusts it.
    pub(crate) executable: PathBuf,
    app_server_script: PathBuf,
    pub(crate) catalog: PathBuf,
    /// Native Keychain module loaded by the decryption helper.
    pub(crate) keyring_module: PathBuf,
}

impl AppBundle {
    fn locate(requested: Option<&Path>) -> Result<Self, DriverError> {
        let root = match requested {
            Some(path) => std::path::absolute(path)
                .map_err(|_| unusable_bundle(requested, "the path is empty or invalid"))?,
            None => PathBuf::from(DEFAULT_APP_BUNDLE),
        };
        if root.to_str().is_none() {
            return Err(unusable_bundle(requested, "the path is not valid UTF-8"));
        }
        let resources = root.join("Contents/Resources");
        let bundle = Self {
            executable: root.join("Contents/MacOS/ZCode"),
            app_server_script: resources.join("glm/zcode.cjs"),
            catalog: resources.join("config/provider/zcode-builtin.json"),
            keyring_module: resources.join(
                "app.asar.unpacked/node_modules/@napi-rs/keyring-darwin-arm64/keyring.darwin-arm64.node",
            ),
            root,
        };
        if locate_binary_in_path(&bundle.executable).is_none() {
            return Err(unusable_bundle(
                requested,
                "Contents/MacOS/ZCode is missing or not executable",
            ));
        }
        if !bundle.app_server_script.is_file() {
            return Err(unusable_bundle(
                requested,
                "Contents/Resources/glm/zcode.cjs is missing",
            ));
        }
        Ok(bundle)
    }
}

fn unusable_bundle(requested: Option<&Path>, problem: &str) -> DriverError {
    DriverError::Unavailable(match requested {
        Some(path) => format!(
            "{APP_BUNDLE_ENV} is set to '{}', which is not a usable ZCode.app: {problem}",
            path.display()
        ),
        None => format!("no usable ZCode.app at {DEFAULT_APP_BUNDLE}: {problem}"),
    })
}

/// The program run as `<program> [script] app-server --stdio` or `<program> [script] --version`.
#[derive(Debug, Clone)]
pub(crate) struct LaunchCommand {
    program: PathBuf,
    script: Option<PathBuf>,
}

/// A `--version` result together with the hash of the file it describes.
#[derive(Debug, Clone)]
pub(crate) struct ProbedVersion {
    pub(crate) sha256: String,
    pub(crate) version: String,
}

impl LaunchCommand {
    fn from_override(bin: &Path) -> Result<Self, DriverError> {
        // `PATH` can hold relative directories. The session runs in the workspace, where the same
        // relative path could name another program.
        let program = locate_binary_in_path(&absolutize_relative_binary(bin.to_path_buf()))
            .and_then(|program| std::path::absolute(program).ok())
            .ok_or_else(|| {
                DriverError::Unavailable(format!(
                    "{BIN_ENV} is set to '{}', which is not an executable file",
                    bin.display()
                ))
            })?;
        Ok(Self {
            program,
            script: None,
        })
    }

    fn from_bundle(bundle: &AppBundle) -> Self {
        Self {
            program: bundle.executable.clone(),
            script: Some(bundle.app_server_script.clone()),
        }
    }

    /// Whether running this command runs code of the app bundle.
    pub(crate) fn is_from_bundle(&self) -> bool {
        self.script.is_some()
    }

    /// The file that holds the agent behavior. The bundle's launcher is only a small Electron
    /// stub, so hashing it would miss an update of `zcode.cjs`.
    fn identity_file(&self) -> &Path {
        self.script.as_deref().unwrap_or(&self.program)
    }

    pub(crate) async fn sha256(&self) -> Result<String, DriverError> {
        let file = self.identity_file().to_path_buf();
        tokio::task::spawn_blocking(move || sha256_file(&file))
            .await
            .map_err(|_| DriverError::Cancelled)?
            .map_err(|e| DriverError::Unavailable(format!("cannot hash the ZCode program: {e}")))
    }

    pub(crate) fn identity(&self, sha256: String, version: String) -> DriverBinaryIdentity {
        let file = self.identity_file();
        let canonical = std::fs::canonicalize(file).unwrap_or_else(|_| file.to_path_buf());
        DriverBinaryIdentity {
            path: Some(canonical.to_string_lossy().into_owned()),
            sha256: Some(sha256),
            qualified: is_version_qualified(&version, QUALIFIED_VERSIONS),
            version: Some(version),
        }
    }

    pub(crate) async fn probe_version(&self, home: &Path) -> Result<String, DriverError> {
        let script = self.script.as_ref().map(|s| s.to_string_lossy());
        let mut args: Vec<&str> = script.as_deref().into_iter().collect();
        args.push("--version");
        let policy = child_env(ChildEnvPolicy::for_probe(), None, home);
        let probed = probe_binary(&self.program, &args, PROBE_TIMEOUT, &policy).await;
        if !probed.available {
            return Err(DriverError::Unavailable(format!(
                "ZCode --version failed: {}",
                probed.unavailable_reason.unwrap_or_default()
            )));
        }
        probed
            .cli_version
            .as_deref()
            .and_then(parse_version)
            .ok_or_else(|| DriverError::Unavailable("ZCode --version printed no version".into()))
    }

    /// Builds the app-server command. The caller still adds the private provider files.
    pub(crate) fn app_server(
        &self,
        workspace: &Path,
        session_env: &BTreeMap<String, String>,
        home: &Path,
    ) -> Command {
        let mut cmd = Command::new(&self.program);
        if let Some(script) = &self.script {
            cmd.arg(script);
        }
        cmd.args(["app-server", "--stdio"]).current_dir(workspace);
        child_env(
            ChildEnvPolicy::from_session_env(session_env),
            Some(session_env),
            home,
        )
        .apply_to_tokio(&mut cmd);
        cmd
    }
}

fn parse_version(line: &str) -> Option<String> {
    line.split_whitespace()
        .next()
        .filter(|token| token.starts_with(|c: char| c.is_ascii_digit()))
        .map(str::to_owned)
}

fn is_denied_by_prefix(key: &str) -> bool {
    DENIED_ENV_PREFIXES.iter().any(|p| key.starts_with(p))
}

/// Adds the ZCode-specific rules to `base`. The prefix rule covers inherited variables and
/// `session_env`, because `ZCODE_RUNTIME_ENV` and similar names change where ZCode reads
/// configuration and credentials.
fn child_env(
    base: ChildEnvPolicy,
    session_env: Option<&BTreeMap<String, String>>,
    home: &Path,
) -> ChildEnvPolicy {
    let inherited =
        std::env::vars_os().filter_map(|(key, _): (OsString, _)| key.into_string().ok());
    let requested = session_env.into_iter().flat_map(|env| env.keys().cloned());
    let by_prefix = inherited
        .chain(requested)
        .filter(|key| is_denied_by_prefix(key));
    DENIED_ENV_KEYS
        .iter()
        .map(|key| (*key).to_owned())
        .chain(by_prefix)
        .fold(base, ChildEnvPolicy::deny_key)
        .extra_env(RUN_AS_NODE_ENV, "1")
        .extra_env("HOME", home.to_string_lossy())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_token_is_the_first_word_and_must_be_numeric() {
        assert_eq!(parse_version("0.18.4").as_deref(), Some("0.18.4"));
        assert_eq!(
            parse_version(" 0.18.4-fake x").as_deref(),
            Some("0.18.4-fake")
        );
        assert_eq!(parse_version("usage: zcode"), None);
        assert_eq!(parse_version(""), None);
    }

    #[test]
    fn set_but_unusable_override_is_an_error_and_never_falls_through() {
        for bin in ["", "/nonexistent/zcode", "/etc/hosts"] {
            let err = ZcodeInstall {
                bin: Some(bin.into()),
                ..Default::default()
            }
            .resolve()
            .expect_err("unusable override");
            assert!(err.to_string().contains(BIN_ENV), "{err}");
        }
        for bundle in ["", "/nonexistent/ZCode.app", "/etc"] {
            let err = ZcodeInstall {
                app_bundle: Some(bundle.into()),
                home: Some("/nonexistent-home".into()),
                ..Default::default()
            }
            .resolve()
            .expect_err("unusable bundle");
            assert!(err.to_string().contains(APP_BUNDLE_ENV), "{err}");
        }
    }

    #[test]
    fn child_env_denies_listed_keys_and_prefixes_from_the_session_env() {
        let session_env: BTreeMap<String, String> = DENIED_ENV_KEYS
            .iter()
            .copied()
            .chain([
                "ZCODE_RUNTIME_ENV",
                "ZAI_OAUTH_ORIGIN",
                "BIGMODEL_API_BASE_URL",
                "GLM_ANYTHING",
            ])
            .map(|key| (key.to_owned(), "poison".to_owned()))
            .chain([
                ("HTTPS_PROXY".to_owned(), "http://proxy".to_owned()),
                ("DOTENV_KEY".to_owned(), "kept".to_owned()),
                (RUN_AS_NODE_ENV.to_owned(), "0".to_owned()),
                ("HOME".to_owned(), "/elsewhere".to_owned()),
            ])
            .collect();
        let policy = child_env(
            ChildEnvPolicy::from_session_env(&session_env),
            Some(&session_env),
            Path::new("/home/u"),
        );
        assert_eq!(
            policy.effective_overrides(),
            vec![
                ("DOTENV_KEY", "kept"),
                (RUN_AS_NODE_ENV, "1"),
                ("HOME", "/home/u"),
                ("HTTPS_PROXY", "http://proxy"),
            ]
        );
        assert!(policy.keys_to_remove().contains(&"ZCODE_RUNTIME_ENV"));
    }
}
