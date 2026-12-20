//! Private files for one app-server process: the provider configuration (`ADR-005` Decision 4) and
//! the `HOME` of an isolated session (Decision 9).
//!
//! The catalog decides which host receives the Coding Plan key. It is therefore copied from the
//! signed app bundle, never from the user-writable Desktop cache, and the personal provider file
//! is empty so that no usage-billed provider can be selected.

use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

use dolgorae_driver_runtime::{PrivateTempDir, create_private_temp_dir, json_arr, json_str};
use dolgorae_spi::DriverError;
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::process::Command;

use crate::credentials::PROVIDER_ID;

const BUILTIN_FILE_ENV: &str = "ZCODE_BUILTIN_PROVIDER_CONFIG_FILE";
const PERSONAL_FILE_ENV: &str = "ZCODE_PERSONAL_PROVIDER_CONFIG_FILE";
const EMPTY_PERSONAL_PROVIDERS: &str = r#"{"schemaVersion":1,"config":{"providerConfigRules":{"providerRules":[]},"modelConfigRules":{"providerModelRules":[],"manualProviderModelRules":[]}}}"#;
/// Without this, ZCode installs its bundled plugins into every new `HOME`.
const PRIVATE_USER_CONFIG: &str = r#"{"plugins":{"enabled":false}}"#;

/// What the driver needs to know from the bundled catalog.
#[derive(Debug, PartialEq, Eq)]
struct CatalogInfo {
    revision: u64,
    default_model: String,
}

impl CatalogInfo {
    fn parse(bytes: &[u8]) -> Option<Self> {
        let catalog: Value = serde_json::from_slice(bytes).ok()?;
        let rules = catalog.pointer("/config/providerConfigRules")?;
        let plan = json_arr(rules, "providerRules")
            .iter()
            .find(|rule| json_str(rule, &["providerId"]) == Some(PROVIDER_ID))?;
        Some(Self {
            revision: catalog.get("revision")?.as_u64()?,
            default_model: json_arr(plan.get("config")?, "builtinModelIds")
                .first()?
                .as_str()?
                .to_owned(),
        })
    }
}

/// The private files of one app-server process. Dropping it removes them.
pub(crate) struct PrivateProviderFiles {
    dir: PrivateTempDir,
    builtin_file: PathBuf,
    personal_file: PathBuf,
    /// `HOME` of an isolated session: no user hooks, MCP servers, agent profiles, or saved grants.
    home: Option<PathBuf>,
    /// Catalog revision in the form that `provider/updateAccountConfig` must name.
    pub(crate) overlay_revision: String,
    /// First Coding Plan model of the catalog, used when the caller requests none.
    pub(crate) default_model: String,
}

impl PrivateProviderFiles {
    /// Copies the catalog. The caller has already verified the bundle it comes from.
    pub(crate) fn create(bundled_catalog: &Path, isolated: bool) -> Result<Self, DriverError> {
        let unusable = || {
            DriverError::Unavailable("the provider catalog in the ZCode app is not usable".into())
        };
        let bytes = std::fs::read(bundled_catalog).map_err(|_| unusable())?;
        let info = CatalogInfo::parse(&bytes).ok_or_else(unusable)?;

        let dir = PrivateTempDir(Some(create_private_temp_dir("dolgorae-zcode")?));
        let root = std::fs::canonicalize(dir.0.as_deref().unwrap_or(Path::new("")))?;
        let builtin_file = root.join("builtin.json");
        let personal_file = root.join("personal.json");
        write_private(&builtin_file, &bytes)?;
        write_private(&personal_file, EMPTY_PERSONAL_PROVIDERS.as_bytes())?;
        let home = isolated.then(|| root.join("home"));
        if let Some(home) = &home {
            let config_dir = home.join(".zcode/cli");
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(&config_dir)?;
            write_private(
                &config_dir.join("config.json"),
                PRIVATE_USER_CONFIG.as_bytes(),
            )?;
        }
        let path_digest = Sha256::digest(builtin_file.to_string_lossy().as_bytes());
        Ok(Self {
            overlay_revision: format!("zcode-builtin:{}:{path_digest:x}", info.revision),
            default_model: info.default_model,
            dir,
            builtin_file,
            personal_file,
            home,
        })
    }

    /// Always sets both variables; with only one, ZCode fails or writes a catalog of its own. A
    /// private `HOME` replaces every other one, also that of the session environment.
    pub(crate) fn apply_to(&self, cmd: &mut Command) {
        cmd.env(BUILTIN_FILE_ENV, &self.builtin_file)
            .env(PERSONAL_FILE_ENV, &self.personal_file);
        if let Some(home) = &self.home {
            cmd.env("HOME", home);
        }
    }

    pub(crate) fn remove_now(&mut self) {
        self.dir.remove_now();
    }
}

fn write_private(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?
        .write_all(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::os::unix::fs::PermissionsExt;

    fn catalog() -> Value {
        json!({"schemaVersion": 1, "revision": 53, "config": {"providerConfigRules": {"providerRules": [
            {"providerId": "other", "config": {"builtinModelIds": ["X"]}},
            {"providerId": PROVIDER_ID, "config": {"builtinModelIds": ["GLM-5.4", "GLM-5.3"]}}
        ]}}})
    }

    #[test]
    fn catalog_without_the_coding_plan_is_rejected() {
        let parse = |v: &Value| CatalogInfo::parse(&serde_json::to_vec(v).unwrap());
        let info = parse(&catalog()).expect("catalog");
        assert_eq!(
            (info.revision, info.default_model.as_str()),
            (53, "GLM-5.4")
        );
        let mut other = catalog();
        other["config"]["providerConfigRules"]["providerRules"][1]["providerId"] = json!("b");
        assert_eq!(parse(&other), None);
        assert_eq!(CatalogInfo::parse(b"not json"), None);
    }

    #[test]
    fn provider_files_are_private_and_removed_on_drop() {
        let source = PrivateTempDir(Some(create_private_temp_dir("zcode-catalog-test").unwrap()));
        let path = source.0.as_ref().unwrap().join("zcode-builtin.json");
        std::fs::write(&path, serde_json::to_vec(&catalog()).unwrap()).unwrap();

        let files = PrivateProviderFiles::create(&path, false).expect("files");
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        let dir = files.builtin_file.parent().unwrap().to_path_buf();
        assert_eq!(mode(&dir), 0o700);
        assert_eq!(mode(&files.builtin_file), 0o600);
        assert_eq!(mode(&files.personal_file), 0o600);
        assert_eq!(
            std::fs::read(&files.builtin_file).unwrap(),
            std::fs::read(&path).unwrap()
        );
        let digest = Sha256::digest(files.builtin_file.to_str().unwrap().as_bytes());
        assert_eq!(
            files.overlay_revision,
            format!("zcode-builtin:53:{digest:x}")
        );
        drop(files);
        assert!(!dir.exists());
    }
}
