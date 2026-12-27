//! Selects and holds the Z.AI Individual Coding Plan key (`ADR-005` Decisions 5 and 6).
//!
//! The driver only reads `~/.zcode/v2/setting.json` and `~/.zcode/v2/credentials.json`. Every
//! failure is a classified `Auth` error whose text names the failed step and nothing else: no
//! file content, no parser message, no helper output.

use std::fmt;
use std::path::{Path, PathBuf};

use dolgorae_spi::{DriverError, DriverErrorKind};
use serde::Deserialize;
use serde::de::{self, IgnoredAny, MapAccess, Visitor};
use zeroize::Zeroizing;

use crate::decrypt::decrypt_os_value;
use crate::install::{AppBundle, ResolvedInstall};
use crate::signature::SignatureCheck;

/// The only provider whose models this driver selects and whose key it hands out.
pub(crate) const PROVIDER_ID: &str = "account:zai-individual-coding-plan";
pub(crate) const PLAN_KIND: &str = "individual-coding-plan";
const PLAN_DOMAIN: &str = "zai";
const ENTRY_PREFIX: &str =
    "account-provider:coding-plan:account:zai-individual-coding-plan:account:";
const ENTRY_SUFFIX: &str = ":api-key";
const MAX_FILE_BYTES: u64 = 4 * 1024 * 1024;
/// A shorter value is no real key, and removing it from events would damage other text.
const MIN_KEY_CHARS: usize = 16;

pub(crate) fn auth_error(code: &str, step: &str) -> DriverError {
    DriverError::classified(
        DriverErrorKind::Auth,
        format!("ZCode Coding Plan login: {step}"),
        Some(code.to_owned()),
    )
}

/// The Coding Plan key. `Debug` is redacted and the buffer is overwritten on drop.
///
/// That is best effort. Copies in `serde_json::Value`, pipe buffers, the allocator, and the ZCode
/// process are not covered.
pub(crate) struct PlanKey(Zeroizing<String>);

impl PlanKey {
    pub(crate) fn new(value: Zeroizing<String>) -> Result<Self, DriverError> {
        if value.chars().count() < MIN_KEY_CHARS
            || value.chars().any(|c| c.is_whitespace() || c.is_control())
        {
            return Err(auth_error(
                "credential_unusable",
                "the stored key is empty, too short, or malformed",
            ));
        }
        Ok(Self(value))
    }

    pub(crate) fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for PlanKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PlanKey(<redacted>)")
    }
}

/// Everything needed to resolve the key again, without holding the key itself.
#[derive(Debug, Clone)]
pub(crate) struct CredentialSource {
    home: PathBuf,
    bundle: AppBundle,
    signature: SignatureCheck,
    /// Only the signed bundle launcher may decrypt `enc:v2:os:` Keychain values (`ADR-006`
    /// Decision 2).
    allow_keychain: bool,
}

impl CredentialSource {
    pub(crate) fn new(install: &ResolvedInstall, signature: SignatureCheck) -> Self {
        Self {
            home: install.home.clone(),
            bundle: install.bundle.clone(),
            signature,
            allow_keychain: install.command.is_from_bundle(),
        }
    }

    /// Fails unless ZCode itself is set to the Z.AI Individual Coding Plan.
    pub(crate) fn check_login(&self) -> Result<(), DriverError> {
        let bytes = read_private_file(&self.zcode_file("setting.json"), "the ZCode settings file")?;
        let settings: LoginSettings = serde_json::from_slice(&bytes).map_err(|_| {
            auth_error(
                "login_unreadable",
                "the ZCode settings file is not in the expected format",
            )
        })?;
        settings.require_individual_coding_plan()
    }

    pub(crate) async fn verify_bundle(&self) -> Result<Option<String>, DriverError> {
        self.signature.verify(&self.bundle, None).await
    }

    /// Reads and, when needed, decrypts the stored key. The caller has already verified the bundle.
    pub(crate) async fn read_key(&self) -> Result<PlanKey, DriverError> {
        let path = self.zcode_file("credentials.json");
        let bytes = read_private_file(&path, "the ZCode credentials file")?;
        let stored = find_plan_entry(&bytes)?;
        let key = match CredentialFormat::of(&stored)? {
            CredentialFormat::Plaintext => stored,
            CredentialFormat::OsKeychain => {
                if !self.allow_keychain {
                    return Err(auth_error(
                        "override_keychain_disallowed",
                        "Keychain-encrypted credentials cannot be decrypted when DOLGORAE_ZCODE_BIN is set",
                    ));
                }
                decrypt_os_value(&self.bundle, &self.home, &path, &stored).await?
            }
        };
        PlanKey::new(key)
    }

    /// Repeats the whole start-up sequence after the provider rejected the previous key.
    pub(crate) async fn resolve_again(&self) -> Result<PlanKey, DriverError> {
        self.check_login()?;
        self.verify_bundle().await?;
        self.read_key().await
    }

    fn zcode_file(&self, name: &str) -> PathBuf {
        self.home.join(".zcode/v2").join(name)
    }
}

fn read_private_file(path: &Path, what: &str) -> Result<Zeroizing<Vec<u8>>, DriverError> {
    let unreadable = || auth_error("login_unreadable", &format!("{what} cannot be read"));
    let metadata = match std::fs::metadata(path) {
        Ok(metadata) => metadata,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(auth_error(
                "login_required",
                &format!("{what} is missing; log in with the ZCode app"),
            ));
        }
        Err(_) => return Err(unreadable()),
    };
    if !metadata.is_file() || metadata.len() > MAX_FILE_BYTES {
        return Err(unreadable());
    }
    std::fs::read(path)
        .map(Zeroizing::new)
        .map_err(|_| unreadable())
}

/// The two fields of `setting.json` that decide which login ZCode uses.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct LoginSettings {
    provider_family_domain: Option<String>,
    provider_family_connection_selections: Option<ConnectionSelections>,
}

#[derive(Deserialize)]
struct ConnectionSelections {
    zai: Option<Connection>,
}

#[derive(Deserialize)]
struct Connection {
    kind: String,
}

impl LoginSettings {
    fn require_individual_coding_plan(&self) -> Result<(), DriverError> {
        let login_required = || {
            auth_error(
                "login_required",
                "no plan is selected; log in with the ZCode app and select the Z.AI Individual Coding Plan",
            )
        };
        let unsupported = || {
            auth_error(
                "unsupported_connection",
                "ZCode uses another connection; only the Z.AI Individual Coding Plan is supported",
            )
        };
        match self.provider_family_domain.as_deref() {
            None | Some("") => return Err(login_required()),
            Some(PLAN_DOMAIN) => {}
            Some(_) => return Err(unsupported()),
        }
        let connection = self
            .provider_family_connection_selections
            .as_ref()
            .and_then(|selections| selections.zai.as_ref())
            .ok_or_else(login_required)?;
        if connection.kind != PLAN_KIND {
            return Err(unsupported());
        }
        Ok(())
    }
}

fn is_plan_entry(name: &str) -> bool {
    name.strip_prefix(ENTRY_PREFIX)
        .and_then(|rest| rest.strip_suffix(ENTRY_SUFFIX))
        // The account part is URL-encoded, so a colon would mean another kind of entry.
        .is_some_and(|account| !account.is_empty() && !account.contains(':'))
}

fn find_plan_entry(bytes: &[u8]) -> Result<Zeroizing<String>, DriverError> {
    let entries: PlanEntries = serde_json::from_slice(bytes).map_err(|_| {
        auth_error(
            "login_unreadable",
            "the ZCode credentials file is not in the expected format",
        )
    })?;
    match (entries.count, entries.value) {
        (1, Some(value)) => Ok(value),
        (0, _) => Err(auth_error(
            "login_required",
            "no Individual Coding Plan key is stored; log in with the ZCode app",
        )),
        _ => Err(auth_error(
            "credential_ambiguous",
            "several Individual Coding Plan keys are stored, so none can be chosen",
        )),
    }
}

/// Collects only the matching entry. The values of all other entries are skipped by the parser
/// and never become a Rust value.
#[derive(Default)]
struct PlanEntries {
    count: usize,
    value: Option<Zeroizing<String>>,
}

impl<'de> Deserialize<'de> for PlanEntries {
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct EntriesVisitor;

        impl<'de> Visitor<'de> for EntriesVisitor {
            type Value = PlanEntries;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a map of credential entries")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<PlanEntries, A::Error> {
                let mut entries = PlanEntries::default();
                while let Some(name) = map.next_key::<String>()? {
                    if is_plan_entry(&name) {
                        entries.count += 1;
                        entries.value = Some(Zeroizing::new(map.next_value::<String>()?));
                    } else {
                        map.next_value::<IgnoredAny>()?;
                    }
                }
                Ok(entries)
            }
        }

        deserializer.deserialize_map(EntriesVisitor)
    }
}

#[derive(Debug, PartialEq, Eq)]
enum CredentialFormat {
    Plaintext,
    OsKeychain,
}

impl CredentialFormat {
    /// A value without an `enc:` prefix is plaintext, as in ZCode. `enc:v1:`, `enc:v2:env:`, and
    /// unknown forms fail closed.
    fn of(stored: &str) -> Result<Self, DriverError> {
        if stored.starts_with("enc:v2:os:") {
            Ok(Self::OsKeychain)
        } else if stored.starts_with("enc:") {
            Err(auth_error(
                "credential_format_unsupported",
                "the stored key uses an unsupported encryption format",
            ))
        } else {
            Ok(Self::Plaintext)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn entry(account: &str) -> String {
        format!("{ENTRY_PREFIX}{account}{ENTRY_SUFFIX}")
    }

    fn code<T>(result: Result<T, DriverError>) -> String {
        let Err(err) = result else {
            panic!("expected an error");
        };
        assert_eq!(err.kind(), DriverErrorKind::Auth);
        err.native_code().expect("native code").to_owned()
    }

    fn login(settings: Value) -> Result<(), DriverError> {
        serde_json::from_value::<LoginSettings>(settings)
            .expect("settings")
            .require_individual_coding_plan()
    }

    #[test]
    fn login_requires_the_individual_coding_plan() {
        let selected = json!({
            "providerFamilyDomain": "zai",
            "providerFamilyConnectionSelections": {"zai": {"kind": "individual-coding-plan"}},
            "unrelated": true
        });
        login(selected).expect("selected plan");
        assert_eq!(code(login(json!({}))), "login_required");
        assert_eq!(
            code(login(json!({"providerFamilyDomain": "zai"}))),
            "login_required"
        );
        assert_eq!(
            code(login(json!({"providerFamilyDomain": "bigmodel"}))),
            "unsupported_connection"
        );
        assert_eq!(
            code(login(json!({
                "providerFamilyDomain": "zai",
                "providerFamilyConnectionSelections": {"zai": {"kind": "team-coding-plan"}}
            }))),
            "unsupported_connection"
        );
    }

    #[test]
    fn exactly_one_plan_entry_is_selected() {
        let find = |v: Value| find_plan_entry(&serde_json::to_vec(&v).unwrap());
        let one = find(json!({
            entry("me%40example.com"): "fake-key",
            "oauth:zai:access-token": "other",
            "account-provider:coding-plan:account:zai-team-coding-plan:account:x:api-key": "team",
            "nested": {"not": "a string"}
        }));
        assert_eq!(*one.expect("one entry"), "fake-key");
        assert_eq!(code(find(json!({"other": "x"}))), "login_required");
        assert_eq!(
            code(find(json!({entry(""): "x", entry("a:b"): "y"}))),
            "login_required"
        );
        assert_eq!(
            code(find(json!({entry("a"): "x", entry("b"): "y"}))),
            "credential_ambiguous"
        );
        assert_eq!(code(find(json!({entry("a"): 1}))), "login_unreadable");
        assert_eq!(code(find(json!(["x"]))), "login_unreadable");
        // The same name twice is ambiguous too, although most JSON parsers keep the last one.
        let twice = format!("{{\"{0}\":\"x\",\"{0}\":\"y\"}}", entry("a"));
        assert_eq!(
            code(find_plan_entry(twice.as_bytes())),
            "credential_ambiguous"
        );
    }

    #[test]
    fn only_plaintext_and_os_keychain_formats_are_accepted() {
        assert_eq!(
            CredentialFormat::of("fake-key").unwrap(),
            CredentialFormat::Plaintext
        );
        assert_eq!(
            CredentialFormat::of("enc:v2:os:x").unwrap(),
            CredentialFormat::OsKeychain
        );
        for stored in ["enc:v1:a.b.c", "enc:v2:env:a", "enc:v3:os:a", "enc:"] {
            assert_eq!(
                code(CredentialFormat::of(stored)),
                "credential_format_unsupported"
            );
        }
    }

    #[test]
    fn plan_key_is_redacted_and_rejects_malformed_values() {
        let key = PlanKey::new(Zeroizing::new("fake-canary-value".to_owned())).expect("key");
        assert_eq!(format!("{key:?}"), "PlanKey(<redacted>)");
        for bad in [
            "",
            "fifteen-letters",
            "with a space in it",
            "a-line-with-an-end\n",
            "a-value-with-nul\0",
        ] {
            assert_eq!(
                code(PlanKey::new(Zeroizing::new(bad.to_owned()))),
                "credential_unusable"
            );
        }
    }
}
