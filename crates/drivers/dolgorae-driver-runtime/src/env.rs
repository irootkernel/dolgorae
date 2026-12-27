//! Child process environment hygiene for structured CLI drivers (`ADR-002` §6, `ADR-003` §4).

use std::collections::BTreeMap;

use dolgorae_spi::{
    ACTOR_TOKEN_ENV, AQUARIUM_CONTEXT_ENV, ResumeSpec, SessionSpec, sanitized_provider_env,
};

/// Splits a [`ResumeSpec`] into `(provider_session_id, SessionSpec)` for shared launch paths.
pub fn split_resume_spec(r: ResumeSpec) -> (String, SessionSpec) {
    (
        r.provider_session_id,
        SessionSpec {
            workspace: r.workspace,
            role_instructions: r.role_instructions,
            model: r.model,
            effort: r.effort,
            access: r.access,
            approval_policy: r.approval_policy,
            output_schema: r.output_schema,
            mcp_servers: r.mcp_servers,
            env: r.env,
            constraints: r.constraints,
        },
    )
}

/// Declarative child-process environment hygiene policy (per-driver denylist + managed overrides).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ChildEnvPolicy {
    denied_keys: Vec<String>,
    overrides: BTreeMap<String, String>,
}

impl ChildEnvPolicy {
    /// Policy for session-less probes: strips `AQUARIUM_CONTEXT` and `DOLGORAE_ACTOR_TOKEN`.
    pub fn for_probe() -> Self {
        Self::default()
    }

    /// Policy for session start or resume from `SessionSpec::env` / `ResumeSpec::env`.
    pub fn from_session_env(session_env: &BTreeMap<String, String>) -> Self {
        let overrides = sanitized_provider_env(session_env)
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect();
        Self {
            denied_keys: Vec::new(),
            overrides,
        }
    }

    /// Adds a driver-specific environment variable to strip from parent and override env.
    pub fn deny_key(mut self, key: impl Into<String>) -> Self {
        let key = key.into();
        self.overrides.remove(&key);
        if !self.denied_keys.contains(&key) {
            self.denied_keys.push(key);
        }
        self
    }

    /// Adds driver-specific environment variables to strip from parent and override env.
    pub fn deny_keys(mut self, keys: impl IntoIterator<Item = impl Into<String>>) -> Self {
        for key in keys {
            self = self.deny_key(key);
        }
        self
    }

    /// Sets an extra non-forbidden environment variable on the child.
    pub fn extra_env(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        let key = key.into();
        if !self.is_forbidden_override(&key) {
            self.overrides.insert(key, value.into());
        }
        self
    }

    /// Applies this policy to a `tokio::process::Command`.
    pub fn apply_to_tokio(&self, cmd: &mut tokio::process::Command) {
        self.keys_to_remove().into_iter().for_each(|k| {
            cmd.env_remove(k);
        });
        self.effective_overrides().into_iter().for_each(|(k, v)| {
            cmd.env(k, v);
        });
    }

    /// Keys unconditionally removed prior to applying overrides.
    pub fn keys_to_remove(&self) -> Vec<&str> {
        let mut keys = Vec::with_capacity(2 + self.denied_keys.len());
        keys.extend([AQUARIUM_CONTEXT_ENV, ACTOR_TOKEN_ENV]);
        keys.extend(self.denied_keys.iter().map(String::as_str));
        keys
    }

    /// Sanitized `(key, value)` overrides applied after stripping denied keys.
    pub fn effective_overrides(&self) -> Vec<(&str, &str)> {
        self.overrides
            .iter()
            .filter(|(k, _)| !self.is_forbidden_override(k))
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect()
    }

    fn is_forbidden_override(&self, key: &str) -> bool {
        key.starts_with("DOLGORAE_") || self.denied_keys.iter().any(|k| k == key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn from_session_env_filters_dolgorae_and_denied_keys_while_keeping_other_vars() {
        let mut env = BTreeMap::new();
        env.insert(
            AQUARIUM_CONTEXT_ENV.to_owned(),
            r#"{"v":1,"refs":["aq:dolgorae:session:s1"]}"#.to_owned(),
        );
        env.insert(ACTOR_TOKEN_ENV.to_owned(), "secret".to_owned());
        env.insert("DOLGORAE_CUSTOM".to_owned(), "blocked".to_owned());
        env.insert("DENIED_A".to_owned(), "strip-a".to_owned());
        env.insert("DENIED_B".to_owned(), "strip-b".to_owned());
        env.insert("FOREIGN_PROVIDER_KEY".to_owned(), "kept".to_owned());

        let policy = ChildEnvPolicy::from_session_env(&env)
            .deny_key("DENIED_A")
            .deny_keys(["DENIED_B", "DENIED_A"]);
        assert_eq!(
            policy.effective_overrides(),
            vec![
                (
                    AQUARIUM_CONTEXT_ENV,
                    r#"{"v":1,"refs":["aq:dolgorae:session:s1"]}"#
                ),
                ("FOREIGN_PROVIDER_KEY", "kept"),
            ]
        );
        let removed = policy.keys_to_remove();
        assert_eq!(
            removed,
            vec![
                AQUARIUM_CONTEXT_ENV,
                ACTOR_TOKEN_ENV,
                "DENIED_A",
                "DENIED_B"
            ]
        );
    }

    #[test]
    fn extra_env_rejects_forbidden_keys() {
        let policy = ChildEnvPolicy::for_probe()
            .deny_key("OWN_AUTH_OVERRIDE")
            .extra_env("DOLGORAE_TOKEN", "nope")
            .extra_env("OWN_AUTH_OVERRIDE", "nope")
            .extra_env("SAFE_OPT", "1");
        assert_eq!(policy.effective_overrides(), vec![("SAFE_OPT", "1")]);
    }

    #[tokio::test]
    async fn apply_to_tokio_strips_denied_keys_and_context_while_preserving_other_vars() {
        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.args([
            "-c",
            "printf '%s|%s|%s|%s|%s' \
             \"${DENIED_A:-}\" \
             \"${DENIED_B:-}\" \
             \"${DOLGORAE_ACTOR_TOKEN:-}\" \
             \"${AQUARIUM_CONTEXT:-}\" \
             \"${KEEP_ME:-}\"",
        ]);
        cmd.env("DENIED_A", "leaked-a");
        cmd.env("DENIED_B", "leaked-b");
        cmd.env(ACTOR_TOKEN_ENV, "leaked-token");
        cmd.env(AQUARIUM_CONTEXT_ENV, "leaked-context");
        cmd.env("KEEP_ME", "preserved");

        ChildEnvPolicy::for_probe()
            .deny_keys(["DENIED_A", "DENIED_B"])
            .apply_to_tokio(&mut cmd);

        let out = cmd.output().await.expect("run sh");
        assert!(out.status.success());
        assert_eq!(String::from_utf8_lossy(&out.stdout), "||||preserved");
    }

    #[tokio::test]
    async fn apply_to_tokio_replaces_context_when_provided() {
        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.args([
            "-c",
            "printf '%s|%s|%s' \"${AQUARIUM_CONTEXT:-}\" \"${OWN_KEY:-}\" \"${OTHER_KEY:-}\"",
        ]);
        cmd.env(AQUARIUM_CONTEXT_ENV, "stale-context");
        cmd.env("OWN_KEY", "stale-key");
        cmd.env("OTHER_KEY", "foreign-kept");

        let mut env = BTreeMap::new();
        env.insert(
            AQUARIUM_CONTEXT_ENV.to_owned(),
            r#"{"v":1,"refs":["aq:dolgorae:session:s-42"]}"#.to_owned(),
        );
        env.insert("OWN_KEY".to_owned(), "override-key".to_owned());
        ChildEnvPolicy::from_session_env(&env)
            .deny_key("OWN_KEY")
            .apply_to_tokio(&mut cmd);

        let out = cmd.output().await.expect("run sh");
        assert!(out.status.success());
        assert_eq!(
            String::from_utf8_lossy(&out.stdout),
            r#"{"v":1,"refs":["aq:dolgorae:session:s-42"]}||foreign-kept"#
        );
    }
}
