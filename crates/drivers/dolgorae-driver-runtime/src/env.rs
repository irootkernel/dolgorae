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

/// Provider API-key variables stripped from every child process to enforce
/// subscription-only execution (`ADR-002` §6 / `ADR-004` / spec §13.2).
pub const DENIED_API_KEY_ENV_VARS: [&str; 7] = [
    "OPENAI_API_KEY",
    "ANTHROPIC_API_KEY",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "CLAUDE_API_KEY",
    "XAI_API_KEY",
    "CURSOR_API_KEY",
];

/// Returns `true` when `key` is in the built-in API-key denylist.
pub fn is_denied_api_key_env(key: &str) -> bool {
    DENIED_API_KEY_ENV_VARS.contains(&key)
}

/// Declarative child-process environment hygiene policy (denylist + managed overrides).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ChildEnvPolicy {
    extra_denied_keys: Vec<String>,
    overrides: BTreeMap<String, String>,
}

impl ChildEnvPolicy {
    /// Policy for session-less probes: strips API keys, `AQUARIUM_CONTEXT`, and `DOLGORAE_ACTOR_TOKEN`.
    pub fn for_probe() -> Self {
        Self::default()
    }

    /// Policy for session start or resume from `SessionSpec::env` / `ResumeSpec::env`.
    pub fn from_session_env(session_env: &BTreeMap<String, String>) -> Self {
        let overrides = sanitized_provider_env(session_env)
            .into_iter()
            .filter(|(k, _)| !is_denied_api_key_env(k))
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect();
        Self {
            extra_denied_keys: Vec::new(),
            overrides,
        }
    }

    /// Adds an extra driver-specific API-key variable to strip.
    pub fn deny_key(mut self, key: impl Into<String>) -> Self {
        let key = key.into();
        self.overrides.remove(&key);
        if !self.extra_denied_keys.contains(&key) {
            self.extra_denied_keys.push(key);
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

    /// Applies this policy to a `std::process::Command`.
    pub fn apply_to_std(&self, cmd: &mut std::process::Command) {
        self.keys_to_remove().into_iter().for_each(|k| {
            cmd.env_remove(k);
        });
        self.effective_overrides().into_iter().for_each(|(k, v)| {
            cmd.env(k, v);
        });
    }

    /// Keys unconditionally removed prior to applying overrides.
    pub fn keys_to_remove(&self) -> Vec<&str> {
        let mut keys =
            Vec::with_capacity(2 + DENIED_API_KEY_ENV_VARS.len() + self.extra_denied_keys.len());
        keys.extend([AQUARIUM_CONTEXT_ENV, ACTOR_TOKEN_ENV]);
        keys.extend(DENIED_API_KEY_ENV_VARS);
        keys.extend(self.extra_denied_keys.iter().map(String::as_str));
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
        key.starts_with("DOLGORAE_")
            || is_denied_api_key_env(key)
            || self.extra_denied_keys.iter().any(|k| k == key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn denylist_contains_all_seven_provider_api_keys() {
        for key in [
            "OPENAI_API_KEY",
            "ANTHROPIC_API_KEY",
            "GEMINI_API_KEY",
            "GOOGLE_API_KEY",
            "CLAUDE_API_KEY",
            "XAI_API_KEY",
            "CURSOR_API_KEY",
        ] {
            assert!(is_denied_api_key_env(key), "missing {key} in denylist");
        }
        assert!(!is_denied_api_key_env("PATH"));
    }

    #[test]
    fn from_session_env_filters_dolgorae_and_api_keys_while_keeping_context() {
        let mut env = BTreeMap::new();
        env.insert(
            AQUARIUM_CONTEXT_ENV.to_owned(),
            r#"{"v":1,"refs":["aq:dolgorae:session:s1"]}"#.to_owned(),
        );
        env.insert(ACTOR_TOKEN_ENV.to_owned(), "secret".to_owned());
        env.insert("DOLGORAE_CUSTOM".to_owned(), "blocked".to_owned());
        env.insert("OPENAI_API_KEY".to_owned(), "sk-test".to_owned());
        env.insert("ANTHROPIC_API_KEY".to_owned(), "sk-ant".to_owned());
        env.insert("CLAUDE_API_KEY".to_owned(), "sk-c".to_owned());
        env.insert("GEMINI_API_KEY".to_owned(), "gk-test".to_owned());
        env.insert("GOOGLE_API_KEY".to_owned(), "gg-test".to_owned());
        env.insert("CUSTOM_SAFE_VAR".to_owned(), "ok".to_owned());

        let policy = ChildEnvPolicy::from_session_env(&env).deny_key("CUSTOM_SAFE_VAR");
        assert_eq!(
            policy.effective_overrides(),
            vec![(
                AQUARIUM_CONTEXT_ENV,
                r#"{"v":1,"refs":["aq:dolgorae:session:s1"]}"#
            )]
        );
        let removed = policy.keys_to_remove();
        assert!(removed.contains(&AQUARIUM_CONTEXT_ENV));
        assert!(removed.contains(&ACTOR_TOKEN_ENV));
        assert!(removed.contains(&"OPENAI_API_KEY"));
        assert!(removed.contains(&"CLAUDE_API_KEY"));
        assert!(removed.contains(&"CUSTOM_SAFE_VAR"));
    }

    #[test]
    fn extra_env_rejects_forbidden_keys() {
        let policy = ChildEnvPolicy::for_probe()
            .extra_env("DOLGORAE_TOKEN", "nope")
            .extra_env("OPENAI_API_KEY", "nope")
            .extra_env("SAFE_OPT", "1");
        assert_eq!(policy.effective_overrides(), vec![("SAFE_OPT", "1")]);
    }

    #[tokio::test]
    async fn apply_to_tokio_strips_seeded_api_keys_and_context_on_child() {
        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.args([
            "-c",
            "printf '%s|%s|%s|%s|%s|%s|%s|%s|%s|%s' \
             \"${OPENAI_API_KEY:-}\" \
             \"${ANTHROPIC_API_KEY:-}\" \
             \"${GEMINI_API_KEY:-}\" \
             \"${GOOGLE_API_KEY:-}\" \
             \"${CLAUDE_API_KEY:-}\" \
             \"${XAI_API_KEY:-}\" \
             \"${CURSOR_API_KEY:-}\" \
             \"${DOLGORAE_ACTOR_TOKEN:-}\" \
             \"${AQUARIUM_CONTEXT:-}\" \
             \"${KEEP_ME:-}\"",
        ]);
        for key in DENIED_API_KEY_ENV_VARS {
            cmd.env(key, "leaked-key");
        }
        cmd.env(ACTOR_TOKEN_ENV, "leaked-token");
        cmd.env(AQUARIUM_CONTEXT_ENV, "leaked-context");
        cmd.env("KEEP_ME", "preserved");

        ChildEnvPolicy::for_probe().apply_to_tokio(&mut cmd);

        let out = cmd.output().await.expect("run sh");
        assert!(out.status.success());
        assert_eq!(String::from_utf8_lossy(&out.stdout), "|||||||||preserved");
    }

    #[tokio::test]
    async fn apply_to_tokio_replaces_context_when_provided() {
        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.args([
            "-c",
            "printf '%s|%s' \"${AQUARIUM_CONTEXT:-}\" \"${OPENAI_API_KEY:-}\"",
        ]);
        cmd.env(AQUARIUM_CONTEXT_ENV, "stale-context");
        cmd.env("OPENAI_API_KEY", "stale-key");

        let mut env = BTreeMap::new();
        env.insert(
            AQUARIUM_CONTEXT_ENV.to_owned(),
            r#"{"v":1,"refs":["aq:dolgorae:session:s-42"]}"#.to_owned(),
        );
        ChildEnvPolicy::from_session_env(&env).apply_to_tokio(&mut cmd);

        let out = cmd.output().await.expect("run sh");
        assert!(out.status.success());
        assert_eq!(
            String::from_utf8_lossy(&out.stdout),
            r#"{"v":1,"refs":["aq:dolgorae:session:s-42"]}|"#
        );
    }
}
