//! Keeps session secrets out of everything that leaves the driver.
//!
//! Every event passes [`KeyHolder::scrub_event`], every JSON-RPC error passes
//! [`KeyHolder::clean_error`], and every retained app-server `stderr` line passes
//! [`KeyHolder::scrub_stderr_line`] before entering [`StderrTail`].

use std::collections::VecDeque;

use dolgorae_spi::{DriverError, InteractionKind, NormalizedEvent};
use serde_json::Value;
use zeroize::Zeroizing;

use crate::credentials::{PlanKey, auth_error};

const REDACTED: &str = "<redacted>";
/// Hard cap on distinct rejected keys remembered solely for redaction in one session.
pub(crate) const MAX_DROPPED_KEYS: usize = 8;
/// Maximum raw byte length of a single app-server `stderr` line eligible for redaction.
pub(crate) const STDERR_LINE_LIMIT: usize = 64 * 1024;
/// Maximum retained byte length of the redacted app-server `stderr` tail ring buffer.
pub(crate) const STDERR_TAIL_LIMIT: usize = 8 * 1024;

pub(crate) fn rotation_limit_error() -> DriverError {
    auth_error(
        "credential_rotation_limit",
        "too many rejected Coding Plan credentials in one session",
    )
}

/// The session's active key, bounded deduplicated history of rejected keys, and session secrets
/// (`DOLGORAE_ACTOR_TOKEN` and `spec.mcp_servers[*].env` forms) kept solely for redaction until
/// the session closes (`ADR-006` Decision 2).
pub(crate) struct KeyHolder {
    current: Option<PlanKey>,
    /// `false` once the current key was rejected past [`MAX_DROPPED_KEYS`], keeping it solely for
    /// redaction so it is never handed out for authentication again.
    current_active: bool,
    dropped: VecDeque<PlanKey>,
    extras: Vec<Zeroizing<String>>,
    rotation_exhausted: bool,
    /// `true` once [`Self::zeroize_all`] cleared all secrets; blocks late `stderr` insertion and
    /// flags callers that raw provider text can no longer be safely scrubbed.
    redaction_closed: bool,
}

impl KeyHolder {
    #[cfg(test)]
    pub(crate) fn new(key: PlanKey) -> Self {
        Self::with_secrets(key, Vec::new())
    }

    pub(crate) fn with_secrets(key: PlanKey, extras: Vec<Zeroizing<String>>) -> Self {
        Self {
            current: Some(key),
            current_active: true,
            dropped: VecDeque::new(),
            extras,
            rotation_exhausted: false,
            redaction_closed: false,
        }
    }

    pub(crate) fn key(&self) -> Option<&PlanKey> {
        self.current_active
            .then_some(self.current.as_ref())
            .flatten()
    }

    pub(crate) fn is_exhausted(&self) -> bool {
        self.rotation_exhausted
    }

    pub(crate) fn replace(&mut self, key: PlanKey) {
        if self.rotation_exhausted {
            return;
        }
        self.current = Some(key);
        self.current_active = true;
    }

    /// Stops using the current key for authentication immediately and retains it for redaction.
    /// Fails closed once more than [`MAX_DROPPED_KEYS`] distinct rejected keys occur in one
    /// session instead of evicting an older key.
    pub(crate) fn drop_key(&mut self) -> Result<(), DriverError> {
        if !self.current_active {
            return if self.rotation_exhausted {
                Err(rotation_limit_error())
            } else {
                Ok(())
            };
        }
        let Some(old) = self.current.take() else {
            self.current_active = false;
            return Ok(());
        };
        if self.dropped.iter().any(|k| k.expose() == old.expose()) {
            self.current_active = false;
            return Ok(());
        }
        if self.dropped.len() >= MAX_DROPPED_KEYS {
            self.current = Some(old);
            self.current_active = false;
            self.rotation_exhausted = true;
            return Err(rotation_limit_error());
        }
        self.dropped.push_back(old);
        self.current_active = false;
        Ok(())
    }

    /// Overwrites and clears all retained keys and session secrets when the session finishes
    /// closing, preventing late `stderr` lines from entering unredacted.
    pub(crate) fn zeroize_all(&mut self) {
        self.current = None;
        self.current_active = false;
        self.dropped.clear();
        self.extras.clear();
        self.redaction_closed = true;
    }

    fn key_secrets(&self) -> impl Iterator<Item = &str> {
        self.current
            .iter()
            .chain(self.dropped.iter())
            .map(PlanKey::expose)
    }

    fn all_needles<'a>(&'a self, escaped_keys: &'a [Zeroizing<String>]) -> Vec<&'a str> {
        let mut needles: Vec<&str> = self
            .key_secrets()
            .chain(self.extras.iter().map(|s| s.as_str()))
            .chain(escaped_keys.iter().map(|s| s.as_str()))
            .collect();
        needles.sort_unstable_by_key(|s| std::cmp::Reverse(s.len()));
        needles
    }

    /// Replaces every active or dropped key occurrence in `text` with `"<redacted>"`.
    #[cfg(test)]
    pub(crate) fn scrub_text(&self, text: &str) -> String {
        let needles = self.all_needles(&[]);
        if needles.is_empty() {
            return text.to_owned();
        }
        replace_all_longest_first(text, &needles)
    }

    /// Replaces every active/dropped key (and JSON-escaped forms) plus session secrets in a
    /// `stderr` line. Returns `None` once [`Self::zeroize_all`] ran so late lines are refused.
    pub(crate) fn scrub_stderr_line(&self, line: &str) -> Option<String> {
        if self.redaction_closed {
            return None;
        }
        let mut escaped_keys: Vec<Zeroizing<String>> = Vec::new();
        for key in self.key_secrets() {
            if let Some(escaped) = json_escaped(key) {
                escaped_keys.push(Zeroizing::new(escaped));
            }
        }
        let needles = self.all_needles(&escaped_keys);
        if needles.is_empty() {
            return Some(line.to_owned());
        }
        Some(replace_all_longest_first(line, &needles))
    }

    /// Replaces every active/dropped key and session secret in all string values of `payload`.
    pub(crate) fn scrub_payload(&self, payload: &mut Value) -> bool {
        let needles = self.all_needles(&[]);
        if needles.is_empty() {
            return false;
        }
        redact_value(payload, &needles)
    }

    /// Scrubs active/dropped keys and session secrets from a JSON-RPC error object while
    /// preserving its real message and code. Returns `false` if secrets were already zeroized.
    pub(crate) fn clean_error(&self, error: &mut Value) -> bool {
        if self.redaction_closed {
            return false;
        }
        self.scrub_payload(error);
        true
    }

    /// Removes active/dropped keys and session secrets from free-text fields of an event while
    /// preserving driver-generated IDs and protocol control/enum fields verbatim. Returns `None`
    /// once [`Self::zeroize_all`] ran so unredacted events can never leave the driver.
    pub(crate) fn scrub_event(&self, mut event: NormalizedEvent) -> Option<NormalizedEvent> {
        if self.redaction_closed {
            return None;
        }
        let needles = self.all_needles(&[]);
        if needles.is_empty() {
            return Some(event);
        }
        let mut key_needles: Vec<&str> = self.key_secrets().collect();
        key_needles.sort_unstable_by_key(|s| std::cmp::Reverse(s.len()));
        let scrub_key = |s: &mut String| {
            if !key_needles.is_empty() {
                let next = replace_all_longest_first(s, &key_needles);
                if next != *s {
                    *s = next;
                }
            }
        };
        let scrub = |s: &mut String| {
            let next = replace_all_longest_first(s, &needles);
            if next != *s {
                *s = next;
            }
        };
        let scrub_opt = |opt: &mut Option<String>| {
            if let Some(s) = opt {
                scrub(s);
            }
        };
        let scrub_vec = |items: &mut Vec<String>| items.iter_mut().for_each(scrub);
        match &mut event {
            NormalizedEvent::TurnStarted { .. }
            | NormalizedEvent::InteractionResolved { .. }
            | NormalizedEvent::Usage { .. } => {}
            NormalizedEvent::TextDelta { item_id, delta, .. } => {
                if let Some(id) = item_id {
                    scrub_key(id);
                }
                scrub(delta);
            }
            NormalizedEvent::AssistantMessage {
                text,
                structured_output,
                ..
            } => {
                scrub(text);
                if let Some(val) = structured_output {
                    redact_value(val, &needles);
                }
            }
            NormalizedEvent::ToolActivity {
                item_id,
                tool_name,
                summary,
                command,
                paths,
                mcp_server,
                paths_read,
                paths_written,
                query,
                urls,
                denied,
                ..
            } => {
                scrub_key(item_id);
                scrub(tool_name);
                scrub_opt(summary);
                scrub_opt(command);
                scrub_vec(paths);
                scrub_opt(mcp_server);
                scrub_vec(paths_read);
                scrub_vec(paths_written);
                scrub_opt(query);
                scrub_vec(urls);
                if let Some(info) = denied {
                    scrub_opt(&mut info.title);
                    scrub_opt(&mut info.requested);
                    scrub_opt(&mut info.reason);
                }
            }
            NormalizedEvent::InteractionRequested { request } => {
                if request.original_kind != "zcode:user_input:mcp_elicitation" {
                    for prefix in ["zcode:permission:", "zcode:user_input:"] {
                        if let Some(suffix) = request.original_kind.strip_prefix(prefix) {
                            let clean = replace_all_longest_first(suffix, &needles);
                            if clean != suffix {
                                request.original_kind = format!("{prefix}{clean}");
                            }
                            break;
                        }
                    }
                }
                scrub(&mut request.title);
                if let Some(schema) = &mut request.response_schema {
                    redact_value(schema, &needles);
                }
                match &mut request.kind {
                    InteractionKind::CommandApproval {
                        command,
                        cwd,
                        reason,
                    } => {
                        scrub_vec(command);
                        scrub_opt(cwd);
                        scrub_opt(reason);
                    }
                    InteractionKind::FileChangeApproval { changes, reason } => {
                        for change in changes {
                            scrub(&mut change.path);
                            scrub_opt(&mut change.move_path);
                            scrub_opt(&mut change.unified_diff);
                        }
                        scrub_opt(reason);
                    }
                    InteractionKind::PermissionRequest {
                        permissions,
                        reason,
                    } => {
                        scrub_vec(permissions);
                        scrub_opt(reason);
                    }
                    InteractionKind::UserQuestion { questions } => {
                        for q in questions {
                            scrub_opt(&mut q.header);
                            scrub(&mut q.question);
                            for opt in &mut q.options {
                                scrub(&mut opt.label);
                                scrub_opt(&mut opt.description);
                            }
                        }
                    }
                    InteractionKind::McpElicitation {
                        server_name,
                        message,
                        requested_schema,
                    } => {
                        scrub(server_name);
                        scrub(message);
                        if let Some(schema) = requested_schema {
                            redact_value(schema, &needles);
                        }
                    }
                    InteractionKind::Unsupported {
                        reason, payload, ..
                    } => {
                        scrub_opt(reason);
                        redact_value(payload, &needles);
                    }
                }
            }
            NormalizedEvent::TurnCompleted { error, .. } => scrub_opt(error),
            NormalizedEvent::Error {
                message,
                native_code,
                ..
            } => {
                scrub(message);
                scrub_opt(native_code);
            }
            NormalizedEvent::SessionClosed { reason } => scrub_opt(reason),
            NormalizedEvent::Unknown { payload, .. } => {
                if let Some(val) = payload {
                    redact_value(val, &needles);
                }
            }
        }
        Some(event)
    }
}

/// Collects non-empty session secrets for redaction across errors, events, and app-server `stderr`:
/// `DOLGORAE_ACTOR_TOKEN` (from parent or session env) and every non-empty value from
/// `spec.mcp_servers[*].env`, including multi-line components and JSON-escaped forms.
pub(crate) fn session_secrets(spec: &dolgorae_spi::SessionSpec) -> Vec<Zeroizing<String>> {
    let mut secrets = Vec::new();
    if let Some(token) = std::env::var_os("DOLGORAE_ACTOR_TOKEN").and_then(|v| v.into_string().ok())
    {
        push_secret_forms(&mut secrets, &token);
    }
    if let Some(token) = spec.env.get("DOLGORAE_ACTOR_TOKEN") {
        push_secret_forms(&mut secrets, token);
    }
    for server in &spec.mcp_servers {
        for value in server.env.values() {
            push_secret_forms(&mut secrets, value);
        }
    }
    secrets.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    secrets.dedup_by(|a, b| a.as_str() == b.as_str());
    secrets
}

fn push_secret_forms(out: &mut Vec<Zeroizing<String>>, raw: &str) {
    if raw.is_empty() {
        return;
    }
    out.push(Zeroizing::new(raw.to_owned()));
    if let Some(escaped) = json_escaped(raw) {
        out.push(Zeroizing::new(escaped));
    }
    for line in raw.lines() {
        if line.is_empty() || line == raw {
            continue;
        }
        out.push(Zeroizing::new(line.to_owned()));
        if let Some(escaped) = json_escaped(line) {
            out.push(Zeroizing::new(escaped));
        }
    }
}

fn json_escaped(raw: &str) -> Option<String> {
    let quoted = serde_json::to_string(raw).ok()?;
    let inner = quoted.strip_prefix('"')?.strip_suffix('"')?;
    (inner != raw).then(|| inner.to_owned())
}

fn replace_all_longest_first(text: &str, needles: &[&str]) -> String {
    let active: Vec<&str> = needles
        .iter()
        .copied()
        .filter(|n| !n.is_empty() && text.contains(*n))
        .collect();
    if active.is_empty() {
        return text.to_owned();
    }
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    while i < text.len() {
        if let Some(matched) = active.iter().find(|n| text[i..].starts_with(**n)) {
            out.push_str(REDACTED);
            i += matched.len();
        } else {
            let ch = text[i..].chars().next().expect("non-empty UTF-8 slice");
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    out
}

/// Replaces matching secrets in every string of `value`, leaving field names intact.
fn redact_value(value: &mut Value, needles: &[&str]) -> bool {
    let mut found = false;
    match value {
        Value::String(text) => {
            let scrubbed = replace_all_longest_first(text, needles);
            if scrubbed != *text {
                *text = scrubbed;
                found = true;
            }
        }
        Value::Array(items) => {
            for item in items {
                found |= redact_value(item, needles);
            }
        }
        Value::Object(fields) => {
            for field in fields.values_mut() {
                found |= redact_value(field, needles);
            }
        }
        _ => {}
    }
    found
}

/// Bounded ring buffer of already-redacted app-server `stderr` lines (`<= 8 KiB`).
#[derive(Debug, Default)]
pub(crate) struct StderrTail {
    lines: VecDeque<String>,
    bytes: usize,
}

impl StderrTail {
    pub(crate) fn push_line(&mut self, line: String) {
        if line.is_empty() || line.len() > STDERR_TAIL_LIMIT {
            return;
        }
        let added = line.len() + usize::from(!self.lines.is_empty());
        self.lines.push_back(line);
        self.bytes += added;
        while self.bytes > STDERR_TAIL_LIMIT {
            if let Some(evicted) = self.lines.pop_front() {
                self.bytes -= evicted.len();
                if !self.lines.is_empty() {
                    self.bytes -= 1;
                }
            }
        }
    }

    pub(crate) fn text(&self) -> String {
        let mut out = String::with_capacity(self.bytes);
        for (idx, line) in self.lines.iter().enumerate() {
            if idx > 0 {
                out.push('\n');
            }
            out.push_str(line);
        }
        out
    }
}

/// Attaches a non-empty redacted `stderr` tail to `err` without altering its kind or native code.
pub(crate) fn append_stderr(err: DriverError, tail: &str) -> DriverError {
    if tail.is_empty() {
        return err;
    }
    let with_tail = |msg: String| {
        if msg.contains("; stderr: ") {
            msg
        } else {
            format!("{msg}; stderr: {tail}")
        }
    };
    match err {
        DriverError::Unavailable(m) => DriverError::Unavailable(with_tail(m)),
        DriverError::InvalidConfig(m) => DriverError::InvalidConfig(with_tail(m)),
        DriverError::Protocol(m) => DriverError::Protocol(with_tail(m)),
        DriverError::ProcessExited(m) => DriverError::ProcessExited(with_tail(m)),
        DriverError::Timeout(m) => DriverError::Timeout(with_tail(m)),
        DriverError::Unsupported(m) => DriverError::Unsupported(with_tail(m)),
        DriverError::Classified {
            kind,
            message,
            native_code,
        } => DriverError::Classified {
            kind,
            message: with_tail(message),
            native_code,
        },
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dolgorae_spi::{DriverErrorKind, InteractionKind, InteractionRequest};
    use serde_json::json;

    const KEY: &str = "canary-\"key\"-value";

    fn plan_key(value: &str) -> PlanKey {
        PlanKey::new(Zeroizing::new(value.to_owned())).expect("key")
    }

    fn holder() -> KeyHolder {
        KeyHolder::new(plan_key(KEY))
    }

    #[test]
    fn every_text_of_an_event_is_scrubbed_and_the_rest_is_kept() {
        let mut request = InteractionRequest::new(
            "i1",
            "t1",
            InteractionKind::CommandApproval {
                command: vec![format!("echo {KEY}")],
                cwd: None,
                reason: Some(format!("because {KEY}")),
            },
            "zcode:permission:Bash",
            format!("Run command: echo {KEY}"),
            Vec::new(),
        );
        request.response_schema = Some(json!({"title": [{"title": KEY}]}));
        let event = NormalizedEvent::InteractionRequested { request };
        let scrubbed = holder().scrub_event(event).expect("event");
        let NormalizedEvent::InteractionRequested { request } = &scrubbed else {
            panic!("{scrubbed:?}");
        };
        assert_eq!(request.title, "Run command: echo <redacted>");
        assert_eq!(
            request.response_schema,
            Some(json!({"title": [{"title": "<redacted>"}]}))
        );
        assert!(!serde_json::to_string(&scrubbed).unwrap().contains("canary"));

        let clean = NormalizedEvent::text_delta("t1".into(), None, "no key".into());
        assert_eq!(holder().scrub_event(clean.clone()), Some(clean));
    }

    #[test]
    fn rolling_dropped_keys_preserve_real_errors_deduplicate_and_cap_at_eight() {
        let mut holder = holder();
        // Rotate through 8 distinct rejected keys (including a repeat of the first key).
        holder.drop_key().expect("drop k0");
        holder.replace(plan_key(KEY));
        holder.drop_key().expect("duplicate k0 is deduplicated");
        assert_eq!(holder.dropped.len(), 1);
        for idx in 1..MAX_DROPPED_KEYS {
            holder.replace(plan_key(&format!("canary-rotated-key-{idx:02}")));
            holder.drop_key().expect("drop within cap");
        }
        assert_eq!(holder.dropped.len(), MAX_DROPPED_KEYS);
        assert!(holder.key().is_none());

        // Real error messages, codes, and reasons stay intact while every dropped key is scrubbed.
        let mut error = json!({
            "code": -32603,
            "message": format!("bad {KEY} and canary-rotated-key-07"),
        });
        holder.clean_error(&mut error);
        assert_eq!(
            error,
            json!({"code": -32603, "message": "bad <redacted> and <redacted>"})
        );
        let mut payload = json!({
            "reason": format!("reason-{KEY}"),
            "error": {"code": "rate_limited", "message": "429 canary-rotated-key-03"},
        });
        holder.scrub_payload(&mut payload);
        assert_eq!(
            payload,
            json!({
                "reason": "reason-<redacted>",
                "error": {"code": "rate_limited", "message": "429 <redacted>"},
            })
        );

        // Dropping a 9th distinct key fails closed without evicting earlier keys or leaking it.
        let overflow = "canary-rotated-key-08";
        holder.replace(plan_key(overflow));
        let err = holder.drop_key().expect_err("9th distinct key must fail");
        assert_eq!(err.kind(), DriverErrorKind::Auth);
        assert_eq!(err.native_code(), Some("credential_rotation_limit"));
        assert!(
            err.to_string()
                .contains("too many rejected Coding Plan credentials in one session"),
            "{err}"
        );
        assert!(holder.is_exhausted());
        assert!(holder.key().is_none());
        let scrubbed = holder.scrub_text(&format!("{KEY} canary-rotated-key-01 {overflow}"));
        assert_eq!(scrubbed, "<redacted> <redacted> <redacted>");
    }

    #[test]
    fn stderr_redaction_covers_json_escaped_keys_and_multiline_mcp_env_secrets() {
        let extras = vec![
            Zeroizing::new("line-one\"slash\\a\nline-two-secret".to_owned()),
            Zeroizing::new("line-one\\\"slash\\\\a\\nline-two-secret".to_owned()),
            Zeroizing::new("line-one\"slash\\a".to_owned()),
            Zeroizing::new("line-one\\\"slash\\\\a".to_owned()),
            Zeroizing::new("line-two-secret".to_owned()),
        ];
        let mut holder = KeyHolder::with_secrets(plan_key(KEY), extras);
        let escaped_key = json_escaped(KEY).expect("escaped key");
        let line = format!(
            "err key={escaped_key} env=line-one\\\"slash\\\\a part=line-two-secret real=boom"
        );
        let scrubbed = holder.scrub_stderr_line(&line).expect("open redactor");
        assert_eq!(
            scrubbed,
            "err key=<redacted> env=<redacted> part=<redacted> real=boom"
        );
        let mut error = json!({"code": -32603, "message": "mcp=line-two-secret"});
        assert!(holder.clean_error(&mut error));
        assert_eq!(error["message"], "mcp=<redacted>");
        holder.zeroize_all();
        assert_eq!(holder.scrub_stderr_line("late line"), None);
        assert!(!holder.clean_error(&mut error));
        assert_eq!(
            holder.scrub_event(NormalizedEvent::text_delta("t1".into(), None, "x".into())),
            None
        );
    }

    #[test]
    fn scrub_event_preserves_ids_and_control_fields_for_short_secrets() {
        let holder = KeyHolder::with_secrets(
            plan_key(KEY),
            vec![
                Zeroizing::new("7".to_owned()),
                Zeroizing::new("srv_secret".to_owned()),
                Zeroizing::new("mcp_elicitation".to_owned()),
            ],
        );
        let turn_id = "01977777-0000-7000-8000-000000000007";
        let interaction_id = "01977777-1111-7111-8111-000000000007";
        let started = holder
            .scrub_event(NormalizedEvent::TurnStarted {
                turn_id: turn_id.into(),
            })
            .expect("started");
        assert_eq!(
            started,
            NormalizedEvent::TurnStarted {
                turn_id: turn_id.into(),
            }
        );
        let req = InteractionRequest::new(
            interaction_id,
            turn_id,
            InteractionKind::CommandApproval {
                command: vec!["echo 7".into()],
                cwd: None,
                reason: Some("limit 7".into()),
            },
            "zcode:permission:Bash",
            "Run 7",
            vec![dolgorae_spi::DecisionOption::new(
                "allow_7",
                "Allow 7",
                dolgorae_spi::DecisionKind::AllowOnce,
            )],
        );
        let scrubbed = holder
            .scrub_event(NormalizedEvent::InteractionRequested { request: req })
            .expect("request");
        let NormalizedEvent::InteractionRequested { request } = scrubbed else {
            panic!("{scrubbed:?}");
        };
        assert_eq!(request.interaction_id, interaction_id);
        assert_eq!(request.turn_id, turn_id);
        assert_eq!(request.decisions[0].decision_id, "allow_7");
        assert_eq!(request.title, "Run <redacted>");
        assert_eq!(
            request.kind,
            InteractionKind::CommandApproval {
                command: vec!["echo <redacted>".into()],
                cwd: None,
                reason: Some("limit <redacted>".into()),
            }
        );
        let resolved = holder
            .scrub_event(NormalizedEvent::interaction_resolved(
                interaction_id.into(),
                turn_id.into(),
                Some("allow_7".into()),
            ))
            .expect("resolved");
        assert_eq!(
            resolved,
            NormalizedEvent::interaction_resolved(
                interaction_id.into(),
                turn_id.into(),
                Some("allow_7".into()),
            )
        );
        let user_input_req = InteractionRequest::new(
            interaction_id,
            turn_id,
            InteractionKind::UserQuestion { questions: vec![] },
            "zcode:user_input:tool_srv_secret",
            "Question",
            vec![],
        );
        let NormalizedEvent::InteractionRequested {
            request: user_input_req,
        } = holder
            .scrub_event(NormalizedEvent::InteractionRequested {
                request: user_input_req,
            })
            .expect("user input")
        else {
            panic!("expected InteractionRequested");
        };
        assert_eq!(
            user_input_req.original_kind,
            "zcode:user_input:tool_<redacted>"
        );
        for (input, expected) in [
            (
                "zcode:permission:mcp_elicitation",
                "zcode:permission:<redacted>",
            ),
            (
                "zcode:user_input:mcp_elicitation",
                "zcode:user_input:mcp_elicitation",
            ),
        ] {
            let req = InteractionRequest::new(
                interaction_id,
                turn_id,
                InteractionKind::UserQuestion { questions: vec![] },
                input,
                "Question",
                vec![],
            );
            let NormalizedEvent::InteractionRequested { request } = holder
                .scrub_event(NormalizedEvent::InteractionRequested { request: req })
                .expect("request")
            else {
                panic!("expected InteractionRequested");
            };
            assert_eq!(request.original_kind, expected);
        }
    }

    #[test]
    fn scrub_event_scrubs_plan_keys_in_provider_item_ids_only() {
        const OLD: &str = "canary-dropped-item-id-key";
        let mut holder = KeyHolder::with_secrets(plan_key(OLD), vec![Zeroizing::new("7".into())]);
        holder.drop_key().expect("drop old key");
        holder.replace(plan_key(KEY));

        let delta = holder
            .scrub_event(NormalizedEvent::text_delta(
                "t1".into(),
                Some(format!("msg-{OLD}-{KEY}-7")),
                "ok".into(),
            ))
            .expect("delta");
        assert_eq!(
            delta,
            NormalizedEvent::text_delta(
                "t1".into(),
                Some("msg-<redacted>-<redacted>-7".into()),
                "ok".into()
            )
        );

        let clean_delta = holder
            .scrub_event(NormalizedEvent::text_delta(
                "t1".into(),
                Some("msg_7".into()),
                "ok".into(),
            ))
            .expect("clean delta");
        assert_eq!(
            clean_delta,
            NormalizedEvent::text_delta("t1".into(), Some("msg_7".into()), "ok".into())
        );

        let tool_ev = |id: String| {
            NormalizedEvent::tool_activity(
                "t1".into(),
                id,
                "Read",
                dolgorae_spi::ToolActivityStatus::Started,
                None,
                None,
                None,
                Vec::new(),
            )
        };
        let NormalizedEvent::ToolActivity { item_id, .. } = holder
            .scrub_event(tool_ev(format!("call-{OLD}-{KEY}-7")))
            .expect("tool")
        else {
            panic!("expected ToolActivity");
        };
        assert_eq!(item_id, "call-<redacted>-<redacted>-7");

        let NormalizedEvent::ToolActivity { item_id, .. } = holder
            .scrub_event(tool_ev("call_7".into()))
            .expect("clean tool")
        else {
            panic!("expected ToolActivity");
        };
        assert_eq!(item_id, "call_7");
    }

    #[test]
    fn stderr_tail_drops_oversized_lines_and_keeps_newest_within_limit() {
        let mut tail = StderrTail::default();
        tail.push_line("a".repeat(STDERR_TAIL_LIMIT + 1));
        assert_eq!(tail.text(), "");
        tail.push_line("first".into());
        tail.push_line("b".repeat(STDERR_TAIL_LIMIT - 2));
        assert_eq!(tail.text(), "b".repeat(STDERR_TAIL_LIMIT - 2));
        assert!(tail.text().len() <= STDERR_TAIL_LIMIT);
    }
}
