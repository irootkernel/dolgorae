//! Keeps the Coding Plan key out of everything that leaves the driver.
//!
//! Every event passes [`KeyHolder::scrub_event`] and every JSON-RPC error passes
//! [`KeyHolder::clean_error`], so no other module has to think about the key.

use dolgorae_spi::NormalizedEvent;
use serde_json::{Value, json};

use crate::credentials::PlanKey;

const REDACTED: &str = "<redacted>";
/// Stands for the text of a provider error when a dropped key could be in it.
pub(crate) const WITHHELD: &str =
    "the error text is withheld because it could contain a rejected Coding Plan key";

/// Fields of an event payload that the driver forwards as a code.
const CODE_FIELDS: [&str; 5] = [
    "/reason",
    "/resultType",
    "/error/code",
    "/error/type",
    "/error/attribution/reason",
];

/// The session's key, if it has one, and whether it ever dropped one.
pub(crate) struct KeyHolder {
    key: Option<PlanKey>,
    dropped_one: bool,
}

impl KeyHolder {
    pub(crate) fn new(key: PlanKey) -> Self {
        Self {
            key: Some(key),
            dropped_one: false,
        }
    }

    pub(crate) fn key(&self) -> Option<&PlanKey> {
        self.key.as_ref()
    }

    pub(crate) fn replace(&mut self, key: PlanKey) {
        self.key = Some(key);
    }

    pub(crate) fn drop_key(&mut self) {
        self.key = None;
        self.dropped_one = true;
    }

    /// Replaces the text of a provider error once a key was dropped. ZCode can still repeat that
    /// key, and the driver can no longer recognize it. Codes stay unless they could hold a key.
    pub(crate) fn withhold_text(&self, payload: &mut Value) {
        if !self.dropped_one {
            return;
        }
        for path in CODE_FIELDS {
            if let Some(code) = payload.pointer_mut(path)
                && !code.as_str().is_some_and(is_plain_code)
            {
                *code = json!("unknown");
            }
        }
        if let Some(message) = payload.pointer_mut("/error/message") {
            *message = json!(WITHHELD);
        }
    }

    /// Makes a JSON-RPC error object safe to forward. Its code is only used as a number.
    pub(crate) fn clean_error(&self, error: &mut Value) {
        if self.dropped_one
            && let Some(message) = error.get_mut("message")
        {
            *message = json!(WITHHELD);
        }
        if let Some(key) = &self.key {
            redact(error, key.expose());
        }
    }

    /// Removes the key from every text of an event. Returns `None` in the theoretical case that
    /// the event is no longer valid without it, because the original must not get out.
    pub(crate) fn scrub_event(&self, event: NormalizedEvent) -> Option<NormalizedEvent> {
        let Some(key) = &self.key else {
            return Some(event);
        };
        let mut value = serde_json::to_value(&event).ok()?;
        if redact(&mut value, key.expose()) {
            serde_json::from_value(value).ok()
        } else {
            Some(event)
        }
    }
}

fn is_plain_code(text: &str) -> bool {
    text.chars()
        .all(|c| c.is_ascii_alphabetic() || matches!(c, '_' | '-'))
}

/// Replaces `key` in every string of `value`, but not in field names. Returns whether it was there.
fn redact(value: &mut Value, key: &str) -> bool {
    let mut found = false;
    match value {
        Value::String(text) if text.contains(key) => {
            *text = text.replace(key, REDACTED);
            found = true;
        }
        Value::Array(items) => {
            for item in items {
                found |= redact(item, key);
            }
        }
        Value::Object(fields) => {
            for field in fields.values_mut() {
                found |= redact(field, key);
            }
        }
        _ => {}
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;
    use dolgorae_spi::{InteractionKind, InteractionRequest};
    use zeroize::Zeroizing;

    const KEY: &str = "canary-\"key\"-value";

    fn holder() -> KeyHolder {
        let key = PlanKey::new(Zeroizing::new(KEY.to_owned())).expect("key");
        KeyHolder::new(key)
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
    fn error_text_is_scrubbed_at_first_and_withheld_after_a_key_was_dropped() {
        let error = || json!({"code": -32603, "message": format!("bad {KEY}")});
        let mut holder = holder();
        let mut first = error();
        holder.clean_error(&mut first);
        assert_eq!(first["message"], "bad <redacted>");

        // A new key does not help to recognize the old one.
        holder.drop_key();
        holder.replace(PlanKey::new(Zeroizing::new("another-canary-key".to_owned())).expect("key"));
        let mut second = error();
        holder.clean_error(&mut second);
        assert_eq!(second, json!({"code": -32603, "message": WITHHELD}));

        let mut payload = json!({"reason": format!("reason-{KEY}"), "error": {"code": "a_Code-b"}});
        holder.withhold_text(&mut payload);
        assert_eq!(
            payload,
            json!({"reason": "unknown", "error": {"code": "a_Code-b"}})
        );
    }
}
