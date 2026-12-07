//! Claude Code `stream-json` NDJSON wire frame encoders and low-level decoders.

use dolgorae_driver_runtime::{build_turn_prompt_text, json_arr, json_str, json_u64};
use dolgorae_spi::{InteractionAnswer, TurnInput};
use serde_json::{Value, json};

pub(crate) const ALLOW_ONCE: &str = "allow_once";
pub(crate) const DENY_ONCE: &str = "deny_once";
pub(crate) const DENY_SESSION: &str = "deny_session";
pub(crate) const CANCEL: &str = "cancel";
pub(crate) const SUBMIT: &str = "submit";

pub(crate) fn encode_control_request(request_id: &str, subtype: &str) -> Value {
    json!({"type": "control_request", "request_id": request_id, "request": {"subtype": subtype}})
}

pub(crate) fn encode_user_turn(
    session_id: &str,
    input: &TurnInput,
    include_schema_guidance: bool,
) -> Value {
    let content = if include_schema_guidance {
        build_turn_prompt_text(input)
    } else {
        let stripped = TurnInput {
            text: input.text.clone(),
            effort: None,
            attachments: input.attachments.clone(),
            output_schema_override: None,
        };
        build_turn_prompt_text(&stripped)
    };
    json!({
        "type": "user",
        "message": {"role": "user", "content": content},
        "parent_tool_use_id": null,
        "session_id": session_id,
    })
}

/// Builds an allow `control_response`; `updatedInput` MUST be a JSON object on Claude Code.
pub(crate) fn encode_allow_response(native_id: &str, updated_input: &Value) -> Value {
    let updated = if updated_input.is_object() {
        updated_input.clone()
    } else {
        json!({})
    };
    json!({
        "type": "control_response",
        "response": {
            "subtype": "success",
            "request_id": native_id,
            "response": {"behavior": "allow", "updatedInput": updated},
        },
    })
}

/// Constructs the `updatedInput` object for an allow/submit `control_response`.
/// Only `AskUserQuestion` attaches mapped `answers` (keyed by question text); all
/// other tool approvals echo `original_input` verbatim without modifying tool args.
pub(crate) fn build_updated_input(
    original_input: &Value,
    is_user_question: bool,
    question_meta: &[(String, String, bool)],
    answer: &InteractionAnswer,
) -> Value {
    let mut updated = if original_input.is_object() {
        original_input.clone()
    } else {
        json!({})
    };
    if is_user_question
        && !answer.answers.is_empty()
        && let Some(map) = updated.as_object_mut()
    {
        let mut mapped = serde_json::Map::new();
        for (key, vals) in &answer.answers {
            let found = question_meta
                .iter()
                .find(|(id, q, _)| id == key || q == key);
            let (out_key, multi) = match found {
                Some((_, q, m)) if !q.is_empty() => (q.clone(), *m),
                Some((_, _, m)) => (key.clone(), *m),
                None => (key.clone(), false),
            };
            let v = if multi || vals.len() > 1 {
                json!(vals)
            } else {
                json!(vals.first().map(String::as_str).unwrap_or(""))
            };
            mapped.insert(out_key, v);
        }
        map.insert("answers".to_owned(), Value::Object(mapped));
    }
    updated
}

pub(crate) fn encode_deny_response(native_id: &str, reason: &str) -> Value {
    json!({
        "type": "control_response",
        "response": {
            "subtype": "success",
            "request_id": native_id,
            "response": {"behavior": "deny", "message": reason, "interrupt": false},
        },
    })
}

pub(crate) fn encode_error_control_response(native_id: &str, error: &str) -> Value {
    json!({
        "type": "control_response",
        "response": {
            "subtype": "error",
            "request_id": native_id,
            "error": error,
        },
    })
}

pub(crate) fn extract_file_paths(input: &Value) -> Vec<String> {
    let mut paths = Vec::new();
    let mut add = |p: &str| {
        if !p.is_empty() && !paths.iter().any(|e| e == p) {
            paths.push(p.to_owned());
        }
    };
    for key in ["file_path", "notebook_path", "path"] {
        if let Some(p) = json_str(input, &[key]) {
            add(p);
        }
    }
    for edit in json_arr(input, "edits") {
        if let Some(p) = json_str(edit, &["file_path"]) {
            add(p);
        }
    }
    paths
}

pub(crate) fn parse_stream_text_delta(frame: &Value) -> Option<(Option<String>, String)> {
    let ev = frame.get("event")?;
    if json_str(ev, &["type"]) != Some("content_block_delta") {
        return None;
    }
    let delta = ev.get("delta")?;
    if json_str(delta, &["type"]) != Some("text_delta") {
        return None;
    }
    let text = json_str(delta, &["text"])?;
    let idx_id = json_u64(ev, &["index"]).map(|i| format!("block-{i}"));
    let item_id = idx_id.or_else(|| json_str(frame, &["uuid"]).map(str::to_owned));
    Some((item_id, text.to_owned()))
}
