//! Claude Code `stream-json` NDJSON wire frame encoders and low-level decoders.

use dolgorae_driver_runtime::{json_arr, json_str, json_u64};
use dolgorae_spi::TurnInput;
use serde_json::{Value, json};

pub(crate) const ALLOW_ONCE: &str = "allow_once";
pub(crate) const DENY_ONCE: &str = "deny_once";
pub(crate) const DENY_SESSION: &str = "deny_session";
pub(crate) const CANCEL: &str = "cancel";

pub(crate) fn encode_control_request(request_id: &str, subtype: &str) -> Value {
    json!({"type": "control_request", "request_id": request_id, "request": {"subtype": subtype}})
}

pub(crate) fn encode_user_turn(session_id: &str, input: &TurnInput) -> Value {
    let mut content = input.text.clone();
    if !input.attachments.is_empty() {
        content.push_str("\n\nAttached files:");
        for att in &input.attachments {
            content.push_str(&format!("\n- {}", att.path.display()));
            if let Some(mt) = &att.media_type {
                content.push_str(&format!(" ({mt})"));
            }
        }
    }
    if let Some(schema) = &input.output_schema_override {
        content.push_str(&format!("\n\nRespond matching JSON schema:\n{schema}"));
    }
    json!({
        "type": "user",
        "message": {"role": "user", "content": content},
        "parent_tool_use_id": null,
        "session_id": session_id,
    })
}

/// Builds an allow `control_response`; `updatedInput` is mandatory on Claude Code.
pub(crate) fn encode_allow_response(native_id: &str, original_input: &Value) -> Value {
    let updated = if original_input.is_null() {
        json!({})
    } else {
        original_input.clone()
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
