//! Claude Code `stream-json` NDJSON wire frame encoders and low-level decoders.

use dolgorae_driver_runtime::{
    build_turn_prompt_text, json_arr, json_str, json_u64, push_unique_path,
};
use dolgorae_spi::{InteractionAnswer, TurnInput};
use serde_json::{Value, json};

pub(crate) const ALLOW_ONCE: &str = "allow_once";
pub(crate) const DENY_ONCE: &str = "deny_once";
pub(crate) const DENY_SESSION: &str = "deny_session";
pub(crate) const CANCEL: &str = "cancel";
pub(crate) const SUBMIT: &str = "submit";

pub(crate) fn encode_control_request(id: &str, subtype: &str) -> Value {
    json!({"type": "control_request", "request_id": id, "request": {"subtype": subtype}})
}
pub(crate) fn encode_user_turn(sid: &str, input: &TurnInput, with_schema: bool) -> Value {
    let mut t = input.clone();
    t.effort = None;
    if !with_schema {
        t.output_schema_override = None;
    }
    json!({
        "type": "user",
        "message": {"role": "user", "content": build_turn_prompt_text(&t)},
        "parent_tool_use_id": null,
        "session_id": sid,
    })
}
fn ctrl_ok(id: &str, body: Value) -> Value {
    json!({"type": "control_response", "response": {"subtype": "success", "request_id": id, "response": body}})
}
/// Encodes an allow `control_response`; `updatedInput` MUST be a JSON object on Claude Code.
pub(crate) fn encode_allow_response(id: &str, upd: &Value) -> Value {
    let u = if upd.is_object() {
        upd.clone()
    } else {
        json!({})
    };
    ctrl_ok(id, json!({"behavior": "allow", "updatedInput": u}))
}
/// Encodes a deny `control_response` (`interrupt: false`).
pub(crate) fn encode_deny_response(id: &str, reason: &str) -> Value {
    ctrl_ok(
        id,
        json!({"behavior": "deny", "message": reason, "interrupt": false}),
    )
}
/// Encodes an error `control_response` for unsupported reverse control requests.
pub(crate) fn encode_error_control_response(id: &str, error: &str) -> Value {
    json!({"type": "control_response", "response": {"subtype": "error", "request_id": id, "error": error}})
}
/// Constructs `updatedInput`: only `AskUserQuestion` attaches question-text-keyed `answers`;
/// all other tool approvals echo `orig` verbatim without mutating tool arguments.
pub(crate) fn build_updated_input(
    orig: &Value,
    q_meta: Option<&[(String, String, bool)]>,
    answer: &InteractionAnswer,
) -> Value {
    let mut upd = if orig.is_object() {
        orig.clone()
    } else {
        json!({})
    };
    if let Some(q_meta) = q_meta
        && !answer.answers.is_empty()
        && let Some(map) = upd.as_object_mut()
    {
        let mut mapped = serde_json::Map::new();
        for (key, vals) in &answer.answers {
            let (out_k, multi) = match q_meta.iter().find(|(id, q, _)| id == key || q == key) {
                Some((_, q, m)) if !q.is_empty() => (q.clone(), *m),
                Some((_, _, m)) => (key.clone(), *m),
                None => (key.clone(), false),
            };
            let v = if multi || vals.len() > 1 {
                json!(vals)
            } else {
                json!(vals.first().map(String::as_str).unwrap_or(""))
            };
            mapped.insert(out_k, v);
        }
        map.insert("answers".into(), Value::Object(mapped));
    }
    upd
}
pub(crate) fn extract_file_paths(input: &Value) -> Vec<String> {
    let mut paths = Vec::new();
    for k in ["file_path", "notebook_path", "path"] {
        push_unique_path(&mut paths, json_str(input, &[k]));
    }
    for edit in json_arr(input, "edits") {
        push_unique_path(&mut paths, json_str(edit, &["file_path"]));
    }
    paths
}
pub(crate) fn parse_stream_text_delta(frame: &Value) -> Option<(Option<String>, String)> {
    let ev = frame
        .get("event")
        .filter(|e| json_str(e, &["type"]) == Some("content_block_delta"))?;
    let delta = ev
        .get("delta")
        .filter(|d| json_str(d, &["type"]) == Some("text_delta"))?;
    let text = json_str(delta, &["text"])?;
    let id = json_u64(ev, &["index"])
        .map(|i| format!("block-{i}"))
        .or_else(|| json_str(frame, &["uuid"]).map(str::to_owned));
    Some((id, text.to_owned()))
}
