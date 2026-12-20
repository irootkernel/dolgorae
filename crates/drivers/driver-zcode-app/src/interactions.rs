//! Translates ZCode's approval and question requests into provider-neutral interactions, and the
//! chosen decision back into a reply.
//!
//! A reply never contains `permissionUpdates` and never selects an always-allow option, so no
//! decision outlives the one tool call it was made for.

use std::collections::BTreeMap;

use dolgorae_driver_runtime::{json_arr, json_bool, json_str, json_str_owned};
use dolgorae_spi::{
    DecisionKind, DecisionOption, DeniedToolRequest, DriverError, FileChangeEntry,
    InteractionAnswer, InteractionKind, NormalizedEvent, QuestionOption, ToolActivityDetails,
    ToolActivityOutcome, ToolActivityStatus, UserQuestionItem,
};
use serde_json::{Map, Value, json};

use crate::protocol::accepted_answers;
use crate::translate::ToolCall;

const ALLOW_ONCE: &str = "allow_once";
const DENY_ONCE: &str = "deny_once";
const SUBMIT: &str = "submit";
const CANCEL: &str = "cancel";

/// How a decision becomes a wire reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ReplyShape {
    /// `interaction/requestPermission`.
    Permission,
    /// `interaction/requestUserInput` for the model's own questions.
    Questions(Vec<QuestionReply>),
    /// `interaction/requestUserInput` for an MCP server's form. `None` is a form without fields,
    /// which is a plain confirmation. A field that cannot be answered is missing from the list.
    Form(Option<Vec<FormField>>),
}

/// ZCode keys answers by question text and expects option values; callers see ids and labels.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct QuestionReply {
    id: String,
    question: String,
    value_by_label: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FormField {
    property: String,
    question: String,
}

#[derive(Debug)]
pub(crate) struct ParsedInteraction {
    /// Stays the same when ZCode sends an unanswered request again under a new JSON-RPC id.
    pub(crate) request_id: String,
    pub(crate) kind: InteractionKind,
    pub(crate) original_kind: String,
    pub(crate) title: String,
    pub(crate) decisions: Vec<DecisionOption>,
    pub(crate) response_schema: Option<Value>,
    pub(crate) reply: ReplyShape,
    /// The silent MCP `allow` rule may cover this request: it is the approval of one MCP tool call
    /// whose server is certain. Forms and URL requests from an MCP server never qualify.
    pub(crate) may_use_allow_rule: bool,
    pub(crate) tool: Option<RequestedTool>,
}

/// The tool call that a permission request is about.
#[derive(Debug, Clone)]
pub(crate) struct RequestedTool {
    pub(crate) call_id: String,
    pub(crate) call: ToolCall,
}

fn request_id(params: &Value) -> String {
    json_str(params, &["requestId", "toolCallId"])
        .unwrap_or_default()
        .to_owned()
}

/// Parses `interaction/requestPermission`.
pub(crate) fn parse_permission(params: &Value) -> ParsedInteraction {
    let tool_name = json_str(params, &["toolName"]).unwrap_or("unknown");
    let reason = json_str_owned(params, &["reason"]);
    let call = ToolCall::new(tool_name, params.get("input").unwrap_or(&Value::Null));
    let mut may_use_allow_rule = false;
    let (kind, title) = if let Some(server) = call.mcp_server.clone() {
        // `mcp__a___x` is tool `_x` of server `a` or tool `x` of server `a_`.
        may_use_allow_rule = !call.name.starts_with('_');
        let message = format!("Allow MCP tool '{}' on server '{server}'?", call.name);
        (
            InteractionKind::McpElicitation {
                server_name: server,
                message: message.clone(),
                requested_schema: None,
            },
            message,
        )
    } else {
        match tool_name {
            "Bash" => (
                InteractionKind::CommandApproval {
                    command: call.command.clone().into_iter().collect(),
                    cwd: None,
                    reason,
                },
                format!("Run command: {}", call.command.as_deref().unwrap_or("")),
            ),
            // A missing path leaves the change list empty, which every automatic policy denies.
            "Write" | "Edit" => (
                InteractionKind::FileChangeApproval {
                    changes: call
                        .paths_written
                        .iter()
                        .map(|path| {
                            FileChangeEntry::new(
                                path.clone(),
                                None,
                                tool_name.to_ascii_lowercase(),
                                None,
                            )
                        })
                        .collect(),
                    reason,
                },
                format!("{tool_name}: {}", call.paths_written.join(", ")),
            ),
            _ => (
                InteractionKind::PermissionRequest {
                    permissions: std::iter::once(format!("zcode:{tool_name}"))
                        .chain(call.target())
                        .collect(),
                    reason,
                },
                format!("Use tool {tool_name}"),
            ),
        }
    };
    ParsedInteraction {
        request_id: request_id(params),
        kind,
        original_kind: format!("zcode:permission:{tool_name}"),
        title,
        decisions: DecisionOption::list(&[
            (ALLOW_ONCE, "Allow once", DecisionKind::AllowOnce),
            (DENY_ONCE, "Deny", DecisionKind::DenyOnce),
        ]),
        response_schema: None,
        reply: ReplyShape::Permission,
        may_use_allow_rule,
        tool: json_str_owned(params, &["toolCallId"])
            .map(|call_id| RequestedTool { call_id, call }),
    }
}

/// Parses `interaction/requestUserInput`, which carries both questions and MCP elicitation.
pub(crate) fn parse_user_input(params: &Value) -> ParsedInteraction {
    if params
        .pointer("/schema/interaction")
        .and_then(Value::as_str)
        == Some("mcp_elicitation")
    {
        parse_elicitation(params)
    } else {
        parse_questions(params)
    }
}

fn parse_questions(params: &Value) -> ParsedInteraction {
    let mut questions = Vec::new();
    let mut replies = Vec::new();
    for (index, raw) in json_arr(params, "questions").iter().enumerate() {
        let id = format!("q-{index}");
        let question = json_str(raw, &["question"]).unwrap_or_default().to_owned();
        let mut options = Vec::new();
        let mut value_by_label = BTreeMap::new();
        for option in json_arr(raw, "options") {
            let Some(value) = json_str(option, &["value", "label"]) else {
                continue;
            };
            let label = json_str(option, &["label"]).unwrap_or(value);
            value_by_label.insert(label.to_owned(), value.to_owned());
            options.push(QuestionOption {
                label: label.to_owned(),
                description: json_str_owned(option, &["description"]),
            });
        }
        questions.push(UserQuestionItem {
            id: id.clone(),
            header: json_str_owned(raw, &["header"]),
            question: if json_bool(raw, &["multiSelect"]) {
                format!("{question} (several answers are possible)")
            } else {
                question.clone()
            },
            options,
            allows_other: true,
            is_secret: false,
        });
        replies.push(QuestionReply {
            id,
            question,
            value_by_label,
        });
    }
    let title = questions
        .first()
        .and_then(|q| q.header.clone())
        .unwrap_or_else(|| "Question".to_owned());
    let tool_name = json_str(params, &["toolName"]).unwrap_or("question");
    ParsedInteraction {
        request_id: request_id(params),
        kind: InteractionKind::UserQuestion { questions },
        original_kind: format!("zcode:user_input:{tool_name}"),
        title,
        decisions: DecisionOption::list(&[
            (SUBMIT, "Submit", DecisionKind::Submit),
            (CANCEL, "Cancel", DecisionKind::Cancel),
        ]),
        response_schema: None,
        reply: ReplyShape::Questions(replies),
        may_use_allow_rule: false,
        tool: None,
    }
}

fn parse_elicitation(params: &Value) -> ParsedInteraction {
    let schema = params.get("schema").unwrap_or(&Value::Null);
    let requested_schema = schema
        .get("requestedSchema")
        .filter(|s| !s.is_null())
        .cloned();
    let server_name = json_str(schema, &["serverName"])
        .unwrap_or("unknown")
        .to_owned();
    let message = json_str(params, &["prompt"])
        .or_else(|| params.pointer("/input/message").and_then(Value::as_str))
        .unwrap_or_default()
        .to_owned();
    ParsedInteraction {
        request_id: request_id(params),
        title: format!("Request from MCP server '{server_name}'"),
        original_kind: "zcode:user_input:mcp_elicitation".to_owned(),
        reply: ReplyShape::Form(form_fields(
            requested_schema.as_ref(),
            json_arr(params, "questions"),
        )),
        kind: InteractionKind::McpElicitation {
            server_name,
            message,
            requested_schema: requested_schema.clone(),
        },
        decisions: DecisionOption::list(&[
            (ALLOW_ONCE, "Accept", DecisionKind::AllowOnce),
            (DENY_ONCE, "Decline", DecisionKind::DenyOnce),
            (CANCEL, "Cancel", DecisionKind::Cancel),
        ]),
        response_schema: requested_schema,
        may_use_allow_rule: false,
        tool: None,
    }
}

/// Pairs each schema property with the question ZCode made from it. ZCode uses the property's
/// title, or its name, as the question header. Ambiguous pairs are left out, so a value for them
/// is refused instead of being sent to the wrong field.
fn form_fields(schema: Option<&Value>, questions: &[Value]) -> Option<Vec<FormField>> {
    let properties = schema?
        .get("properties")?
        .as_object()
        .filter(|properties| !properties.is_empty())?;
    let text = |question: &Value| {
        json_str(question, &["question"])
            .unwrap_or_default()
            .to_owned()
    };
    let fields = properties
        .iter()
        .filter_map(|(property, definition)| {
            let header = json_str(definition, &["title"]).unwrap_or(property);
            let mut matching = questions
                .iter()
                .filter(|q| json_str(q, &["header"]) == Some(header));
            let question = text(matching.next()?);
            let is_unique = matching.next().is_none()
                && questions.iter().filter(|q| text(q) == question).count() == 1;
            is_unique.then(|| FormField {
                property: property.clone(),
                question,
            })
        })
        .collect();
    Some(fields)
}

impl ReplyShape {
    /// Reply for a request that Dolgorae refuses itself. The model reads `reason` as the result
    /// of the tool, so it is a full sentence.
    pub(crate) fn refusal(&self, reason: &str) -> Value {
        match self {
            Self::Permission => json!({"decision": "deny", "reason": reason}),
            Self::Questions(_) | Self::Form(_) => json!({"action": "decline", "reason": reason}),
        }
    }

    /// Decision id that a refusal is reported with.
    pub(crate) fn refusal_decision(&self) -> &'static str {
        match self {
            Self::Permission | Self::Form(_) => DENY_ONCE,
            Self::Questions(_) => CANCEL,
        }
    }

    /// Reply and decision id for an automatic approval. Only permissions and file changes are
    /// ever approved automatically.
    pub(crate) fn approval(&self) -> Option<(Value, &'static str)> {
        match self {
            Self::Permission => Some((allow(), ALLOW_ONCE)),
            Self::Questions(_) | Self::Form(_) => None,
        }
    }

    pub(crate) fn allowed_decisions(&self) -> Vec<String> {
        let ids: &[&str] = match self {
            Self::Permission | Self::Form(_) => &[ALLOW_ONCE, DENY_ONCE, CANCEL],
            Self::Questions(_) => &[SUBMIT, DENY_ONCE, CANCEL],
        };
        ids.iter().map(|id| (*id).to_owned()).collect()
    }

    /// Builds the reply for a caller's answer. Fails when the answer does not fit the request.
    pub(crate) fn answer(&self, answer: &InteractionAnswer) -> Result<Value, DriverError> {
        let decision = answer.decision_id.as_str();
        match (self, decision) {
            (Self::Permission, ALLOW_ONCE) => Ok(allow()),
            (Self::Permission, _) => {
                Ok(self.refusal("The user denied this request, so the tool did not run."))
            }
            (_, CANCEL) => Ok(json!({"action": "cancel"})),
            (Self::Questions(questions), SUBMIT) => Ok(accepted_answers(
                questions
                    .iter()
                    .filter_map(|q| Some((q.question.clone(), q.answer(answer)?)))
                    .collect(),
            )),
            (Self::Form(fields), ALLOW_ONCE) => {
                form_answers(fields.as_deref(), answer.payload.as_ref()).map(accepted_answers)
            }
            _ => Ok(json!({"action": "decline"})),
        }
    }

    /// Whether `decision` refuses the tool call, which the driver must then close itself.
    pub(crate) fn refuses_tool(&self, decision: &str) -> bool {
        *self == Self::Permission && decision != ALLOW_ONCE
    }
}

fn allow() -> Value {
    json!({"decision": "allow"})
}

impl QuestionReply {
    /// Several selected options become one comma-separated text, which is how ZCode itself joins
    /// a list. Text that matches no label is a free answer and is sent as written.
    fn answer(&self, answer: &InteractionAnswer) -> Option<Value> {
        let selected = answer.answers.get(&self.id)?;
        let values: Vec<&str> = selected
            .iter()
            .map(|label| {
                self.value_by_label
                    .get(label)
                    .map_or(label.as_str(), String::as_str)
            })
            .filter(|value| !value.trim().is_empty())
            .collect();
        (!values.is_empty()).then(|| Value::String(values.join(", ")))
    }
}

fn form_answers(
    fields: Option<&[FormField]>,
    payload: Option<&Value>,
) -> Result<Map<String, Value>, DriverError> {
    let values = match payload {
        None | Some(Value::Null) => return Ok(Map::new()),
        Some(Value::Object(values)) => values,
        Some(_) => {
            return Err(DriverError::InvalidConfig(
                "the answer to an MCP form must be a JSON object".into(),
            ));
        }
    };
    // ZCode would drop any content of a plain confirmation.
    let Some(fields) = fields else {
        return Ok(Map::new());
    };
    values
        .iter()
        .map(|(property, value)| {
            let field = fields.iter().find(|f| f.property == *property);
            let text = match value {
                Value::String(text) => Some(text.clone()),
                Value::Bool(_) | Value::Number(_) => Some(value.to_string()),
                _ => None,
            };
            match (field, text) {
                (Some(field), Some(text)) => Ok((field.question.clone(), Value::String(text))),
                _ => Err(DriverError::InvalidConfig(format!(
                    "ZCode cannot receive a value for form field '{property}'"
                ))),
            }
        })
        .collect()
}

/// Closes a refused tool call. ZCode sends no closing event for it.
pub(crate) fn denied_tool_event(
    turn_id: &str,
    tool: &RequestedTool,
    title: &str,
    reason: &str,
) -> NormalizedEvent {
    let call = &tool.call;
    let details = ToolActivityDetails {
        outcome: Some(ToolActivityOutcome::Denied),
        denied: Some(DeniedToolRequest {
            kind: call.kind().to_owned(),
            title: Some(title.to_owned()),
            requested: call.target().or_else(|| Some(call.name.clone())),
            reason: Some(reason.to_owned()),
        }),
        ..call.details()
    };
    call.activity(
        turn_id,
        &tool.call_id,
        ToolActivityStatus::Failed,
        Some(reason.to_owned()),
    )
    .with_tool_details(details)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn answer(
        decision: &str,
        answers: &[(&str, &[&str])],
        payload: Option<Value>,
    ) -> InteractionAnswer {
        InteractionAnswer {
            interaction_id: "i".into(),
            decision_id: decision.into(),
            answers: answers
                .iter()
                .map(|(id, values)| {
                    (
                        (*id).to_owned(),
                        values.iter().map(|v| (*v).to_owned()).collect(),
                    )
                })
                .collect(),
            payload,
        }
    }

    fn permission(tool: &str, input: Value) -> ParsedInteraction {
        parse_permission(&json!({
            "requestId": "r1", "sessionId": "s", "toolCallId": "c1", "toolName": tool,
            "riskLevel": "medium", "reason": "why", "input": input,
            "options": [{"optionId": "always", "kind": "allow_always", "name": "Always",
                         "response": {"decision": "allow", "permissionUpdates": [{"rules": []}]}}]
        }))
    }

    #[test]
    fn permission_requests_map_to_provider_neutral_kinds() {
        let bash = permission("Bash", json!({"command": "rm -rf build"}));
        assert!(
            matches!(&bash.kind, InteractionKind::CommandApproval { command, .. } if command == &["rm -rf build"])
        );
        let write = permission("Write", json!({"file_path": "/w/a", "content": "x"}));
        assert!(
            matches!(&write.kind, InteractionKind::FileChangeApproval { changes, .. } if changes[0].path == "/w/a")
        );
        let pathless = permission("Edit", json!({}));
        assert!(
            matches!(&pathless.kind, InteractionKind::FileChangeApproval { changes, .. } if changes.is_empty())
        );
        let mcp = permission("mcp__dolgorae__send_message", json!({}));
        assert!(mcp.may_use_allow_rule);
        assert!(
            matches!(&mcp.kind, InteractionKind::McpElicitation { server_name, .. } if server_name == "dolgorae")
        );
        let fetch = permission(
            "WebFetch",
            json!({"url": "https://example.com", "prompt": "p"}),
        );
        assert!(
            matches!(&fetch.kind, InteractionKind::PermissionRequest { permissions, .. } if permissions == &["zcode:WebFetch", "https://example.com"])
        );
    }

    #[test]
    fn approvals_are_never_lasting_and_refusals_are_sentences() {
        let reply = permission("Bash", json!({"command": "ls"})).reply;
        assert_eq!(
            reply.answer(&answer("allow_once", &[], None)).unwrap(),
            json!({"decision": "allow"})
        );
        let denied = reply.answer(&answer("deny_once", &[], None)).unwrap();
        assert_eq!(denied["decision"], "deny");
        assert!(denied["reason"].as_str().unwrap().ends_with('.'));
        assert!(
            !reply
                .allowed_decisions()
                .iter()
                .any(|d| d == "allow_session")
        );
    }

    #[test]
    fn question_answers_use_question_text_and_option_value() {
        let parsed = parse_user_input(&json!({
            "requestId": "r", "toolName": "AskUserQuestion", "input": {}, "schema": {"toolName": "AskUserQuestion"},
            "questions": [
                {"question": "Which DB?", "header": "DB", "options": [{"value": "pg", "label": "Postgres"}]},
                {"question": "Tags?", "header": "Tags", "multiSelect": true,
                 "options": [{"value": "a", "label": "A"}, {"value": "b", "label": "B"}]},
                {"question": "Skipped?", "header": "S", "options": [{"value": "x", "label": "X"}]}
            ]
        }));
        let submitted = answer(
            "submit",
            &[("q-0", &["Postgres"]), ("q-1", &["A", "B", "my own"])],
            None,
        );
        assert_eq!(
            parsed.reply.answer(&submitted).unwrap(),
            json!({"action": "accept", "content": {"answers": {"Which DB?": "pg", "Tags?": "a, b, my own"}}})
        );
        assert_eq!(
            parsed.reply.answer(&answer("cancel", &[], None)).unwrap(),
            json!({"action": "cancel"})
        );
    }

    #[test]
    fn form_answers_are_keyed_by_question_text_and_fail_on_unknown_fields() {
        let parsed = parse_user_input(&json!({
            "requestId": "r", "toolName": "McpElicitation", "prompt": "Deploy?",
            "input": {"serverName": "srv", "message": "Deploy?"},
            "schema": {"interaction": "mcp_elicitation", "serverName": "srv", "requestedSchema": {
                "type": "object",
                "properties": {"env": {"type": "string", "title": "Target"}, "count": {"type": "integer"}}
            }},
            "questions": [
                {"header": "Target", "question": "Deploy? Target", "options": [{"value": "__zcode_free_text__", "label": "Type"}]},
                {"header": "count", "question": "Deploy? count", "options": [{"value": "__zcode_free_text__", "label": "Type"}]}
            ]
        }));
        assert!(!parsed.may_use_allow_rule);
        assert!(parsed.reply.approval().is_none());
        let accept = |payload| {
            parsed
                .reply
                .answer(&answer("allow_once", &[], Some(payload)))
        };
        assert_eq!(
            accept(json!({"env": "prod", "count": 3})).unwrap(),
            json!({"action": "accept", "content": {"answers": {"Deploy? Target": "prod", "Deploy? count": "3"}}})
        );
        assert!(accept(json!({"other": "x"})).is_err());
        assert!(accept(json!({"env": ["a"]})).is_err());
        assert!(accept(json!("text")).is_err());
    }

    #[test]
    fn values_for_fields_that_cannot_be_told_apart_are_refused() {
        let schema = json!({"properties": {"a": {"title": "Same"}, "b": {"title": "Same"}}});
        let questions = [
            json!({"header": "Same", "question": "Q Same"}),
            json!({"header": "Same", "question": "Q Same"}),
        ];
        let form = ReplyShape::Form(form_fields(Some(&schema), &questions));
        let accept = |form: &ReplyShape, payload| form.answer(&answer("allow_once", &[], payload));
        let err = accept(&form, Some(json!({"a": "x"}))).expect_err("ambiguous field");
        assert_eq!(err.kind(), dolgorae_spi::DriverErrorKind::InvalidConfig);
        let confirmed = json!({"action": "accept", "content": {"answers": {}}});
        assert_eq!(accept(&form, None).unwrap(), confirmed);

        let no_fields = ReplyShape::Form(form_fields(Some(&json!({"properties": {}})), &[]));
        let payload = Some(json!({"ignored": "x"}));
        assert_eq!(accept(&no_fields, payload).unwrap(), confirmed);
    }
}
