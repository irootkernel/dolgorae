//! Translates `session/event` notifications into provider-neutral events.
//!
//! Only the fields named here leave the driver. Raw payloads are never forwarded: they can hold
//! stack traces, local paths, and provider request headers.

use std::collections::HashMap;

use dolgorae_driver_runtime::{
    json_bool, json_opt_bool, json_str, json_str_owned, json_u64, parse_mcp_prefixed_name,
    push_unique_str,
};
use dolgorae_spi::{
    DriverErrorKind, NormalizedEvent, ToolActivityDetails, ToolActivityOutcome, ToolActivityStatus,
    TurnTerminalStatus, UsageMetrics,
};
use serde_json::Value;

use crate::protocol::classify_reason;

/// One tool call, reduced to what Dolgorae reports. File contents in the input are dropped.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ToolCall {
    pub(crate) name: String,
    pub(crate) mcp_server: Option<String>,
    pub(crate) command: Option<String>,
    pub(crate) paths_read: Vec<String>,
    pub(crate) paths_written: Vec<String>,
    pub(crate) query: Option<String>,
    pub(crate) urls: Vec<String>,
}

impl ToolCall {
    pub(crate) fn new(tool_name: &str, input: &Value) -> Self {
        if tool_name.starts_with("mcp__")
            && let Some((server, tool)) = parse_mcp_prefixed_name(tool_name, &[])
        {
            return Self {
                name: tool,
                mcp_server: Some(server),
                ..Self::default()
            };
        }
        let field = |key: &str| json_str_owned(input, &[key]);
        let path = || field("file_path").into_iter().collect::<Vec<_>>();
        let mut call = Self {
            name: tool_name.to_owned(),
            ..Self::default()
        };
        match tool_name {
            "Bash" => call.command = field("command"),
            "Read" => call.paths_read = path(),
            "Write" | "Edit" => call.paths_written = path(),
            "Glob" | "Grep" => {
                call.query = field("pattern");
                call.paths_read = field("path").into_iter().collect();
            }
            "WebFetch" => call.urls = field("url").into_iter().collect(),
            "WebSearch" => call.query = field("query"),
            _ => {}
        }
        call
    }

    pub(crate) fn kind(&self) -> &'static str {
        if self.mcp_server.is_some() {
            "mcp"
        } else if self.command.is_some() {
            "execute"
        } else if !self.paths_written.is_empty() {
            "edit"
        } else if !self.urls.is_empty() {
            "fetch"
        } else if self.query.is_some() {
            "search"
        } else if !self.paths_read.is_empty() {
            "read"
        } else {
            "other"
        }
    }

    /// The command, path, URL, or query that the call is about.
    pub(crate) fn target(&self) -> Option<String> {
        self.command
            .clone()
            .or_else(|| self.paths_written.first().cloned())
            .or_else(|| self.urls.first().cloned())
            .or_else(|| self.query.clone())
            .or_else(|| self.paths_read.first().cloned())
    }

    pub(crate) fn details(&self) -> ToolActivityDetails {
        ToolActivityDetails {
            mcp_server: self.mcp_server.clone(),
            paths_read: self.paths_read.clone(),
            paths_written: self.paths_written.clone(),
            query: self.query.clone(),
            urls: self.urls.clone(),
            ..Default::default()
        }
    }

    pub(crate) fn activity(
        &self,
        turn_id: &str,
        call_id: &str,
        status: ToolActivityStatus,
        summary: Option<String>,
    ) -> NormalizedEvent {
        let paths = self
            .paths_read
            .iter()
            .chain(&self.paths_written)
            .cloned()
            .collect();
        NormalizedEvent::tool_activity(
            turn_id.to_owned(),
            call_id.to_owned(),
            self.name.clone(),
            status,
            summary,
            self.command.clone(),
            None,
            paths,
        )
        .with_tool_details(ToolActivityDetails {
            outcome: Some(ToolActivityOutcome::from_status(status)),
            ..self.details()
        })
    }
}

#[derive(Debug, Default)]
struct TrackedTool {
    call: ToolCall,
    started: bool,
    finished: bool,
}

/// What the driver remembers about a turn while it runs.
#[derive(Debug, Default)]
pub(crate) struct TurnProgress {
    pub(crate) turn_id: String,
    /// Why the driver itself stopped the turn. It then ends as failed, whatever ZCode reports.
    pub(crate) failure: Option<&'static str>,
    text: String,
    tools: HashMap<String, TrackedTool>,
}

/// Result of one event. `Ended` is always the last one of a turn.
#[derive(Debug)]
pub(crate) enum Translated {
    Progress(Vec<NormalizedEvent>),
    Ended {
        events: Vec<NormalizedEvent>,
        /// The provider rejected the key, so the driver must drop it.
        auth_failed: bool,
    },
}

impl TurnProgress {
    pub(crate) fn new(turn_id: String) -> Self {
        Self {
            turn_id,
            ..Self::default()
        }
    }

    /// Marks a tool as closed, so that a later event for it is ignored.
    pub(crate) fn finish_tool(&mut self, call_id: &str) {
        self.tools.entry(call_id.to_owned()).or_default().finished = true;
    }

    /// `cancelling` is true after an interrupt. The events can still contain the key, which the
    /// session removes before they leave the driver.
    pub(crate) fn apply(
        &mut self,
        event_type: &str,
        payload: &Value,
        cancelling: bool,
    ) -> Translated {
        match event_type {
            "model.streaming" => Translated::Progress(self.streaming(payload)),
            "tool.updated" => Translated::Progress(self.tool_updated(payload)),
            "session.updated" => Translated::Progress(self.retry_notice(payload)),
            "turn.completed" | "turn.failed" if let Some(reason) = self.failure => {
                self.stopped_by_driver(reason)
            }
            "turn.completed" => self.completed(payload),
            "turn.failed" => self.failed(payload, cancelling),
            _ => Translated::Progress(Vec::new()),
        }
    }

    fn streaming(&mut self, payload: &Value) -> Vec<NormalizedEvent> {
        match json_str(payload, &["kind"]) {
            Some("text_delta") => {
                let delta = json_str(payload, &["delta"]).unwrap_or_default();
                if delta.is_empty() {
                    return Vec::new();
                }
                self.text.push_str(delta);
                vec![NormalizedEvent::TextDelta {
                    turn_id: self.turn_id.clone(),
                    item_id: json_str_owned(payload, &["assistantMessageId"]),
                    delta: delta.to_owned(),
                }]
            }
            // The only event that carries the complete tool input.
            Some("tool_call") => {
                self.remember_tool(payload);
                Vec::new()
            }
            _ => Vec::new(),
        }
    }

    fn remember_tool(&mut self, payload: &Value) {
        let Some(call_id) = json_str(payload, &["toolCallId"]) else {
            return;
        };
        let name = json_str(payload, &["toolName"]);
        let input = payload.get("input").filter(|input| !input.is_null());
        let tool = self.tools.entry(call_id.to_owned()).or_default();
        if input.is_some() || tool.call.name.is_empty() {
            let name = name.unwrap_or(&tool.call.name).to_owned();
            tool.call = ToolCall::new(&name, input.unwrap_or(&Value::Null));
        }
    }

    fn tool_updated(&mut self, payload: &Value) -> Vec<NormalizedEvent> {
        let Some(call_id) = json_str(payload, &["toolCallId"]) else {
            return Vec::new();
        };
        let (status, summary) = match json_str(payload, &["kind"]) {
            Some("scheduled" | "started") => {
                self.remember_tool(payload);
                (ToolActivityStatus::Started, None)
            }
            Some("result") => {
                let success = payload.pointer("/result/success").and_then(Value::as_bool);
                match success {
                    Some(false) => (ToolActivityStatus::Failed, None),
                    _ => (ToolActivityStatus::Completed, None),
                }
            }
            Some("error") => (
                ToolActivityStatus::Failed,
                payload
                    .pointer("/error/message")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
            ),
            _ => return Vec::new(),
        };
        let tool = self.tools.entry(call_id.to_owned()).or_default();
        if tool.call.name == "WebSearch"
            && let Some(content) = payload.pointer("/result/content").and_then(Value::as_str)
        {
            tool.call.urls = search_result_urls(content);
        }
        let is_start = status == ToolActivityStatus::Started;
        if tool.finished || (is_start && tool.started) {
            return Vec::new();
        }
        tool.started = true;
        tool.finished = !is_start;
        if tool.call.name.is_empty() {
            tool.call.name = "tool".to_owned();
        }
        vec![tool.call.activity(&self.turn_id, call_id, status, summary)]
    }

    /// Reports a failed model request that ZCode repeats by itself. The final failure arrives as
    /// `turn.failed`. This payload also holds request headers, so only two fields are read.
    fn retry_notice(&self, payload: &Value) -> Vec<NormalizedEvent> {
        if json_str(payload, &["type"]) != Some("model_request_failed")
            || !json_bool(payload, &["retryable"])
        {
            return Vec::new();
        }
        let reason = json_str(payload, &["reason"]).unwrap_or("unknown");
        vec![NormalizedEvent::error(
            Some(self.turn_id.clone()),
            format!("a model request failed ({reason}) and ZCode repeats it"),
            true,
            classify_reason(reason, Some(true)),
            Some(reason.to_owned()),
        )]
    }

    fn completed(&mut self, payload: &Value) -> Translated {
        let mut events = Vec::new();
        // `response` is the final answer. The streamed text also holds what the model wrote
        // between tool calls, so it is only the fallback.
        let response = json_str(payload, &["response"]).filter(|r| !r.is_empty());
        let streamed = std::mem::take(&mut self.text);
        let text = response.map_or(streamed, str::to_owned);
        if !text.is_empty() {
            events.push(NormalizedEvent::assistant_message(
                self.turn_id.clone(),
                None,
                text,
                None,
            ));
        }
        if let Some(metrics) = payload.get("usage").and_then(usage_metrics) {
            events.push(NormalizedEvent::Usage {
                turn_id: Some(self.turn_id.clone()),
                metrics,
            });
        }
        let result = json_str(payload, &["resultType"]).unwrap_or("unknown");
        let (status, error) = match result {
            "success" => (TurnTerminalStatus::Completed, None),
            "cancelled" => (TurnTerminalStatus::Interrupted, None),
            _ if result.starts_with("error_") => {
                let message = format!("ZCode stopped the turn: {result}");
                events.push(NormalizedEvent::error(
                    Some(self.turn_id.clone()),
                    message.clone(),
                    false,
                    DriverErrorKind::ProviderErrorUnknown,
                    Some(result.to_owned()),
                ));
                (TurnTerminalStatus::Failed, Some(message))
            }
            _ => (TurnTerminalStatus::Unknown, None),
        };
        events.push(NormalizedEvent::turn_completed(
            self.turn_id.clone(),
            status,
            error,
        ));
        Translated::Ended {
            events,
            auth_failed: false,
        }
    }

    fn stopped_by_driver(&self, reason: &str) -> Translated {
        let turn_id = self.turn_id.clone();
        let (kind, status) = (DriverErrorKind::Protocol, TurnTerminalStatus::Failed);
        Translated::Ended {
            events: vec![
                NormalizedEvent::error(Some(turn_id.clone()), reason.into(), false, kind, None),
                NormalizedEvent::turn_completed(turn_id, status, Some(reason.into())),
            ],
            auth_failed: false,
        }
    }

    fn failed(&self, payload: &Value, cancelling: bool) -> Translated {
        let null = Value::Null;
        let error = payload.get("error").unwrap_or(&null);
        let attribution = error.get("attribution").unwrap_or(&null);
        let reason = json_str(attribution, &["reason"]);
        let kind = reason.map_or(DriverErrorKind::ProviderErrorUnknown, |reason| {
            classify_reason(reason, json_opt_bool(attribution, &["retryable"]))
        });
        let auth_failed = kind == DriverErrorKind::Auth;
        let turn_id = self.turn_id.clone();
        if !auth_failed && (cancelling || reason == Some("cancelled")) {
            let status = TurnTerminalStatus::Interrupted;
            return Translated::Ended {
                events: vec![NormalizedEvent::turn_completed(turn_id, status, None)],
                auth_failed,
            };
        }
        let message = json_str(error, &["message"])
            .unwrap_or("the ZCode turn failed")
            .to_owned();
        let native_code = reason
            .filter(|reason| *reason != "unknown")
            .or_else(|| json_str(error, &["code", "type"]))
            .map(str::to_owned);
        Translated::Ended {
            events: vec![
                NormalizedEvent::error(
                    Some(turn_id.clone()),
                    message.clone(),
                    false,
                    kind,
                    native_code,
                ),
                NormalizedEvent::turn_completed(turn_id, TurnTerminalStatus::Failed, Some(message)),
            ],
            auth_failed,
        }
    }
}

/// ZCode returns the sources of a web search only as text, one `- [title](url)` line for each.
fn search_result_urls(content: &str) -> Vec<String> {
    let mut urls = Vec::new();
    for line in content.lines() {
        let link = line.trim_end().strip_suffix(')');
        let url = link.and_then(|link| Some(link.rsplit_once("](")?.1));
        push_unique_str(&mut urls, url.filter(|url| url.starts_with("http")));
    }
    urls
}

fn usage_metrics(usage: &Value) -> Option<UsageMetrics> {
    let metrics = UsageMetrics {
        input_tokens: json_u64(usage, &["inputTokens"]),
        output_tokens: json_u64(usage, &["outputTokens"]),
        cached_input_tokens: json_u64(usage, &["cacheReadTokens"]),
        reasoning_tokens: json_u64(usage, &["reasoningTokens"]),
        total_cost_usd: None,
    };
    (metrics != UsageMetrics::default()).then_some(metrics)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const CANARY: &str = "canary-text";

    fn turn() -> TurnProgress {
        TurnProgress::new("t1".into())
    }

    fn progress(turn: &mut TurnProgress, event: &str, payload: Value) -> Vec<NormalizedEvent> {
        match turn.apply(event, &payload, false) {
            Translated::Progress(events) => events,
            Translated::Ended { .. } => panic!("{event} ended the turn"),
        }
    }

    fn ended(payload: Value, event: &str, cancelling: bool) -> (Vec<NormalizedEvent>, bool) {
        match turn().apply(event, &payload, cancelling) {
            Translated::Ended {
                events,
                auth_failed,
            } => (events, auth_failed),
            Translated::Progress(_) => panic!("{event} did not end the turn"),
        }
    }

    fn status(events: &[NormalizedEvent]) -> TurnTerminalStatus {
        match events.last() {
            Some(NormalizedEvent::TurnCompleted { status, .. }) => *status,
            other => panic!("no TurnCompleted: {other:?}"),
        }
    }

    #[test]
    fn tool_lifecycle_reports_input_once_per_state() {
        let mut turn = turn();
        assert!(
            progress(
                &mut turn,
                "model.streaming",
                json!({
                    "kind": "tool_call", "toolCallId": "c1", "toolName": "Read",
                    "input": {"file_path": "/w/a.txt"}
                })
            )
            .is_empty()
        );
        let scheduled = progress(
            &mut turn,
            "tool.updated",
            json!({"kind": "scheduled", "toolCallId": "c1", "toolName": "Read"}),
        );
        assert!(
            matches!(&scheduled[..], [NormalizedEvent::ToolActivity { status: ToolActivityStatus::Started, paths_read, .. }] if paths_read == &["/w/a.txt"])
        );
        assert!(
            progress(
                &mut turn,
                "tool.updated",
                json!({"kind": "started", "toolCallId": "c1", "toolName": "Read"})
            )
            .is_empty()
        );
        let done = progress(
            &mut turn,
            "tool.updated",
            json!({"kind": "result", "toolCallId": "c1", "result": {"success": true, "content": "file text"}}),
        );
        assert!(matches!(
            &done[..],
            [NormalizedEvent::ToolActivity {
                status: ToolActivityStatus::Completed,
                ..
            }]
        ));
        assert!(!format!("{done:?}").contains("file text"));
        assert!(
            progress(
                &mut turn,
                "tool.updated",
                json!({"kind": "error", "toolCallId": "c1", "error": {"message": "late"}})
            )
            .is_empty()
        );
    }

    #[test]
    fn web_search_sources_come_from_the_result_text() {
        let text = "Summary:\nSee [Docs](https://a.example/x)\n\nLinks:\n\
                    - [Docs](https://a.example/x)\n- [R (lang)](https://b.example/R_(lang))\n\n\
                    REMINDER: cite (some) sources";
        let urls = search_result_urls(text);
        assert_eq!(urls, ["https://a.example/x", "https://b.example/R_(lang)"]);
        assert!(search_result_urls("Links:\n- No links found.").is_empty());
    }

    #[test]
    fn failed_tool_reports_only_the_message() {
        let events = progress(
            &mut turn(),
            "tool.updated",
            json!({
                "kind": "error", "toolCallId": "c1",
                "error": {"type": "T", "code": "C", "message": "no such file", "detail": CANARY, "stack": "at /Users/x"}
            }),
        );
        let text = format!("{events:?}");
        assert!(text.contains("no such file"), "{text}");
        assert!(
            !text.contains("/Users/x") && !text.contains(CANARY),
            "{text}"
        );
    }

    #[test]
    fn retry_notice_never_forwards_request_headers() {
        let failed = |retryable: bool| {
            json!({
                "type": "model_request_failed", "reason": "rate_limited", "retryable": retryable,
                "statusCode": 429, "requestHeaders": {"x-api-key": CANARY}
            })
        };
        let events = progress(&mut turn(), "session.updated", failed(true));
        assert!(matches!(
            &events[..],
            [NormalizedEvent::Error {
                will_retry: true,
                error_kind: DriverErrorKind::RateLimit,
                ..
            }]
        ));
        assert!(!format!("{events:?}").contains(CANARY));
        assert!(progress(&mut turn(), "session.updated", failed(false)).is_empty());
        assert!(progress(&mut turn(), "session.updated", json!({"toolCount": 12})).is_empty());
    }

    #[test]
    fn final_answer_is_the_response_not_the_text_between_tool_calls() {
        let mut turn = turn();
        progress(
            &mut turn,
            "model.streaming",
            json!({"kind": "text_delta", "delta": "Let me look. "}),
        );
        progress(
            &mut turn,
            "model.streaming",
            json!({"kind": "reasoning_delta", "delta": "hidden"}),
        );
        let Translated::Ended { events, .. } = turn.apply(
            "turn.completed",
            &json!({"response": "{\"ok\":true}", "resultType": "success", "usage": {"inputTokens": 3}}),
            false,
        ) else {
            panic!("turn did not end");
        };
        assert!(
            matches!(&events[0], NormalizedEvent::AssistantMessage { text, .. } if text == "{\"ok\":true}")
        );
        assert!(
            matches!(&events[1], NormalizedEvent::Usage { metrics, .. } if metrics.input_tokens == Some(3))
        );
        assert_eq!(status(&events), TurnTerminalStatus::Completed);
    }

    #[test]
    fn result_types_map_to_terminal_states() {
        use TurnTerminalStatus as S;
        for (result, expected) in [
            ("success", S::Completed),
            ("cancelled", S::Interrupted),
            ("error_max_turns", S::Failed),
            ("something_new", S::Unknown),
        ] {
            let (events, _) = ended(json!({"resultType": result}), "turn.completed", false);
            assert_eq!(status(&events), expected, "{result}");
        }
    }

    #[test]
    fn failed_turns_are_classified_and_reduced_to_message_and_code() {
        let failure = |reason: &str| {
            json!({"turnPhase": "model", "error": {
                "type": "ModelError", "code": "model_error", "message": "rejected",
                "detail": CANARY, "stack": "/Users/x", "underlyingErrorMessage": CANARY,
                "attribution": {"reason": reason, "statusCode": 401, "retryable": false}
            }})
        };
        let (events, auth_failed) = ended(failure("auth_failed"), "turn.failed", false);
        assert!(auth_failed);
        assert!(
            matches!(&events[0], NormalizedEvent::Error { error_kind: DriverErrorKind::Auth, native_code: Some(code), will_retry: false, .. } if code == "auth_failed")
        );
        let text = format!("{events:?}");
        assert!(
            !text.contains(CANARY) && !text.contains("/Users/x"),
            "{text}"
        );

        let (events, _) = ended(failure("unknown"), "turn.failed", false);
        assert!(
            matches!(&events[0], NormalizedEvent::Error { native_code: Some(code), .. } if code == "model_error")
        );

        // An interrupt explains most failures, but a rejected key must still be reported.
        let (events, _) = ended(failure("network_error"), "turn.failed", true);
        assert_eq!(status(&events), TurnTerminalStatus::Interrupted);
        let (events, auth_failed) = ended(failure("auth_failed"), "turn.failed", true);
        assert!(auth_failed);
        assert_eq!(status(&events), TurnTerminalStatus::Failed);
    }
}
