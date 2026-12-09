//! Stdio NDJSON JSON-RPC 2.0 MCP server implementation.

use std::path::PathBuf;

use dolgorae_api::UdsClient;
use dolgorae_core::{CORE_VERSION, CoreError, MAX_INLINE_BYTES};
use serde_json::{Value, json};
use thiserror::Error;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};
use zeroize::Zeroizing;

use crate::tools::{dispatch_tool_with_profile, list_tool_schemas_for_profile};
use crate::{McpMailboxProfile, McpMode};

const SUPPORTED_PROTOCOL_VERSIONS: &[&str] = &["2025-06-18", "2025-03-26", "2024-11-05"];
const DEFAULT_PROTOCOL_VERSION: &str = "2025-03-26";

/// Startup and I/O errors for the stdio MCP server.
#[derive(Debug, Error)]
pub enum McpError {
    #[error("scoped actor MCP mode requires non-empty DOLGORAE_ACTOR_TOKEN")]
    MissingActorToken,
    #[error("invalid MCP server configuration: {0}")]
    InvalidConfiguration(String),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

/// Configuration for `McpServer`.
#[derive(Debug, Clone)]
pub struct McpServerConfig {
    pub mode: McpMode,
    pub mailbox_profile: McpMailboxProfile,
    pub socket_path: PathBuf,
    pub actor_token: Option<Zeroizing<String>>,
    pub self_session_id: Option<String>,
}

/// Dual-mode stdio JSON-RPC 2.0 MCP server backed by `dolgorae serve`.
pub struct McpServer {
    mode: McpMode,
    mailbox_profile: McpMailboxProfile,
    client: UdsClient,
    self_session_id: Option<String>,
}

impl McpServer {
    /// Constructs a new `McpServer`, failing closed if `ScopedActor` mode has a
    /// missing or empty `actor_token`.
    pub fn new(config: McpServerConfig) -> Result<Self, McpError> {
        if config.mode == McpMode::ExternalHost
            && config.mailbox_profile == McpMailboxProfile::SelfOnly
        {
            return Err(McpError::InvalidConfiguration(
                "external host MCP mode cannot use self-only mailbox profile".to_owned(),
            ));
        }
        let mut client = UdsClient::new(config.socket_path);
        if config.mode == McpMode::ScopedActor {
            let token = config
                .actor_token
                .filter(|t| !t.trim().is_empty())
                .ok_or(McpError::MissingActorToken)?;
            client = client.with_bearer_token(token);
        }
        Ok(Self {
            mode: config.mode,
            mailbox_profile: config.mailbox_profile,
            client,
            self_session_id: config.self_session_id.filter(|s| !s.trim().is_empty()),
        })
    }

    pub fn mode(&self) -> McpMode {
        self.mode
    }

    pub fn mailbox_profile(&self) -> McpMailboxProfile {
        self.mailbox_profile
    }

    /// Runs the NDJSON JSON-RPC 2.0 loop over `reader` and `writer` until EOF.
    ///
    /// Writes ONLY valid JSON-RPC frames to `writer`; never writes diagnostics
    /// to stdout.
    pub async fn run_stdio<R, W>(&self, mut reader: R, mut writer: W) -> Result<(), McpError>
    where
        R: AsyncBufRead + Unpin,
        W: AsyncWrite + Unpin,
    {
        let mut line = String::new();
        loop {
            line.clear();
            let n = reader.read_line(&mut line).await?;
            if n == 0 {
                break;
            }
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Some(response) = self.handle_raw_line(trimmed).await {
                let serialized = serde_json::to_string(&response)
                    .unwrap_or_else(|_| r#"{"jsonrpc":"2.0","id":null,"error":{"code":-32603,"message":"serialization failed"}}"#.to_owned());
                writer.write_all(serialized.as_bytes()).await?;
                writer.write_all(b"\n").await?;
                writer.flush().await?;
            }
        }
        Ok(())
    }

    /// Handles one JSON-RPC 2.0 request or notification line.
    pub async fn handle_raw_line(&self, raw: &str) -> Option<Value> {
        let parsed: Value = match serde_json::from_str(raw) {
            Ok(v) => v,
            Err(err) => {
                return Some(jsonrpc_error(
                    Value::Null,
                    -32700,
                    format!("parse error: {err}"),
                ));
            }
        };

        let id = parsed.get("id").cloned();
        let Some(method) = parsed.get("method").and_then(Value::as_str) else {
            return id.map(|req_id| {
                jsonrpc_error(req_id, -32600, "invalid request: missing method".to_owned())
            });
        };
        let params = parsed.get("params").cloned().unwrap_or_else(|| json!({}));

        // JSON-RPC notifications have no `id` and must not elicit a response.
        if id.is_none() {
            tracing::debug!(method, "received MCP notification");
            return None;
        }
        let req_id = id.unwrap_or(Value::Null);

        match method {
            "initialize" => {
                let requested = params.get("protocolVersion").and_then(Value::as_str);
                let negotiated = match requested {
                    Some(v) if SUPPORTED_PROTOCOL_VERSIONS.contains(&v) => v,
                    _ => DEFAULT_PROTOCOL_VERSION,
                };
                Some(jsonrpc_ok(
                    req_id,
                    json!({
                        "protocolVersion": negotiated,
                        "capabilities": { "tools": {} },
                        "serverInfo": {
                            "name": "dolgorae",
                            "version": CORE_VERSION,
                        }
                    }),
                ))
            }
            "ping" => Some(jsonrpc_ok(req_id, json!({}))),
            "tools/list" => Some(jsonrpc_ok(
                req_id,
                json!({ "tools": list_tool_schemas_for_profile(self.mode, self.mailbox_profile) }),
            )),
            "tools/call" => {
                let Some(tool_name) = params.get("name").and_then(Value::as_str) else {
                    return Some(jsonrpc_error(
                        req_id,
                        -32602,
                        "missing params.name".to_owned(),
                    ));
                };
                let args = params
                    .get("arguments")
                    .cloned()
                    .unwrap_or_else(|| json!({}));

                let result = match dispatch_tool_with_profile(
                    self.mode,
                    self.mailbox_profile,
                    &self.client,
                    self.self_session_id.as_deref(),
                    tool_name,
                    args,
                )
                .await
                {
                    Ok(value) => {
                        format_tool_success(&self.client, self.mailbox_profile, value).await
                    }
                    Err(err) => format_tool_error(err),
                };
                Some(jsonrpc_ok(req_id, result))
            }
            other => Some(jsonrpc_error(
                req_id,
                -32601,
                format!("method not found: {other}"),
            )),
        }
    }
}

async fn format_tool_success(
    client: &UdsClient,
    mailbox_profile: McpMailboxProfile,
    value: Value,
) -> Value {
    let text = serde_json::to_string(&value).unwrap_or_else(|_| "{}".to_owned());
    if text.len() > MAX_INLINE_BYTES {
        if mailbox_profile == McpMailboxProfile::SelfOnly {
            let trimmed = trim_self_only_mailbox_output(value, MAX_INLINE_BYTES);
            return json!({
                "content": [{ "type": "text", "text": trimmed }],
                "isError": false,
            });
        }
        return match client
            .post_artifact_bytes("application/json", text.into_bytes())
            .await
        {
            Ok(artifact) => {
                let spilled = json!({
                    "spilled": true,
                    "artifact": artifact,
                    "note": "response exceeded 256 KiB inline cap; read slices via artifact_read",
                });
                json!({
                    "content": [{ "type": "text", "text": spilled.to_string() }],
                    "isError": false,
                })
            }
            Err(err) => format_tool_error(err),
        };
    }
    json!({
        "content": [{ "type": "text", "text": text }],
        "isError": false,
    })
}

fn trim_oversized_message_entry(msg: &mut Value) {
    if let Some(mobj) = msg.as_object_mut() {
        if mobj.get("inline_body").is_some_and(|v| !v.is_null()) {
            mobj.insert("inline_body".to_owned(), Value::Null);
            mobj.insert("inline_body_omitted".to_owned(), Value::Bool(true));
        }
        if let Some(sub) = mobj
            .get("subject")
            .and_then(Value::as_str)
            .map(str::to_owned)
            && sub.len() > 256
        {
            let mut end = 256;
            while end > 0 && !sub.is_char_boundary(end) {
                end -= 1;
            }
            mobj.insert("subject".to_owned(), Value::String(sub[..end].to_owned()));
        }
    }
}

fn trim_self_only_mailbox_output(mut value: Value, max_bytes: usize) -> String {
    if let Some(obj) = value.as_object_mut()
        && let Some(mut msgs) = obj.get("messages").and_then(Value::as_array).cloned()
        && !msgs.is_empty()
    {
        // Always ensure at least the first message fits by stripping oversized inline body if needed.
        let mut lo = 1usize;
        let mut hi = msgs.len();
        let mut best_k = 0usize;
        while lo <= hi {
            let mid = (lo + hi) / 2;
            let mut probe = obj.clone();
            let sub = msgs[..mid].to_vec();
            if mid < msgs.len()
                && let Some(cursor_val) = sub.last().and_then(|m| m.get("cursor"))
            {
                let cur_str = cursor_val.to_string().trim_matches('"').to_owned();
                probe.insert(
                    "next_page_token".to_owned(),
                    Value::String(format!("tok:{cur_str}")),
                );
            }
            probe.insert("messages".to_owned(), Value::Array(sub));
            let s = serde_json::to_string(&probe).unwrap_or_default();
            if s.len() <= max_bytes {
                best_k = mid;
                lo = mid + 1;
            } else if mid == 1 {
                break;
            } else {
                hi = mid - 1;
            }
        }
        if best_k == 0 {
            trim_oversized_message_entry(&mut msgs[0]);
            best_k = 1;
        }
        let truncated_page = best_k < msgs.len();
        msgs.truncate(best_k);
        if truncated_page && let Some(cursor_val) = msgs.last().and_then(|m| m.get("cursor")) {
            let cur_str = cursor_val.to_string().trim_matches('"').to_owned();
            obj.insert(
                "next_page_token".to_owned(),
                Value::String(format!("tok:{cur_str}")),
            );
        }
        obj.insert("messages".to_owned(), Value::Array(msgs));
        let rendered = serde_json::to_string(obj).unwrap_or_default();
        if rendered.len() <= max_bytes {
            return rendered;
        }
    }

    // Single MailboxMessage (e.g. actor_mailbox_send with heavily escaped body): omit body, keep metadata.
    trim_oversized_message_entry(&mut value);
    let rendered = serde_json::to_string(&value).unwrap_or_else(|_| "{}".to_owned());
    if rendered.len() <= max_bytes {
        return rendered;
    }
    json!({
        "truncated": true,
        "note": "mailbox response exceeded 256 KiB inline cap in self_only profile"
    })
    .to_string()
}

fn format_tool_error(err: CoreError) -> Value {
    let text = serde_json::to_string(&err.to_envelope()).unwrap_or_else(|_| {
        json!({ "error": { "code": err.code.as_str(), "message": err.message } }).to_string()
    });
    json!({
        "content": [{ "type": "text", "text": text }],
        "isError": true,
    })
}

fn jsonrpc_ok(id: Value, result: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result,
    })
}

fn jsonrpc_error(id: Value, code: i32, message: String) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": code,
            "message": message,
        }
    })
}
