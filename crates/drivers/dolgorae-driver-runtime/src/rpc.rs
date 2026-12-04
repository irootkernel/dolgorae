//! Monotonic JSON-RPC / control-request ID allocation and response correlation.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use dolgorae_spi::DriverError;
use serde_json::{Map, Value};
use tokio::sync::oneshot;

/// Canonical correlation key for a JSON-RPC `id` (integer or string).
pub fn rpc_id_key(value: &Value) -> Option<String> {
    (value.is_i64() || value.is_u64() || value.is_string()).then(|| value.to_string())
}

/// Provider-neutral classification of an incoming JSON-RPC NDJSON line (tolerant of omitted `"jsonrpc"`).
#[derive(Debug)]
pub enum JsonRpcFrame {
    Response {
        id: String,
        result: Result<Value, Value>,
    },
    ServerRequest {
        raw_id: Value,
        key: String,
        method: String,
        params: Value,
    },
    Notification {
        method: String,
        params: Value,
    },
    Unrecognized(Value),
}

/// Parses one JSON-RPC line into a [`JsonRpcFrame`], classifying strictly by `"id"` and `"method"`.
pub fn parse_jsonrpc_line(line: &str) -> Result<JsonRpcFrame, serde_json::Error> {
    let val: Value = serde_json::from_str(line)?;
    let Some(obj) = val.as_object() else {
        return Ok(JsonRpcFrame::Unrecognized(val));
    };
    let method = obj.get("method").and_then(Value::as_str);
    let raw_id = obj.get("id").filter(|v| !v.is_null());
    let params = || obj.get("params").cloned().unwrap_or(Value::Null);
    let key_pair = raw_id.and_then(|v| rpc_id_key(v).map(|k| (v, k)));
    Ok(match (method, key_pair) {
        (Some(m), Some((rv, k))) => JsonRpcFrame::ServerRequest {
            raw_id: rv.clone(),
            key: k,
            method: m.into(),
            params: params(),
        },
        (Some(m), None) => JsonRpcFrame::Notification {
            method: m.into(),
            params: params(),
        },
        (None, Some((_, id))) => {
            let result = match obj.get("error").filter(|v| !v.is_null()) {
                Some(err) => Err(err.clone()),
                None => Ok(obj.get("result").cloned().unwrap_or(Value::Null)),
            };
            JsonRpcFrame::Response { id, result }
        }
        (None, None) => JsonRpcFrame::Unrecognized(val),
    })
}

/// First string value matching any key in `keys` on JSON object `v`.
pub fn json_str<'a>(v: &'a Value, keys: &[&str]) -> Option<&'a str> {
    keys.iter().find_map(|k| v.as_object()?.get(*k)?.as_str())
}

/// Owned variant of [`json_str`].
pub fn json_str_owned(v: &Value, keys: &[&str]) -> Option<String> {
    json_str(v, keys).map(str::to_owned)
}

/// First boolean matching any key in `keys` on JSON object `v`.
pub fn json_opt_bool(v: &Value, keys: &[&str]) -> Option<bool> {
    keys.iter().find_map(|k| v.as_object()?.get(*k)?.as_bool())
}

/// First boolean matching any key in `keys` on JSON object `v`, defaulting to `false`.
pub fn json_bool(v: &Value, keys: &[&str]) -> bool {
    json_opt_bool(v, keys).unwrap_or(false)
}

/// First unsigned integer matching any key in `keys` on JSON object `v`.
pub fn json_u64(v: &Value, keys: &[&str]) -> Option<u64> {
    keys.iter().find_map(|k| v.as_object()?.get(*k)?.as_u64())
}

/// First signed integer matching any key in `keys` on JSON object `v`.
pub fn json_i64(v: &Value, keys: &[&str]) -> Option<i64> {
    keys.iter().find_map(|k| v.as_object()?.get(*k)?.as_i64())
}

/// First float matching any key in `keys` on JSON object `v`.
pub fn json_f64(v: &Value, keys: &[&str]) -> Option<f64> {
    keys.iter().find_map(|k| v.as_object()?.get(*k)?.as_f64())
}

/// Returns the JSON array slice for `key` on `v`, or an empty slice.
pub fn json_arr<'a>(v: &'a Value, key: &str) -> &'a [Value] {
    v.get(key)
        .and_then(Value::as_array)
        .map_or(&[], Vec::as_slice)
}

/// Returns owned strings from the first array field matching any key in `keys`, or `None` if absent.
pub fn json_str_vec(v: &Value, keys: &[&str]) -> Option<Vec<String>> {
    let arr = keys
        .iter()
        .find_map(|k| v.as_object()?.get(*k)?.as_array())?;
    Some(
        arr.iter()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect(),
    )
}

/// Inserts a key/value pair into a JSON object map.
pub fn json_insert(map: &mut Map<String, Value>, key: &str, value: impl Into<Value>) {
    map.insert(key.to_owned(), value.into());
}

/// Inserts an optional JSON value into a map when `Some`.
pub fn json_put_opt(map: &mut Map<String, Value>, key: &str, value: Option<Value>) {
    if let Some(val) = value {
        map.insert(key.to_owned(), val);
    }
}

/// Streams bounded NDJSON JSON-RPC lines from `reader`, skipping empty/malformed/oversize lines.
pub async fn read_jsonrpc_stream<R, F, Fut>(
    reader: R,
    max_line_bytes: usize,
    driver_id: &str,
    mut on_frame: F,
) where
    R: tokio::io::AsyncRead + Unpin,
    F: FnMut(JsonRpcFrame) -> Fut,
    Fut: Future<Output = ()>,
{
    let mut lines = crate::framing::NdjsonReader::with_max_line_bytes(reader, max_line_bytes);
    loop {
        let line = match lines.next_line().await {
            Ok(Some(line)) => line,
            Ok(None) => break,
            Err(DriverError::Protocol(err)) => {
                tracing::warn!(driver = driver_id, error = %err, "stdout framing error");
                continue;
            }
            Err(err) => {
                tracing::warn!(driver = driver_id, error = %err, "stdout io error");
                break;
            }
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(frame) = parse_jsonrpc_line(trimmed) else {
            tracing::warn!(driver = driver_id, "malformed json line");
            continue;
        };
        on_frame(frame).await;
    }
}

type WaiterTx = oneshot::Sender<Result<Value, Value>>;

#[derive(Default)]
struct CorrelatorState {
    pending: HashMap<String, WaiterTx>,
    closed: bool,
}

/// Monotonic ID allocator and in-flight request/response correlation table.
pub struct RpcCorrelator {
    next_id: AtomicU64,
    state: Mutex<CorrelatorState>,
}

impl Default for RpcCorrelator {
    fn default() -> Self {
        Self::new()
    }
}

impl RpcCorrelator {
    pub fn new() -> Self {
        Self {
            next_id: AtomicU64::new(1),
            state: Mutex::new(CorrelatorState::default()),
        }
    }

    pub fn next_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::SeqCst)
    }

    pub fn is_closed(&self) -> bool {
        self.lock_state().closed
    }

    pub fn register_id(&self) -> (u64, PendingRpc<'_>) {
        let id = self.next_id();
        (id, self.register_key(id.to_string()))
    }

    pub fn register_key(&self, key: impl Into<String>) -> PendingRpc<'_> {
        let key = key.into();
        let (tx, rx) = oneshot::channel();
        let mut state = self.lock_state();
        let active = if state.closed {
            // Drop `tx` immediately so awaiting fails fast instead of waiting for timeout.
            drop(tx);
            false
        } else {
            state.pending.insert(key.clone(), tx);
            true
        };
        PendingRpc {
            correlator: self,
            key,
            rx,
            active,
        }
    }

    /// Registers a waiter, calls `send(id)`, and returns the raw JSON-RPC result or error payload.
    pub async fn call_raw<F, Fut>(
        &self,
        method: &str,
        timeout: Duration,
        send: F,
    ) -> Result<Result<Value, Value>, DriverError>
    where
        F: FnOnce(u64) -> Fut,
        Fut: Future<Output = Result<(), DriverError>>,
    {
        let (id, pending) = self.register_id();
        if !pending.active {
            return Err(DriverError::ProcessExited(format!(
                "exited awaiting '{method}'"
            )));
        }
        send(id).await?;
        pending.wait_raw(method, timeout).await
    }

    /// Registers a waiter, calls `send(id)`, and awaits the response up to `timeout`.
    pub async fn call<F, Fut>(
        &self,
        method: &str,
        timeout: Duration,
        send: F,
    ) -> Result<Value, DriverError>
    where
        F: FnOnce(u64) -> Fut,
        Fut: Future<Output = Result<(), DriverError>>,
    {
        match self.call_raw(method, timeout, send).await? {
            Ok(val) => Ok(val),
            Err(err) => Err(DriverError::Protocol(format!("rpc '{method}': {err}"))),
        }
    }

    pub fn resolve(&self, key: &str, response: Result<Value, Value>) -> bool {
        if let Some(tx) = self.lock_state().pending.remove(key) {
            let _ = tx.send(response);
            true
        } else {
            false
        }
    }

    /// Marks the correlator closed and wakes all in-flight waiters with `ProcessExited`.
    pub fn fail_all(&self) {
        let mut state = self.lock_state();
        state.closed = true;
        state.pending.clear();
    }

    pub fn pending_count(&self) -> usize {
        self.lock_state().pending.len()
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, CorrelatorState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// RAII handle for one pending correlated request; dropping cleans up its entry.
pub struct PendingRpc<'a> {
    correlator: &'a RpcCorrelator,
    key: String,
    rx: oneshot::Receiver<Result<Value, Value>>,
    active: bool,
}

impl PendingRpc<'_> {
    pub fn key(&self) -> &str {
        &self.key
    }

    pub async fn wait_raw(
        mut self,
        method: &str,
        timeout: Duration,
    ) -> Result<Result<Value, Value>, DriverError> {
        match tokio::time::timeout(timeout, &mut self.rx).await {
            Ok(Ok(res)) => {
                self.active = false;
                Ok(res)
            }
            Ok(Err(_)) => {
                self.active = false;
                Err(DriverError::ProcessExited(format!(
                    "exited awaiting '{method}'"
                )))
            }
            Err(_) => Err(DriverError::Timeout(format!("timeout awaiting '{method}'"))),
        }
    }

    pub async fn wait(self, method: &str, timeout: Duration) -> Result<Value, DriverError> {
        match self.wait_raw(method, timeout).await? {
            Ok(val) => Ok(val),
            Err(err) => Err(DriverError::Protocol(format!("rpc '{method}': {err}"))),
        }
    }
}

impl Drop for PendingRpc<'_> {
    fn drop(&mut self) {
        if self.active {
            self.correlator.lock_state().pending.remove(&self.key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::Arc;

    #[test]
    fn monotonic_ids_and_key_formatting() {
        let rpc = RpcCorrelator::new();
        assert_eq!(rpc.next_id(), 1);
        assert_eq!(rpc.next_id(), 2);
        assert_eq!(rpc.next_id(), 3);

        assert_eq!(rpc_id_key(&json!(42)).as_deref(), Some("42"));
        assert_eq!(rpc_id_key(&json!("42")).as_deref(), Some("\"42\""));
        assert_eq!(rpc_id_key(&json!(null)), None);
        assert_eq!(rpc_id_key(&json!({"a": 1})), None);
    }

    #[tokio::test]
    async fn call_resolves_success_and_rpc_error() {
        let rpc = Arc::new(RpcCorrelator::new());

        let r1 = Arc::clone(&rpc);
        let ok = rpc
            .call("initialize", Duration::from_secs(1), |id| async move {
                assert_eq!(id, 1);
                assert!(r1.resolve("1", Ok(json!({"ready": true}))));
                Ok(())
            })
            .await
            .expect("ok response");
        assert_eq!(ok, json!({"ready": true}));
        assert_eq!(rpc.pending_count(), 0);

        let r2 = Arc::clone(&rpc);
        let err = rpc
            .call("bad/method", Duration::from_secs(1), |id| async move {
                assert_eq!(id, 2);
                assert!(r2.resolve("2", Err(json!({"code": -32601}))));
                Ok(())
            })
            .await
            .expect_err("rpc error");
        assert!(matches!(err, DriverError::Protocol(msg) if msg.contains("bad/method")));
        assert_eq!(rpc.pending_count(), 0);
    }

    #[tokio::test]
    async fn timeout_write_error_fail_all_and_cancellation_clean_up_table() {
        let rpc = Arc::new(RpcCorrelator::new());

        let write_err = rpc
            .call("write/fail", Duration::from_secs(1), |_id| async {
                Err(DriverError::ProcessExited("pipe broken".into()))
            })
            .await
            .expect_err("write failure");
        assert!(matches!(write_err, DriverError::ProcessExited(_)));
        assert_eq!(rpc.pending_count(), 0);

        let timeout_err = rpc
            .call("slow/op", Duration::from_millis(20), |_id| async { Ok(()) })
            .await
            .expect_err("timeout");
        assert!(matches!(timeout_err, DriverError::Timeout(_)));
        assert_eq!(rpc.pending_count(), 0);

        {
            let (_id, pending) = rpc.register_id();
            assert_eq!(rpc.pending_count(), 1);
            drop(pending);
        }
        assert_eq!(rpc.pending_count(), 0);

        let rpc_bg = Arc::clone(&rpc);
        let handle = tokio::spawn(async move {
            rpc_bg
                .call("eof/op", Duration::from_secs(5), |_id| async { Ok(()) })
                .await
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(rpc.pending_count(), 1);
        rpc.fail_all();
        assert_eq!(rpc.pending_count(), 0);
        let exited = handle.await.unwrap().expect_err("exited");
        assert!(matches!(exited, DriverError::ProcessExited(_)));

        // Subsequent calls and registrations after fail_all() fail fast without waiting for timeout.
        assert!(rpc.is_closed());
        let start = std::time::Instant::now();
        let fast_call = rpc
            .call("post/close", Duration::from_secs(30), |_id| async {
                Ok(())
            })
            .await
            .expect_err("closed call must fail fast");
        assert!(matches!(fast_call, DriverError::ProcessExited(_)));
        let (_, fast_pending) = rpc.register_id();
        let fast_wait = fast_pending
            .wait("post/close-reg", Duration::from_secs(30))
            .await
            .expect_err("closed registration must fail fast");
        assert!(matches!(fast_wait, DriverError::ProcessExited(_)));
        assert_eq!(rpc.pending_count(), 0);
        assert!(start.elapsed() < Duration::from_millis(500));
    }
}
