//! Bounded NDJSON (newline-delimited JSON) reader and writer primitives.

use dolgorae_spi::DriverError;
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::Mutex;

/// Default maximum NDJSON line length (16 MiB).
pub const DEFAULT_MAX_LINE_BYTES: usize = 16 * 1024 * 1024;

/// Bounded line-by-line NDJSON reader over an async stream.
pub struct NdjsonReader<R> {
    reader: BufReader<R>,
    max_line_bytes: usize,
    buf: Vec<u8>,
}

impl<R: AsyncRead + Unpin> NdjsonReader<R> {
    pub fn new(reader: R) -> Self {
        Self::with_max_line_bytes(reader, DEFAULT_MAX_LINE_BYTES)
    }

    pub fn with_max_line_bytes(reader: R, max_line_bytes: usize) -> Self {
        Self {
            reader: BufReader::new(reader),
            max_line_bytes,
            buf: Vec::new(),
        }
    }

    /// Reads one line with `\n` or `\r\n` stripped. Returns `Ok(None)` at clean EOF.
    pub async fn next_line(&mut self) -> Result<Option<String>, DriverError> {
        self.buf.clear();
        let mut saw_any = false;
        let mut saw_lf = false;
        let limit = self.max_line_bytes;

        loop {
            let chunk = self.reader.fill_buf().await?;
            if chunk.is_empty() {
                if !saw_any {
                    return Ok(None);
                }
                break;
            }
            saw_any = true;
            if let Some(nl) = chunk.iter().position(|&b| b == b'\n') {
                let slice = &chunk[..nl];
                // Allow one extra byte for an optional single trailing `\r` before `\n`.
                let overflow = self.buf.len().saturating_add(slice.len()) > limit.saturating_add(1);
                if !overflow {
                    self.buf.extend_from_slice(slice);
                }
                self.reader.consume(nl + 1);
                if overflow {
                    self.buf.clear();
                    return Err(Self::limit_err(limit));
                }
                saw_lf = true;
                break;
            }
            let len = chunk.len();
            if self.buf.len().saturating_add(len) > limit.saturating_add(1) {
                self.reader.consume(len);
                self.drain_to_newline().await?;
                self.buf.clear();
                return Err(Self::limit_err(limit));
            }
            self.buf.extend_from_slice(chunk);
            self.reader.consume(len);
        }

        if saw_lf && self.buf.ends_with(b"\r") {
            self.buf.pop();
        }
        if self.buf.len() > limit {
            self.buf.clear();
            return Err(Self::limit_err(limit));
        }
        String::from_utf8(std::mem::take(&mut self.buf))
            .map(Some)
            .map_err(|e| DriverError::Protocol(format!("invalid utf-8 in ndjson line: {e}")))
    }

    fn limit_err(limit: usize) -> DriverError {
        DriverError::Protocol(format!("ndjson line exceeded {limit} byte limit"))
    }

    async fn drain_to_newline(&mut self) -> Result<(), DriverError> {
        loop {
            let chunk = self.reader.fill_buf().await?;
            if chunk.is_empty() {
                return Ok(());
            }
            if let Some(nl) = chunk.iter().position(|&b| b == b'\n') {
                self.reader.consume(nl + 1);
                return Ok(());
            }
            let len = chunk.len();
            self.reader.consume(len);
        }
    }
}

/// Bounded NDJSON frame writer over an async stream.
pub struct NdjsonWriter<W> {
    writer: W,
    max_line_bytes: usize,
}

impl<W: AsyncWrite + Unpin> NdjsonWriter<W> {
    pub fn new(writer: W) -> Self {
        Self::with_max_line_bytes(writer, DEFAULT_MAX_LINE_BYTES)
    }

    pub fn with_max_line_bytes(writer: W, max_line_bytes: usize) -> Self {
        Self {
            writer,
            max_line_bytes,
        }
    }

    pub async fn write_json(&mut self, value: &Value) -> Result<(), DriverError> {
        let mut bytes = serde_json::to_vec(value)
            .map_err(|e| DriverError::Protocol(format!("json encode: {e}")))?;
        if bytes.len() > self.max_line_bytes {
            return Err(DriverError::Protocol(format!(
                "outgoing ndjson frame exceeded {} byte limit",
                self.max_line_bytes
            )));
        }
        bytes.push(b'\n');
        self.writer.write_all(&bytes).await?;
        self.writer.flush().await?;
        Ok(())
    }

    pub async fn write_line(&mut self, line: &str) -> Result<(), DriverError> {
        if line.contains('\n') || line.contains('\r') {
            return Err(DriverError::Protocol(
                "outgoing ndjson line must not contain raw newlines".into(),
            ));
        }
        if line.len() > self.max_line_bytes {
            return Err(DriverError::Protocol(format!(
                "outgoing ndjson line exceeded {} byte limit",
                self.max_line_bytes
            )));
        }
        self.writer.write_all(line.as_bytes()).await?;
        self.writer.write_all(b"\n").await?;
        self.writer.flush().await?;
        Ok(())
    }
}

/// Thread-safe, closeable wrapper around [`NdjsonWriter`] with non-blocking `try_close()`.
pub struct SharedNdjsonWriter<W> {
    inner: Mutex<Option<NdjsonWriter<W>>>,
    closed_message: String,
}

impl<W: AsyncWrite + Unpin> SharedNdjsonWriter<W> {
    pub fn new(writer: W, closed_message: impl Into<String>) -> Self {
        Self::with_max_line_bytes(writer, DEFAULT_MAX_LINE_BYTES, closed_message)
    }

    /// Creates an already-closed writer (useful for unit tests that do not write to stdin).
    pub fn closed(closed_message: impl Into<String>) -> Self {
        Self {
            inner: Mutex::new(None),
            closed_message: closed_message.into(),
        }
    }

    pub fn with_max_line_bytes(
        writer: W,
        max_line_bytes: usize,
        closed_message: impl Into<String>,
    ) -> Self {
        Self {
            inner: Mutex::new(Some(NdjsonWriter::with_max_line_bytes(
                writer,
                max_line_bytes,
            ))),
            closed_message: closed_message.into(),
        }
    }

    pub async fn write_json(&self, value: &Value) -> Result<(), DriverError> {
        let mut guard = self.inner.lock().await;
        let writer = guard
            .as_mut()
            .ok_or_else(|| DriverError::ProcessExited(self.closed_message.clone()))?;
        writer.write_json(value).await
    }

    pub async fn write_line(&self, line: &str) -> Result<(), DriverError> {
        let mut guard = self.inner.lock().await;
        let writer = guard
            .as_mut()
            .ok_or_else(|| DriverError::ProcessExited(self.closed_message.clone()))?;
        writer.write_line(line).await
    }

    /// Drops the inner writer immediately if uncontended so teardown never deadlocks.
    pub fn try_close(&self) {
        if let Ok(mut guard) = self.inner.try_lock() {
            guard.take();
        }
    }

    pub async fn close(&self) {
        self.inner.lock().await.take();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn reader_handles_lf_crlf_and_trailing_eof_without_newline() {
        let data = b"{\"a\":1}\n{\"b\":2}\r\n{\"c\":3}";
        let mut reader = NdjsonReader::new(&data[..]);

        assert_eq!(
            reader.next_line().await.unwrap().as_deref(),
            Some("{\"a\":1}")
        );
        assert_eq!(
            reader.next_line().await.unwrap().as_deref(),
            Some("{\"b\":2}")
        );
        assert_eq!(
            reader.next_line().await.unwrap().as_deref(),
            Some("{\"c\":3}")
        );
        assert_eq!(reader.next_line().await.unwrap(), None);
    }

    #[tokio::test]
    async fn reader_enforces_max_line_bytes_and_recovers_for_next_line() {
        let data = b"12345678901\n{\"ok\":1}\n";
        let mut reader = NdjsonReader::with_max_line_bytes(&data[..], 8);

        let err = reader
            .next_line()
            .await
            .expect_err("oversize line must fail");
        assert!(matches!(err, DriverError::Protocol(_)));

        let next = reader.next_line().await.expect("next line succeeds");
        assert_eq!(next.as_deref(), Some("{\"ok\":1}"));
    }

    #[tokio::test]
    async fn reader_handles_exact_boundary_with_crlf_split_chunks_and_double_cr() {
        use std::pin::Pin;
        use std::task::{Context, Poll};

        struct ChunkedReader<'a> {
            chunks: &'a [&'a [u8]],
            idx: usize,
        }

        impl AsyncRead for ChunkedReader<'_> {
            fn poll_read(
                mut self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                buf: &mut tokio::io::ReadBuf<'_>,
            ) -> Poll<std::io::Result<()>> {
                if self.idx < self.chunks.len() {
                    let c = self.chunks[self.idx];
                    self.idx += 1;
                    buf.put_slice(c);
                }
                Poll::Ready(Ok(()))
            }
        }

        // Exact-limit CRLF split right between `\r` and `\n`, followed by `abc\r\r\n` and a 9-byte line.
        let split = ChunkedReader {
            chunks: &[b"12345678\r", b"\n", b"abc\r\r\n", b"123456789\n"],
            idx: 0,
        };
        let mut reader = NdjsonReader::with_max_line_bytes(split, 8);
        assert_eq!(
            reader.next_line().await.unwrap().as_deref(),
            Some("12345678")
        );
        // Strips only one trailing `\r` from `abc\r\r\n`, preserving `abc\r`.
        assert_eq!(reader.next_line().await.unwrap().as_deref(), Some("abc\r"));
        let err = reader.next_line().await.expect_err("9-byte line must fail");
        assert!(matches!(err, DriverError::Protocol(_)));
        assert_eq!(reader.next_line().await.unwrap(), None);
    }

    #[tokio::test]
    async fn reader_rejects_invalid_utf8() {
        let data: &[u8] = &[0xff, 0xfe, b'\n'];
        let mut reader = NdjsonReader::new(data);
        let err = reader
            .next_line()
            .await
            .expect_err("invalid utf-8 must fail");
        assert!(matches!(err, DriverError::Protocol(_)));
    }

    #[tokio::test]
    async fn writer_encodes_json_enforces_limit_and_reports_closed() {
        let mut sink = Vec::new();
        {
            let mut writer = NdjsonWriter::with_max_line_bytes(&mut sink, 24);
            writer
                .write_json(&json!({"ok": true}))
                .await
                .expect("write");

            let err = writer
                .write_json(&json!({"msg": "way too long for twenty four bytes"}))
                .await
                .expect_err("oversize write must fail");
            assert!(matches!(err, DriverError::Protocol(_)));

            let newline_err = writer
                .write_line("line1\nline2")
                .await
                .expect_err("embedded newline must fail");
            assert!(matches!(newline_err, DriverError::Protocol(_)));
        }
        assert_eq!(String::from_utf8(sink).unwrap(), "{\"ok\":true}\n");

        let shared = SharedNdjsonWriter::new(Vec::<u8>::new(), "pipe closed");
        shared.write_json(&json!({"k": 1})).await.expect("write");
        shared.try_close();
        let closed = shared
            .write_json(&json!({"k": 2}))
            .await
            .expect_err("write after close must fail");
        assert!(matches!(closed, DriverError::ProcessExited(msg) if msg == "pipe closed"));
    }

    #[tokio::test]
    #[ignore = "deploy-tier"]
    async fn deploy_ndjson_max_line_boundary_stress() {
        let overhead = r#"{"p":""}"#.len();
        let exact_payload_len = DEFAULT_MAX_LINE_BYTES - overhead;
        let mut stream = Vec::with_capacity(DEFAULT_MAX_LINE_BYTES * 2 + 32);
        stream.extend_from_slice(br#"{"p":""#);
        stream.resize(stream.len() + exact_payload_len, b'a');
        stream.extend_from_slice(b"\"}\r\n");

        stream.extend_from_slice(br#"{"p":""#);
        stream.resize(stream.len() + exact_payload_len + 1, b'b');
        stream.extend_from_slice(b"\"}\n");
        stream.extend_from_slice(b"{\"ok\":true}\n");

        let mut reader = NdjsonReader::new(&stream[..]);
        let exact = reader
            .next_line()
            .await
            .expect("exact DEFAULT_MAX_LINE_BYTES line succeeds")
            .expect("expected line");
        assert_eq!(exact.len(), DEFAULT_MAX_LINE_BYTES);

        let err = reader
            .next_line()
            .await
            .expect_err("DEFAULT_MAX_LINE_BYTES + 1 line must fail");
        assert!(matches!(err, DriverError::Protocol(_)));

        let recovered = reader
            .next_line()
            .await
            .expect("reader recovers after oversized line")
            .expect("expected trailing line");
        assert_eq!(recovered, "{\"ok\":true}");
        assert_eq!(reader.next_line().await.unwrap(), None);
    }
}
