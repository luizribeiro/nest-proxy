//! Request/response logging plus the stream wrapper that detects when the
//! downstream device closes the long-poll.

use axum::http::{HeaderMap, HeaderName, Method, StatusCode, Uri};
use bytes::Bytes;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use tracing::info;

/// Set `PROXY_LOG_BODIES=1` to include full request/response body excerpts
/// and per-chunk subscribe traces in the log. Off by default — at steady
/// state these traces are roughly 1.5 MB/min.
pub fn log_bodies_enabled() -> bool {
    std::env::var("PROXY_LOG_BODIES")
        .map(|v| matches!(v.as_str(), "1" | "true" | "yes"))
        .unwrap_or(false)
}

pub fn log_request(id: u64, method: &Method, uri: &Uri, headers: &HeaderMap, body: &Bytes) {
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64();
    info!(
        "[{id:04}] {ts:.3} >>> {method} {} ({} bytes)",
        uri.path_and_query().map(|p| p.as_str()).unwrap_or("/"),
        body.len()
    );
    for (name, value) in interesting_headers(headers) {
        info!("[{id:04}]      H: {name}: {value}");
    }
    if log_bodies_enabled() && !body.is_empty() {
        info!("[{id:04}]      body: {}", truncate_for_log(body, 4096));
    }
}

pub fn log_response(
    id: u64,
    status: StatusCode,
    elapsed_ms: u128,
    headers: &HeaderMap,
    body: &Bytes,
) {
    info!(
        "[{id:04}] <<< {} {} ({} bytes, {}ms)",
        status.as_u16(),
        status.canonical_reason().unwrap_or(""),
        body.len(),
        elapsed_ms
    );
    for (name, value) in interesting_headers(headers) {
        info!("[{id:04}]      H: {name}: {value}");
    }
    if log_bodies_enabled() && !body.is_empty() {
        info!("[{id:04}]      body: {}", truncate_for_log(body, 4096));
    }
}

pub fn log_response_streaming_start(
    id: u64,
    status: StatusCode,
    elapsed_ms: u128,
    headers: &HeaderMap,
) {
    info!(
        "[{id:04}] <<< {} {} (streaming, headers in {}ms)",
        status.as_u16(),
        status.canonical_reason().unwrap_or(""),
        elapsed_ms
    );
    for (name, value) in interesting_headers(headers) {
        info!("[{id:04}]      H: {name}: {value}");
    }
}

pub fn log_stream_chunk(id: u64, chunk: &Bytes) {
    if !log_bodies_enabled() {
        return;
    }
    info!(
        "[{id:04}]      chunk: {} bytes ({})",
        chunk.len(),
        truncate_for_log(chunk, 256)
    );
}

const INTERESTING_HEADER_NAMES: &[&str] = &[
    "content-type",
    "content-length",
    "user-agent",
    "authorization",
    "x-nl-protocol-version",
    "x-nl-session-id",
    "x-nl-device-swversion",
    "x-nl-service-timestamp",
    "x-nl-suspend-time-max",
    "x-nl-defer-device-window",
    "x-nl-disable-defer-window",
    "x-nl-longest-wake",
    "transfer-encoding",
    "location",
];

pub fn interesting_headers(headers: &HeaderMap) -> Vec<(&HeaderName, String)> {
    let mut out = Vec::new();
    for (name, value) in headers.iter() {
        let lower = name.as_str().to_ascii_lowercase();
        if INTERESTING_HEADER_NAMES.iter().any(|h| *h == lower) {
            let s = value.to_str().unwrap_or("<binary>").to_string();
            out.push((name, s));
        }
    }
    out
}

pub fn truncate_for_log(body: &Bytes, max: usize) -> String {
    let s: String = String::from_utf8_lossy(body).into_owned();
    if s.len() <= max {
        return s;
    }
    let mut end = max;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...[{} more bytes]", &s[..end], s.len() - end)
}

/// Wraps a stream so we log when the stream is dropped (which happens when
/// axum sees the client disconnect). On drop, the inner stream is dropped
/// too, which causes reqwest to close the upstream connection — signalling
/// to NLE that this subscriber is gone, so it won't push to a dead
/// connection.
pub struct DropLoggingStream<S> {
    inner: Pin<Box<S>>,
    id: u64,
    started: Instant,
}

impl<S> DropLoggingStream<S> {
    pub fn new(inner: S, id: u64, started: Instant) -> Self {
        Self {
            inner: Box::pin(inner),
            id,
            started,
        }
    }
}

impl<S, B, E> futures_util::Stream for DropLoggingStream<S>
where
    S: futures_util::Stream<Item = Result<B, E>>,
{
    type Item = Result<B, E>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

impl<S> Drop for DropLoggingStream<S> {
    fn drop(&mut self) {
        let held_ms = self.started.elapsed().as_millis();
        info!(
            "[{:04}]      stream-drop: held {held_ms}ms (upstream now closed)",
            self.id
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncate_short_returns_as_is() {
        let b = Bytes::from("hello");
        assert_eq!(truncate_for_log(&b, 10), "hello");
    }

    #[test]
    fn truncate_long_returns_with_suffix() {
        let b = Bytes::from("hello world this is long");
        let out = truncate_for_log(&b, 5);
        assert!(out.starts_with("hello"));
        assert!(out.contains("more bytes"));
    }

    #[test]
    fn truncate_at_multibyte_char_boundary_does_not_panic() {
        // "é" is two bytes (0xC3 0xA9). If we truncate at byte 1, we'd land
        // mid-character. The function MUST walk back to a boundary.
        let s = "aaéééééé"; // a=1byte; é=2bytes each
        let b = Bytes::from(s.as_bytes().to_vec());
        // pick a max that lands inside a multi-byte char
        let out = truncate_for_log(&b, 3);
        // Should not panic; result should start with "aa" or "aaé".
        assert!(out.starts_with("aa"));
        assert!(out.contains("more bytes"));
    }

    #[test]
    fn truncate_empty_input() {
        let b = Bytes::new();
        assert_eq!(truncate_for_log(&b, 10), "");
    }

    #[test]
    fn truncate_max_zero_walks_back_to_empty_prefix() {
        let b = Bytes::from("éé");
        let out = truncate_for_log(&b, 0);
        assert!(out.contains("more bytes"));
    }
}
