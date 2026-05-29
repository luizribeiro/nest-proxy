//! Axum handler that translates between the device and upstream NLE.

use crate::logging::{
    log_request, log_response, log_response_streaming_start, log_stream_chunk, DropLoggingStream,
};
use crate::state::{self, BucketState};
use crate::transforms::{transform_put_response, transform_subscribe_request, TransformMode};
use axum::{
    body::Body,
    extract::{Request, State},
    http::{HeaderMap, HeaderValue, StatusCode},
    response::Response,
};
use futures_util::StreamExt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tracing::error;

static REQ_SEQ: AtomicU64 = AtomicU64::new(0);

/// Caps upstream subscribe timeouts. The device's IMMEDIATE-mode subscribe
/// times out client-side at ~8s; capping our upstream at 10s prevents
/// server-side held connections from accumulating (each stale one silently
/// swallows a push from NLE's notify_all_subscribers). 2s slack lets NLE
/// actually push within the device window before we tear down.
const SUBSCRIBE_UPSTREAM_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone)]
pub struct AppState {
    pub upstream: String,
    pub client: reqwest::Client,
    pub transform: TransformMode,
    pub bucket_state: BucketState,
}

pub async fn handler(
    State(state): State<AppState>,
    req: Request,
) -> Result<Response<Body>, StatusCode> {
    let id = REQ_SEQ.fetch_add(1, Ordering::Relaxed);
    let started = Instant::now();
    let method = req.method().clone();
    let uri = req.uri().clone();
    let req_headers = req.headers().clone();

    let body_bytes = match axum::body::to_bytes(req.into_body(), 16 * 1024 * 1024).await {
        Ok(b) => b,
        Err(e) => {
            error!("[{id:04}] failed to read request body: {e}");
            return Err(StatusCode::BAD_REQUEST);
        }
    };

    log_request(id, &method, &uri, &req_headers, &body_bytes);

    let body_to_send =
        transform_subscribe_request(id, uri.path(), &body_bytes, &state.bucket_state);

    let url = format!("{}{}", state.upstream, uri);
    let is_subscribe = is_subscribe_path(uri.path());

    let mut req_builder = state.client.request(method, &url);
    if is_subscribe {
        req_builder = req_builder.timeout(SUBSCRIBE_UPSTREAM_TIMEOUT);
    }
    for (name, value) in req_headers.iter() {
        if is_hop_by_hop_request_header(name.as_str()) {
            continue;
        }
        req_builder = req_builder.header(name.as_str(), value);
    }

    let upstream_resp = match req_builder.body(body_to_send.to_vec()).send().await {
        Ok(r) => r,
        Err(e) => {
            error!("[{id:04}] upstream request failed: {e}");
            return Err(StatusCode::BAD_GATEWAY);
        }
    };

    let status = upstream_resp.status();
    let mut resp_headers = upstream_resp.headers().clone();
    apply_header_overrides(&mut resp_headers);

    if is_subscribe {
        return build_streaming_response(id, started, status, resp_headers, upstream_resp);
    }

    let resp_bytes = match upstream_resp.bytes().await {
        Ok(b) => b,
        Err(e) => {
            error!("[{id:04}] failed to read upstream response: {e}");
            return Err(StatusCode::BAD_GATEWAY);
        }
    };

    state::record_bucket_state(uri.path(), &resp_bytes, &state.bucket_state);
    let body_out = transform_put_response(id, state.transform, uri.path(), &resp_bytes);
    log_response(id, status, started.elapsed().as_millis(), &resp_headers, &body_out);

    let mut builder = Response::builder().status(status);
    for (name, value) in resp_headers.iter() {
        if is_hop_by_hop_buffered_response_header(name.as_str()) {
            continue;
        }
        builder = builder.header(name.as_str(), value);
    }
    builder
        .body(Body::from(body_out))
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

fn is_subscribe_path(path: &str) -> bool {
    path.starts_with("/nest/transport") && path.ends_with("/subscribe")
}

fn is_hop_by_hop_request_header(name: &str) -> bool {
    matches!(name, "host" | "content-length")
}

/// Headers to strip from the buffered (non-streamed) response. reqwest
/// already sets `content-length` and `transfer-encoding`; passing through
/// duplicates breaks the response.
fn is_hop_by_hop_buffered_response_header(name: &str) -> bool {
    matches!(name, "transfer-encoding" | "content-length")
}

/// Override response headers to reduce device-side latency on cloud→device
/// pushes:
/// - `X-nl-defer-device-window: 0` — don't coalesce outgoing state changes.
/// - `X-nl-suspend-time-max: 60` — wake more often (device is wallplate-
///   powered, battery cost is irrelevant).
fn apply_header_overrides(headers: &mut HeaderMap) {
    if headers.contains_key("x-nl-defer-device-window") {
        headers.insert("x-nl-defer-device-window", HeaderValue::from_static("0"));
    }
    if headers.contains_key("x-nl-suspend-time-max") {
        headers.insert("x-nl-suspend-time-max", HeaderValue::from_static("60"));
    }
}

/// Stream the subscribe response byte-for-byte: NLE's long-poll holds the
/// TCP connection up to ~300s (suspend_time_max) and only writes when a push
/// fires. Buffering would defeat the long-poll — every subscribe would only
/// stay open for milliseconds.
fn build_streaming_response(
    id: u64,
    started: Instant,
    status: StatusCode,
    resp_headers: HeaderMap,
    upstream_resp: reqwest::Response,
) -> Result<Response<Body>, StatusCode> {
    log_response_streaming_start(id, status, started.elapsed().as_millis(), &resp_headers);

    let inner_stream = upstream_resp
        .bytes_stream()
        .inspect(move |chunk| {
            if let Ok(c) = chunk {
                log_stream_chunk(id, c);
            }
        })
        .map(|r| {
            r.map_err(|e| {
                error!("upstream stream error: {e}");
                std::io::Error::other(e)
            })
        });

    let body_stream = DropLoggingStream::new(inner_stream, id, started);

    let mut builder = Response::builder().status(status);
    for (name, value) in resp_headers.iter() {
        if name == "content-length" {
            continue;
        }
        builder = builder.header(name.as_str(), value);
    }
    builder
        .body(Body::from_stream(body_stream))
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

