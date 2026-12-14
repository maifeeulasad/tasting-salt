//! Request-tracing middleware for `salt-server`.
//!
//! Attaches a per-request `trace_id` (ULID) and logs the method, path, status
//! and latency around every handler. The trace id is echoed back as the
//! `X-Trace-Id` response header so clients and downstream systems can correlate
//! logs. Step 10 of the design doc calls for this before OpenTelemetry — this
//! keeps it stdlib-only and free of extra crates while giving every request an
//! id you can grep for in `tracing-subscriber` output.

use axum::body::Body;
use axum::http::{HeaderValue, Request};
use axum::middleware::Next;
use axum::response::Response;
use std::time::Instant;
use ulid::Ulid;

/// Incoming header name accepted for propagated trace ids.
pub const TRACE_HEADER: &str = "x-trace-id";

/// Middleware recording request/response spans and setting `X-Trace-Id`.
pub async fn trace_requests(mut req: Request<Body>, next: Next) -> Response {
    let trace_id = req
        .headers()
        .get(TRACE_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string())
        .unwrap_or_else(|| Ulid::new().to_string());
    // Make the id visible to downstream extractors (handlers can pull it off
    // the request if they want to log their own spans).
    req.headers_mut().insert(
        TRACE_HEADER,
        HeaderValue::from_str(&trace_id).unwrap_or_else(|_| HeaderValue::from_static("invalid")),
    );

    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let started = Instant::now();

    let mut response = next.run(req).await;
    let status = response.status().as_u16();
    let latency_ms = started.elapsed().as_millis();

    tracing::info!(
        trace_id = %trace_id,
        method = %method,
        path = %path,
        status,
        latency_ms,
        "request",
    );

    if let Ok(val) = HeaderValue::from_str(&trace_id) {
        response.headers_mut().insert(TRACE_HEADER, val);
    }
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::routing::get;
    use axum::Router;
    use tower::ServiceExt;

    #[tokio::test]
    async fn trace_id_is_set_when_missing() {
        let app = Router::new()
            .route("/ping", get(|| async { "pong" }))
            .layer(axum::middleware::from_fn(trace_requests));

        let resp = app
            .oneshot(Request::get("/ping").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let tid = resp.headers().get(TRACE_HEADER).expect("trace id header");
        assert!(!tid.to_str().unwrap().is_empty());
    }

    #[tokio::test]
    async fn trace_id_is_propagated_from_request() {
        let app = Router::new()
            .route("/ping", get(|| async { "pong" }))
            .layer(axum::middleware::from_fn(trace_requests));

        let resp = app
            .oneshot(
                Request::get("/ping")
                    .header(TRACE_HEADER, "caller-supplied-id")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            resp.headers().get(TRACE_HEADER).unwrap(),
            "caller-supplied-id"
        );
    }
}
