//! Per-workspace token-bucket rate limiting for `salt-server`.
//!
//! Each `/api/v1/workspaces/{ws}/...` request consumes one token from that
//! workspace's bucket. Buckets refill continuously at `rate_per_min / 60` tokens
//! per second up to `burst` tokens. Routes outside the workspace tree (`/health`,
//! `/api/v1/runs/{id}/events`, `/hooks/...`) are not rate-limited.
//!
//! State is in-process — fine for a single-node server. A hosted multi-node
//! deployment would swap this for a Redis-backed bucket, but the middleware
//! shape stays the same.

use axum::body::Body;
use axum::extract::State;
use axum::http::{Request, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::json;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

/// Immutable rate-limit configuration.
#[derive(Debug, Clone, Copy)]
pub struct RateLimitConfig {
    /// Sustained rate in requests per minute. `0` disables rate limiting.
    pub per_minute: u32,
    /// Maximum burst size (bucket capacity). Falls back to `per_minute` if 0.
    pub burst: u32,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self { per_minute: 0, burst: 0 }
    }
}

impl RateLimitConfig {
    /// Read `SALT_RATE_LIMIT_PER_MIN` (and optionally `SALT_RATE_LIMIT_BURST`).
    pub fn from_env() -> Self {
        let per_minute = std::env::var("SALT_RATE_LIMIT_PER_MIN")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        let burst = std::env::var("SALT_RATE_LIMIT_BURST")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(per_minute);
        Self { per_minute, burst }
    }

    pub fn is_disabled(&self) -> bool {
        self.per_minute == 0
    }

    fn capacity(&self) -> f64 {
        if self.burst == 0 {
            self.per_minute as f64
        } else {
            self.burst as f64
        }
    }

    fn refill_per_sec(&self) -> f64 {
        self.per_minute as f64 / 60.0
    }
}

#[derive(Debug, Clone, Copy)]
struct Bucket {
    tokens: f64,
    last_refill: Instant,
}

/// Shared per-workspace rate-limit state.
#[derive(Clone)]
pub struct RateLimiter {
    cfg: RateLimitConfig,
    buckets: Arc<Mutex<HashMap<String, Bucket>>>,
}

impl RateLimiter {
    pub fn new(cfg: RateLimitConfig) -> Self {
        Self {
            cfg,
            buckets: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn is_disabled(&self) -> bool {
        self.cfg.is_disabled()
    }

    /// Try to consume one token for `workspace_id`. Returns `true` on success,
    /// `false` when the bucket is empty.
    pub fn try_acquire(&self, workspace_id: &str) -> bool {
        if self.cfg.is_disabled() {
            return true;
        }
        let now = Instant::now();
        let mut buckets = self.buckets.lock().expect("lock buckets");
        let cap = self.cfg.capacity();
        let refill = self.cfg.refill_per_sec();
        let bucket = buckets.entry(workspace_id.to_string()).or_insert(Bucket {
            tokens: cap,
            last_refill: now,
        });
        let elapsed = now.duration_since(bucket.last_refill).as_secs_f64();
        bucket.tokens = (bucket.tokens + elapsed * refill).min(cap);
        bucket.last_refill = now;
        if bucket.tokens >= 1.0 {
            bucket.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

const WS_PREFIX: &str = "/api/v1/workspaces/";

fn extract_workspace(path: &str) -> Option<&str> {
    let rest = path.strip_prefix(WS_PREFIX)?;
    let end = rest.find('/').unwrap_or(rest.len());
    let ws = &rest[..end];
    if ws.is_empty() {
        None
    } else {
        Some(ws)
    }
}

fn too_many(ws: &str) -> Response {
    (
        StatusCode::TOO_MANY_REQUESTS,
        Json(json!({
            "code": "TS-1429",
            "error": format!("rate limit exceeded for workspace `{ws}`"),
        })),
    )
        .into_response()
}

/// Middleware enforcing [`RateLimiter`] on workspace-scoped routes.
pub async fn enforce_rate_limit(
    State(limiter): State<RateLimiter>,
    req: Request<Body>,
    next: Next,
) -> Response {
    if limiter.is_disabled() {
        return next.run(req).await;
    }
    if let Some(ws) = extract_workspace(req.uri().path()) {
        if !limiter.try_acquire(ws) {
            return too_many(ws);
        }
    }
    next.run(req).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disabled_config_allows_everything() {
        let rl = RateLimiter::new(RateLimitConfig::default());
        for _ in 0..1_000 {
            assert!(rl.try_acquire("ws"));
        }
    }

    #[test]
    fn burst_then_refuses() {
        let rl = RateLimiter::new(RateLimitConfig {
            per_minute: 60,
            burst: 3,
        });
        assert!(rl.try_acquire("ws"));
        assert!(rl.try_acquire("ws"));
        assert!(rl.try_acquire("ws"));
        assert!(!rl.try_acquire("ws"));
    }

    #[test]
    fn workspaces_are_isolated() {
        let rl = RateLimiter::new(RateLimitConfig {
            per_minute: 60,
            burst: 1,
        });
        assert!(rl.try_acquire("a"));
        assert!(!rl.try_acquire("a"));
        assert!(rl.try_acquire("b"));
    }

    #[test]
    fn extract_workspace_parses() {
        assert_eq!(extract_workspace("/api/v1/workspaces/acme/runs"), Some("acme"));
        assert_eq!(extract_workspace("/api/v1/workspaces/acme"), Some("acme"));
        assert_eq!(extract_workspace("/health"), None);
        assert_eq!(extract_workspace("/api/v1/runs/x/events"), None);
    }
}
