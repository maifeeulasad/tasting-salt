//! API-key authentication middleware for `salt-server`.
//!
//! Accepts either `Authorization: Bearer <key>` or `X-Api-Key: <key>`. Keys are
//! loaded from the `SALT_API_KEYS` env var (comma-separated) or configured via
//! [`ApiKeys::from_iter`]. When the key set is empty, requests pass through —
//! this preserves backwards compatibility and local-dev ergonomics while letting
//! hosted deployments opt in by setting the env var.

use axum::body::Body;
use axum::extract::State;
use axum::http::{Request, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::json;
use std::collections::HashSet;
use std::sync::Arc;

/// Immutable set of accepted API keys, shared across request handlers.
#[derive(Debug, Clone, Default)]
pub struct ApiKeys {
    keys: Arc<HashSet<String>>,
}

impl ApiKeys {
    /// Build from an iterator; ignores empty strings.
    #[allow(clippy::should_implement_trait)]
    pub fn from_iter<I, S>(iter: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let keys: HashSet<String> = iter
            .into_iter()
            .map(Into::into)
            .filter(|k| !k.is_empty())
            .collect();
        Self { keys: Arc::new(keys) }
    }

    /// Parse comma-separated keys from a string (e.g. the `SALT_API_KEYS` env var).
    pub fn from_env_string(raw: &str) -> Self {
        Self::from_iter(raw.split(',').map(|s| s.trim().to_string()))
    }

    /// Read `SALT_API_KEYS` from the process environment; empty when unset.
    pub fn from_env() -> Self {
        std::env::var("SALT_API_KEYS")
            .map(|v| Self::from_env_string(&v))
            .unwrap_or_default()
    }

    /// `true` when no keys are configured — middleware is a pass-through.
    pub fn is_disabled(&self) -> bool {
        self.keys.is_empty()
    }

    fn is_valid(&self, candidate: &str) -> bool {
        self.keys.contains(candidate)
    }
}

fn extract_presented_key(req: &Request<Body>) -> Option<String> {
    if let Some(v) = req.headers().get("x-api-key").and_then(|h| h.to_str().ok()) {
        return Some(v.trim().to_string());
    }
    let auth = req.headers().get("authorization").and_then(|h| h.to_str().ok())?;
    auth.strip_prefix("Bearer ")
        .or_else(|| auth.strip_prefix("bearer "))
        .map(|s| s.trim().to_string())
}

fn unauthorized(reason: &str) -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({
            "code": "TS-1401",
            "error": reason,
        })),
    )
        .into_response()
}

/// Axum middleware verifying the presented API key against [`ApiKeys`].
pub async fn require_api_key(
    State(keys): State<ApiKeys>,
    req: Request<Body>,
    next: Next,
) -> Response {
    if keys.is_disabled() {
        return next.run(req).await;
    }
    let path = req.uri().path();
    // `/health` must stay reachable for load balancers.
    if path == "/health" {
        return next.run(req).await;
    }
    match extract_presented_key(&req) {
        Some(k) if keys.is_valid(&k) => next.run(req).await,
        Some(_) => unauthorized("invalid api key"),
        None => unauthorized("missing api key"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_env_disables_auth() {
        let keys = ApiKeys::from_env_string("");
        assert!(keys.is_disabled());
    }

    #[test]
    fn comma_separated_parses() {
        let keys = ApiKeys::from_env_string("one, two ,three");
        assert!(!keys.is_disabled());
        assert!(keys.is_valid("one"));
        assert!(keys.is_valid("two"));
        assert!(keys.is_valid("three"));
        assert!(!keys.is_valid("four"));
    }
}
