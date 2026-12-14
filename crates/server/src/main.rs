//! Binary entrypoint for `salt-server`.

use salt_core::{ReqwestExecutor, SsrfPolicyEnforcer};
use salt_server::{
    auth::ApiKeys,
    build_router_with_middleware,
    ratelimit::{RateLimitConfig, RateLimiter},
    AppState,
};
use salt_storage::FsStorage;
use std::net::SocketAddr;
use std::sync::Arc;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let port: u16 = std::env::var("PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(8080);

    // Hosted mode always enforces SSRF protection.
    let http = Arc::new(ReqwestExecutor::new(Arc::new(SsrfPolicyEnforcer)));
    let keys = ApiKeys::from_env();
    if keys.is_disabled() {
        tracing::warn!("SALT_API_KEYS not set — server accepting unauthenticated requests");
    } else {
        tracing::info!("api key authentication enabled");
    }
    let limiter = RateLimiter::new(RateLimitConfig::from_env());
    if limiter.is_disabled() {
        tracing::info!("rate limiting disabled (set SALT_RATE_LIMIT_PER_MIN to enable)");
    } else {
        tracing::info!("rate limiting enabled per workspace");
    }

    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("bind listener");

    #[cfg(feature = "postgres")]
    if let Ok(db_url) = std::env::var("SALT_DATABASE_URL") {
        tracing::info!("connecting to postgres at {}", redact_url(&db_url));
        let pg = salt_storage::postgres::PostgresStorage::connect(&db_url)
            .await
            .expect("connect postgres");
        pg.migrate().await.expect("migrate postgres");
        let app = build_router_with_middleware(
            Arc::new(AppState::new(http, Arc::new(pg))),
            keys,
            limiter,
        );
        tracing::info!("salt-server listening on {addr} (postgres)");
        axum::serve(listener, app).await.expect("serve");
        return;
    }

    let state_dir = std::env::var("SALT_STATE_DIR").unwrap_or_else(|_| ".salt-server".into());
    let storage = Arc::new(FsStorage::new(state_dir));
    let app = build_router_with_middleware(Arc::new(AppState::new(http, storage)), keys, limiter);
    tracing::info!("salt-server listening on {addr} (fs)");
    axum::serve(listener, app).await.expect("serve");
}

#[cfg(feature = "postgres")]
fn redact_url(url: &str) -> String {
    // Strip `user:pass@` so credentials don't land in logs.
    if let Some((scheme, rest)) = url.split_once("://") {
        if let Some((_, host)) = rest.split_once('@') {
            return format!("{scheme}://***@{host}");
        }
    }
    url.to_string()
}
