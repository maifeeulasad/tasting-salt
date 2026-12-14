//! Binary entrypoint for `salt-server`.

use salt_core::{ReqwestExecutor, SsrfPolicyEnforcer};
use salt_server::{auth::ApiKeys, build_router_with_auth, AppState};
use salt_storage::FsStorage;
use std::net::SocketAddr;
use std::sync::Arc;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let state_dir = std::env::var("SALT_STATE_DIR").unwrap_or_else(|_| ".salt-server".into());
    let port: u16 = std::env::var("PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(8080);

    // Hosted mode always enforces SSRF protection.
    let http = Arc::new(ReqwestExecutor::new(Arc::new(SsrfPolicyEnforcer)));
    let storage = Arc::new(FsStorage::new(state_dir));
    let keys = ApiKeys::from_env();
    if keys.is_disabled() {
        tracing::warn!("SALT_API_KEYS not set — server accepting unauthenticated requests");
    } else {
        tracing::info!("api key authentication enabled");
    }
    let app = build_router_with_auth(Arc::new(AppState::new(http, storage)), keys);

    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    tracing::info!("salt-server listening on {addr}");
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("bind listener");
    axum::serve(listener, app).await.expect("serve");
}
