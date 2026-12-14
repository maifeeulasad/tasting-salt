//! Axum HTTP + SSE cloud service (`salt-server`) for Tasting Salt.
//!
//! Exposes workspace-scoped collection/workflow authoring, run triggering,
//! live SSE event streaming, and ephemeral webhook reception.

pub mod auth;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures::stream::{self, Stream};
use indexmap::IndexMap;
use salt_core::{
    DefaultAssertionEvaluator, EnvSecretStore, HttpExecutor, RedactingSecretStore, SecretRedactor,
    SecretStore,
};
use salt_error::SaltError;
use salt_executor::{EventSink, InMemoryWebhookBus, RedactingEventSink, WebhookBus};
use salt_expr::{RhaiEngine, ScriptEngine};
use salt_model::{Collection, RunEvent, RunId, RunResult, Workflow};
use salt_runner::Runner;
use salt_storage::Storage;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::{Arc, RwLock};
use tokio::sync::broadcast;

/// Shared server state parameterized over [`HttpExecutor`] and [`Storage`].
pub struct AppState<H: HttpExecutor + 'static, S: Storage + 'static> {
    pub http: Arc<H>,
    pub storage: Arc<S>,
    pub engine: Arc<dyn ScriptEngine>,
    pub secrets: Arc<dyn SecretStore>,
    pub channels: RwLock<HashMap<String, broadcast::Sender<RunEvent>>>,
    pub webhook_bus: Arc<InMemoryWebhookBus>,
}

impl<H: HttpExecutor + 'static, S: Storage + 'static> AppState<H, S> {
    /// Creates a new [`AppState`] with default [`RhaiEngine`] and [`EnvSecretStore`].
    pub fn new(http: Arc<H>, storage: Arc<S>) -> Self {
        Self {
            http,
            storage,
            engine: Arc::new(RhaiEngine::new()),
            secrets: Arc::new(EnvSecretStore),
            channels: RwLock::new(HashMap::new()),
            webhook_bus: Arc::new(InMemoryWebhookBus::new()),
        }
    }

    fn channel_for(&self, run_id: &str) -> broadcast::Sender<RunEvent> {
        if let Ok(guard) = self.channels.read() {
            if let Some(tx) = guard.get(run_id) {
                return tx.clone();
            }
        }
        let (tx, _) = broadcast::channel(256);
        if let Ok(mut guard) = self.channels.write() {
            guard.insert(run_id.to_string(), tx.clone());
        }
        tx
    }
}

/// Broadcasts [`RunEvent`]s to SSE subscribers.
struct BroadcastSink {
    tx: broadcast::Sender<RunEvent>,
}

impl EventSink for BroadcastSink {
    fn emit(&self, event: &RunEvent) {
        let _ = self.tx.send(event.clone());
    }
}

/// API error wrapper converting [`SaltError`] into structured JSON HTTP responses.
pub struct ApiError(pub SaltError);

impl From<SaltError> for ApiError {
    fn from(value: SaltError) -> Self {
        Self(value)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = match &self.0 {
            SaltError::Config { .. } | SaltError::Validation { .. } | SaltError::Expression { .. } => {
                StatusCode::BAD_REQUEST
            }
            SaltError::Policy { .. } => StatusCode::FORBIDDEN,
            SaltError::Storage { .. } => StatusCode::NOT_FOUND,
            SaltError::Network { .. } => StatusCode::BAD_GATEWAY,
            SaltError::Assertion { .. } => StatusCode::UNPROCESSABLE_ENTITY,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        let body = json!({
            "code": self.0.code().0,
            "error": self.0.to_string(),
        });
        (status, Json(body)).into_response()
    }
}

/// Request payload for `POST /api/v1/workspaces/{ws}/runs`.
#[derive(Debug, Deserialize)]
pub struct TriggerRunRequest {
    pub yaml: String,
    #[serde(default)]
    pub env: Option<String>,
    #[serde(default)]
    pub inputs: IndexMap<String, Value>,
}

/// Response payload for `POST /api/v1/workspaces/{ws}/runs`.
#[derive(Debug, Serialize, Deserialize)]
pub struct TriggerRunResponse {
    pub run_id: RunId,
    pub status: salt_model::RunStatus,
}

/// Builds the Axum [`Router`] for `salt-server` with no authentication.
pub fn build_router<H: HttpExecutor + 'static, S: Storage + 'static>(
    state: Arc<AppState<H, S>>,
) -> Router {
    build_router_with_auth(state, auth::ApiKeys::default())
}

/// Builds the Axum [`Router`] with an [`auth::ApiKeys`] middleware layer.
///
/// When `keys` is empty, requests pass through unchanged. When populated,
/// every route except `/health` requires `Authorization: Bearer <key>` or
/// `X-Api-Key: <key>`.
pub fn build_router_with_auth<H: HttpExecutor + 'static, S: Storage + 'static>(
    state: Arc<AppState<H, S>>,
    keys: auth::ApiKeys,
) -> Router {
    Router::new()
        .route("/health", get(health))
        .route(
            "/api/v1/workspaces/{ws}/collections",
            post(save_collection::<H, S>),
        )
        .route(
            "/api/v1/workspaces/{ws}/collections/{name}",
            get(load_collection::<H, S>),
        )
        .route(
            "/api/v1/workspaces/{ws}/workflows",
            post(save_workflow::<H, S>),
        )
        .route(
            "/api/v1/workspaces/{ws}/workflows/{id}",
            get(load_workflow::<H, S>),
        )
        .route("/api/v1/workspaces/{ws}/runs", post(trigger_run::<H, S>))
        .route(
            "/api/v1/workspaces/{ws}/runs/{run_id}",
            get(get_run::<H, S>),
        )
        .route("/api/v1/runs/{run_id}/events", get(stream_run_events::<H, S>))
        .route("/hooks/{run_id}/{step_id}", post(receive_webhook::<H, S>))
        .layer(axum::middleware::from_fn_with_state(
            keys,
            auth::require_api_key,
        ))
        .with_state(state)
}

async fn health() -> Json<Value> {
    Json(json!({ "status": "ok", "service": "salt-server" }))
}

async fn save_collection<H: HttpExecutor + 'static, S: Storage + 'static>(
    State(state): State<Arc<AppState<H, S>>>,
    Path(ws): Path<String>,
    Json(col): Json<Collection>,
) -> std::result::Result<(StatusCode, Json<Collection>), ApiError> {
    state.storage.save_collection(&ws, &col).await?;
    Ok((StatusCode::CREATED, Json(col)))
}

async fn load_collection<H: HttpExecutor + 'static, S: Storage + 'static>(
    State(state): State<Arc<AppState<H, S>>>,
    Path((ws, name)): Path<(String, String)>,
) -> std::result::Result<Json<Collection>, ApiError> {
    let col = state.storage.load_collection(&ws, &name).await?;
    Ok(Json(col))
}

async fn save_workflow<H: HttpExecutor + 'static, S: Storage + 'static>(
    State(state): State<Arc<AppState<H, S>>>,
    Path(ws): Path<String>,
    Json(wf): Json<Workflow>,
) -> std::result::Result<(StatusCode, Json<Workflow>), ApiError> {
    // Validate workflow before persisting.
    salt_workflow::WorkflowIr::compile(&wf, &*state.engine)?;
    state.storage.save_workflow(&ws, &wf).await?;
    Ok((StatusCode::CREATED, Json(wf)))
}

async fn load_workflow<H: HttpExecutor + 'static, S: Storage + 'static>(
    State(state): State<Arc<AppState<H, S>>>,
    Path((ws, id)): Path<(String, String)>,
) -> std::result::Result<Json<Workflow>, ApiError> {
    let wf = state.storage.load_workflow(&ws, &id).await?;
    Ok(Json(wf))
}

async fn trigger_run<H: HttpExecutor + 'static, S: Storage + 'static>(
    State(state): State<Arc<AppState<H, S>>>,
    Path(ws): Path<String>,
    Json(req): Json<TriggerRunRequest>,
) -> std::result::Result<(StatusCode, Json<TriggerRunResponse>), ApiError> {
    let redactor = Arc::new(SecretRedactor::new());
    let secrets = Arc::new(RedactingSecretStore::new(
        Arc::clone(&state.secrets),
        redactor.clone(),
    ));
    let channel_key = format!("{ws}:latest");
    let tx = state.channel_for(&channel_key);
    let sink = Arc::new(RedactingEventSink::new(
        Arc::new(BroadcastSink { tx }),
        redactor,
    ));

    let runner = Runner::new(
        Arc::clone(&state.http),
        Arc::clone(&state.storage),
        Arc::clone(&state.engine),
        secrets,
        Arc::new(DefaultAssertionEvaluator::new(Arc::clone(&state.engine))),
        sink,
        ws,
    );

    let result = runner
        .run_yaml(&req.yaml, req.env.as_deref(), &req.inputs)
        .await?;

    Ok((
        StatusCode::ACCEPTED,
        Json(TriggerRunResponse {
            run_id: result.run_id,
            status: result.status,
        }),
    ))
}

async fn get_run<H: HttpExecutor + 'static, S: Storage + 'static>(
    State(state): State<Arc<AppState<H, S>>>,
    Path((ws, run_id)): Path<(String, String)>,
) -> std::result::Result<Json<RunResult>, ApiError> {
    let run = state.storage.load_run(&ws, &RunId(run_id)).await?;
    Ok(Json(run))
}

async fn stream_run_events<H: HttpExecutor + 'static, S: Storage + 'static>(
    State(state): State<Arc<AppState<H, S>>>,
    Path(run_id): Path<String>,
) -> Sse<impl Stream<Item = std::result::Result<Event, Infallible>>> {
    let rx = state.channel_for(&run_id).subscribe();
    let s = stream::unfold(rx, |mut rx| async move {
        match rx.recv().await {
            Ok(ev) => {
                let data = serde_json::to_string(&ev).unwrap_or_else(|_| "{}".to_string());
                Some((Ok(Event::default().data(data)), rx))
            }
            Err(_) => None,
        }
    });
    Sse::new(s).keep_alive(KeepAlive::default())
}

async fn receive_webhook<H: HttpExecutor + 'static, S: Storage + 'static>(
    State(state): State<Arc<AppState<H, S>>>,
    Path((run_id, step_id)): Path<(String, String)>,
    Json(payload): Json<Value>,
) -> (StatusCode, Json<Value>) {
    state.webhook_bus.publish(&run_id, &step_id, payload).await;
    (
        StatusCode::ACCEPTED,
        Json(json!({ "accepted": true, "run_id": run_id, "step_id": step_id })),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use salt_core::MockHttpExecutor;
    use salt_model::RawResponse;
    use salt_storage::InMemoryStorage;
    use tower::ServiceExt;

    #[tokio::test]
    async fn server_health_and_run_lifecycle() {
        let mock = Arc::new(MockHttpExecutor::new());
        mock.push_response(RawResponse {
            status: 200,
            headers: IndexMap::new(),
            body: r#"{"ok":true}"#.into(),
            latency_ms: 4,
        });
        let storage = Arc::new(InMemoryStorage::new());
        let app = build_router(Arc::new(AppState::new(mock, storage)));

        let health_resp = app
            .clone()
            .oneshot(Request::get("/health").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(health_resp.status(), StatusCode::OK);

        let trigger_body = json!({
            "yaml": "api_version: salt/v1\nkind: Collection\nname: Smoke\nrequests:\n  - id: ping\n    method: GET\n    url: https://example.com/ping\n    assertions:\n      - status: 200\n"
        });
        let run_resp = app
            .clone()
            .oneshot(
                Request::post("/api/v1/workspaces/acme/runs")
                    .header("content-type", "application/json")
                    .body(Body::from(trigger_body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(run_resp.status(), StatusCode::ACCEPTED);
    }

    #[tokio::test]
    async fn api_key_middleware_rejects_without_key() {
        let mock = Arc::new(MockHttpExecutor::new());
        let storage = Arc::new(InMemoryStorage::new());
        let keys = auth::ApiKeys::from_env_string("secret-123");
        let app = build_router_with_auth(Arc::new(AppState::new(mock, storage)), keys);

        // /health is always reachable
        let h = app
            .clone()
            .oneshot(Request::get("/health").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(h.status(), StatusCode::OK);

        // trigger without key → 401
        let resp = app
            .clone()
            .oneshot(
                Request::post("/api/v1/workspaces/acme/runs")
                    .header("content-type", "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

        // bad key → 401
        let resp = app
            .clone()
            .oneshot(
                Request::post("/api/v1/workspaces/acme/runs")
                    .header("content-type", "application/json")
                    .header("x-api-key", "wrong")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

        // correct Bearer → passes auth (payload is bad JSON → 4xx from handler, not 401)
        let resp = app
            .clone()
            .oneshot(
                Request::post("/api/v1/workspaces/acme/runs")
                    .header("content-type", "application/json")
                    .header("authorization", "Bearer secret-123")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_ne!(resp.status(), StatusCode::UNAUTHORIZED);
    }
}
