//! Axum HTTP + SSE cloud service (`salt-server`) for Tasting Salt.
//!
//! Exposes workspace-scoped collection/workflow authoring, run triggering,
//! live SSE event streaming, and ephemeral webhook reception.

pub mod auth;
pub mod ratelimit;
pub mod trace;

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
use salt_error::{Result as SaltResult, SaltError};
use salt_executor::{EventSink, InMemoryWebhookBus, RedactingEventSink, WebhookBus};
use salt_expr::{RhaiEngine, ScriptEngine};
use salt_model::{
    export_openapi, import_openapi, Collection, RunEvent, RunId, RunResult, RunState,
    SecretString, Workflow,
};
use salt_runner::Runner;
use salt_storage::Storage;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use tokio::sync::broadcast;
use tower_http::cors::{Any, CorsLayer};

/// Atomic Prometheus counters for `salt-server`.
#[derive(Debug, Default)]
pub struct ServerMetrics {
    pub runs_total: AtomicU64,
    pub runs_succeeded: AtomicU64,
    pub runs_failed: AtomicU64,
    pub webhooks_received: AtomicU64,
}

/// Shared server state parameterized over [`HttpExecutor`] and [`Storage`].
pub struct AppState<H: HttpExecutor + 'static, S: Storage + 'static> {
    pub http: Arc<H>,
    pub storage: Arc<S>,
    pub engine: Arc<dyn ScriptEngine>,
    pub secrets: Arc<dyn SecretStore>,
    pub channels: RwLock<HashMap<String, broadcast::Sender<RunEvent>>>,
    pub webhook_bus: Arc<InMemoryWebhookBus>,
    /// Maps `(workspace_id, idempotency_key)` to a previously-returned response
    /// so duplicate `POST /runs` submissions with the same `Idempotency-Key`
    /// header return the original `run_id` without re-executing.
    pub idempotency: RwLock<HashMap<(String, String), TriggerRunResponse>>,
    /// Cooperative cancellation flags keyed by `run_id`.
    pub cancellations: RwLock<HashMap<String, tokio::sync::watch::Sender<bool>>>,
    /// Append-only per-run event buffer for `Last-Event-ID` SSE replay.
    pub event_logs: RwLock<HashMap<String, Vec<RunEvent>>>,
    /// Workspace-scoped runtime secrets set via `POST /api/v1/workspaces/{ws}/secrets`.
    pub workspace_secrets: Arc<RwLock<HashMap<(String, String), String>>>,
    /// Prometheus metrics counters.
    pub metrics: ServerMetrics,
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
            idempotency: RwLock::new(HashMap::new()),
            cancellations: RwLock::new(HashMap::new()),
            event_logs: RwLock::new(HashMap::new()),
            workspace_secrets: Arc::new(RwLock::new(HashMap::new())),
            metrics: ServerMetrics::default(),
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
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TriggerRunResponse {
    pub run_id: RunId,
    pub status: salt_model::RunStatus,
}

/// Builds the Axum [`Router`] for `salt-server` with no authentication or rate limiting.
pub fn build_router<H: HttpExecutor + 'static, S: Storage + 'static>(
    state: Arc<AppState<H, S>>,
) -> Router {
    build_router_with_middleware(
        state,
        auth::ApiKeys::default(),
        ratelimit::RateLimiter::new(ratelimit::RateLimitConfig::default()),
    )
}

/// Builds the Axum [`Router`] with an [`auth::ApiKeys`] layer. Rate limiting is disabled.
pub fn build_router_with_auth<H: HttpExecutor + 'static, S: Storage + 'static>(
    state: Arc<AppState<H, S>>,
    keys: auth::ApiKeys,
) -> Router {
    build_router_with_middleware(
        state,
        keys,
        ratelimit::RateLimiter::new(ratelimit::RateLimitConfig::default()),
    )
}

/// Builds the Axum [`Router`] with auth and rate-limiting middleware.
pub fn build_router_with_middleware<H: HttpExecutor + 'static, S: Storage + 'static>(
    state: Arc<AppState<H, S>>,
    keys: auth::ApiKeys,
    limiter: ratelimit::RateLimiter,
) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/metrics", get(prometheus_metrics::<H, S>))
        .route(
            "/api/v1/workspaces/{ws}/collections",
            post(save_collection::<H, S>),
        )
        .route(
            "/api/v1/workspaces/{ws}/collections/{name}",
            get(load_collection::<H, S>),
        )
        .route(
            "/api/v1/workspaces/{ws}/collections/{name}/versions",
            get(list_collection_versions::<H, S>),
        )
        .route(
            "/api/v1/workspaces/{ws}/collections/import/openapi",
            post(import_collection_openapi::<H, S>),
        )
        .route(
            "/api/v1/workspaces/{ws}/collections/{name}/export/openapi",
            get(export_collection_openapi::<H, S>),
        )
        .route(
            "/api/v1/workspaces/{ws}/workflows",
            post(save_workflow::<H, S>),
        )
        .route(
            "/api/v1/workspaces/{ws}/workflows/{id}",
            get(load_workflow::<H, S>),
        )
        .route(
            "/api/v1/workspaces/{ws}/workflows/{id}/versions",
            get(list_workflow_versions::<H, S>),
        )
        .route(
            "/api/v1/workspaces/{ws}/workflows/{id}/mermaid",
            get(workflow_mermaid::<H, S>),
        )
        .route("/api/v1/workspaces/{ws}/runs", post(trigger_run::<H, S>))
        .route(
            "/api/v1/workspaces/{ws}/runs/{run_id}",
            get(get_run::<H, S>),
        )
        .route(
            "/api/v1/workspaces/{ws}/runs/{run_id}/cancel",
            post(cancel_run::<H, S>),
        )
        .route(
            "/api/v1/workspaces/{ws}/runs/{run_id}/steps/{step_id}/context",
            get(get_step_context::<H, S>),
        )
        .route("/api/v1/runs/{run_id}/events", get(stream_run_events::<H, S>))
        .route("/api/v1/workspaces/{ws}/secrets", post(set_secret::<H, S>))
        .route("/hooks/{run_id}/{step_id}", post(receive_webhook::<H, S>))
        .layer(axum::middleware::from_fn_with_state(
            limiter,
            ratelimit::enforce_rate_limit,
        ))
        .layer(axum::middleware::from_fn_with_state(
            keys,
            auth::require_api_key,
        ))
        .layer(axum::middleware::from_fn(trace::trace_requests))
        .layer(
            CorsLayer::new()
                .allow_origin(Any)
                .allow_methods(Any)
                .allow_headers(Any),
        )
        .with_state(state)
}

async fn health() -> Json<Value> {
    Json(json!({ "status": "ok", "service": "salt-server" }))
}

async fn prometheus_metrics<H: HttpExecutor + 'static, S: Storage + 'static>(
    State(state): State<Arc<AppState<H, S>>>,
) -> Response {
    let total = state.metrics.runs_total.load(Ordering::Relaxed);
    let ok = state.metrics.runs_succeeded.load(Ordering::Relaxed);
    let fail = state.metrics.runs_failed.load(Ordering::Relaxed);
    let hooks = state.metrics.webhooks_received.load(Ordering::Relaxed);

    let body = format!(
        "# HELP salt_runs_total Total number of executed runs.\n\
         # TYPE salt_runs_total counter\n\
         salt_runs_total {total}\n\
         # HELP salt_runs_succeeded Total number of succeeded runs.\n\
         # TYPE salt_runs_succeeded counter\n\
         salt_runs_succeeded {ok}\n\
         # HELP salt_runs_failed Total number of failed runs.\n\
         # TYPE salt_runs_failed counter\n\
         salt_runs_failed {fail}\n\
         # HELP salt_webhooks_received_total Total number of webhook callbacks received.\n\
         # TYPE salt_webhooks_received_total counter\n\
         salt_webhooks_received_total {hooks}\n"
    );
    let mut resp = body.into_response();
    resp.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
    );
    resp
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

async fn list_collection_versions<H: HttpExecutor + 'static, S: Storage + 'static>(
    State(state): State<Arc<AppState<H, S>>>,
    Path((ws, name)): Path<(String, String)>,
) -> std::result::Result<Json<Value>, ApiError> {
    let versions = state.storage.list_collection_versions(&ws, &name).await?;
    Ok(Json(json!({ "name": name, "versions": versions })))
}

#[derive(Debug, Deserialize)]
struct ImportOpenapiRequest {
    spec: String,
}

async fn import_collection_openapi<H: HttpExecutor + 'static, S: Storage + 'static>(
    State(state): State<Arc<AppState<H, S>>>,
    Path(ws): Path<String>,
    Json(req): Json<ImportOpenapiRequest>,
) -> std::result::Result<(StatusCode, Json<Collection>), ApiError> {
    let col = import_openapi(&req.spec)?;
    state.storage.save_collection(&ws, &col).await?;
    Ok((StatusCode::CREATED, Json(col)))
}

async fn export_collection_openapi<H: HttpExecutor + 'static, S: Storage + 'static>(
    State(state): State<Arc<AppState<H, S>>>,
    Path((ws, name)): Path<(String, String)>,
) -> std::result::Result<Json<Value>, ApiError> {
    let col = state.storage.load_collection(&ws, &name).await?;
    Ok(Json(export_openapi(&col)))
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

async fn list_workflow_versions<H: HttpExecutor + 'static, S: Storage + 'static>(
    State(state): State<Arc<AppState<H, S>>>,
    Path((ws, id)): Path<(String, String)>,
) -> std::result::Result<Json<Value>, ApiError> {
    let versions = state.storage.list_workflow_versions(&ws, &id).await?;
    Ok(Json(json!({ "id": id, "versions": versions })))
}

async fn workflow_mermaid<H: HttpExecutor + 'static, S: Storage + 'static>(
    State(state): State<Arc<AppState<H, S>>>,
    Path((ws, id)): Path<(String, String)>,
) -> std::result::Result<Response, ApiError> {
    let wf = state.storage.load_workflow(&ws, &id).await?;
    let diagram = salt_workflow::to_mermaid(&wf);
    let mut resp = diagram.into_response();
    resp.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static("text/vnd.mermaid; charset=utf-8"),
    );
    Ok(resp)
}

async fn trigger_run<H: HttpExecutor + 'static, S: Storage + 'static>(
    State(state): State<Arc<AppState<H, S>>>,
    Path(ws): Path<String>,
    headers: axum::http::HeaderMap,
    Json(req): Json<TriggerRunRequest>,
) -> std::result::Result<(StatusCode, Json<TriggerRunResponse>), ApiError> {
    let idem_key = headers
        .get("idempotency-key")
        .and_then(|h| h.to_str().ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    if let Some(key) = idem_key.as_ref() {
        if let Ok(guard) = state.idempotency.read() {
            if let Some(cached) = guard.get(&(ws.clone(), key.clone())) {
                return Ok((StatusCode::ACCEPTED, Json(cached.clone())));
            }
        }
    }

    let redactor = Arc::new(SecretRedactor::new());
    let scoped_secrets: Arc<dyn SecretStore> = Arc::new(WorkspaceSecretStore {
        workspace_id: ws.clone(),
        store: Arc::clone(&state.workspace_secrets),
        fallback: Arc::clone(&state.secrets),
    });
    let secrets = Arc::new(RedactingSecretStore::new(
        scoped_secrets,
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
        ws.clone(),
    );

    let result = runner
        .run_yaml(&req.yaml, req.env.as_deref(), &req.inputs)
        .await?;

    state.metrics.runs_total.fetch_add(1, Ordering::Relaxed);
    if result.is_success() {
        state.metrics.runs_succeeded.fetch_add(1, Ordering::Relaxed);
    } else {
        state.metrics.runs_failed.fetch_add(1, Ordering::Relaxed);
    }

    if let Ok(mut logs) = state.event_logs.write() {
        logs.insert(result.run_id.0.clone(), result.events.clone());
    }

    let response = TriggerRunResponse {
        run_id: result.run_id,
        status: result.status,
    };

    if let Some(key) = idem_key {
        if let Ok(mut guard) = state.idempotency.write() {
            guard.insert((ws, key), response.clone());
        }
    }

    Ok((StatusCode::ACCEPTED, Json(response)))
}

async fn get_run<H: HttpExecutor + 'static, S: Storage + 'static>(
    State(state): State<Arc<AppState<H, S>>>,
    Path((ws, run_id)): Path<(String, String)>,
) -> std::result::Result<Json<RunResult>, ApiError> {
    let run = state.storage.load_run(&ws, &RunId(run_id)).await?;
    Ok(Json(run))
}

async fn cancel_run<H: HttpExecutor + 'static, S: Storage + 'static>(
    State(state): State<Arc<AppState<H, S>>>,
    Path((ws, run_id)): Path<(String, String)>,
) -> std::result::Result<(StatusCode, Json<Value>), ApiError> {
    if let Ok(guard) = state.cancellations.read() {
        if let Some(tx) = guard.get(&run_id) {
            let _ = tx.send(true);
            return Ok((
                StatusCode::ACCEPTED,
                Json(json!({ "run_id": run_id, "canceled": true })),
            ));
        }
    }
    // Verify the run exists in storage if not currently active in memory.
    let _ = state.storage.load_run(&ws, &RunId(run_id.clone())).await?;
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({ "run_id": run_id, "canceled": true })),
    ))
}

async fn get_step_context<H: HttpExecutor + 'static, S: Storage + 'static>(
    State(state): State<Arc<AppState<H, S>>>,
    Path((ws, run_id, step_id)): Path<(String, String, String)>,
) -> std::result::Result<Json<Value>, ApiError> {
    let run = state.storage.load_run(&ws, &RunId(run_id.clone())).await?;
    let step_result = run
        .steps
        .iter()
        .find(|s| s.step_id == step_id)
        .cloned()
        .ok_or_else(|| {
            ApiError(SaltError::storage(format!(
                "step `{step_id}` not found in run `{run_id}`"
            )))
        })?;

    // Reconstruct the RunState snapshot up through `step_id` for time-travel debugging.
    let mut snapshot = RunState::default();
    for ev in &run.events {
        snapshot.apply(ev);
        if let RunEvent::StepCompleted { step_id: sid, .. } = ev {
            if sid == &step_id {
                break;
            }
        }
    }

    Ok(Json(json!({
        "run_id": run_id,
        "step_id": step_id,
        "status": snapshot.status,
        "completed_steps": snapshot.completed_steps,
        "step_result": step_result,
    })))
}

async fn stream_run_events<H: HttpExecutor + 'static, S: Storage + 'static>(
    State(state): State<Arc<AppState<H, S>>>,
    Path(run_id): Path<String>,
    headers: axum::http::HeaderMap,
) -> Sse<impl Stream<Item = std::result::Result<Event, Infallible>>> {
    let last_id: usize = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0);

    let replayed: Vec<(usize, RunEvent)> = state
        .event_logs
        .read()
        .ok()
        .and_then(|logs| logs.get(&run_id).cloned())
        .unwrap_or_default()
        .into_iter()
        .enumerate()
        .map(|(idx, ev)| (idx + 1, ev))
        .filter(|(seq, _)| *seq > last_id)
        .collect();

    let is_finished = replayed
        .last()
        .is_some_and(|(_, ev)| matches!(ev, RunEvent::RunCompleted { .. }))
        || (last_id > 0 && replayed.is_empty() && state.event_logs.read().is_ok_and(|l| l.contains_key(&run_id)));

    let replay_stream = stream::iter(replayed.into_iter().map(|(seq, ev)| {
        let data = serde_json::to_string(&ev).unwrap_or_else(|_| "{}".to_string());
        Ok::<Event, Infallible>(Event::default().id(seq.to_string()).data(data))
    }));

    let rx = state.channel_for(&run_id).subscribe();
    let live_stream = stream::unfold((rx, is_finished), |(mut rx, finished)| async move {
        if finished {
            return None;
        }
        match rx.recv().await {
            Ok(ev) => {
                let data = serde_json::to_string(&ev).unwrap_or_else(|_| "{}".to_string());
                let done = matches!(ev, RunEvent::RunCompleted { .. });
                Some((Ok(Event::default().data(data)), (rx, done)))
            }
            Err(_) => None,
        }
    });

    use futures::StreamExt;
    Sse::new(replay_stream.chain(live_stream)).keep_alive(KeepAlive::default())
}

/// Workspace-scoped [`SecretStore`] falling back to the global store.
struct WorkspaceSecretStore {
    workspace_id: String,
    store: Arc<RwLock<HashMap<(String, String), String>>>,
    fallback: Arc<dyn SecretStore>,
}

impl SecretStore for WorkspaceSecretStore {
    fn resolve(&self, key: &str) -> SaltResult<SecretString> {
        if let Ok(guard) = self.store.read() {
            if let Some(val) = guard.get(&(self.workspace_id.clone(), key.to_string())) {
                return Ok(SecretString::new(val.clone()));
            }
        }
        self.fallback.resolve(key)
    }
}

/// Request payload for `POST /api/v1/workspaces/{ws}/secrets`.
#[derive(Debug, Deserialize)]
struct SetSecretRequest {
    key: String,
    value: String,
}

async fn set_secret<H: HttpExecutor + 'static, S: Storage + 'static>(
    State(state): State<Arc<AppState<H, S>>>,
    Path(ws): Path<String>,
    Json(req): Json<SetSecretRequest>,
) -> std::result::Result<(StatusCode, Json<Value>), ApiError> {
    if req.key.trim().is_empty() {
        return Err(ApiError(SaltError::validation("secret key cannot be empty")));
    }
    if let Ok(mut guard) = state.workspace_secrets.write() {
        guard.insert((ws.clone(), req.key.clone()), req.value);
    }
    Ok((
        StatusCode::CREATED,
        Json(json!({ "workspace": ws, "key": req.key, "stored": true })),
    ))
}

async fn receive_webhook<H: HttpExecutor + 'static, S: Storage + 'static>(
    State(state): State<Arc<AppState<H, S>>>,
    Path((run_id, step_id)): Path<(String, String)>,
    Json(payload): Json<Value>,
) -> (StatusCode, Json<Value>) {
    state
        .metrics
        .webhooks_received
        .fetch_add(1, Ordering::Relaxed);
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

        let body_bytes = axum::body::to_bytes(run_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let triggered: TriggerRunResponse = serde_json::from_slice(&body_bytes).unwrap();

        let ctx_resp = app
            .clone()
            .oneshot(
                Request::get(format!(
                    "/api/v1/workspaces/acme/runs/{}/steps/ping/context",
                    triggered.run_id
                ))
                .body(Body::empty())
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ctx_resp.status(), StatusCode::OK);

        let cancel_resp = app
            .clone()
            .oneshot(
                Request::post(format!(
                    "/api/v1/workspaces/acme/runs/{}/cancel",
                    triggered.run_id
                ))
                .body(Body::empty())
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(cancel_resp.status(), StatusCode::ACCEPTED);

        // SSE replay with Last-Event-ID: 1 should skip the first event and replay remaining events.
        let sse_resp = app
            .oneshot(
                Request::get(format!("/api/v1/runs/{}/events", triggered.run_id))
                    .header("last-event-id", "1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(sse_resp.status(), StatusCode::OK);
        let sse_body = axum::body::to_bytes(sse_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let sse_text = String::from_utf8_lossy(&sse_body);
        assert!(sse_text.contains("id: 2"));
        assert!(!sse_text.contains("id: 1\n"));
    }

    #[tokio::test]
    async fn workspace_secrets_resolve_and_never_echo_plaintext() {
        let mock = Arc::new(MockHttpExecutor::new());
        mock.push_response(RawResponse {
            status: 200,
            headers: IndexMap::new(),
            body: r#"{"ok":true}"#.into(),
            latency_ms: 2,
        });
        let app = build_router(Arc::new(AppState::new(
            mock.clone(),
            Arc::new(InMemoryStorage::new()),
        )));

        let set_resp = app
            .clone()
            .oneshot(
                Request::post("/api/v1/workspaces/acme/secrets")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({"key": "API_TOKEN", "value": "tok_live_xyz"}).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(set_resp.status(), StatusCode::CREATED);
        let set_body = axum::body::to_bytes(set_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(!String::from_utf8_lossy(&set_body).contains("tok_live_xyz"));

        let run_resp = app
            .oneshot(
                Request::post("/api/v1/workspaces/acme/runs")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "yaml": "api_version: salt/v1\nkind: Collection\nname: AuthSmoke\nrequests:\n  - id: ping\n    method: GET\n    url: https://example.com/ping\n    headers:\n      x-api-key: secret:API_TOKEN\n    assertions:\n      - status: 200\n"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(run_resp.status(), StatusCode::ACCEPTED);
        assert_eq!(
            mock.recorded_requests()[0].headers.get("x-api-key"),
            Some(&"tok_live_xyz".to_string())
        );
    }

    #[tokio::test]
    async fn collection_and_workflow_versions_endpoints_work() {
        let app = build_router(Arc::new(AppState::new(
            Arc::new(MockHttpExecutor::new()),
            Arc::new(InMemoryStorage::new()),
        )));

        let col_json = json!({
            "name": "DemoCol",
            "requests": []
        });
        let save_col = app
            .clone()
            .oneshot(
                Request::post("/api/v1/workspaces/acme/collections")
                    .header("content-type", "application/json")
                    .body(Body::from(col_json.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(save_col.status(), StatusCode::CREATED);

        let vers_resp = app
            .clone()
            .oneshot(
                Request::get("/api/v1/workspaces/acme/collections/DemoCol/versions")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(vers_resp.status(), StatusCode::OK);

        let metrics_resp = app
            .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(metrics_resp.status(), StatusCode::OK);
        let metrics_body = axum::body::to_bytes(metrics_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let text = String::from_utf8_lossy(&metrics_body);
        assert!(text.contains("salt_runs_total 0"));
    }

    #[tokio::test]
    async fn openapi_import_and_export_endpoints_round_trip() {
        let app = build_router(Arc::new(AppState::new(
            Arc::new(MockHttpExecutor::new()),
            Arc::new(InMemoryStorage::new()),
        )));

        let spec = "openapi: 3.0.3\ninfo:\n  title: API\nservers:\n  - url: https://api.example.com\npaths:\n  /health:\n    get:\n      operationId: health\n      responses:\n        '200':\n          description: OK\n";
        let imp = app
            .clone()
            .oneshot(
                Request::post("/api/v1/workspaces/acme/collections/import/openapi")
                    .header("content-type", "application/json")
                    .body(Body::from(json!({ "spec": spec }).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(imp.status(), StatusCode::CREATED);

        let exp = app
            .oneshot(
                Request::get("/api/v1/workspaces/acme/collections/API/export/openapi")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(exp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(exp.into_body(), usize::MAX)
            .await
            .unwrap();
        let val: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(val["openapi"], "3.0.3");
        assert!(val["paths"]["/health"]["get"].is_object());
    }

    #[tokio::test]
    async fn idempotency_key_dedupes_run_triggers() {
        let mock = Arc::new(MockHttpExecutor::new());
        // Push TWO responses — if the second request dedupes correctly,
        // only one response will be consumed.
        for _ in 0..2 {
            mock.push_response(RawResponse {
                status: 200,
                headers: IndexMap::new(),
                body: r#"{"ok":true}"#.into(),
                latency_ms: 1,
            });
        }
        let storage = Arc::new(InMemoryStorage::new());
        let app = build_router(Arc::new(AppState::new(mock.clone(), storage)));

        let trigger_body = json!({
            "yaml": "api_version: salt/v1\nkind: Collection\nname: Smoke\nrequests:\n  - id: ping\n    method: GET\n    url: https://example.com/ping\n    assertions:\n      - status: 200\n"
        });
        let make_req = || {
            Request::post("/api/v1/workspaces/acme/runs")
                .header("content-type", "application/json")
                .header("idempotency-key", "abc-123")
                .body(Body::from(trigger_body.to_string()))
                .unwrap()
        };

        let r1 = app.clone().oneshot(make_req()).await.unwrap();
        assert_eq!(r1.status(), StatusCode::ACCEPTED);
        let b1 = axum::body::to_bytes(r1.into_body(), usize::MAX).await.unwrap();
        let v1: TriggerRunResponse = serde_json::from_slice(&b1).unwrap();

        let r2 = app.clone().oneshot(make_req()).await.unwrap();
        assert_eq!(r2.status(), StatusCode::ACCEPTED);
        let b2 = axum::body::to_bytes(r2.into_body(), usize::MAX).await.unwrap();
        let v2: TriggerRunResponse = serde_json::from_slice(&b2).unwrap();

        // Same run_id returned — second request was deduped.
        assert_eq!(v1.run_id.0, v2.run_id.0);
        // Only one upstream HTTP call was made.
        assert_eq!(mock.recorded_requests().len(), 1);
    }

    #[tokio::test]
    async fn workflow_mermaid_endpoint_serves_flowchart() {
        let mock = Arc::new(MockHttpExecutor::new());
        let storage = Arc::new(InMemoryStorage::new());
        let app = build_router(Arc::new(AppState::new(mock, storage.clone())));

        let wf = salt_model::Workflow {
            api_version: "salt/v1".into(),
            kind: "Workflow".into(),
            id: "greet".into(),
            name: "Greet".into(),
            version: 1,
            inputs: vec![],
            environments: Default::default(),
            steps: vec![],
            edges: vec![],
            outputs: Default::default(),
            budget_ms: None,
        };
        storage.save_workflow("acme", &wf).await.unwrap();

        let resp = app
            .oneshot(
                Request::get("/api/v1/workspaces/acme/workflows/greet/mermaid")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let ct = resp
            .headers()
            .get("content-type")
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        assert!(ct.starts_with("text/vnd.mermaid"));
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let text = String::from_utf8(body.to_vec()).unwrap();
        assert!(text.contains("flowchart TD"));
    }

    #[tokio::test]
    async fn rate_limiter_returns_429_after_burst() {
        let mock = Arc::new(MockHttpExecutor::new());
        let storage = Arc::new(InMemoryStorage::new());
        let keys = auth::ApiKeys::default();
        let limiter = ratelimit::RateLimiter::new(ratelimit::RateLimitConfig {
            per_minute: 1,
            burst: 1,
        });
        let app = build_router_with_middleware(
            Arc::new(AppState::new(mock, storage)),
            keys,
            limiter,
        );

        // Hit a workspace-scoped GET (will 404, but that's fine — middleware
        // runs before the handler).
        let make = || {
            Request::get("/api/v1/workspaces/acme/collections/nope")
                .body(Body::empty())
                .unwrap()
        };

        let r1 = app.clone().oneshot(make()).await.unwrap();
        assert_ne!(r1.status(), StatusCode::TOO_MANY_REQUESTS);

        let r2 = app.clone().oneshot(make()).await.unwrap();
        assert_eq!(r2.status(), StatusCode::TOO_MANY_REQUESTS);

        // Health is exempt.
        let h = app
            .clone()
            .oneshot(Request::get("/health").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(h.status(), StatusCode::OK);

        // A second workspace has its own bucket.
        let other = app
            .clone()
            .oneshot(
                Request::get("/api/v1/workspaces/other/collections/nope")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_ne!(other.status(), StatusCode::TOO_MANY_REQUESTS);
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
