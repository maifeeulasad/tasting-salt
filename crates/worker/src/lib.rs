//! Stateless run-worker (`salt-worker`) and [`RunQueue`] abstraction for distributed execution.

use async_trait::async_trait;
use indexmap::IndexMap;
use salt_core::{DefaultAssertionEvaluator, HttpExecutor, SecretStore};
use salt_error::Result;
use salt_executor::EventSink;
use salt_expr::ScriptEngine;
use salt_model::RunResult;
use salt_runner::Runner;
use salt_storage::Storage;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use ulid::Ulid;

/// Enqueued execution job consumed by a [`Worker`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunJob {
    pub job_id: String,
    pub workspace_id: String,
    pub yaml: String,
    #[serde(default)]
    pub env: Option<String>,
    #[serde(default)]
    pub inputs: IndexMap<String, Value>,
    #[serde(default)]
    pub idempotency_key: Option<String>,
}

impl RunJob {
    /// Creates a new [`RunJob`] with a fresh ULID `job_id`.
    pub fn new(workspace_id: impl Into<String>, yaml: impl Into<String>) -> Self {
        Self {
            job_id: Ulid::new().to_string(),
            workspace_id: workspace_id.into(),
            yaml: yaml.into(),
            env: None,
            inputs: IndexMap::new(),
            idempotency_key: None,
        }
    }
}

/// Queue abstraction (Redis Streams / NATS JetStream / in-memory).
#[async_trait]
pub trait RunQueue: Send + Sync {
    async fn enqueue(&self, job: RunJob) -> Result<bool>;
    async fn dequeue(&self) -> Result<Option<RunJob>>;
}

/// Thread-safe in-memory [`RunQueue`] with idempotency-key deduplication.
#[derive(Default)]
pub struct InMemoryRunQueue {
    queue: Mutex<VecDeque<RunJob>>,
    seen_keys: Mutex<HashSet<(String, String)>>,
}

impl InMemoryRunQueue {
    /// Creates an empty [`InMemoryRunQueue`].
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl RunQueue for InMemoryRunQueue {
    async fn enqueue(&self, job: RunJob) -> Result<bool> {
        if let Some(ref key) = job.idempotency_key {
            let mut seen = self.seen_keys.lock().expect("lock seen_keys");
            if !seen.insert((job.workspace_id.clone(), key.clone())) {
                return Ok(false);
            }
        }
        self.queue.lock().expect("lock queue").push_back(job);
        Ok(true)
    }

    async fn dequeue(&self) -> Result<Option<RunJob>> {
        Ok(self.queue.lock().expect("lock queue").pop_front())
    }
}

/// Stateless worker pulling [`RunJob`]s from a [`RunQueue`] and executing them via [`Runner`].
pub struct Worker<Q: RunQueue, H: HttpExecutor + 'static, S: Storage> {
    queue: Arc<Q>,
    http: Arc<H>,
    storage: Arc<S>,
    engine: Arc<dyn ScriptEngine>,
    secrets: Arc<dyn SecretStore>,
    sink: Arc<dyn EventSink>,
}

impl<Q: RunQueue, H: HttpExecutor + 'static, S: Storage> Worker<Q, H, S> {
    /// Constructs a new [`Worker`].
    pub fn new(
        queue: Arc<Q>,
        http: Arc<H>,
        storage: Arc<S>,
        engine: Arc<dyn ScriptEngine>,
        secrets: Arc<dyn SecretStore>,
        sink: Arc<dyn EventSink>,
    ) -> Self {
        Self {
            queue,
            http,
            storage,
            engine,
            secrets,
            sink,
        }
    }

    /// Dequeues and executes a single [`RunJob`], returning `Ok(None)` if the queue is empty.
    pub async fn process_next(&self) -> Result<Option<RunResult>> {
        let Some(job) = self.queue.dequeue().await? else {
            return Ok(None);
        };
        let runner = Runner::new(
            Arc::clone(&self.http),
            Arc::clone(&self.storage),
            Arc::clone(&self.engine),
            Arc::clone(&self.secrets),
            Arc::new(DefaultAssertionEvaluator::new(Arc::clone(&self.engine))),
            Arc::clone(&self.sink),
            job.workspace_id,
        );
        let res = runner
            .run_yaml(&job.yaml, job.env.as_deref(), &job.inputs)
            .await?;
        Ok(Some(res))
    }

    /// Drains all currently queued jobs and returns the number of jobs processed.
    pub async fn run_until_empty(&self) -> Result<usize> {
        let mut count = 0;
        while self.process_next().await?.is_some() {
            count += 1;
        }
        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use salt_core::{MemorySecretStore, MockHttpExecutor};
    use salt_executor::VecEventSink;
    use salt_expr::RhaiEngine;
    use salt_model::RawResponse;
    use salt_storage::InMemoryStorage;

    #[tokio::test]
    async fn worker_processes_jobs_and_deduplicates_idempotency_keys() {
        let queue = Arc::new(InMemoryRunQueue::new());
        let mut j1 = RunJob::new(
            "ws1",
            "api_version: salt/v1\nkind: Collection\nname: Smoke\nrequests:\n  - id: ping\n    method: GET\n    url: https://example.com/ping\n",
        );
        j1.idempotency_key = Some("idem-1".into());
        let j2 = j1.clone();

        assert!(queue.enqueue(j1).await.unwrap());
        assert!(!queue.enqueue(j2).await.unwrap());

        let mock = Arc::new(MockHttpExecutor::new());
        mock.push_response(RawResponse {
            status: 200,
            headers: IndexMap::new(),
            body: "ok".into(),
            latency_ms: 2,
        });

        let worker = Worker::new(
            queue,
            mock,
            Arc::new(InMemoryStorage::new()),
            Arc::new(RhaiEngine::new()),
            Arc::new(MemorySecretStore::new()),
            Arc::new(VecEventSink::new()),
        );

        let processed = worker.run_until_empty().await.unwrap();
        assert_eq!(processed, 1);
    }
}
