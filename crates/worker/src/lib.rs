//! Stateless run-worker (`salt-worker`) and [`RunQueue`] abstraction for distributed execution.

use async_trait::async_trait;
use indexmap::IndexMap;
use salt_core::{DefaultAssertionEvaluator, HttpExecutor, SecretStore};
use salt_error::{Result, SaltError};
use salt_executor::EventSink;
use salt_expr::ScriptEngine;
use salt_model::RunResult;
use salt_runner::Runner;
use salt_storage::Storage;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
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

/// Durable filesystem-backed [`RunQueue`] for multi-process worker deployments.
pub struct FileRunQueue {
    dir: PathBuf,
    seq: AtomicU64,
}

impl FileRunQueue {
    /// Creates a [`FileRunQueue`] storing pending jobs as JSON files under `dir`.
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self {
            dir: dir.into(),
            seq: AtomicU64::new(0),
        }
    }
}

#[async_trait]
impl RunQueue for FileRunQueue {
    async fn enqueue(&self, job: RunJob) -> Result<bool> {
        tokio::fs::create_dir_all(&self.dir)
            .await
            .map_err(|e| SaltError::storage(format!("create queue dir: {e}")))?;

        if let Some(ref key) = job.idempotency_key {
            let seen_dir = self.dir.join(".seen");
            tokio::fs::create_dir_all(&seen_dir)
                .await
                .map_err(|e| SaltError::storage(format!("create seen dir: {e}")))?;
            let safe_ws: String = job
                .workspace_id
                .chars()
                .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
                .collect();
            let safe_key: String = key
                .chars()
                .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
                .collect();
            let marker = seen_dir.join(format!("{safe_ws}__{safe_key}"));
            if tokio::fs::try_exists(&marker).await.unwrap_or(false) {
                return Ok(false);
            }
            tokio::fs::write(&marker, b"1")
                .await
                .map_err(|e| SaltError::storage(format!("write idempotency marker: {e}")))?;
        }

        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        let path = self
            .dir
            .join(format!("{nanos:022}_{seq:08}_{}.json", job.job_id));
        let bytes = serde_json::to_vec_pretty(&job)
            .map_err(|e| SaltError::storage(format!("serialize job: {e}")))?;
        tokio::fs::write(&path, bytes)
            .await
            .map_err(|e| SaltError::storage(format!("write job file: {e}")))?;
        Ok(true)
    }

    async fn dequeue(&self) -> Result<Option<RunJob>> {
        if !tokio::fs::try_exists(&self.dir).await.unwrap_or(false) {
            return Ok(None);
        }
        let mut entries = tokio::fs::read_dir(&self.dir)
            .await
            .map_err(|e| SaltError::storage(format!("read queue dir: {e}")))?;
        let mut files = Vec::new();
        while let Some(entry) = entries
            .next_entry()
            .await
            .map_err(|e| SaltError::storage(format!("iterate queue dir: {e}")))?
        {
            let path = entry.path();
            if path.extension().and_then(|s| s.to_str()) == Some("json") {
                files.push(path);
            }
        }
        files.sort();
        let Some(first) = files.into_iter().next() else {
            return Ok(None);
        };
        let raw = tokio::fs::read_to_string(&first)
            .await
            .map_err(|e| SaltError::storage(format!("read job file: {e}")))?;
        let job: RunJob = serde_json::from_str(&raw)
            .map_err(|e| SaltError::storage(format!("parse job file: {e}")))?;
        let _ = tokio::fs::remove_file(&first).await;
        Ok(Some(job))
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

    #[tokio::test]
    async fn file_run_queue_persists_fifo_and_deduplicates() {
        let dir = std::env::temp_dir().join(format!("salt_q_test_{}", Ulid::new()));
        let queue = FileRunQueue::new(&dir);

        let mut j1 = RunJob::new("ws1", "yaml1");
        j1.idempotency_key = Some("k1".into());
        let j2 = j1.clone();
        let j3 = RunJob::new("ws1", "yaml3");

        assert!(queue.enqueue(j1.clone()).await.unwrap());
        assert!(!queue.enqueue(j2).await.unwrap());
        assert!(queue.enqueue(j3.clone()).await.unwrap());

        let d1 = queue.dequeue().await.unwrap().unwrap();
        assert_eq!(d1.job_id, j1.job_id);
        let d2 = queue.dequeue().await.unwrap().unwrap();
        assert_eq!(d2.job_id, j3.job_id);
        assert!(queue.dequeue().await.unwrap().is_none());

        let _ = tokio::fs::remove_dir_all(&dir).await;
    }
}
