//! Persistence abstractions (`salt-storage`): [`Storage`] trait, [`FsStorage`], and [`InMemoryStorage`].
//!
//! All methods are scoped by `workspace_id` so local CLI and multi-tenant cloud backends
//! share an identical trait contract. Enable the `postgres` feature to pull in
//! [`postgres::PostgresStorage`] for hosted deployments.

//! Persistence abstractions (`salt-storage`): [`Storage`] trait, [`FsStorage`],
//! [`InMemoryStorage`], [`ObjectStore`], and optional [`PostgresStorage`].

pub mod object_store;

#[cfg(feature = "postgres")]
pub mod postgres;

pub use object_store::{FsObjectStore, InMemoryObjectStore, ObjectStore};

use async_trait::async_trait;
use salt_error::{Result, SaltError};
use salt_model::{Collection, RunId, RunResult, Workflow};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::RwLock;

/// Scoped persistence backend for collections, workflows, and run histories.
#[async_trait]
pub trait Storage: Send + Sync {
    async fn save_collection(&self, workspace_id: &str, collection: &Collection) -> Result<()>;
    async fn load_collection(&self, workspace_id: &str, name: &str) -> Result<Collection>;
    async fn save_workflow(&self, workspace_id: &str, workflow: &Workflow) -> Result<()>;
    async fn load_workflow(&self, workspace_id: &str, id: &str) -> Result<Workflow>;
    async fn save_run(&self, workspace_id: &str, result: &RunResult) -> Result<()>;
    async fn load_run(&self, workspace_id: &str, run_id: &RunId) -> Result<RunResult>;

    /// Lists available version numbers for a stored collection.
    async fn list_collection_versions(&self, workspace_id: &str, name: &str) -> Result<Vec<u32>> {
        let _ = self.load_collection(workspace_id, name).await?;
        Ok(vec![1])
    }

    /// Lists available version numbers for a stored workflow.
    async fn list_workflow_versions(&self, workspace_id: &str, id: &str) -> Result<Vec<u32>> {
        let wf = self.load_workflow(workspace_id, id).await?;
        Ok(vec![wf.version])
    }
}

/// Thread-safe in-memory [`Storage`] implementation for tests and ephemeral CLI runs.
#[derive(Default)]
pub struct InMemoryStorage {
    collections: RwLock<HashMap<(String, String), Collection>>,
    workflows: RwLock<HashMap<(String, String), Workflow>>,
    runs: RwLock<HashMap<(String, String), RunResult>>,
}

impl InMemoryStorage {
    /// Creates an empty [`InMemoryStorage`].
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl Storage for InMemoryStorage {
    async fn save_collection(&self, workspace_id: &str, collection: &Collection) -> Result<()> {
        self.collections
            .write()
            .expect("lock collections")
            .insert((workspace_id.to_string(), collection.name.clone()), collection.clone());
        Ok(())
    }

    async fn load_collection(&self, workspace_id: &str, name: &str) -> Result<Collection> {
        self.collections
            .read()
            .expect("lock collections")
            .get(&(workspace_id.to_string(), name.to_string()))
            .cloned()
            .ok_or_else(|| SaltError::storage(format!("collection `{name}` not found")))
    }

    async fn save_workflow(&self, workspace_id: &str, workflow: &Workflow) -> Result<()> {
        self.workflows
            .write()
            .expect("lock workflows")
            .insert((workspace_id.to_string(), workflow.id.clone()), workflow.clone());
        Ok(())
    }

    async fn load_workflow(&self, workspace_id: &str, id: &str) -> Result<Workflow> {
        self.workflows
            .read()
            .expect("lock workflows")
            .get(&(workspace_id.to_string(), id.to_string()))
            .cloned()
            .ok_or_else(|| SaltError::storage(format!("workflow `{id}` not found")))
    }

    async fn save_run(&self, workspace_id: &str, result: &RunResult) -> Result<()> {
        self.runs
            .write()
            .expect("lock runs")
            .insert((workspace_id.to_string(), result.run_id.0.clone()), result.clone());
        Ok(())
    }

    async fn load_run(&self, workspace_id: &str, run_id: &RunId) -> Result<RunResult> {
        self.runs
            .read()
            .expect("lock runs")
            .get(&(workspace_id.to_string(), run_id.0.clone()))
            .cloned()
            .ok_or_else(|| SaltError::storage(format!("run `{}` not found", run_id.0)))
    }
}

/// Filesystem [`Storage`] storing git-friendly YAML artifacts and JSON run logs.
pub struct FsStorage {
    root: PathBuf,
}

impl FsStorage {
    /// Creates a new [`FsStorage`] rooted at `root`.
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    fn collection_path(&self, workspace_id: &str, name: &str) -> PathBuf {
        self.root
            .join(sanitize(workspace_id))
            .join("collections")
            .join(format!("{}.api.yaml", sanitize(name)))
    }

    fn workflow_path(&self, workspace_id: &str, id: &str) -> PathBuf {
        self.root
            .join(sanitize(workspace_id))
            .join("workflows")
            .join(format!("{}.wf.yaml", sanitize(id)))
    }

    fn run_path(&self, workspace_id: &str, run_id: &RunId) -> PathBuf {
        self.root
            .join(sanitize(workspace_id))
            .join("runs")
            .join(format!("{}.json", sanitize(&run_id.0)))
    }
}

fn sanitize(segment: &str) -> String {
    segment
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

async fn write_bytes(path: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|e| SaltError::storage(format!("failed creating dir: {e}")))?;
    }
    tokio::fs::write(path, bytes)
        .await
        .map_err(|e| SaltError::storage(format!("failed writing `{}`: {e}", path.display())))
}

#[async_trait]
impl Storage for FsStorage {
    async fn save_collection(&self, workspace_id: &str, collection: &Collection) -> Result<()> {
        let yaml = serde_yaml::to_string(collection)
            .map_err(|e| SaltError::storage(format!("serialize collection: {e}")))?;
        write_bytes(&self.collection_path(workspace_id, &collection.name), yaml.as_bytes()).await
    }

    async fn load_collection(&self, workspace_id: &str, name: &str) -> Result<Collection> {
        let path = self.collection_path(workspace_id, name);
        let raw = tokio::fs::read_to_string(&path)
            .await
            .map_err(|e| SaltError::storage(format!("read `{}`: {e}", path.display())))?;
        serde_yaml::from_str(&raw)
            .map_err(|e| SaltError::config(format!("parse `{}`: {e}", path.display())))
    }

    async fn save_workflow(&self, workspace_id: &str, workflow: &Workflow) -> Result<()> {
        let yaml = serde_yaml::to_string(workflow)
            .map_err(|e| SaltError::storage(format!("serialize workflow: {e}")))?;
        write_bytes(&self.workflow_path(workspace_id, &workflow.id), yaml.as_bytes()).await
    }

    async fn load_workflow(&self, workspace_id: &str, id: &str) -> Result<Workflow> {
        let path = self.workflow_path(workspace_id, id);
        let raw = tokio::fs::read_to_string(&path)
            .await
            .map_err(|e| SaltError::storage(format!("read `{}`: {e}", path.display())))?;
        serde_yaml::from_str(&raw)
            .map_err(|e| SaltError::config(format!("parse `{}`: {e}", path.display())))
    }

    async fn save_run(&self, workspace_id: &str, result: &RunResult) -> Result<()> {
        let json = serde_json::to_vec_pretty(result)
            .map_err(|e| SaltError::storage(format!("serialize run: {e}")))?;
        write_bytes(&self.run_path(workspace_id, &result.run_id), &json).await
    }

    async fn load_run(&self, workspace_id: &str, run_id: &RunId) -> Result<RunResult> {
        let path = self.run_path(workspace_id, run_id);
        let raw = tokio::fs::read_to_string(&path)
            .await
            .map_err(|e| SaltError::storage(format!("read `{}`: {e}", path.display())))?;
        serde_json::from_str(&raw)
            .map_err(|e| SaltError::storage(format!("parse `{}`: {e}", path.display())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use salt_model::{HttpMethod, RequestSpec, RunStatus};

    async fn run_contract_suite(store: &dyn Storage) {
        let col = Collection {
            api_version: "salt/v1".into(),
            kind: "Collection".into(),
            name: "demo".into(),
            description: None,
            base_url: None,
            concurrency: None,
            environments: Default::default(),
            requests: vec![RequestSpec {
                id: "r1".into(),
                name: None,
                method: HttpMethod::Get,
                url: "https://example.com".into(),
                headers: Default::default(),
                query: Default::default(),
                auth: Default::default(),
                body: Default::default(),
                timeout_ms: None,
                pre_script: None,
                post_script: None,
                assertions: vec![],
            }],
        };

        store.save_collection("ws1", &col).await.expect("save col");
        let loaded = store.load_collection("ws1", "demo").await.expect("load col");
        assert_eq!(col, loaded);

        let run = RunResult {
            run_id: RunId::new(),
            target_name: "demo".into(),
            status: RunStatus::Succeeded,
            duration_ms: 12,
            steps: vec![],
            outputs: Default::default(),
            events: vec![],
        };
        store.save_run("ws1", &run).await.expect("save run");
        let loaded_run = store.load_run("ws1", &run.run_id).await.expect("load run");
        assert_eq!(run, loaded_run);
    }

    #[tokio::test]
    async fn memory_storage_passes_contract() {
        let store = InMemoryStorage::new();
        run_contract_suite(&store).await;
    }

    #[tokio::test]
    async fn fs_storage_passes_contract() {
        let dir = std::env::temp_dir().join(format!("salt_fs_test_{}", RunId::new()));
        let store = FsStorage::new(&dir);
        run_contract_suite(&store).await;
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }
}
