//! Content-addressed / keyed [`ObjectStore`] trait for offloading large HTTP response bodies.

use async_trait::async_trait;
use salt_error::{Result, SaltError};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::RwLock;

/// Abstraction over blob/object storage (S3, MinIO, local filesystem, or in-memory).
#[async_trait]
pub trait ObjectStore: Send + Sync {
    /// Stores `bytes` under `key` and returns the canonical `output_ref` URI.
    async fn put(&self, key: &str, bytes: &[u8]) -> Result<String>;

    /// Retrieves the raw bytes stored at `key`.
    async fn get(&self, key: &str) -> Result<Vec<u8>>;
}

/// Thread-safe in-memory [`ObjectStore`] for tests and ephemeral runs.
#[derive(Default)]
pub struct InMemoryObjectStore {
    blobs: RwLock<HashMap<String, Vec<u8>>>,
}

impl InMemoryObjectStore {
    /// Creates an empty [`InMemoryObjectStore`].
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl ObjectStore for InMemoryObjectStore {
    async fn put(&self, key: &str, bytes: &[u8]) -> Result<String> {
        self.blobs
            .write()
            .expect("lock blobs")
            .insert(key.to_string(), bytes.to_vec());
        Ok(format!("mem://{key}"))
    }

    async fn get(&self, key: &str) -> Result<Vec<u8>> {
        self.blobs
            .read()
            .expect("lock blobs")
            .get(key)
            .cloned()
            .ok_or_else(|| SaltError::storage(format!("object `{key}` not found")))
    }
}

/// Filesystem-backed [`ObjectStore`] rooted at a directory.
pub struct FsObjectStore {
    root: PathBuf,
}

impl FsObjectStore {
    /// Creates a new [`FsObjectStore`] rooted at `root`.
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    fn path_for(&self, key: &str) -> PathBuf {
        let safe: String = key
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        self.root.join(safe)
    }
}

#[async_trait]
impl ObjectStore for FsObjectStore {
    async fn put(&self, key: &str, bytes: &[u8]) -> Result<String> {
        let path = self.path_for(key);
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| SaltError::storage(format!("create object dir: {e}")))?;
        }
        tokio::fs::write(&path, bytes)
            .await
            .map_err(|e| SaltError::storage(format!("write object `{key}`: {e}")))?;
        Ok(format!("file://{}", path.display()))
    }

    async fn get(&self, key: &str) -> Result<Vec<u8>> {
        let path = self.path_for(key);
        tokio::fs::read(&path)
            .await
            .map_err(|e| SaltError::storage(format!("read object `{key}`: {e}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn memory_object_store_round_trips_bytes() {
        let store = InMemoryObjectStore::new();
        let uri = store.put("run_1/step_1.json", b"{\"big\":true}").await.unwrap();
        assert_eq!(uri, "mem://run_1/step_1.json");
        let got = store.get("run_1/step_1.json").await.unwrap();
        assert_eq!(got, b"{\"big\":true}");
    }
}
