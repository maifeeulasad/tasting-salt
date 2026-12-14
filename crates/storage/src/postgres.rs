//! PostgreSQL-backed [`Storage`] implementation (feature `postgres`).
//!
//! Matches the schema in `migrations/0001_init.sql`. Content-addressed
//! versioning is used for collections and workflows — saving the same spec
//! twice is a no-op.

use crate::Storage;
use async_trait::async_trait;
use salt_error::{Result, SaltError};
use salt_model::{Collection, RunId, RunResult, Workflow};
use sha2::{Digest, Sha256};
use sqlx::postgres::{PgPool, PgPoolOptions};
use sqlx::Row;

/// PostgreSQL [`Storage`] implementation using a connection pool.
pub struct PostgresStorage {
    pool: PgPool,
}

impl PostgresStorage {
    /// Connect using a Postgres URL (e.g. `postgres://user:pass@host/salt`).
    pub async fn connect(url: &str) -> Result<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(16)
            .connect(url)
            .await
            .map_err(|e| SaltError::storage(format!("postgres connect: {e}")))?;
        Ok(Self { pool })
    }

    /// Build from an existing pool (useful when the host application
    /// manages the pool lifecycle).
    pub fn from_pool(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Apply the bundled schema migration. Idempotent (every `CREATE TABLE`
    /// uses `IF NOT EXISTS`).
    pub async fn migrate(&self) -> Result<()> {
        let sql = include_str!("../migrations/0001_init.sql");
        sqlx::raw_sql(sql)
            .execute(&self.pool)
            .await
            .map_err(|e| SaltError::storage(format!("postgres migrate: {e}")))?;
        Ok(())
    }

    async fn ensure_workspace(&self, workspace_id: &str) -> Result<()> {
        sqlx::query(
            "INSERT INTO workspaces (id, name) VALUES ($1, $1) \
             ON CONFLICT (id) DO NOTHING",
        )
        .bind(workspace_id)
        .execute(&self.pool)
        .await
        .map_err(map_err("ensure_workspace"))?;
        Ok(())
    }
}

fn map_err(ctx: &'static str) -> impl Fn(sqlx::Error) -> SaltError {
    move |e| SaltError::storage(format!("{ctx}: {e}"))
}

fn content_hash(bytes: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(bytes);
    format!("{:x}", h.finalize())
}

#[async_trait]
impl Storage for PostgresStorage {
    async fn save_collection(&self, workspace_id: &str, collection: &Collection) -> Result<()> {
        self.ensure_workspace(workspace_id).await?;
        let spec = serde_json::to_value(collection)
            .map_err(|e| SaltError::storage(format!("serialize collection: {e}")))?;
        let hash = content_hash(spec.to_string().as_bytes());

        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(map_err("begin save_collection"))?;

        sqlx::query(
            "INSERT INTO collections (workspace_id, name, latest_ver) \
             VALUES ($1, $2, 1) \
             ON CONFLICT (workspace_id, name) DO NOTHING",
        )
        .bind(workspace_id)
        .bind(&collection.name)
        .execute(&mut *tx)
        .await
        .map_err(map_err("insert collections"))?;

        // Skip if the latest version already has this content hash.
        let latest: Option<(i32, String)> = sqlx::query_as(
            "SELECT version, content_hash FROM collection_versions \
             WHERE workspace_id = $1 AND name = $2 \
             ORDER BY version DESC LIMIT 1",
        )
        .bind(workspace_id)
        .bind(&collection.name)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_err("select latest collection version"))?;

        let next_version = match latest {
            Some((_, prev_hash)) if prev_hash == hash => {
                tx.commit().await.map_err(map_err("commit noop"))?;
                return Ok(());
            }
            Some((v, _)) => v + 1,
            None => 1,
        };

        sqlx::query(
            "INSERT INTO collection_versions \
             (workspace_id, name, version, content_hash, spec_json) \
             VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(workspace_id)
        .bind(&collection.name)
        .bind(next_version)
        .bind(&hash)
        .bind(&spec)
        .execute(&mut *tx)
        .await
        .map_err(map_err("insert collection_versions"))?;

        sqlx::query(
            "UPDATE collections SET latest_ver = $3, updated_at = NOW() \
             WHERE workspace_id = $1 AND name = $2",
        )
        .bind(workspace_id)
        .bind(&collection.name)
        .bind(next_version)
        .execute(&mut *tx)
        .await
        .map_err(map_err("update collections"))?;

        tx.commit().await.map_err(map_err("commit save_collection"))?;
        Ok(())
    }

    async fn load_collection(&self, workspace_id: &str, name: &str) -> Result<Collection> {
        let row = sqlx::query(
            "SELECT cv.spec_json FROM collections c \
             JOIN collection_versions cv \
               ON cv.workspace_id = c.workspace_id \
              AND cv.name = c.name \
              AND cv.version = c.latest_ver \
             WHERE c.workspace_id = $1 AND c.name = $2",
        )
        .bind(workspace_id)
        .bind(name)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_err("load_collection"))?;

        let row = row.ok_or_else(|| SaltError::storage(format!("collection `{name}` not found")))?;
        let spec: serde_json::Value = row.try_get("spec_json").map_err(map_err("decode spec"))?;
        serde_json::from_value(spec)
            .map_err(|e| SaltError::storage(format!("decode collection: {e}")))
    }

    async fn save_workflow(&self, workspace_id: &str, workflow: &Workflow) -> Result<()> {
        self.ensure_workspace(workspace_id).await?;
        let spec = serde_json::to_value(workflow)
            .map_err(|e| SaltError::storage(format!("serialize workflow: {e}")))?;
        let hash = content_hash(spec.to_string().as_bytes());

        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(map_err("begin save_workflow"))?;

        sqlx::query(
            "INSERT INTO workflows (workspace_id, id, name, latest_ver) \
             VALUES ($1, $2, $3, 1) \
             ON CONFLICT (workspace_id, id) DO UPDATE SET name = EXCLUDED.name",
        )
        .bind(workspace_id)
        .bind(&workflow.id)
        .bind(&workflow.name)
        .execute(&mut *tx)
        .await
        .map_err(map_err("insert workflows"))?;

        let latest: Option<(i32, String)> = sqlx::query_as(
            "SELECT version, content_hash FROM workflow_versions \
             WHERE workspace_id = $1 AND id = $2 \
             ORDER BY version DESC LIMIT 1",
        )
        .bind(workspace_id)
        .bind(&workflow.id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_err("select latest workflow version"))?;

        let next_version = match latest {
            Some((_, prev_hash)) if prev_hash == hash => {
                tx.commit().await.map_err(map_err("commit noop"))?;
                return Ok(());
            }
            Some((v, _)) => v + 1,
            None => 1,
        };

        sqlx::query(
            "INSERT INTO workflow_versions \
             (workspace_id, id, version, content_hash, spec_json) \
             VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(workspace_id)
        .bind(&workflow.id)
        .bind(next_version)
        .bind(&hash)
        .bind(&spec)
        .execute(&mut *tx)
        .await
        .map_err(map_err("insert workflow_versions"))?;

        sqlx::query(
            "UPDATE workflows SET latest_ver = $3, updated_at = NOW() \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(&workflow.id)
        .bind(next_version)
        .execute(&mut *tx)
        .await
        .map_err(map_err("update workflows"))?;

        tx.commit().await.map_err(map_err("commit save_workflow"))?;
        Ok(())
    }

    async fn load_workflow(&self, workspace_id: &str, id: &str) -> Result<Workflow> {
        let row = sqlx::query(
            "SELECT wv.spec_json FROM workflows w \
             JOIN workflow_versions wv \
               ON wv.workspace_id = w.workspace_id \
              AND wv.id = w.id \
              AND wv.version = w.latest_ver \
             WHERE w.workspace_id = $1 AND w.id = $2",
        )
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_err("load_workflow"))?;

        let row = row.ok_or_else(|| SaltError::storage(format!("workflow `{id}` not found")))?;
        let spec: serde_json::Value = row.try_get("spec_json").map_err(map_err("decode spec"))?;
        serde_json::from_value(spec)
            .map_err(|e| SaltError::storage(format!("decode workflow: {e}")))
    }

    async fn save_run(&self, _workspace_id: &str, _result: &RunResult) -> Result<()> {
        Err(SaltError::storage(
            "PostgresStorage::save_run not yet implemented",
        ))
    }

    async fn load_run(&self, _workspace_id: &str, _run_id: &RunId) -> Result<RunResult> {
        Err(SaltError::storage(
            "PostgresStorage::load_run not yet implemented",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn content_hash_is_stable_and_differs_on_change() {
        let a = content_hash(b"hello");
        let b = content_hash(b"hello");
        assert_eq!(a, b);
        let c = content_hash(b"hello!");
        assert_ne!(a, c);
    }

    /// Integration test — only runs when `SALT_PG_TEST_URL` points at a reachable Postgres.
    /// Set it like: `SALT_PG_TEST_URL=postgres://postgres:postgres@localhost/salt_test cargo test -p salt-storage --features postgres`.
    #[tokio::test]
    async fn postgres_collection_contract() {
        let url = match std::env::var("SALT_PG_TEST_URL") {
            Ok(u) => u,
            Err(_) => {
                eprintln!("skipping: set SALT_PG_TEST_URL to run");
                return;
            }
        };
        let store = PostgresStorage::connect(&url).await.expect("connect");
        store.migrate().await.expect("migrate");

        let ws = format!("test_{}", ulid_like());
        let col = salt_model::Collection {
            api_version: "salt/v1".into(),
            kind: "Collection".into(),
            name: "demo".into(),
            description: None,
            base_url: None,
            environments: Default::default(),
            requests: vec![],
        };

        store.save_collection(&ws, &col).await.expect("save 1");
        // Second save with identical content must be a no-op (no new version row).
        store.save_collection(&ws, &col).await.expect("save 2");
        let loaded = store.load_collection(&ws, "demo").await.expect("load");
        assert_eq!(loaded, col);

        let versions: (i64,) = sqlx::query_as(
            "SELECT COUNT(*)::bigint FROM collection_versions \
             WHERE workspace_id = $1 AND name = $2",
        )
        .bind(&ws)
        .bind("demo")
        .fetch_one(&store.pool)
        .await
        .expect("count");
        assert_eq!(versions.0, 1);
    }

    fn ulid_like() -> String {
        use std::time::{SystemTime, UNIX_EPOCH};
        format!(
            "{}",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        )
    }
}
