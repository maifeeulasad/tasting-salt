//! PostgreSQL-backed [`Storage`] implementation (feature `postgres`).
//!
//! Matches the schema in `migrations/0001_init.sql`. Content-addressed
//! versioning is used for collections and workflows — saving the same spec
//! twice is a no-op.

use crate::Storage;
use async_trait::async_trait;
use salt_error::{Result, SaltError};
use salt_model::{Collection, RunEvent, RunId, RunResult, RunStatus, StepResult, Workflow};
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

    async fn save_run(&self, workspace_id: &str, result: &RunResult) -> Result<()> {
        self.ensure_workspace(workspace_id).await?;
        let outputs = serde_json::to_value(&result.outputs)
            .map_err(|e| SaltError::storage(format!("serialize outputs: {e}")))?;

        let mut tx = self.pool.begin().await.map_err(map_err("begin save_run"))?;

        sqlx::query(
            "INSERT INTO runs \
             (run_id, workspace_id, target_name, status, duration_ms, outputs_json) \
             VALUES ($1, $2, $3, $4, $5, $6) \
             ON CONFLICT (run_id) DO UPDATE SET \
                status = EXCLUDED.status, \
                duration_ms = EXCLUDED.duration_ms, \
                outputs_json = EXCLUDED.outputs_json",
        )
        .bind(&result.run_id.0)
        .bind(workspace_id)
        .bind(&result.target_name)
        .bind(run_status_as_str(result.status))
        .bind(result.duration_ms as i64)
        .bind(&outputs)
        .execute(&mut *tx)
        .await
        .map_err(map_err("insert runs"))?;

        // Rewrite step + event rows so save_run is idempotent per run_id.
        sqlx::query("DELETE FROM run_steps WHERE run_id = $1")
            .bind(&result.run_id.0)
            .execute(&mut *tx)
            .await
            .map_err(map_err("delete run_steps"))?;
        sqlx::query("DELETE FROM run_events WHERE run_id = $1")
            .bind(&result.run_id.0)
            .execute(&mut *tx)
            .await
            .map_err(map_err("delete run_events"))?;

        for step in &result.steps {
            let ctx = serde_json::to_value(step)
                .map_err(|e| SaltError::storage(format!("serialize step: {e}")))?;
            sqlx::query(
                "INSERT INTO run_steps \
                 (run_id, step_id, passed, attempts, duration_ms, output_ref, context) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7)",
            )
            .bind(&result.run_id.0)
            .bind(&step.step_id)
            .bind(step.passed)
            .bind(step.attempts as i32)
            .bind(step.duration_ms as i64)
            .bind::<Option<&str>>(None)
            .bind(&ctx)
            .execute(&mut *tx)
            .await
            .map_err(map_err("insert run_steps"))?;
        }

        for (seq, event) in result.events.iter().enumerate() {
            let payload = serde_json::to_value(event)
                .map_err(|e| SaltError::storage(format!("serialize event: {e}")))?;
            sqlx::query(
                "INSERT INTO run_events (run_id, seq, event_type, payload) \
                 VALUES ($1, $2, $3, $4)",
            )
            .bind(&result.run_id.0)
            .bind(seq as i64)
            .bind(event_kind(event))
            .bind(&payload)
            .execute(&mut *tx)
            .await
            .map_err(map_err("insert run_events"))?;
        }

        tx.commit().await.map_err(map_err("commit save_run"))?;
        Ok(())
    }

    async fn load_run(&self, workspace_id: &str, run_id: &RunId) -> Result<RunResult> {
        let row = sqlx::query(
            "SELECT target_name, status, duration_ms, outputs_json \
             FROM runs WHERE workspace_id = $1 AND run_id = $2",
        )
        .bind(workspace_id)
        .bind(&run_id.0)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_err("load_run"))?;

        let row =
            row.ok_or_else(|| SaltError::storage(format!("run `{}` not found", run_id.0)))?;
        let target_name: String = row.try_get("target_name").map_err(map_err("decode"))?;
        let status_str: String = row.try_get("status").map_err(map_err("decode"))?;
        let duration_ms: i64 = row.try_get("duration_ms").map_err(map_err("decode"))?;
        let outputs_json: serde_json::Value =
            row.try_get("outputs_json").map_err(map_err("decode"))?;
        let outputs = serde_json::from_value(outputs_json)
            .map_err(|e| SaltError::storage(format!("decode outputs: {e}")))?;

        let step_rows = sqlx::query(
            "SELECT context FROM run_steps WHERE run_id = $1 \
             ORDER BY step_id",
        )
        .bind(&run_id.0)
        .fetch_all(&self.pool)
        .await
        .map_err(map_err("select run_steps"))?;
        let mut steps = Vec::with_capacity(step_rows.len());
        for r in step_rows {
            let ctx: Option<serde_json::Value> = r.try_get("context").map_err(map_err("decode"))?;
            let ctx = ctx.ok_or_else(|| SaltError::storage("missing step context"))?;
            let step: StepResult = serde_json::from_value(ctx)
                .map_err(|e| SaltError::storage(format!("decode step: {e}")))?;
            steps.push(step);
        }

        let event_rows = sqlx::query(
            "SELECT payload FROM run_events WHERE run_id = $1 ORDER BY seq",
        )
        .bind(&run_id.0)
        .fetch_all(&self.pool)
        .await
        .map_err(map_err("select run_events"))?;
        let mut events = Vec::with_capacity(event_rows.len());
        for r in event_rows {
            let payload: serde_json::Value = r.try_get("payload").map_err(map_err("decode"))?;
            let ev: RunEvent = serde_json::from_value(payload)
                .map_err(|e| SaltError::storage(format!("decode event: {e}")))?;
            events.push(ev);
        }

        Ok(RunResult {
            run_id: run_id.clone(),
            target_name,
            status: str_as_run_status(&status_str),
            duration_ms: duration_ms as u64,
            steps,
            outputs,
            events,
        })
    }
}

fn run_status_as_str(s: RunStatus) -> &'static str {
    match s {
        RunStatus::Pending => "pending",
        RunStatus::Running => "running",
        RunStatus::Succeeded => "succeeded",
        RunStatus::Failed => "failed",
        RunStatus::Canceled => "canceled",
    }
}

fn str_as_run_status(s: &str) -> RunStatus {
    match s {
        "running" => RunStatus::Running,
        "succeeded" => RunStatus::Succeeded,
        "failed" => RunStatus::Failed,
        "canceled" => RunStatus::Canceled,
        _ => RunStatus::Pending,
    }
}

fn event_kind(e: &RunEvent) -> &'static str {
    match e {
        RunEvent::RunStarted { .. } => "run_started",
        RunEvent::StepStarted { .. } => "step_started",
        RunEvent::StepCompleted { .. } => "step_completed",
        RunEvent::StepFailed { .. } => "step_failed",
        RunEvent::CheckpointReached { .. } => "checkpoint_reached",
        RunEvent::RunCompleted { .. } => "run_completed",
        _ => "unknown",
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
            concurrency: None,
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

    #[tokio::test]
    async fn postgres_run_round_trip() {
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
        let run = RunResult {
            run_id: RunId::new(),
            target_name: "demo".into(),
            status: RunStatus::Succeeded,
            duration_ms: 42,
            steps: vec![StepResult {
                step_id: "s1".into(),
                passed: true,
                attempts: 1,
                duration_ms: 12,
                output: serde_json::json!({"ok": true}),
                assertions: vec![],
                error: None,
                response: None,
            }],
            outputs: Default::default(),
            events: vec![],
        };
        store.save_run(&ws, &run).await.expect("save");
        // Idempotent re-save.
        store.save_run(&ws, &run).await.expect("resave");
        let loaded = store.load_run(&ws, &run.run_id).await.expect("load");
        assert_eq!(loaded, run);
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
