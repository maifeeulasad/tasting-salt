//! Integration contract test for [`salt_storage::postgres::PostgresStorage`].
//!
//! Run against a live Postgres instance with:
//! `SALT_TEST_DATABASE_URL=postgres://salt:salt_dev_password@localhost:5432/tasting_salt cargo test -p salt-storage --features postgres -- --ignored`

#![cfg(feature = "postgres")]

use salt_model::{Collection, HttpMethod, RequestSpec, RunId, RunResult, RunStatus};
use salt_storage::postgres::PostgresStorage;
use salt_storage::Storage;

#[tokio::test]
#[ignore = "requires a running Postgres instance via SALT_TEST_DATABASE_URL"]
async fn postgres_storage_passes_contract() {
    let url = std::env::var("SALT_TEST_DATABASE_URL")
        .expect("SALT_TEST_DATABASE_URL must be set to run this test");
    let store = PostgresStorage::connect(&url)
        .await
        .expect("connect to postgres");
    store.migrate().await.expect("run migrations");

    let ws = format!("test_ws_{}", RunId::new());
    let col = Collection {
        api_version: "salt/v1".into(),
        kind: "Collection".into(),
        name: "pg_demo".into(),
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

    store.save_collection(&ws, &col).await.expect("save col");
    let loaded = store.load_collection(&ws, "pg_demo").await.expect("load col");
    assert_eq!(col, loaded);

    let run = RunResult {
        run_id: RunId::new(),
        target_name: "pg_demo".into(),
        status: RunStatus::Succeeded,
        duration_ms: 15,
        steps: vec![],
        outputs: Default::default(),
        events: vec![],
    };
    store.save_run(&ws, &run).await.expect("save run");
    let loaded_run = store.load_run(&ws, &run.run_id).await.expect("load run");
    assert_eq!(run, loaded_run);
}
