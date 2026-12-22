//! Binary entrypoint for `salt-worker` — polls a `RunQueue` and executes jobs
//! with SSRF protection and secret redaction.

use salt_core::{
    EnvSecretStore, RedactingSecretStore, ReqwestExecutor, SecretRedactor, SsrfPolicyEnforcer,
};
use salt_executor::{RedactingEventSink, StdoutEventSink};
use salt_expr::RhaiEngine;
use salt_storage::FsStorage;
use salt_worker::{FileRunQueue, Worker};
use std::sync::Arc;
use std::time::Duration;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let state_dir = std::env::var("SALT_STATE_DIR").unwrap_or_else(|_| ".salt-worker".into());
    let queue_dir = std::env::var("SALT_QUEUE_DIR").unwrap_or_else(|_| ".salt-queue".into());
    let poll_ms: u64 = std::env::var("SALT_WORKER_POLL_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(500);

    let queue = Arc::new(FileRunQueue::new(queue_dir));
    let http = Arc::new(ReqwestExecutor::new(Arc::new(SsrfPolicyEnforcer)));
    let storage = Arc::new(FsStorage::new(state_dir));
    let engine = Arc::new(RhaiEngine::new());

    let redactor = Arc::new(SecretRedactor::new());
    let secrets = Arc::new(RedactingSecretStore::new(
        Arc::new(EnvSecretStore),
        redactor.clone(),
    ));
    let sink = Arc::new(RedactingEventSink::new(
        Arc::new(StdoutEventSink { verbose: true }),
        redactor,
    ));

    let worker = Worker::new(queue, http, storage, engine, secrets, sink);
    tracing::info!("salt-worker started (poll_ms={poll_ms})");

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                tracing::info!("salt-worker shutting down");
                break;
            }
            res = worker.process_next() => {
                match res {
                    Ok(Some(run)) => {
                        tracing::info!(run_id = %run.run_id, status = ?run.status, "processed job");
                    }
                    Ok(None) => {
                        tokio::time::sleep(Duration::from_millis(poll_ms)).await;
                    }
                    Err(err) => {
                        tracing::error!(error = %err, "worker job failed");
                    }
                }
            }
        }
    }
}
