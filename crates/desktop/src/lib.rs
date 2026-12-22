//! Desktop IPC bridge (`salt-desktop`) backing the Tauri v2 shell and Astro + React UI.

use indexmap::IndexMap;
use salt_core::{
    DefaultAssertionEvaluator, EnvSecretStore, HttpExecutor, RedactingSecretStore, SecretRedactor,
};
use salt_error::Result;
use salt_executor::{RedactingEventSink, VecEventSink};
use salt_expr::RhaiEngine;
use salt_model::RunResult;
use salt_runner::{parse_artifact_yaml, Artifact, Runner};
use salt_storage::Storage;
use salt_workflow::to_mermaid;
use serde_json::Value;
use std::sync::Arc;

/// Stateless command handler invoked by Tauri IPC commands (and unit tests).
pub struct DesktopBridge<H: HttpExecutor + 'static, S: Storage + 'static> {
    http: Arc<H>,
    storage: Arc<S>,
}

impl<H: HttpExecutor + 'static, S: Storage + 'static> DesktopBridge<H, S> {
    /// Creates a new [`DesktopBridge`] with injected HTTP executor and storage.
    pub fn new(http: Arc<H>, storage: Arc<S>) -> Self {
        Self { http, storage }
    }

    fn make_runner(&self) -> Runner<H, S> {
        let engine = Arc::new(RhaiEngine::new());
        let redactor = Arc::new(SecretRedactor::new());
        let secrets = Arc::new(RedactingSecretStore::new(
            Arc::new(EnvSecretStore),
            redactor.clone(),
        ));
        let sink = Arc::new(RedactingEventSink::new(
            Arc::new(VecEventSink::new()),
            redactor,
        ));
        Runner::new(
            Arc::clone(&self.http),
            Arc::clone(&self.storage),
            engine.clone(),
            secrets,
            Arc::new(DefaultAssertionEvaluator::new(engine)),
            sink,
            "desktop",
        )
    }

    /// Validates a Collection or Workflow YAML string without executing HTTP calls.
    pub fn validate_yaml(&self, yaml: &str) -> Result<Vec<String>> {
        self.make_runner().validate_yaml(yaml)
    }

    /// Renders a Workflow YAML as a Mermaid flowchart string.
    pub fn workflow_mermaid(&self, yaml: &str) -> Result<String> {
        match parse_artifact_yaml(yaml)? {
            Artifact::Workflow(wf) => Ok(to_mermaid(&wf)),
            Artifact::Collection(col) => Ok(format!(
                "flowchart TD\n  start([\"Collection: {}\"]) --> done([Done])",
                col.name
            )),
        }
    }

    /// Executes a Collection or Workflow YAML and returns the [`RunResult`].
    pub async fn run_yaml(
        &self,
        yaml: &str,
        env_name: Option<&str>,
        inputs: &IndexMap<String, Value>,
    ) -> Result<RunResult> {
        self.make_runner().run_yaml(yaml, env_name, inputs).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use salt_core::MockHttpExecutor;
    use salt_model::RawResponse;
    use salt_storage::InMemoryStorage;

    #[tokio::test]
    async fn desktop_bridge_validates_renders_mermaid_and_runs() {
        let mock = Arc::new(MockHttpExecutor::new());
        mock.push_response(RawResponse {
            status: 200,
            headers: IndexMap::new(),
            body: r#"{"ok":true}"#.into(),
            latency_ms: 3,
        });
        let bridge = DesktopBridge::new(mock, Arc::new(InMemoryStorage::new()));

        let yaml = r#"
api_version: salt/v1
kind: Collection
name: Desktop Smoke
requests:
  - id: ping
    method: GET
    url: https://example.com/ping
    assertions:
      - status: 200
"#;
        assert!(bridge.validate_yaml(yaml).unwrap().is_empty());
        assert!(bridge.workflow_mermaid(yaml).unwrap().contains("Desktop Smoke"));
        let res = bridge.run_yaml(yaml, None, &IndexMap::new()).await.unwrap();
        assert!(res.is_success());
    }
}
