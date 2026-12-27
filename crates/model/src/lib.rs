//! Pure domain models for Tasting Salt (`salt-model`).
//!
//! This crate has **zero I/O** and **zero async runtime** dependencies. All types are
//! serializable with `serde` and cross every boundary (CLI, storage, executor, server).

pub mod collection;
pub mod event;
pub mod http;
pub mod openapi;
pub mod workflow;

pub use collection::{Assertion, AssertionOutcome, Collection, Environment, LatencyConstraint};
pub use event::{RunEvent, RunId, RunResult, RunState, RunStatus, StepResult};
pub use http::{
    Auth, Body, GraphqlBody, HttpMethod, MultipartField, PreparedRequest, RawResponse, RequestSpec,
};
pub use openapi::{export_openapi, export_openapi_yaml, import_openapi};
pub use workflow::{
    AssertStep, BranchStep, CheckpointStep, DelayStep, Edge, JoinPolicy, LoopStep, OnError,
    ParallelStep, ParamDecl, RequestStep, ScriptStep, Step, StepKind, SubWorkflowStep,
    WaitForStep, WebhookStep, Workflow,
};

use serde::{Deserialize, Serialize};
use std::fmt;

/// Default schema version for Tasting Salt YAML artifacts.
pub const API_VERSION: &str = "salt/v1";

pub(crate) fn default_api_version() -> String {
    API_VERSION.to_string()
}

/// Wrapper for sensitive secret values that redacts its contents in `Debug` and `Display`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SecretString(String);

impl SecretString {
    /// Wraps a plaintext secret string.
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// Explicitly exposes the underlying secret value at an authorized boundary.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretString([REDACTED])")
    }
}

impl fmt::Display for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use indexmap::IndexMap;
    use serde_json::json;

    #[test]
    fn secret_string_redacts_debug_and_display() {
        let secret = SecretString::new("sk_live_super_secret");
        assert_eq!(format!("{secret}"), "[REDACTED]");
        assert_eq!(format!("{secret:?}"), "SecretString([REDACTED])");
        assert_eq!(secret.expose(), "sk_live_super_secret");
    }

    #[test]
    fn collection_yaml_round_trip() {
        let yaml = r#"
api_version: salt/v1
kind: Collection
name: Smoke API
requests:
  - id: get_health
    method: GET
    url: https://httpbin.org/get
    assertions:
      - status: 200
      - latency_ms:
          lt: 2000
"#;
        let col: Collection = serde_yaml::from_str(yaml).expect("parse collection");
        assert_eq!(col.name, "Smoke API");
        assert_eq!(col.requests.len(), 1);
        assert_eq!(col.requests[0].method, HttpMethod::Get);
        assert_eq!(col.requests[0].assertions.len(), 2);

        let re_yaml = serde_yaml::to_string(&col).expect("serialize collection");
        let reparsed: Collection = serde_yaml::from_str(&re_yaml).expect("reparse");
        assert_eq!(col, reparsed);
    }

    #[test]
    fn workflow_yaml_round_trip() {
        let yaml = r#"
api_version: salt/v1
kind: Workflow
id: signup_e2e
name: E2E Signup
steps:
  - id: create_user
    type: request
    request:
      id: req_create
      method: POST
      url: "{{env.base_url}}/users"
      body:
        type: json
        value:
          email: "alice@example.com"
  - id: wait_ready
    type: delay
    duration_ms: 100
edges:
  - from: create_user
    to: wait_ready
"#;
        let wf: Workflow = serde_yaml::from_str(yaml).expect("parse workflow");
        assert_eq!(wf.id, "signup_e2e");
        assert_eq!(wf.steps.len(), 2);
        assert_eq!(wf.edges.len(), 1);
    }

    #[test]
    fn run_state_fold_is_deterministic() {
        let run_id = RunId::new();
        let now = Utc::now();
        let events = vec![
            RunEvent::RunStarted {
                run_id: run_id.clone(),
                target_name: "demo".into(),
                timestamp: now,
            },
            RunEvent::StepStarted {
                run_id: run_id.clone(),
                step_id: "s1".into(),
                attempt: 1,
                timestamp: now,
            },
            RunEvent::StepCompleted {
                run_id: run_id.clone(),
                step_id: "s1".into(),
                duration_ms: 42,
                output: json!({"ok": true}),
                assertions: vec![],
                timestamp: now,
            },
            RunEvent::RunCompleted {
                run_id: run_id.clone(),
                status: RunStatus::Succeeded,
                outputs: IndexMap::new(),
                duration_ms: 50,
                timestamp: now,
            },
        ];

        let state = RunState::fold(&events);
        assert_eq!(state.status, RunStatus::Succeeded);
        assert_eq!(state.completed_steps.get("s1"), Some(&json!({"ok": true})));
        assert_eq!(state.total_duration_ms, 50);
    }
}
