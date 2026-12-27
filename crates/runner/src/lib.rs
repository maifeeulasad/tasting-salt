//! Unified orchestration facade (`salt-runner`) for running Collections and Workflows.

use chrono::Utc;
use indexmap::IndexMap;
use salt_core::{AssertionEvaluator, HttpExecutor, SecretStore};
use salt_error::{Result, SaltError};
use salt_executor::{
    run_request_spec_with, CompositeEventSink, EventSink, VecEventSink, WorkflowExecutor,
};
use salt_expr::{EvalScope, ScriptEngine};
use salt_model::{Collection, RunEvent, RunId, RunResult, RunStatus, StepResult, Workflow};
use salt_storage::Storage;
use salt_workflow::WorkflowIr;
use serde_json::Value;
use std::sync::Arc;
use std::time::Instant;

/// Parsed YAML artifact kind.
#[derive(Debug, Clone)]
pub enum Artifact {
    Collection(Collection),
    Workflow(Workflow),
}

/// Parses a YAML string into either a [`Collection`] or a [`Workflow`].
pub fn parse_artifact_yaml(yaml: &str) -> Result<Artifact> {
    let raw: serde_yaml::Value =
        serde_yaml::from_str(yaml).map_err(|e| SaltError::config(format!("YAML parse error: {e}")))?;

    let kind = raw.get("kind").and_then(|v| v.as_str());
    let is_workflow = match kind {
        Some("Workflow") => true,
        Some("Collection") => false,
        _ => raw.get("steps").is_some(),
    };

    if is_workflow {
        let wf: Workflow =
            serde_yaml::from_str(yaml).map_err(|e| SaltError::config(format!("Workflow schema error: {e}")))?;
        Ok(Artifact::Workflow(wf))
    } else {
        let col: Collection =
            serde_yaml::from_str(yaml).map_err(|e| SaltError::config(format!("Collection schema error: {e}")))?;
        Ok(Artifact::Collection(col))
    }
}

/// Unified facade executing Collections and Workflows with identical core semantics.
pub struct Runner<H: HttpExecutor + 'static, S: Storage> {
    http: Arc<H>,
    storage: Arc<S>,
    engine: Arc<dyn ScriptEngine>,
    secrets: Arc<dyn SecretStore>,
    assertions: Arc<dyn AssertionEvaluator>,
    sink: Arc<dyn EventSink>,
    workspace_id: String,
}

impl<H: HttpExecutor + 'static, S: Storage> Runner<H, S> {
    /// Constructs a new [`Runner`] for `workspace_id`.
    pub fn new(
        http: Arc<H>,
        storage: Arc<S>,
        engine: Arc<dyn ScriptEngine>,
        secrets: Arc<dyn SecretStore>,
        assertions: Arc<dyn AssertionEvaluator>,
        sink: Arc<dyn EventSink>,
        workspace_id: impl Into<String>,
    ) -> Self {
        Self {
            http,
            storage,
            engine,
            secrets,
            assertions,
            sink,
            workspace_id: workspace_id.into(),
        }
    }

    /// Validates a YAML artifact without executing any HTTP calls.
    pub fn validate_yaml(&self, yaml: &str) -> Result<Vec<String>> {
        match parse_artifact_yaml(yaml)? {
            Artifact::Collection(col) => {
                if col.requests.is_empty() {
                    return Err(SaltError::validation("collection has no requests"));
                }
                for req in &col.requests {
                    if let Some(ref pre) = req.pre_script {
                        self.engine.compile_check(pre)?;
                    }
                    if let Some(ref post) = req.post_script {
                        self.engine.compile_check(post)?;
                    }
                }
                Ok(vec![])
            }
            Artifact::Workflow(wf) => {
                let ir = WorkflowIr::compile(&wf, &*self.engine)?;
                Ok(ir.diagnostics.into_iter().map(|d| d.message).collect())
            }
        }
    }

    /// Runs a YAML artifact (Collection or Workflow), persists the [`RunResult`], and returns it.
    pub async fn run_yaml(
        &self,
        yaml: &str,
        env_name: Option<&str>,
        inputs: &IndexMap<String, Value>,
    ) -> Result<RunResult> {
        let result = match parse_artifact_yaml(yaml)? {
            Artifact::Collection(col) => self.run_collection(&col, env_name).await?,
            Artifact::Workflow(wf) => self.run_workflow(&wf, env_name, inputs).await?,
        };
        self.storage.save_run(&self.workspace_id, &result).await?;
        Ok(result)
    }

    /// Executes a [`Collection`] sequentially, preserving `vars` across requests.
    pub async fn run_collection(
        &self,
        col: &Collection,
        env_name: Option<&str>,
    ) -> Result<RunResult> {
        let run_id = RunId::new();
        let start = Instant::now();
        let collector = Arc::new(VecEventSink::new());
        let sink: Arc<dyn EventSink> = Arc::new(CompositeEventSink::new(vec![
            Arc::clone(&self.sink),
            collector.clone(),
        ]));

        sink.emit(&RunEvent::RunStarted {
            run_id: run_id.clone(),
            target_name: col.name.clone(),
            timestamp: Utc::now(),
        });

        let mut env = if let Some(name) = env_name {
            col.environments
                .get(name)
                .cloned()
                .ok_or_else(|| SaltError::config(format!("unknown environment `{name}`")))?
        } else if let Some(default_env) = col.environments.get("default") {
            default_env.clone()
        } else {
            IndexMap::new()
        };

        if let Some(ref base) = col.base_url {
            env.entry("base_url".into())
                .or_insert_with(|| Value::String(base.clone()));
        }

        let mut scope = EvalScope {
            env,
            ..Default::default()
        };

        let mut step_results = Vec::with_capacity(col.requests.len());
        let mut any_failed = false;

        if let Some(limit) = col.concurrency.filter(|&c| c > 1) {
            let sem = Arc::new(tokio::sync::Semaphore::new(limit));
            let mut set = tokio::task::JoinSet::new();
            for (idx, req) in col.requests.iter().cloned().enumerate() {
                let permit_sem = Arc::clone(&sem);
                let http = Arc::clone(&self.http);
                let engine = Arc::clone(&self.engine);
                let secrets = Arc::clone(&self.secrets);
                let assertions = Arc::clone(&self.assertions);
                let sink = Arc::clone(&sink);
                let run_id = run_id.clone();
                let mut req_scope = scope.clone();

                set.spawn(async move {
                    let _permit = permit_sem.acquire_owned().await.expect("semaphore open");
                    sink.emit(&RunEvent::StepStarted {
                        run_id: run_id.clone(),
                        step_id: req.id.clone(),
                        attempt: 1,
                        timestamp: Utc::now(),
                    });
                    let step_start = Instant::now();
                    let res = match run_request_spec_with(
                        &req,
                        &mut req_scope,
                        &*http,
                        &*engine,
                        &*secrets,
                        &*assertions,
                    )
                    .await
                    {
                        Ok((output, outcomes, resp)) => {
                            let duration_ms = step_start.elapsed().as_millis() as u64;
                            let passed = outcomes.iter().all(|a| a.passed);
                            sink.emit(&RunEvent::StepCompleted {
                                run_id,
                                step_id: req.id.clone(),
                                duration_ms,
                                output: output.clone(),
                                assertions: outcomes.clone(),
                                timestamp: Utc::now(),
                            });
                            StepResult {
                                step_id: req.id,
                                passed,
                                attempts: 1,
                                duration_ms,
                                output,
                                assertions: outcomes,
                                error: None,
                                response: resp,
                            }
                        }
                        Err(e) => {
                            sink.emit(&RunEvent::StepFailed {
                                run_id,
                                step_id: req.id.clone(),
                                error: e.to_string(),
                                will_retry: false,
                                timestamp: Utc::now(),
                            });
                            StepResult {
                                step_id: req.id,
                                passed: false,
                                attempts: 1,
                                duration_ms: step_start.elapsed().as_millis() as u64,
                                output: Value::Null,
                                assertions: vec![],
                                error: Some(e.to_string()),
                                response: None,
                            }
                        }
                    };
                    (idx, res)
                });
            }

            let mut indexed = Vec::with_capacity(col.requests.len());
            while let Some(joined) = set.join_next().await {
                let (idx, res) = joined.map_err(|e| SaltError::internal(format!("join error: {e}")))?;
                if !res.passed {
                    any_failed = true;
                }
                indexed.push((idx, res));
            }
            indexed.sort_by_key(|(idx, _)| *idx);
            step_results = indexed.into_iter().map(|(_, r)| r).collect();
        } else {
            for req in &col.requests {
                sink.emit(&RunEvent::StepStarted {
                    run_id: run_id.clone(),
                    step_id: req.id.clone(),
                    attempt: 1,
                    timestamp: Utc::now(),
                });

                let step_start = Instant::now();
                match run_request_spec_with(
                    req,
                    &mut scope,
                    &*self.http,
                    &*self.engine,
                    &*self.secrets,
                    &*self.assertions,
                )
                .await
                {
                    Ok((output, outcomes, resp)) => {
                        let duration_ms = step_start.elapsed().as_millis() as u64;
                        let passed = outcomes.iter().all(|a| a.passed);
                        if !passed {
                            any_failed = true;
                        }
                        scope.steps.insert(req.id.clone(), output.clone());
                        sink.emit(&RunEvent::StepCompleted {
                            run_id: run_id.clone(),
                            step_id: req.id.clone(),
                            duration_ms,
                            output: output.clone(),
                            assertions: outcomes.clone(),
                            timestamp: Utc::now(),
                        });
                        step_results.push(StepResult {
                            step_id: req.id.clone(),
                            passed,
                            attempts: 1,
                            duration_ms,
                            output,
                            assertions: outcomes,
                            error: None,
                            response: resp,
                        });
                    }
                    Err(e) => {
                        any_failed = true;
                        sink.emit(&RunEvent::StepFailed {
                            run_id: run_id.clone(),
                            step_id: req.id.clone(),
                            error: e.to_string(),
                            will_retry: false,
                            timestamp: Utc::now(),
                        });
                        step_results.push(StepResult {
                            step_id: req.id.clone(),
                            passed: false,
                            attempts: 1,
                            duration_ms: step_start.elapsed().as_millis() as u64,
                            output: Value::Null,
                            assertions: vec![],
                            error: Some(e.to_string()),
                            response: None,
                        });
                    }
                }
            }
        }

        let status = if any_failed {
            RunStatus::Failed
        } else {
            RunStatus::Succeeded
        };
        let duration_ms = start.elapsed().as_millis() as u64;

        sink.emit(&RunEvent::RunCompleted {
            run_id: run_id.clone(),
            status,
            outputs: IndexMap::new(),
            duration_ms,
            timestamp: Utc::now(),
        });

        Ok(RunResult {
            run_id,
            target_name: col.name.clone(),
            status,
            duration_ms,
            steps: step_results,
            outputs: IndexMap::new(),
            events: collector.events(),
        })
    }

    /// Compiles and executes a [`Workflow`].
    pub async fn run_workflow(
        &self,
        wf: &Workflow,
        env_name: Option<&str>,
        inputs: &IndexMap<String, Value>,
    ) -> Result<RunResult> {
        let ir = WorkflowIr::compile(wf, &*self.engine)?;
        let plan = ir.plan(inputs, env_name)?;
        let executor = WorkflowExecutor::new(
            Arc::clone(&self.http),
            Arc::clone(&self.engine),
            Arc::clone(&self.secrets),
            Arc::clone(&self.assertions),
            Arc::clone(&self.sink),
        );
        executor.execute(&plan).await
    }
}

/// Renders a [`RunResult`] as a CI-compatible JUnit XML report.
pub fn to_junit_xml(result: &RunResult) -> String {
    let total = result.steps.len();
    let failures = result.steps.iter().filter(|s| !s.passed).count();
    let total_secs = result.duration_ms as f64 / 1000.0;

    let mut xml = String::new();
    xml.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    xml.push_str(&format!(
        "<testsuites>\n  <testsuite name=\"{}\" tests=\"{total}\" failures=\"{failures}\" time=\"{total_secs:.3}\">\n",
        xml_escape(&result.target_name)
    ));

    for step in &result.steps {
        let step_secs = step.duration_ms as f64 / 1000.0;
        xml.push_str(&format!(
            "    <testcase name=\"{}\" classname=\"{}\" time=\"{step_secs:.3}\"",
            xml_escape(&step.step_id),
            xml_escape(&result.target_name),
        ));
        if step.passed {
            xml.push_str(" />\n");
        } else {
            let msg = step
                .error
                .clone()
                .unwrap_or_else(|| {
                    step.assertions
                        .iter()
                        .filter(|a| !a.passed)
                        .filter_map(|a| a.message.clone())
                        .collect::<Vec<_>>()
                        .join("; ")
                });
            xml.push_str(&format!(
                ">\n      <failure message=\"{}\" />\n    </testcase>\n",
                xml_escape(&msg)
            ));
        }
    }

    xml.push_str("  </testsuite>\n</testsuites>\n");
    xml
}

fn xml_escape(input: &str) -> String {
    input
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

/// Aggregated latency and pass/fail summary for a [`RunResult`].
#[derive(Debug, Clone, PartialEq)]
pub struct LatencyStats {
    pub total_steps: usize,
    pub passed: usize,
    pub failed: usize,
    pub min_ms: u64,
    pub p50_ms: u64,
    pub p95_ms: u64,
    pub p99_ms: u64,
    pub max_ms: u64,
    pub error_rate: f64,
}

/// Computes latency percentiles (`p50`, `p95`, `p99`) and error rate across all steps in `result`.
pub fn compute_latency_stats(result: &RunResult) -> LatencyStats {
    let total_steps = result.steps.len();
    if total_steps == 0 {
        return LatencyStats {
            total_steps: 0,
            passed: 0,
            failed: 0,
            min_ms: 0,
            p50_ms: 0,
            p95_ms: 0,
            p99_ms: 0,
            max_ms: 0,
            error_rate: 0.0,
        };
    }

    let passed = result.steps.iter().filter(|s| s.passed).count();
    let failed = total_steps - passed;
    let mut latencies: Vec<u64> = result
        .steps
        .iter()
        .map(|s| s.response.as_ref().map_or(s.duration_ms, |r| r.latency_ms))
        .collect();
    latencies.sort_unstable();

    let pct = |p: usize| -> u64 {
        let idx = ((latencies.len() - 1) * p) / 100;
        latencies[idx]
    };

    LatencyStats {
        total_steps,
        passed,
        failed,
        min_ms: latencies[0],
        p50_ms: pct(50),
        p95_ms: pct(95),
        p99_ms: pct(99),
        max_ms: latencies[latencies.len() - 1],
        error_rate: failed as f64 / total_steps as f64,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use salt_core::{DefaultAssertionEvaluator, MemorySecretStore, MockHttpExecutor};
    use salt_expr::RhaiEngine;
    use salt_model::RawResponse;
    use salt_storage::InMemoryStorage;

    #[tokio::test]
    async fn runner_auto_detects_collection_and_persists_run() {
        let mock = Arc::new(MockHttpExecutor::new());
        mock.push_response(RawResponse {
            status: 200,
            headers: IndexMap::new(),
            body: r#"{"ok":true}"#.into(),
            latency_ms: 5,
        });

        let storage = Arc::new(InMemoryStorage::new());
        let engine = Arc::new(RhaiEngine::new());
        let runner = Runner::new(
            mock,
            storage.clone(),
            engine.clone(),
            Arc::new(MemorySecretStore::new()),
            Arc::new(DefaultAssertionEvaluator::new(engine)),
            Arc::new(VecEventSink::new()),
            "default",
        );

        let yaml = r#"
api_version: salt/v1
kind: Collection
name: Smoke
base_url: https://api.example.com
requests:
  - id: ping
    method: GET
    url: "{{env.base_url}}/ping"
    assertions:
      - status: 200
      - jsonpath: $.ok
        equals: true
"#;

        let res = runner
            .run_yaml(yaml, None, &IndexMap::new())
            .await
            .expect("run_yaml");
        assert!(res.is_success());

        let loaded = storage
            .load_run("default", &res.run_id)
            .await
            .expect("run persisted");
        assert_eq!(loaded.run_id, res.run_id);

        let junit = to_junit_xml(&res);
        assert!(junit.contains("<testsuite name=\"Smoke\" tests=\"1\" failures=\"0\""));
        assert!(junit.contains("<testcase name=\"ping\""));
    }

    #[tokio::test]
    async fn runner_concurrent_collection_preserves_order() {
        let mock = Arc::new(MockHttpExecutor::new());
        for i in 0..3 {
            mock.push_response(RawResponse {
                status: 200,
                headers: IndexMap::new(),
                body: format!(r#"{{"i":{i}}}"#),
                latency_ms: 2,
            });
        }
        let storage = Arc::new(InMemoryStorage::new());
        let engine = Arc::new(RhaiEngine::new());
        let runner = Runner::new(
            mock,
            storage,
            engine.clone(),
            Arc::new(MemorySecretStore::new()),
            Arc::new(DefaultAssertionEvaluator::new(engine)),
            Arc::new(VecEventSink::new()),
            "default",
        );

        let yaml = r#"
api_version: salt/v1
kind: Collection
name: Concurrent
concurrency: 2
requests:
  - id: r1
    method: GET
    url: https://example.com/1
    assertions: [{ status: 200 }]
  - id: r2
    method: GET
    url: https://example.com/2
    assertions: [{ status: 200 }]
  - id: r3
    method: GET
    url: https://example.com/3
    assertions: [{ status: 200 }]
"#;
        let res = runner.run_yaml(yaml, None, &IndexMap::new()).await.unwrap();
        assert!(res.is_success());
        let ids: Vec<&str> = res.steps.iter().map(|s| s.step_id.as_str()).collect();
        assert_eq!(ids, vec!["r1", "r2", "r3"]);

        let stats = compute_latency_stats(&res);
        assert_eq!(stats.total_steps, 3);
        assert_eq!(stats.passed, 3);
        assert_eq!(stats.failed, 0);
        assert_eq!(stats.min_ms, 2);
        assert_eq!(stats.p95_ms, 2);
        assert_eq!(stats.error_rate, 0.0);
    }
}
