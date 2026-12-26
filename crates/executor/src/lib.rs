//! DAG workflow executor (`salt-executor`) and [`EventSink`] observer abstractions.

pub mod sink;

pub use sink::{CompositeEventSink, EventSink, RedactingEventSink, StdoutEventSink, VecEventSink};

use async_trait::async_trait;
use chrono::Utc;
use indexmap::IndexMap;
use salt_core::{prepare_request, AssertionEvaluator, HttpExecutor, SecretStore};
use salt_error::{Result, SaltError};
use salt_expr::{EvalScope, ScriptEngine};
use salt_model::{
    AssertionOutcome, JoinPolicy, OnError, RawResponse, RequestSpec, RunEvent, RunId, RunResult,
    RunStatus, Step, StepKind, StepResult,
};
use salt_workflow::{ExecutionPlan, WorkflowIr};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::oneshot;
use tokio::task::JoinSet;

/// Abstraction for delivering external webhook payloads to suspended workflow steps.
#[async_trait]
pub trait WebhookBus: Send + Sync {
    /// Delivers a webhook payload for `(run_id, step_id)`.
    async fn publish(&self, run_id: &str, step_id: &str, payload: Value);

    /// Waits up to `timeout` for a webhook payload on `(run_id, step_id)`.
    async fn wait_for(&self, run_id: &str, step_id: &str, timeout: Duration) -> Result<Value>;
}

/// Thread-safe in-memory [`WebhookBus`] supporting both publish-first and wait-first ordering.
#[derive(Default)]
pub struct InMemoryWebhookBus {
    waiters: Mutex<HashMap<(String, String), oneshot::Sender<Value>>>,
    buffered: Mutex<HashMap<(String, String), Value>>,
}

impl InMemoryWebhookBus {
    /// Creates an empty [`InMemoryWebhookBus`].
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl WebhookBus for InMemoryWebhookBus {
    async fn publish(&self, run_id: &str, step_id: &str, payload: Value) {
        let key = (run_id.to_string(), step_id.to_string());
        let tx = self.waiters.lock().expect("lock waiters").remove(&key);
        if let Some(sender) = tx {
            let _ = sender.send(payload);
        } else {
            self.buffered.lock().expect("lock buffered").insert(key, payload);
        }
    }

    async fn wait_for(&self, run_id: &str, step_id: &str, timeout: Duration) -> Result<Value> {
        let key = (run_id.to_string(), step_id.to_string());
        if let Some(early) = self.buffered.lock().expect("lock buffered").remove(&key) {
            return Ok(early);
        }
        let (tx, rx) = oneshot::channel();
        self.waiters.lock().expect("lock waiters").insert(key.clone(), tx);

        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(val)) => Ok(val),
            Ok(Err(_)) => Err(SaltError::internal("webhook channel closed unexpectedly")),
            Err(_) => {
                self.waiters.lock().expect("lock waiters").remove(&key);
                Err(SaltError::timeout(format!(
                    "webhook `{step_id}` timed out after {}ms",
                    timeout.as_millis()
                )))
            }
        }
    }
}

/// Executes compiled [`ExecutionPlan`]s against injected trait implementations.
pub struct WorkflowExecutor<H: HttpExecutor + 'static> {
    http: Arc<H>,
    engine: Arc<dyn ScriptEngine>,
    secrets: Arc<dyn SecretStore>,
    assertions: Arc<dyn AssertionEvaluator>,
    sink: Arc<dyn EventSink>,
    webhooks: Option<Arc<dyn WebhookBus>>,
}

impl<H: HttpExecutor + 'static> WorkflowExecutor<H> {
    /// Constructs a new [`WorkflowExecutor`] with explicit dependency injection.
    pub fn new(
        http: Arc<H>,
        engine: Arc<dyn ScriptEngine>,
        secrets: Arc<dyn SecretStore>,
        assertions: Arc<dyn AssertionEvaluator>,
        sink: Arc<dyn EventSink>,
    ) -> Self {
        Self {
            http,
            engine,
            secrets,
            assertions,
            sink,
            webhooks: None,
        }
    }

    /// Attaches a [`WebhookBus`] for handling [`StepKind::Webhook`] steps.
    pub fn with_webhooks(mut self, webhooks: Arc<dyn WebhookBus>) -> Self {
        self.webhooks = Some(webhooks);
        self
    }

    /// Executes a workflow [`ExecutionPlan`] and returns the full [`RunResult`].
    pub async fn execute(&self, plan: &ExecutionPlan) -> Result<RunResult> {
        self.resume_from_events(plan, &[]).await
    }

    /// Resumes a workflow [`ExecutionPlan`] from a prior [`RunEvent`] log, skipping
    /// already-completed steps and restoring variables from the latest checkpoint snapshot.
    pub async fn resume_from_events(
        &self,
        plan: &ExecutionPlan,
        prior_events: &[RunEvent],
    ) -> Result<RunResult> {
        let prior_state = salt_model::RunState::fold(prior_events);
        let run_id = prior_state.run_id.clone().unwrap_or_default();
        let run_start = Instant::now();
        let collector = Arc::new(VecEventSink::new());
        let sink: Arc<dyn EventSink> = Arc::new(CompositeEventSink::new(vec![
            Arc::clone(&self.sink),
            collector.clone(),
        ]));

        if prior_events.is_empty() {
            sink.emit(&RunEvent::RunStarted {
                run_id: run_id.clone(),
                target_name: plan.ir.name.clone(),
                timestamp: Utc::now(),
            });
        }

        let mut scope = EvalScope {
            inputs: plan.resolved_inputs.clone(),
            env: plan.resolved_env.clone(),
            steps: prior_state.completed_steps.clone(),
            ..Default::default()
        };
        // Restore `vars` from the latest CheckpointReached snapshot if present.
        for ev in prior_events.iter().rev() {
            if let RunEvent::CheckpointReached { snapshot, .. } = ev {
                if let Some(vars_obj) = snapshot.get("vars").and_then(|v| v.as_object()) {
                    for (k, v) in vars_obj {
                        scope.vars.insert(k.clone(), v.clone());
                    }
                }
                break;
            }
        }
        scope
            .workflow
            .insert("run_id".into(), Value::String(run_id.0.clone()));
        scope
            .workflow
            .insert("name".into(), Value::String(plan.ir.name.clone()));

        let mut step_results = Vec::new();
        let mut skipped_steps: HashSet<String> = HashSet::new();
        let mut run_failed = false;

        let step_index: HashMap<String, usize> = plan
            .ir
            .ordered_steps
            .iter()
            .enumerate()
            .map(|(i, s)| (s.id.clone(), i))
            .collect();

        let budget = plan
            .ir
            .budget_ms
            .map(|ms| run_start + Duration::from_millis(ms));
        let mut budget_exceeded = false;

        let mut idx = 0usize;
        while idx < plan.ir.ordered_steps.len() {
            if let Some(deadline) = budget {
                if Instant::now() >= deadline {
                    budget_exceeded = true;
                    run_failed = true;
                    break;
                }
            }

            let step = &plan.ir.ordered_steps[idx];
            if prior_state.completed_steps.contains_key(&step.id) {
                idx += 1;
                continue;
            }
            if skipped_steps.contains(&step.id) {
                idx += 1;
                continue;
            }

            // Check incoming edge guards: if all incoming edges are false or skipped, skip.
            if let Some(deps) = plan.ir.incoming_deps.get(&step.id) {
                if !deps.is_empty() {
                    let any_dep_active = deps.iter().any(|d| !skipped_steps.contains(d));
                    if !any_dep_active {
                        skipped_steps.insert(step.id.clone());
                        idx += 1;
                        continue;
                    }
                    let mut guard_ok = false;
                    for dep in deps {
                        if skipped_steps.contains(dep) {
                            continue;
                        }
                        if let Some(edges) = plan.ir.outgoing_edges.get(dep) {
                            for edge in edges.iter().filter(|e| e.to == step.id) {
                                let passed = match &edge.guard {
                                    Some(g) => self.engine.eval_bool(g, &scope).unwrap_or(false),
                                    None => true,
                                };
                                if passed {
                                    guard_ok = true;
                                }
                            }
                        }
                    }
                    if !guard_ok {
                        skipped_steps.insert(step.id.clone());
                        idx += 1;
                        continue;
                    }
                }
            }

            let res = self
                .execute_step_with_policy(&run_id, step, &mut scope, &*sink, &mut skipped_steps)
                .await;

            match res {
                Ok(step_res) => {
                    let passed = step_res.passed;
                    scope
                        .steps
                        .insert(step.id.clone(), step_res.output.clone());
                    step_results.push(step_res);
                    if !passed {
                        match &step.on_error {
                            OnError::Continue => {}
                            OnError::Goto { target } => {
                                if let Some(&next_idx) = step_index.get(target) {
                                    idx = next_idx;
                                    continue;
                                }
                                run_failed = true;
                                break;
                            }
                            _ => {
                                run_failed = true;
                                break;
                            }
                        }
                    }
                }
                Err(err) => {
                    step_results.push(StepResult {
                        step_id: step.id.clone(),
                        passed: false,
                        attempts: 1,
                        duration_ms: 0,
                        output: Value::Null,
                        assertions: vec![],
                        error: Some(err.to_string()),
                        response: None,
                    });
                    match &step.on_error {
                        OnError::Continue => {}
                        OnError::Goto { target } => {
                            if let Some(&next_idx) = step_index.get(target) {
                                idx = next_idx;
                                continue;
                            }
                            run_failed = true;
                            break;
                        }
                        _ => {
                            run_failed = true;
                            break;
                        }
                    }
                }
            }
            idx += 1;
        }

        let mut outputs = IndexMap::new();
        if !run_failed {
            for (k, expr) in &plan.ir.outputs {
                if let Ok(val) = self.engine.eval_value(expr, &scope) {
                    outputs.insert(k.clone(), val);
                }
            }
        }

        let status = if run_failed {
            RunStatus::Failed
        } else {
            RunStatus::Succeeded
        };
        let duration_ms = run_start.elapsed().as_millis() as u64;

        if budget_exceeded {
            sink.emit(&RunEvent::StepFailed {
                run_id: run_id.clone(),
                step_id: "__budget__".to_string(),
                error: format!(
                    "workflow wall-clock budget exceeded ({} ms)",
                    plan.ir.budget_ms.unwrap_or(0)
                ),
                will_retry: false,
                timestamp: Utc::now(),
            });
        }

        sink.emit(&RunEvent::RunCompleted {
            run_id: run_id.clone(),
            status,
            outputs: outputs.clone(),
            duration_ms,
            timestamp: Utc::now(),
        });

        Ok(RunResult {
            run_id,
            target_name: plan.ir.name.clone(),
            status,
            duration_ms,
            steps: step_results,
            outputs,
            events: collector.events(),
        })
    }

    async fn execute_step_with_policy(
        &self,
        run_id: &RunId,
        step: &Step,
        scope: &mut EvalScope,
        sink: &dyn EventSink,
        skipped_steps: &mut HashSet<String>,
    ) -> Result<StepResult> {
        let max_attempts = match &step.on_error {
            OnError::Retry { max, .. } => *max + 1,
            _ => 1,
        };
        let backoff_ms = match &step.on_error {
            OnError::Retry { backoff_ms, .. } => *backoff_ms,
            _ => 0,
        };

        let mut last_err: Option<SaltError> = None;

        for attempt in 1..=max_attempts {
            sink.emit(&RunEvent::StepStarted {
                run_id: run_id.clone(),
                step_id: step.id.clone(),
                attempt,
                timestamp: Utc::now(),
            });

            let start = Instant::now();
            let fut = self.execute_step_once(run_id, step, scope, sink, skipped_steps);
            let attempt_result = match step.timeout_ms {
                Some(ms) => match tokio::time::timeout(Duration::from_millis(ms), fut).await {
                    Ok(inner) => inner,
                    Err(_) => Err(SaltError::timeout(format!(
                        "step `{}` exceeded timeout of {} ms",
                        step.id, ms
                    ))),
                },
                None => fut.await,
            };
            match attempt_result {
                Ok((output, assertions, response)) => {
                    let duration_ms = start.elapsed().as_millis() as u64;
                    let all_passed = assertions.iter().all(|a| a.passed);

                    if all_passed {
                        sink.emit(&RunEvent::StepCompleted {
                            run_id: run_id.clone(),
                            step_id: step.id.clone(),
                            duration_ms,
                            output: output.clone(),
                            assertions: assertions.clone(),
                            timestamp: Utc::now(),
                        });
                        return Ok(StepResult {
                            step_id: step.id.clone(),
                            passed: true,
                            attempts: attempt,
                            duration_ms,
                            output,
                            assertions,
                            error: None,
                            response,
                        });
                    }

                    let fail_msg = assertions
                        .iter()
                        .filter(|a| !a.passed)
                        .filter_map(|a| a.message.clone())
                        .collect::<Vec<_>>()
                        .join("; ");
                    let will_retry = attempt < max_attempts;
                    sink.emit(&RunEvent::StepFailed {
                        run_id: run_id.clone(),
                        step_id: step.id.clone(),
                        error: fail_msg.clone(),
                        will_retry,
                        timestamp: Utc::now(),
                    });

                    if !will_retry {
                        return Ok(StepResult {
                            step_id: step.id.clone(),
                            passed: false,
                            attempts: attempt,
                            duration_ms,
                            output,
                            assertions,
                            error: Some(fail_msg),
                            response,
                        });
                    }
                    last_err = Some(SaltError::assertion(fail_msg));
                }
                Err(e) => {
                    let will_retry = attempt < max_attempts;
                    sink.emit(&RunEvent::StepFailed {
                        run_id: run_id.clone(),
                        step_id: step.id.clone(),
                        error: e.to_string(),
                        will_retry,
                        timestamp: Utc::now(),
                    });
                    last_err = Some(e);
                    if !will_retry {
                        break;
                    }
                }
            }

            if backoff_ms > 0 {
                tokio::time::sleep(Duration::from_millis(backoff_ms * u64::from(attempt))).await;
            }
        }

        Err(last_err.unwrap_or_else(|| SaltError::internal("step execution failed")))
    }

    async fn execute_step_once(
        &self,
        run_id: &RunId,
        step: &Step,
        scope: &mut EvalScope,
        sink: &dyn EventSink,
        skipped_steps: &mut HashSet<String>,
    ) -> Result<(Value, Vec<AssertionOutcome>, Option<RawResponse>)> {
        match &step.kind {
            StepKind::Request(req_step) => {
                self.run_request_spec(&req_step.request, scope).await
            }
            StepKind::Script(s) => {
                let val = self.engine.eval_script(&s.code, scope)?;
                Ok((val, vec![], None))
            }
            StepKind::Branch(b) => {
                let cond = self.engine.eval_bool(&b.condition, scope)?;
                if cond {
                    if let Some(ref else_id) = b.else_step {
                        skipped_steps.insert(else_id.clone());
                    }
                    Ok((json!({"taken": "then", "target": b.then_step}), vec![], None))
                } else {
                    skipped_steps.insert(b.then_step.clone());
                    Ok((json!({"taken": "else", "target": b.else_step}), vec![], None))
                }
            }
            StepKind::Delay(d) => {
                tokio::time::sleep(Duration::from_millis(d.duration_ms)).await;
                Ok((json!({"slept_ms": d.duration_ms}), vec![], None))
            }
            StepKind::Assert(a) => {
                let dummy = RawResponse {
                    status: 200,
                    headers: IndexMap::new(),
                    body: String::new(),
                    latency_ms: 0,
                };
                let outcomes: Vec<AssertionOutcome> = a
                    .assertions
                    .iter()
                    .map(|rule| self.assertions.eval(rule, &dummy, scope))
                    .collect();
                Ok((json!({"checked": outcomes.len()}), outcomes, None))
            }
            StepKind::WaitFor(w) => {
                let deadline = Instant::now() + Duration::from_millis(w.timeout_ms);
                loop {
                    let (out, assertions, resp) = self.run_request_spec(&w.request, scope).await?;
                    scope.steps.insert(step.id.clone(), out.clone());
                    // Bind `response.*` into scope for the until expression so
                    // users can write `response.status == 200` without needing to
                    // thread their own step id through. `run_request_spec_with`
                    // clears `scope.response` after assertion eval; we restore it
                    // just for the until check and clear it again on the way out.
                    scope.response = out.get("response").cloned();
                    let hit = self.engine.eval_bool(&w.until, scope)?;
                    scope.response = None;
                    if hit {
                        return Ok((out, assertions, resp));
                    }
                    if Instant::now() >= deadline {
                        return Err(SaltError::timeout(format!(
                            "wait_for step `{}` timed out after {}ms",
                            step.id, w.timeout_ms
                        )));
                    }
                    tokio::time::sleep(Duration::from_millis(w.interval_ms)).await;
                }
            }
            StepKind::Loop(l) => {
                let mut iterations = Vec::new();
                if let Some(ref over_expr) = l.over {
                    let val = self.engine.eval_value(over_expr, scope)?;
                    let items = val.as_array().ok_or_else(|| {
                        SaltError::expr_eval(format!(
                            "loop `over` expression `{over_expr}` must evaluate to an array"
                        ))
                    })?;
                    for (idx, item) in items.iter().enumerate() {
                        if idx as u32 >= l.max_iterations {
                            break;
                        }
                        scope.loop_ctx = Some(json!({"index": idx, "item": item}));
                        let mut iter_out = serde_json::Map::new();
                        for child in &l.steps {
                            let (out, assertions, _) = Box::pin(self.execute_step_once(
                                run_id,
                                child,
                                scope,
                                sink,
                                skipped_steps,
                            ))
                            .await?;
                            if assertions.iter().any(|a| !a.passed) {
                                return Err(SaltError::assertion(format!(
                                    "loop child `{}` assertion failed at index {idx}",
                                    child.id
                                )));
                            }
                            scope.steps.insert(child.id.clone(), out.clone());
                            iter_out.insert(child.id.clone(), out);
                        }
                        iterations.push(Value::Object(iter_out));
                    }
                } else if let Some(ref while_expr) = l.while_expr {
                    let mut idx = 0u32;
                    while idx < l.max_iterations && self.engine.eval_bool(while_expr, scope)? {
                        scope.loop_ctx = Some(json!({"index": idx}));
                        let mut iter_out = serde_json::Map::new();
                        for child in &l.steps {
                            let (out, assertions, _) = Box::pin(self.execute_step_once(
                                run_id,
                                child,
                                scope,
                                sink,
                                skipped_steps,
                            ))
                            .await?;
                            if assertions.iter().any(|a| !a.passed) {
                                return Err(SaltError::assertion(format!(
                                    "loop child `{}` assertion failed at iteration {idx}",
                                    child.id
                                )));
                            }
                            scope.steps.insert(child.id.clone(), out.clone());
                            iter_out.insert(child.id.clone(), out);
                        }
                        iterations.push(Value::Object(iter_out));
                        idx += 1;
                    }
                }
                scope.loop_ctx = None;
                Ok((Value::Array(iterations), vec![], None))
            }
            StepKind::Parallel(p) => {
                if let Some(worker_count) = p.count {
                    let mut worker_set = JoinSet::new();
                    let think_ms = p.think_time_ms.unwrap_or(0);
                    for worker_idx in 0..worker_count {
                        let steps = p.steps.clone();
                        let mut child_scope = scope.clone();
                        child_scope.loop_ctx = Some(json!({"worker": worker_idx}));
                        let http = Arc::clone(&self.http);
                        let engine = Arc::clone(&self.engine);
                        let secrets = Arc::clone(&self.secrets);
                        let assertions = Arc::clone(&self.assertions);

                        worker_set.spawn(async move {
                            let mut worker_out = serde_json::Map::new();
                            for (step_idx, child) in steps.iter().enumerate() {
                                if step_idx > 0 && think_ms > 0 {
                                    tokio::time::sleep(Duration::from_millis(think_ms)).await;
                                }
                                let val = execute_parallel_leaf(
                                    child,
                                    child_scope.clone(),
                                    &*http,
                                    &*engine,
                                    &*secrets,
                                    &*assertions,
                                )
                                .await?;
                                child_scope.steps.insert(child.id.clone(), val.clone());
                                worker_out.insert(child.id.clone(), val);
                            }
                            Ok::<(String, Value), SaltError>((
                                format!("worker_{worker_idx}"),
                                Value::Object(worker_out),
                            ))
                        });
                    }

                    let mut results = serde_json::Map::new();
                    let mut any_ok = false;
                    while let Some(joined) = worker_set.join_next().await {
                        let res = joined
                            .map_err(|e| SaltError::internal(format!("parallel join error: {e}")))?;
                        match res {
                            Ok((wid, val)) => {
                                any_ok = true;
                                results.insert(wid, val);
                                if p.join == JoinPolicy::First {
                                    worker_set.abort_all();
                                    break;
                                }
                            }
                            Err(e) => {
                                if p.join == JoinPolicy::All {
                                    worker_set.abort_all();
                                    return Err(e);
                                }
                            }
                        }
                    }
                    if p.join == JoinPolicy::Any && !any_ok {
                        return Err(SaltError::assertion(
                            "all parallel workers failed under JoinPolicy::Any",
                        ));
                    }
                    return Ok((Value::Object(results), vec![], None));
                }

                let mut set = JoinSet::new();
                for child in &p.steps {
                    let child = child.clone();
                    let child_scope = scope.clone();
                    let http = Arc::clone(&self.http);
                    let engine = Arc::clone(&self.engine);
                    let secrets = Arc::clone(&self.secrets);
                    let assertions = Arc::clone(&self.assertions);

                    set.spawn(async move {
                        let res = execute_parallel_leaf(
                            &child,
                            child_scope,
                            &*http,
                            &*engine,
                            &*secrets,
                            &*assertions,
                        )
                        .await;
                        (child.id, res)
                    });
                }

                let mut results = serde_json::Map::new();
                let mut any_ok = false;

                while let Some(joined) = set.join_next().await {
                    let (cid, res) = joined
                        .map_err(|e| SaltError::internal(format!("parallel join error: {e}")))?;
                    match res {
                        Ok(val) => {
                            any_ok = true;
                            results.insert(cid, val);
                            if p.join == JoinPolicy::First {
                                set.abort_all();
                                break;
                            }
                        }
                        Err(e) => {
                            if p.join == JoinPolicy::All {
                                set.abort_all();
                                return Err(e);
                            }
                        }
                    }
                }

                if p.join == JoinPolicy::Any && !any_ok {
                    return Err(SaltError::assertion(
                        "all parallel branches failed under JoinPolicy::Any",
                    ));
                }

                Ok((Value::Object(results), vec![], None))
            }
            StepKind::Checkpoint(cp) => {
                let snapshot = json!({
                    "vars": scope.vars,
                    "steps": scope.steps,
                });
                sink.emit(&RunEvent::CheckpointReached {
                    run_id: run_id.clone(),
                    step_id: step.id.clone(),
                    label: cp.label.clone(),
                    snapshot: snapshot.clone(),
                    timestamp: Utc::now(),
                });
                Ok((
                    json!({"checkpoint": cp.label.clone().unwrap_or_else(|| step.id.clone())}),
                    vec![],
                    None,
                ))
            }
            StepKind::SubWorkflow(sw) => {
                let mut sub_inputs = IndexMap::new();
                for (k, expr) in &sw.inputs {
                    sub_inputs.insert(k.clone(), self.engine.eval_value(expr, scope)?);
                }
                let ir = WorkflowIr::compile(&sw.workflow, &*self.engine)?;
                let mut plan = ir.plan(&sub_inputs, None)?;
                // Inherit parent environment variables when child does not override them.
                for (k, v) in &scope.env {
                    plan.resolved_env.entry(k.clone()).or_insert_with(|| v.clone());
                }
                let child_exec = WorkflowExecutor::new(
                    Arc::clone(&self.http),
                    Arc::clone(&self.engine),
                    Arc::clone(&self.secrets),
                    Arc::clone(&self.assertions),
                    Arc::new(VecEventSink::new()),
                );
                let child_res = Box::pin(child_exec.execute(&plan)).await?;
                if !child_res.is_success() {
                    return Err(SaltError::assertion(format!(
                        "sub-workflow `{}` failed",
                        sw.workflow.id
                    )));
                }
                Ok((json!({ "outputs": child_res.outputs }), vec![], None))
            }
            StepKind::Webhook(w) => {
                let bus = self.webhooks.as_ref().ok_or_else(|| {
                    SaltError::config("webhook step requires a configured WebhookBus")
                })?;
                let payload = bus
                    .wait_for(&run_id.0, &step.id, Duration::from_millis(w.timeout_ms))
                    .await?;
                Ok((json!({ "payload": payload }), vec![], None))
            }
            _ => Err(SaltError::internal("unsupported step kind")),
        }
    }

    async fn run_request_spec(
        &self,
        spec: &RequestSpec,
        scope: &mut EvalScope,
    ) -> Result<(Value, Vec<AssertionOutcome>, Option<RawResponse>)> {
        run_request_spec_with(
            spec,
            scope,
            &*self.http,
            &*self.engine,
            &*self.secrets,
            &*self.assertions,
        )
        .await
    }
}

async fn execute_parallel_leaf<H: HttpExecutor>(
    step: &Step,
    mut scope: EvalScope,
    http: &H,
    engine: &dyn ScriptEngine,
    secrets: &dyn SecretStore,
    assertions: &dyn AssertionEvaluator,
) -> Result<Value> {
    match &step.kind {
        StepKind::Request(req_step) => {
            let (out, outcomes, _) =
                run_request_spec_with(&req_step.request, &mut scope, http, engine, secrets, assertions)
                    .await?;
            if outcomes.iter().any(|a| !a.passed) {
                return Err(SaltError::assertion(format!(
                    "parallel request `{}` assertion failed",
                    step.id
                )));
            }
            Ok(out)
        }
        StepKind::Script(s) => engine.eval_script(&s.code, &mut scope),
        StepKind::Delay(d) => {
            tokio::time::sleep(Duration::from_millis(d.duration_ms)).await;
            Ok(json!({"slept_ms": d.duration_ms}))
        }
        _ => Err(SaltError::validation(format!(
            "step `{}` inside parallel must be Request, Script, or Delay",
            step.id
        ))),
    }
}

/// Shared helper to execute a single [`RequestSpec`] with pre/post scripts and assertions.
pub async fn run_request_spec_with<H: HttpExecutor + ?Sized>(
    spec: &RequestSpec,
    scope: &mut EvalScope,
    http: &H,
    engine: &dyn ScriptEngine,
    secrets: &dyn SecretStore,
    assertions: &dyn AssertionEvaluator,
) -> Result<(Value, Vec<AssertionOutcome>, Option<RawResponse>)> {
    if let Some(ref pre) = spec.pre_script {
        engine.eval_script(pre, scope)?;
    }

    let prepared = prepare_request(spec, scope, engine, secrets)?;
    let resp = http.execute(&prepared).await?;

    let resp_json = resp.json_or_null();
    let resp_val = json!({
        "status": resp.status,
        "headers": resp.headers,
        "body": resp.body,
        "json": resp_json,
        "latency_ms": resp.latency_ms,
    });
    scope.response = Some(resp_val.clone());

    if let Some(ref post) = spec.post_script {
        engine.eval_script(post, scope)?;
    }

    let outcomes: Vec<AssertionOutcome> = spec
        .assertions
        .iter()
        .map(|a| assertions.eval(a, &resp, scope))
        .collect();
    scope.response = None;

    Ok((json!({ "response": resp_val }), outcomes, Some(resp)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use salt_core::{DefaultAssertionEvaluator, MemorySecretStore, MockHttpExecutor};
    use salt_expr::RhaiEngine;
    use salt_model::{
        Assertion, BranchStep, Edge, HttpMethod, LoopStep, ParallelStep, RequestStep, ScriptStep,
        Workflow,
    };
    use salt_workflow::WorkflowIr;

    fn make_executor(
        mock: Arc<MockHttpExecutor>,
    ) -> (WorkflowExecutor<MockHttpExecutor>, Arc<VecEventSink>) {
        let engine = Arc::new(RhaiEngine::new());
        let secrets = Arc::new(MemorySecretStore::new());
        let assertions = Arc::new(DefaultAssertionEvaluator::new(engine.clone()));
        let sink = Arc::new(VecEventSink::new());
        let exec = WorkflowExecutor::new(mock, engine, secrets, assertions, sink.clone());
        (exec, sink)
    }

    #[tokio::test]
    async fn executes_request_branch_and_outputs() {
        let mock = Arc::new(MockHttpExecutor::new());
        mock.push_response(RawResponse {
            status: 200,
            headers: IndexMap::new(),
            body: r#"{"active":true,"id":7}"#.into(),
            latency_ms: 15,
        });
        mock.push_response(RawResponse {
            status: 200,
            headers: IndexMap::new(),
            body: r#"{"welcomed":true}"#.into(),
            latency_ms: 10,
        });

        let wf = Workflow {
            api_version: "salt/v1".into(),
            kind: "Workflow".into(),
            id: "branch_test".into(),
            name: "Branch Test".into(),
            version: 1,
            inputs: vec![],
            environments: IndexMap::new(),
            steps: vec![
                Step {
                    id: "fetch".into(),
                    name: None,
                    on_error: OnError::Fail,
                    timeout_ms: None,
                    kind: StepKind::Request(RequestStep {
                        request: RequestSpec {
                            id: "r1".into(),
                            name: None,
                            method: HttpMethod::Get,
                            url: "https://api.example.com/me".into(),
                            headers: IndexMap::new(),
                            query: IndexMap::new(),
                            auth: Default::default(),
                            body: Default::default(),
                            timeout_ms: None,
                            pre_script: None,
                            post_script: None,
                            assertions: vec![Assertion::Status { status: 200 }],
                        },
                    }),
                },
                Step {
                    id: "check".into(),
                    name: None,
                    on_error: OnError::Fail,
                    timeout_ms: None,
                    kind: StepKind::Branch(BranchStep {
                        condition: "steps.fetch.response.json.active == true".into(),
                        then_step: "welcome".into(),
                        else_step: Some("remind".into()),
                    }),
                },
                Step {
                    id: "welcome".into(),
                    name: None,
                    on_error: OnError::Fail,
                    timeout_ms: None,
                    kind: StepKind::Request(RequestStep {
                        request: RequestSpec {
                            id: "r2".into(),
                            name: None,
                            method: HttpMethod::Post,
                            url: "https://api.example.com/welcome/{{steps.fetch.response.json.id}}"
                                .into(),
                            headers: IndexMap::new(),
                            query: IndexMap::new(),
                            auth: Default::default(),
                            body: Default::default(),
                            timeout_ms: None,
                            pre_script: None,
                            post_script: None,
                            assertions: vec![Assertion::Status { status: 200 }],
                        },
                    }),
                },
                Step {
                    id: "remind".into(),
                    name: None,
                    on_error: OnError::Fail,
                    timeout_ms: None,
                    kind: StepKind::Script(ScriptStep {
                        code: "42".into(),
                    }),
                },
            ],
            edges: vec![
                Edge {
                    from: "fetch".into(),
                    to: "check".into(),
                    guard: None,
                },
                Edge {
                    from: "check".into(),
                    to: "welcome".into(),
                    guard: None,
                },
                Edge {
                    from: "check".into(),
                    to: "remind".into(),
                    guard: None,
                },
            ],
            outputs: IndexMap::from([("user_id".into(), "steps.fetch.response.json.id".into())]),
            budget_ms: None,
        };

        let engine = RhaiEngine::new();
        let plan = WorkflowIr::compile(&wf, &engine)
            .expect("compile")
            .plan(&IndexMap::new(), None)
            .expect("plan");

        let (exec, sink) = make_executor(mock.clone());
        let res = exec.execute(&plan).await.expect("execute");

        assert!(res.is_success());
        assert_eq!(res.outputs.get("user_id"), Some(&json!(7)));
        assert_eq!(mock.recorded_requests().len(), 2);
        assert_eq!(
            mock.recorded_requests()[1].url,
            "https://api.example.com/welcome/7"
        );
        // `remind` was skipped!
        assert!(!res.steps.iter().any(|s| s.step_id == "remind"));
        assert!(sink.events().len() >= 4);
    }

    #[tokio::test]
    async fn executes_loop_and_parallel_steps() {
        let mock = Arc::new(MockHttpExecutor::new());
        let wf = Workflow {
            api_version: "salt/v1".into(),
            kind: "Workflow".into(),
            id: "loop_par".into(),
            name: "Loop & Parallel".into(),
            version: 1,
            inputs: vec![],
            environments: IndexMap::new(),
            steps: vec![
                Step {
                    id: "looper".into(),
                    name: None,
                    on_error: OnError::Fail,
                    timeout_ms: None,
                    kind: StepKind::Loop(LoopStep {
                        over: Some("[1, 2, 3]".into()),
                        while_expr: None,
                        max_iterations: 10,
                        steps: vec![Step {
                            id: "double".into(),
                            name: None,
                            on_error: OnError::Fail,
                            timeout_ms: None,
                            kind: StepKind::Script(ScriptStep {
                                code: "loop_ctx.item * 2".into(),
                            }),
                        }],
                    }),
                },
                Step {
                    id: "fanout".into(),
                    name: None,
                    on_error: OnError::Fail,
                    timeout_ms: None,
                    kind: StepKind::Parallel(ParallelStep {
                        join: JoinPolicy::All,
                        count: None,
                        think_time_ms: None,
                        steps: vec![
                            Step {
                                id: "p1".into(),
                                name: None,
                                on_error: OnError::Fail,
                                timeout_ms: None,
                                kind: StepKind::Script(ScriptStep {
                                    code: "10".into(),
                                }),
                            },
                            Step {
                                id: "p2".into(),
                                name: None,
                                on_error: OnError::Fail,
                                timeout_ms: None,
                                kind: StepKind::Script(ScriptStep {
                                    code: "20".into(),
                                }),
                            },
                        ],
                    }),
                },
            ],
            edges: vec![],
            outputs: IndexMap::new(),
            budget_ms: None,
        };

        let engine = RhaiEngine::new();
        let plan = WorkflowIr::compile(&wf, &engine)
            .expect("compile")
            .plan(&IndexMap::new(), None)
            .expect("plan");

        let (exec, _) = make_executor(mock);
        let res = exec.execute(&plan).await.expect("execute");
        assert!(res.is_success());
        assert_eq!(res.steps.len(), 2);
    }

    #[tokio::test]
    async fn executes_checkpoint_subworkflow_and_parallel_count() {
        use salt_model::{CheckpointStep, ParamDecl, SubWorkflowStep};

        let mock = Arc::new(MockHttpExecutor::new());
        let child_wf = Workflow {
            api_version: "salt/v1".into(),
            kind: "Workflow".into(),
            id: "child".into(),
            name: "Child".into(),
            version: 1,
            inputs: vec![ParamDecl {
                name: "x".into(),
                required: true,
                default: None,
            }],
            environments: IndexMap::new(),
            steps: vec![Step {
                id: "double".into(),
                name: None,
                on_error: OnError::Fail,
                timeout_ms: None,
                kind: StepKind::Script(ScriptStep {
                    code: "inputs.x * 2".into(),
                }),
            }],
            edges: vec![],
            outputs: IndexMap::from([("val".into(), "steps.double".into())]),
            budget_ms: None,
        };

        let wf = Workflow {
            api_version: "salt/v1".into(),
            kind: "Workflow".into(),
            id: "parent".into(),
            name: "Parent".into(),
            version: 1,
            inputs: vec![],
            environments: IndexMap::new(),
            steps: vec![
                Step {
                    id: "sub".into(),
                    name: None,
                    on_error: OnError::Fail,
                    timeout_ms: None,
                    kind: StepKind::SubWorkflow(SubWorkflowStep {
                        workflow: Box::new(child_wf),
                        inputs: IndexMap::from([("x".into(), "21".into())]),
                    }),
                },
                Step {
                    id: "cp".into(),
                    name: None,
                    on_error: OnError::Fail,
                    timeout_ms: None,
                    kind: StepKind::Checkpoint(CheckpointStep {
                        label: Some("mid".into()),
                    }),
                },
                Step {
                    id: "load".into(),
                    name: None,
                    on_error: OnError::Fail,
                    timeout_ms: None,
                    kind: StepKind::Parallel(ParallelStep {
                        join: JoinPolicy::All,
                        count: Some(3),
                        think_time_ms: Some(1),
                        steps: vec![Step {
                            id: "ping".into(),
                            name: None,
                            on_error: OnError::Fail,
                            timeout_ms: None,
                            kind: StepKind::Script(ScriptStep {
                                code: "loop_ctx.worker + 1".into(),
                            }),
                        }],
                    }),
                },
            ],
            edges: vec![],
            outputs: IndexMap::from([("sub_val".into(), "steps.sub.outputs.val".into())]),
            budget_ms: None,
        };

        let engine = RhaiEngine::new();
        let plan = WorkflowIr::compile(&wf, &engine)
            .expect("compile")
            .plan(&IndexMap::new(), None)
            .expect("plan");

        let (exec, sink) = make_executor(mock);
        let res = exec.execute(&plan).await.expect("execute");
        assert!(res.is_success());
        assert_eq!(res.outputs.get("sub_val"), Some(&json!(42)));
        assert!(sink
            .events()
            .iter()
            .any(|e| matches!(e, RunEvent::CheckpointReached { label: Some(l), .. } if l == "mid")));
    }

    #[tokio::test]
    async fn webhook_bus_delivers_payload_to_waiting_step() {
        let bus = Arc::new(InMemoryWebhookBus::new());
        let bus_clone = bus.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            bus_clone
                .publish("run_1", "await_hook", json!({"event": "paid"}))
                .await;
        });

        let payload = bus
            .wait_for("run_1", "await_hook", Duration::from_secs(1))
            .await
            .expect("receive webhook");
        assert_eq!(payload["event"], "paid");
    }

    #[tokio::test]
    async fn resumes_workflow_from_checkpoint_events() {
        let mock = Arc::new(MockHttpExecutor::new());
        // Only enqueue ONE response for `step2` — `step1` must be skipped on resume!
        mock.push_response(RawResponse {
            status: 200,
            headers: IndexMap::new(),
            body: r#"{"resumed":true}"#.into(),
            latency_ms: 5,
        });

        let wf = Workflow {
            api_version: "salt/v1".into(),
            kind: "Workflow".into(),
            id: "resume_wf".into(),
            name: "Resume".into(),
            version: 1,
            inputs: vec![],
            environments: IndexMap::new(),
            steps: vec![
                Step {
                    id: "step1".into(),
                    name: None,
                    on_error: OnError::Fail,
                    timeout_ms: None,
                    kind: StepKind::Request(RequestStep {
                        request: RequestSpec {
                            id: "r1".into(),
                            name: None,
                            method: HttpMethod::Get,
                            url: "https://example.com/1".into(),
                            headers: IndexMap::new(),
                            query: IndexMap::new(),
                            auth: Default::default(),
                            body: Default::default(),
                            timeout_ms: None,
                            pre_script: None,
                            post_script: None,
                            assertions: vec![],
                        },
                    }),
                },
                Step {
                    id: "step2".into(),
                    name: None,
                    on_error: OnError::Fail,
                    timeout_ms: None,
                    kind: StepKind::Request(RequestStep {
                        request: RequestSpec {
                            id: "r2".into(),
                            name: None,
                            method: HttpMethod::Get,
                            url: "https://example.com/{{vars.next_path}}".into(),
                            headers: IndexMap::new(),
                            query: IndexMap::new(),
                            auth: Default::default(),
                            body: Default::default(),
                            timeout_ms: None,
                            pre_script: None,
                            post_script: None,
                            assertions: vec![Assertion::Status { status: 200 }],
                        },
                    }),
                },
            ],
            edges: vec![],
            outputs: IndexMap::new(),
            budget_ms: None,
        };

        let engine = RhaiEngine::new();
        let plan = WorkflowIr::compile(&wf, &engine)
            .expect("compile")
            .plan(&IndexMap::new(), None)
            .expect("plan");

        let run_id = RunId::new();
        let prior_events = vec![
            RunEvent::RunStarted {
                run_id: run_id.clone(),
                target_name: "Resume".into(),
                timestamp: Utc::now(),
            },
            RunEvent::StepCompleted {
                run_id: run_id.clone(),
                step_id: "step1".into(),
                duration_ms: 10,
                output: json!({"response": {"status": 200}}),
                assertions: vec![],
                timestamp: Utc::now(),
            },
            RunEvent::CheckpointReached {
                run_id,
                step_id: "cp".into(),
                label: Some("mid".into()),
                snapshot: json!({"vars": {"next_path": "step_two"}}),
                timestamp: Utc::now(),
            },
        ];

        let (exec, _) = make_executor(mock.clone());
        let res = exec
            .resume_from_events(&plan, &prior_events)
            .await
            .expect("resume");
        assert!(res.is_success());
        assert_eq!(res.steps.len(), 1);
        assert_eq!(res.steps[0].step_id, "step2");
        assert_eq!(
            mock.recorded_requests()[0].url,
            "https://example.com/step_two"
        );
    }

    #[tokio::test]
    async fn step_timeout_fails_slow_step_without_retry() {
        let wf = Workflow {
            api_version: "salt/v1".into(),
            kind: "Workflow".into(),
            id: "slow".into(),
            name: "Slow".into(),
            version: 1,
            inputs: vec![],
            environments: IndexMap::new(),
            steps: vec![Step {
                id: "wait".into(),
                name: None,
                on_error: OnError::Fail,
                // 5ms timeout against a 100ms delay — must trip.
                timeout_ms: Some(5),
                kind: StepKind::Delay(salt_model::DelayStep {
                    duration_ms: 100,
                }),
            }],
            edges: vec![],
            outputs: IndexMap::new(),
            budget_ms: None,
        };

        let engine = RhaiEngine::new();
        let plan = WorkflowIr::compile(&wf, &engine)
            .expect("compile")
            .plan(&IndexMap::new(), None)
            .expect("plan");

        let mock = Arc::new(MockHttpExecutor::new());
        let (exec, _sink) = make_executor(mock);
        let res = exec.execute(&plan).await.expect("execute");

        assert!(!res.is_success());
        assert_eq!(res.steps.len(), 1);
        assert_eq!(res.steps[0].step_id, "wait");
        assert!(!res.steps[0].passed);
        let err = res.steps[0].error.as_deref().unwrap_or_default();
        assert!(
            err.contains("timeout") || err.contains("exceeded"),
            "expected timeout error, got {err:?}"
        );
    }

    #[tokio::test]
    async fn workflow_budget_aborts_run_before_next_step() {
        let wf = Workflow {
            api_version: "salt/v1".into(),
            kind: "Workflow".into(),
            id: "budget".into(),
            name: "Budget".into(),
            version: 1,
            inputs: vec![],
            environments: IndexMap::new(),
            steps: vec![
                Step {
                    id: "s1".into(),
                    name: None,
                    on_error: OnError::Fail,
                    timeout_ms: None,
                    kind: StepKind::Delay(salt_model::DelayStep {
                        duration_ms: 20,
                    }),
                },
                Step {
                    id: "s2".into(),
                    name: None,
                    on_error: OnError::Fail,
                    timeout_ms: None,
                    kind: StepKind::Delay(salt_model::DelayStep {
                        duration_ms: 20,
                    }),
                },
            ],
            edges: vec![Edge {
                from: "s1".into(),
                to: "s2".into(),
                guard: None,
            }],
            outputs: IndexMap::new(),
            // s1 sleeps 20ms; by then the 5ms budget is blown and s2 is skipped.
            budget_ms: Some(5),
        };

        let engine = RhaiEngine::new();
        let plan = WorkflowIr::compile(&wf, &engine)
            .expect("compile")
            .plan(&IndexMap::new(), None)
            .expect("plan");

        let mock = Arc::new(MockHttpExecutor::new());
        let (exec, sink) = make_executor(mock);
        let res = exec.execute(&plan).await.expect("execute");

        assert_eq!(res.status, RunStatus::Failed);
        // s1 ran but s2 was skipped by the budget check.
        assert!(res.steps.iter().any(|s| s.step_id == "s1"));
        assert!(!res.steps.iter().any(|s| s.step_id == "s2"));
        assert!(sink.events().iter().any(|e| matches!(
            e,
            RunEvent::StepFailed { step_id, error, .. }
                if step_id == "__budget__" && error.contains("budget")
        )));
    }

    #[tokio::test]
    async fn wait_for_until_can_reference_bare_response_scope() {
        use salt_model::WaitForStep;

        let mock = Arc::new(MockHttpExecutor::new());
        // First probe: still 503 — until expression returns false.
        mock.push_response(RawResponse {
            status: 503,
            headers: IndexMap::new(),
            body: "{}".into(),
            latency_ms: 2,
        });
        // Second probe: 200 — until expression now matches.
        mock.push_response(RawResponse {
            status: 200,
            headers: IndexMap::new(),
            body: "{}".into(),
            latency_ms: 2,
        });

        let wf = Workflow {
            api_version: "salt/v1".into(),
            kind: "Workflow".into(),
            id: "wait_for_bare_response".into(),
            name: "wait_for scope binding".into(),
            version: 1,
            inputs: vec![],
            environments: IndexMap::new(),
            steps: vec![Step {
                id: "poll".into(),
                name: None,
                on_error: OnError::Fail,
                timeout_ms: None,
                kind: StepKind::WaitFor(WaitForStep {
                    request: RequestSpec {
                        id: "req_poll".into(),
                        name: None,
                        method: HttpMethod::Get,
                        url: "https://api.example.com/ready".into(),
                        headers: IndexMap::new(),
                        query: IndexMap::new(),
                        auth: Default::default(),
                        body: Default::default(),
                        timeout_ms: None,
                        pre_script: None,
                        post_script: None,
                        assertions: vec![],
                    },
                    // The whole point of this test: `response.status` with no
                    // `steps.<self>.` prefix must work inside the until expr.
                    until: "response.status == 200".into(),
                    interval_ms: 5,
                    timeout_ms: 2_000,
                }),
            }],
            edges: vec![],
            outputs: IndexMap::new(),
            budget_ms: None,
        };

        let engine = RhaiEngine::new();
        let plan = WorkflowIr::compile(&wf, &engine)
            .expect("compile")
            .plan(&IndexMap::new(), None)
            .expect("plan");

        let (exec, _sink) = make_executor(mock);
        let res = exec.execute(&plan).await.expect("execute");
        assert_eq!(res.status, RunStatus::Succeeded, "got {:?}", res.status);

        let step = res
            .steps
            .iter()
            .find(|s| s.step_id == "poll")
            .expect("poll step recorded");
        assert!(step.passed);
    }
}
